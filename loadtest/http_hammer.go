package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	client30sFilename          = "client-30s.jsonl"
	clientSummaryFilename      = "client-summary.json"
	clientRequestTraceFilename = "http-hammer-request-trace.jsonl"
	quarantineEventsFilename   = "broker-quarantine-events.jsonl"
	remapEventsFilename        = "remap-events.jsonl"
	mib                        = 1024 * 1024
)

type scenarioConfig struct {
	ScenarioName                       string  `json:"scenario_name"`
	DurationSeconds                    int     `json:"duration_seconds"`
	WarmupSeconds                      int     `json:"warmup_seconds"`
	CooldownSeconds                    int     `json:"cooldown_seconds"`
	BrokerCount                        int     `json:"broker_count"`
	HTTPClientsPerBroker               int     `json:"http_clients_per_broker"`
	TargetMiBPerSecPerBroker           float64 `json:"target_mib_per_sec_per_broker"`
	RequestTimeoutMS                   int     `json:"request_timeout_ms"`
	RecordSizeBytes                    int     `json:"record_size_bytes"`
	TopicPartitionsPerRequest          int     `json:"topic_partitions_per_request"`
	RecordsPerTopicPartitionPerRequest int     `json:"records_per_topic_partition_per_request"`
	RequestDistribution                string  `json:"request_distribution"`
	RoutingPolicy                      string  `json:"routing_policy"`
	RequestGroupingPolicy              string  `json:"request_grouping_policy"`
	BrokerLocalityMode                 string  `json:"broker_locality_mode"`
	LoadShapeSeed                      int64   `json:"load_shape_seed"`
}

type brokerConfig struct {
	BrokerID string `json:"broker_id"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
}

func (b brokerConfig) produceURL() string {
	return fmt.Sprintf("http://%s:%d/produce", b.Host, b.Port)
}

type routingManifest struct {
	ScenarioName          string                 `json:"scenario_name"`
	LoadShapeSeed         int64                  `json:"load_shape_seed"`
	OwnerSetSize          int                    `json:"owner_set_size"`
	RoutingPolicy         string                 `json:"routing_policy"`
	RequestGroupingPolicy string                 `json:"request_grouping_policy"`
	Brokers               []string               `json:"brokers"`
	Partitions            []routingManifestEntry `json:"partitions"`
}

type routingManifestEntry struct {
	Topic     string   `json:"topic"`
	Partition int      `json:"partition"`
	OwnerSet  []string `json:"owner_set"`
}

type produceRequest struct {
	TopicPartitions []produceTopicPartition `json:"topic_partitions"`
}

type produceTopicPartition struct {
	Topic     string   `json:"topic"`
	Partition int      `json:"partition"`
	Records   []string `json:"records"`
}

type produceResponse struct {
	Results      []produceResult `json:"results"`
	SuccessCount int             `json:"success_count"`
	ErrorCount   int             `json:"error_count"`
}

type produceResult struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	OK        bool   `json:"ok"`
	Count     int    `json:"count"`
	ErrorType string `json:"error_type"`
	Error     string `json:"error"`
}

type hammerConfig struct {
	RunDir              string
	BrokerIDs           map[string]struct{}
	IntervalSeconds     time.Duration
	UnavailableDuration time.Duration
}

type hammerTargets struct {
	ActiveBrokerCount             int
	ConfiguredRecordsPerRequest   int
	ConfiguredRequestBytes        int
	MaxInflightRequestsPerBroker  int
	TargetBytesPerSecAggregate    float64
	TargetBytesPerSecPerBroker    float64
	TargetMiBPerSecAggregate      float64
	TargetMiBPerSecPerBroker      float64
	TargetRequestsPerSecAggregate float64
}

type topicPartition struct {
	Topic     string
	Partition int
}

func (tp topicPartition) key() string {
	return fmt.Sprintf("%s:%d", tp.Topic, tp.Partition)
}

func (tp topicPartition) toMap() map[string]any {
	return map[string]any{
		"topic":     tp.Topic,
		"partition": tp.Partition,
	}
}

type requestGroup struct {
	BrokerID        string
	TopicPartitions []topicPartition
}

type remapEvent struct {
	OccurredAtMS     int64    `json:"occurred_at_ms"`
	Topic            string   `json:"topic"`
	Partition        int      `json:"partition"`
	PreviousBrokerID string   `json:"previous_broker_id,omitempty"`
	SelectedBrokerID string   `json:"selected_broker_id,omitempty"`
	Reason           string   `json:"reason"`
	OwnerSet         []string `json:"owner_set"`
	LiveOwnerSet     []string `json:"live_owner_set"`
}

type quarantineEvent struct {
	OccurredAtMS       int64              `json:"occurred_at_ms"`
	BrokerID           string             `json:"broker_id"`
	Reason             string             `json:"reason"`
	ErrorKind          string             `json:"error_kind"`
	UnavailableUntilMS int64              `json:"unavailable_until_ms"`
	RequestID          string             `json:"request_id"`
	StatusCode         int                `json:"status_code"`
	ErrorType          string             `json:"error_type,omitempty"`
	Error              string             `json:"error,omitempty"`
	TraceStages        map[string]float64 `json:"trace_stages,omitempty"`
}

type routingState struct {
	mu                  sync.Mutex
	manifestByPartition map[string]routingManifestEntry
	allowedBrokers      map[string]struct{}
	unavailableUntil    map[string]time.Time
	inflightByBroker    map[string]int
	roundRobinCounter   map[string]int
	lastSelected        map[string]string
	brokerOrder         map[string]int
	routingPolicy       string
	groupingPolicy      string
	unavailableDuration time.Duration
}

func newRoutingState(
	manifest routingManifest,
	allowedBrokers map[string]struct{},
	unavailableDuration time.Duration,
) *routingState {
	manifestByPartition := make(map[string]routingManifestEntry, len(manifest.Partitions))
	brokerOrder := make(map[string]int, len(manifest.Brokers))
	for index, brokerID := range manifest.Brokers {
		brokerOrder[brokerID] = index
	}
	for _, entry := range manifest.Partitions {
		manifestByPartition[fmt.Sprintf("%s:%d", entry.Topic, entry.Partition)] = entry
	}
	return &routingState{
		manifestByPartition: manifestByPartition,
		allowedBrokers:      allowedBrokers,
		unavailableUntil:    map[string]time.Time{},
		inflightByBroker:    map[string]int{},
		roundRobinCounter:   map[string]int{},
		lastSelected:        map[string]string{},
		brokerOrder:         brokerOrder,
		routingPolicy:       manifest.RoutingPolicy,
		groupingPolicy:      manifest.RequestGroupingPolicy,
		unavailableDuration: unavailableDuration,
	}
}

func (r *routingState) route(topicPartitions []topicPartition) ([]requestGroup, []remapEvent, []topicPartition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.groupingPolicy == "owner_set_intersection" {
		return r.routeByOwnerIntersectionLocked(topicPartitions)
	}
	return r.routeBySelectedBrokerLocked(topicPartitions)
}

func (r *routingState) routeBySelectedBrokerLocked(topicPartitions []topicPartition) ([]requestGroup, []remapEvent, []topicPartition) {
	grouped := map[string][]topicPartition{}
	order := make([]string, 0, len(topicPartitions))
	events := make([]remapEvent, 0)
	unroutable := make([]topicPartition, 0)
	now := time.Now()

	for _, tp := range topicPartitions {
		liveCandidates, ownerSet := r.liveOwnerSetLocked(tp, now)
		selected := r.selectBrokerLocked(tp.key(), liveCandidates)
		if event, ok := r.remapEventLocked(tp, ownerSet, liveCandidates, selected, now); ok {
			events = append(events, event)
		}
		if selected == "" {
			unroutable = append(unroutable, tp)
			continue
		}
		if _, exists := grouped[selected]; !exists {
			order = append(order, selected)
		}
		grouped[selected] = append(grouped[selected], tp)
	}

	groups := make([]requestGroup, 0, len(order))
	for _, brokerID := range order {
		groups = append(groups, requestGroup{
			BrokerID:        brokerID,
			TopicPartitions: grouped[brokerID],
		})
	}
	return groups, events, unroutable
}

func (r *routingState) routeByOwnerIntersectionLocked(topicPartitions []topicPartition) ([]requestGroup, []remapEvent, []topicPartition) {
	pending := append([]topicPartition(nil), topicPartitions...)
	groups := make([]requestGroup, 0)
	events := make([]remapEvent, 0)
	unroutable := make([]topicPartition, 0)
	now := time.Now()

	for len(pending) > 0 {
		anchor := pending[0]
		pending = pending[1:]
		candidates, ownerSet := r.liveOwnerSetLocked(anchor, now)
		if len(candidates) == 0 {
			if event, ok := r.remapEventLocked(anchor, ownerSet, candidates, "", now); ok {
				events = append(events, event)
			}
			unroutable = append(unroutable, anchor)
			continue
		}

		group := []topicPartition{anchor}
		remaining := make([]topicPartition, 0, len(pending))
		for _, tp := range pending {
			liveCandidates, _ := r.liveOwnerSetLocked(tp, now)
			intersection := intersectStrings(candidates, liveCandidates)
			if len(intersection) > 0 {
				candidates = intersection
				group = append(group, tp)
			} else {
				remaining = append(remaining, tp)
			}
		}
		pending = remaining

		selected := r.selectBrokerLocked(anchor.key(), candidates)
		for _, tp := range group {
			entry := r.manifestByPartition[tp.key()]
			if event, ok := r.remapEventLocked(tp, entry.OwnerSet, candidates, selected, now); ok {
				events = append(events, event)
			}
		}
		if selected == "" {
			unroutable = append(unroutable, group...)
			continue
		}
		groups = append(groups, requestGroup{
			BrokerID:        selected,
			TopicPartitions: group,
		})
	}
	return groups, events, unroutable
}

func (r *routingState) requestStarted(brokerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inflightByBroker[brokerID]++
}

func (r *routingState) requestFinished(brokerID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	current := r.inflightByBroker[brokerID]
	if current <= 1 {
		delete(r.inflightByBroker, brokerID)
		return
	}
	r.inflightByBroker[brokerID] = current - 1
}

func (r *routingState) markBrokerUnavailable(brokerID string, now time.Time) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	until := now.Add(r.unavailableDuration)
	r.unavailableUntil[brokerID] = until
	return until
}

func (r *routingState) liveOwnerSetLocked(tp topicPartition, now time.Time) ([]string, []string) {
	entry := r.manifestByPartition[tp.key()]
	live := make([]string, 0, len(entry.OwnerSet))
	for _, brokerID := range entry.OwnerSet {
		if _, ok := r.allowedBrokers[brokerID]; !ok {
			continue
		}
		until, unavailable := r.unavailableUntil[brokerID]
		if unavailable && now.Before(until) {
			continue
		}
		live = append(live, brokerID)
	}
	return live, append([]string(nil), entry.OwnerSet...)
}

func (r *routingState) isLiveBrokerLocked(brokerID string, now time.Time) bool {
	if brokerID == "" {
		return false
	}
	if _, ok := r.allowedBrokers[brokerID]; !ok {
		return false
	}
	until, unavailable := r.unavailableUntil[brokerID]
	return !unavailable || !now.Before(until)
}

func (r *routingState) selectBrokerLocked(partitionKey string, candidates []string) string {
	if len(candidates) == 0 {
		return ""
	}
	switch r.routingPolicy {
	case "least_inflight":
		selected := candidates[0]
		bestInflight := r.inflightByBroker[selected]
		bestOrder := r.brokerOrder[selected]
		for _, brokerID := range candidates[1:] {
			inflight := r.inflightByBroker[brokerID]
			order := r.brokerOrder[brokerID]
			if inflight < bestInflight || (inflight == bestInflight && order < bestOrder) {
				selected = brokerID
				bestInflight = inflight
				bestOrder = order
			}
		}
		return selected
	default:
		counter := r.roundRobinCounter[partitionKey]
		r.roundRobinCounter[partitionKey] = counter + 1
		return candidates[counter%len(candidates)]
	}
}

func (r *routingState) remapEventLocked(
	tp topicPartition,
	ownerSet []string,
	liveOwnerSet []string,
	selectedBrokerID string,
	now time.Time,
) (remapEvent, bool) {
	previous := r.lastSelected[tp.key()]
	r.lastSelected[tp.key()] = selectedBrokerID
	if previous == "" || previous == selectedBrokerID {
		return remapEvent{}, false
	}
	if selectedBrokerID == "" {
		return remapEvent{
			OccurredAtMS:     now.UnixMilli(),
			Topic:            tp.Topic,
			Partition:        tp.Partition,
			PreviousBrokerID: previous,
			Reason:           "owner_set_unavailable",
			OwnerSet:         ownerSet,
			LiveOwnerSet:     liveOwnerSet,
		}, true
	}
	if r.isLiveBrokerLocked(previous, now) {
		return remapEvent{}, false
	}
	return remapEvent{
		OccurredAtMS:     now.UnixMilli(),
		Topic:            tp.Topic,
		Partition:        tp.Partition,
		PreviousBrokerID: previous,
		SelectedBrokerID: selectedBrokerID,
		Reason:           "previous_broker_unavailable",
		OwnerSet:         ownerSet,
		LiveOwnerSet:     liveOwnerSet,
	}, true
}

type perBrokerStats struct {
	Requests          int64 `json:"requests"`
	Successes         int64 `json:"successes"`
	Failures          int64 `json:"failures"`
	RoutedPartitions  int64 `json:"routed_partitions"`
	IntendedRecords   int64 `json:"intended_records"`
	IntendedBytes     int64 `json:"intended_bytes"`
	SuccessfulRecords int64 `json:"successful_records"`
	SuccessfulBytes   int64 `json:"successful_bytes"`
}

type statsBucket struct {
	IntendedRequests             int64
	IntendedRecords              int64
	IntendedBytes                int64
	SuccessfulRequests           int64
	SuccessfulRecords            int64
	SuccessfulBytes              int64
	Non2xxStatusCounts           map[string]int64
	TimeoutCount                 int64
	ConnectErrorCount            int64
	BuildErrorCount              int64
	RemapEventCount              int64
	UnroutablePartitions         int64
	TopicPartitionsTotal         int64
	RequestCount                 int64
	LatencyMilliseconds          []float64
	PacingLagMilliseconds        []float64
	ClientTraceStageMilliseconds map[string][]float64
	PerBroker                    map[string]*perBrokerStats
}

func newStatsBucket() statsBucket {
	return statsBucket{
		Non2xxStatusCounts:           map[string]int64{},
		LatencyMilliseconds:          make([]float64, 0, 1024),
		PacingLagMilliseconds:        make([]float64, 0, 1024),
		ClientTraceStageMilliseconds: map[string][]float64{},
		PerBroker:                    map[string]*perBrokerStats{},
	}
}

func (s *statsBucket) brokerStats(brokerID string) *perBrokerStats {
	stats, ok := s.PerBroker[brokerID]
	if !ok {
		stats = &perBrokerStats{}
		s.PerBroker[brokerID] = stats
	}
	return stats
}

type clientMetrics struct {
	mu                           sync.Mutex
	startedAt                    time.Time
	measuredStartedAt            time.Time
	intervalStartedAt            time.Time
	overall                      statsBucket
	measured                     statsBucket
	interval                     statsBucket
	currentInflight              int64
	currentInflightByBroker      map[string]int64
	currentMeasuredInflight      int64
	currentMeasuredByBroker      map[string]int64
	overallInflightPeak          int64
	overallInflightPeakByBroker  map[string]int64
	measuredInflightPeak         int64
	measuredInflightPeakByBroker map[string]int64
	intervalInflightPeak         int64
	intervalInflightPeakByBroker map[string]int64
}

func newClientMetrics(now time.Time, measuredStartedAt time.Time) *clientMetrics {
	if measuredStartedAt.Before(now) {
		measuredStartedAt = now
	}
	return &clientMetrics{
		startedAt:                    now,
		measuredStartedAt:            measuredStartedAt,
		intervalStartedAt:            now,
		overall:                      newStatsBucket(),
		measured:                     newStatsBucket(),
		interval:                     newStatsBucket(),
		currentInflightByBroker:      map[string]int64{},
		currentMeasuredByBroker:      map[string]int64{},
		overallInflightPeakByBroker:  map[string]int64{},
		measuredInflightPeakByBroker: map[string]int64{},
		intervalInflightPeakByBroker: map[string]int64{},
	}
}

func (m *clientMetrics) recordRemapEvents(count int, measured bool) {
	if count == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.overall.RemapEventCount += int64(count)
	m.interval.RemapEventCount += int64(count)
	if measured {
		m.measured.RemapEventCount += int64(count)
	}
}

func (m *clientMetrics) recordUnroutablePartitions(count int, measured bool) {
	if count == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.overall.UnroutablePartitions += int64(count)
	m.interval.UnroutablePartitions += int64(count)
	if measured {
		m.measured.UnroutablePartitions += int64(count)
	}
}

func (m *clientMetrics) recordBuildError(measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.overall.BuildErrorCount++
	m.interval.BuildErrorCount++
	if measured {
		m.measured.BuildErrorCount++
	}
}

func (m *clientMetrics) recordClientTraceStages(stages map[string]float64, measured bool) {
	if len(stages) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		for stage, durationMS := range stages {
			bucket.ClientTraceStageMilliseconds[stage] = append(
				bucket.ClientTraceStageMilliseconds[stage],
				durationMS,
			)
		}
	}
	if measured {
		for stage, durationMS := range stages {
			m.measured.ClientTraceStageMilliseconds[stage] = append(
				m.measured.ClientTraceStageMilliseconds[stage],
				durationMS,
			)
		}
	}
}

func (m *clientMetrics) recordRequestBuilt(
	brokerID string,
	partitionCount int,
	recordCount int,
	payloadBytes int,
	pacingLag time.Duration,
	measured bool,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	lagMS := maxFloat64(0, pacingLag.Seconds()*1000.0)
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		bucket.IntendedRequests++
		bucket.IntendedRecords += int64(recordCount)
		bucket.IntendedBytes += int64(payloadBytes)
		bucket.TopicPartitionsTotal += int64(partitionCount)
		bucket.RequestCount++
		bucket.PacingLagMilliseconds = append(bucket.PacingLagMilliseconds, lagMS)
		stats := bucket.brokerStats(brokerID)
		stats.Requests++
		stats.RoutedPartitions += int64(partitionCount)
		stats.IntendedRecords += int64(recordCount)
		stats.IntendedBytes += int64(payloadBytes)
	}
	if measured {
		m.measured.IntendedRequests++
		m.measured.IntendedRecords += int64(recordCount)
		m.measured.IntendedBytes += int64(payloadBytes)
		m.measured.TopicPartitionsTotal += int64(partitionCount)
		m.measured.RequestCount++
		m.measured.PacingLagMilliseconds = append(m.measured.PacingLagMilliseconds, lagMS)
		stats := m.measured.brokerStats(brokerID)
		stats.Requests++
		stats.RoutedPartitions += int64(partitionCount)
		stats.IntendedRecords += int64(recordCount)
		stats.IntendedBytes += int64(payloadBytes)
	}
}

func (m *clientMetrics) recordResponse(
	brokerID string,
	statusCode int,
	latency time.Duration,
	successfulRecords int,
	successfulBytes int,
	requestSucceeded bool,
	measured bool,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		if statusCode < 200 || statusCode >= 300 {
			bucket.Non2xxStatusCounts[fmt.Sprintf("%d", statusCode)]++
		}
		bucket.LatencyMilliseconds = append(bucket.LatencyMilliseconds, latency.Seconds()*1000.0)
		if requestSucceeded {
			bucket.SuccessfulRequests++
		} else {
			bucket.brokerStats(brokerID).Failures++
		}
		bucket.SuccessfulRecords += int64(successfulRecords)
		bucket.SuccessfulBytes += int64(successfulBytes)
		stats := bucket.brokerStats(brokerID)
		if requestSucceeded {
			stats.Successes++
		}
		stats.SuccessfulRecords += int64(successfulRecords)
		stats.SuccessfulBytes += int64(successfulBytes)
	}
	if measured {
		if statusCode < 200 || statusCode >= 300 {
			m.measured.Non2xxStatusCounts[fmt.Sprintf("%d", statusCode)]++
		}
		m.measured.LatencyMilliseconds = append(
			m.measured.LatencyMilliseconds,
			latency.Seconds()*1000.0,
		)
		if requestSucceeded {
			m.measured.SuccessfulRequests++
		} else {
			m.measured.brokerStats(brokerID).Failures++
		}
		m.measured.SuccessfulRecords += int64(successfulRecords)
		m.measured.SuccessfulBytes += int64(successfulBytes)
		stats := m.measured.brokerStats(brokerID)
		if requestSucceeded {
			stats.Successes++
		}
		stats.SuccessfulRecords += int64(successfulRecords)
		stats.SuccessfulBytes += int64(successfulBytes)
	}
}

func (m *clientMetrics) recordTimeout(brokerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		bucket.TimeoutCount++
		bucket.brokerStats(brokerID).Failures++
	}
	if measured {
		m.measured.TimeoutCount++
		m.measured.brokerStats(brokerID).Failures++
	}
}

func (m *clientMetrics) recordConnectError(brokerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		bucket.ConnectErrorCount++
		bucket.brokerStats(brokerID).Failures++
	}
	if measured {
		m.measured.ConnectErrorCount++
		m.measured.brokerStats(brokerID).Failures++
	}
}

func (m *clientMetrics) requestStarted(brokerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.currentInflight++
	if m.currentInflight > m.overallInflightPeak {
		m.overallInflightPeak = m.currentInflight
	}
	if m.currentInflight > m.intervalInflightPeak {
		m.intervalInflightPeak = m.currentInflight
	}
	current := m.currentInflightByBroker[brokerID] + 1
	m.currentInflightByBroker[brokerID] = current
	if current > m.overallInflightPeakByBroker[brokerID] {
		m.overallInflightPeakByBroker[brokerID] = current
	}
	if current > m.intervalInflightPeakByBroker[brokerID] {
		m.intervalInflightPeakByBroker[brokerID] = current
	}
	if measured {
		m.currentMeasuredInflight++
		if m.currentMeasuredInflight > m.measuredInflightPeak {
			m.measuredInflightPeak = m.currentMeasuredInflight
		}
		measuredCurrent := m.currentMeasuredByBroker[brokerID] + 1
		m.currentMeasuredByBroker[brokerID] = measuredCurrent
		if measuredCurrent > m.measuredInflightPeakByBroker[brokerID] {
			m.measuredInflightPeakByBroker[brokerID] = measuredCurrent
		}
	}
}

func (m *clientMetrics) requestFinished(brokerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.currentInflight > 0 {
		m.currentInflight--
	}
	current := m.currentInflightByBroker[brokerID]
	if current <= 1 {
		delete(m.currentInflightByBroker, brokerID)
	} else {
		m.currentInflightByBroker[brokerID] = current - 1
	}
	if measured {
		if m.currentMeasuredInflight > 0 {
			m.currentMeasuredInflight--
		}
		measuredCurrent := m.currentMeasuredByBroker[brokerID]
		if measuredCurrent <= 1 {
			delete(m.currentMeasuredByBroker, brokerID)
		} else {
			m.currentMeasuredByBroker[brokerID] = measuredCurrent - 1
		}
	}
}

func (m *clientMetrics) snapshotAndReset(
	now time.Time,
	phase string,
	brokerIDs []string,
	targets hammerTargets,
) map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	interval := m.interval
	startedAt := m.intervalStartedAt
	inflight := m.inflightSnapshotLocked(brokerIDs, true)
	m.interval = newStatsBucket()
	m.intervalStartedAt = now
	m.intervalInflightPeak = m.currentInflight
	m.intervalInflightPeakByBroker = copyInt64Map(m.currentInflightByBroker)
	return renderSnapshot(now, startedAt, phase, interval, brokerIDs, targets, inflight)
}

func (m *clientMetrics) finalSummary(
	measuredStartedAt time.Time,
	trafficEnd time.Time,
	brokerIDs []string,
	targets hammerTargets,
) map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	measuredTotals := renderTotals(m.measured, brokerIDs)
	measuredDurationSeconds := trafficEnd.Sub(measuredStartedAt).Seconds()
	if measuredDurationSeconds <= 0 {
		measuredDurationSeconds = 1e-9
	}
	fullWindowTotals := renderTotals(m.overall, brokerIDs)
	fullWindowDurationSeconds := trafficEnd.Sub(m.startedAt).Seconds()
	if fullWindowDurationSeconds <= 0 {
		fullWindowDurationSeconds = 1e-9
	}
	return map[string]any{
		"started_at_ms":    measuredStartedAt.UnixMilli(),
		"finished_at_ms":   trafficEnd.UnixMilli(),
		"phase":            "steady",
		"duration_seconds": measuredDurationSeconds,
		"control":          renderControl(targets),
		"measurement_window": map[string]any{
			"steady_started_at_ms":         measuredStartedAt.UnixMilli(),
			"steady_finished_at_ms":        trafficEnd.UnixMilli(),
			"steady_duration_seconds":      measuredDurationSeconds,
			"full_window_started_at_ms":    m.startedAt.UnixMilli(),
			"full_window_finished_at_ms":   trafficEnd.UnixMilli(),
			"full_window_duration_seconds": fullWindowDurationSeconds,
		},
		"totals":                measuredTotals,
		"rates":                 renderRates(measuredTotals, measuredDurationSeconds, brokerIDs, targets),
		"latency_ms":            latencySummary(m.measured.LatencyMilliseconds),
		"pacing_lag_ms":         latencySummary(m.measured.PacingLagMilliseconds),
		"client_trace_stage_ms": renderTraceStageSummaries(m.measured.ClientTraceStageMilliseconds),
		"inflight_requests":     m.measuredInflightSnapshotLocked(brokerIDs),
		"active_broker_ids":     brokerIDs,
		"full_window": map[string]any{
			"started_at_ms":         m.startedAt.UnixMilli(),
			"finished_at_ms":        trafficEnd.UnixMilli(),
			"phase":                 "full_traffic_window",
			"duration_seconds":      fullWindowDurationSeconds,
			"totals":                fullWindowTotals,
			"rates":                 renderRates(fullWindowTotals, fullWindowDurationSeconds, brokerIDs, targets),
			"latency_ms":            latencySummary(m.overall.LatencyMilliseconds),
			"pacing_lag_ms":         latencySummary(m.overall.PacingLagMilliseconds),
			"client_trace_stage_ms": renderTraceStageSummaries(m.overall.ClientTraceStageMilliseconds),
			"inflight_requests":     m.fullWindowInflightSnapshotLocked(brokerIDs),
		},
		"client_summary_version": 3,
	}
}

func (m *clientMetrics) fullWindowInflightSnapshotLocked(brokerIDs []string) map[string]any {
	return m.inflightSnapshotForStateLocked(
		brokerIDs,
		m.currentInflight,
		m.currentInflightByBroker,
		m.overallInflightPeak,
		m.overallInflightPeakByBroker,
	)
}

func (m *clientMetrics) measuredInflightSnapshotLocked(brokerIDs []string) map[string]any {
	return m.inflightSnapshotForStateLocked(
		brokerIDs,
		m.currentMeasuredInflight,
		m.currentMeasuredByBroker,
		m.measuredInflightPeak,
		m.measuredInflightPeakByBroker,
	)
}

func (m *clientMetrics) inflightSnapshotLocked(brokerIDs []string, interval bool) map[string]any {
	peak := m.overallInflightPeak
	perBrokerPeak := m.overallInflightPeakByBroker
	if interval {
		peak = m.intervalInflightPeak
		perBrokerPeak = m.intervalInflightPeakByBroker
	}
	return m.inflightSnapshotForStateLocked(
		brokerIDs,
		m.currentInflight,
		m.currentInflightByBroker,
		peak,
		perBrokerPeak,
	)
}

func (m *clientMetrics) inflightSnapshotForStateLocked(
	brokerIDs []string,
	currentInflight int64,
	currentInflightByBroker map[string]int64,
	peak int64,
	perBrokerPeak map[string]int64,
) map[string]any {
	perBroker := make(map[string]any, len(brokerIDs))
	for _, brokerID := range brokerIDs {
		current := currentInflightByBroker[brokerID]
		brokerPeak := perBrokerPeak[brokerID]
		if brokerPeak < current {
			brokerPeak = current
		}
		perBroker[brokerID] = map[string]any{
			"current": current,
			"peak":    brokerPeak,
		}
	}
	if peak < currentInflight {
		peak = currentInflight
	}
	return map[string]any{
		"current":    currentInflight,
		"peak":       peak,
		"per_broker": perBroker,
	}
}

func renderSnapshot(
	now time.Time,
	startedAt time.Time,
	phase string,
	bucket statsBucket,
	brokerIDs []string,
	targets hammerTargets,
	inflight map[string]any,
) map[string]any {
	intervalSeconds := now.Sub(startedAt).Seconds()
	if intervalSeconds <= 0 {
		intervalSeconds = 1e-9
	}
	totals := renderTotals(bucket, brokerIDs)
	return map[string]any{
		"collected_at_ms":         now.UnixMilli(),
		"phase":                   phase,
		"interval_seconds":        intervalSeconds,
		"control":                 renderControl(targets),
		"counts":                  totals,
		"rates":                   renderRates(totals, intervalSeconds, brokerIDs, targets),
		"latency_ms":              latencySummary(bucket.LatencyMilliseconds),
		"pacing_lag_ms":           latencySummary(bucket.PacingLagMilliseconds),
		"client_trace_stage_ms":   renderTraceStageSummaries(bucket.ClientTraceStageMilliseconds),
		"inflight_requests":       inflight,
		"active_broker_ids":       brokerIDs,
		"client_snapshot_version": 2,
	}
}

func renderTotals(bucket statsBucket, brokerIDs []string) map[string]any {
	perBroker := make(map[string]any, len(brokerIDs))
	for _, brokerID := range brokerIDs {
		stats, ok := bucket.PerBroker[brokerID]
		if !ok {
			stats = &perBrokerStats{}
		}
		perBroker[brokerID] = map[string]any{
			"requests":           stats.Requests,
			"successes":          stats.Successes,
			"failures":           stats.Failures,
			"routed_partitions":  stats.RoutedPartitions,
			"intended_records":   stats.IntendedRecords,
			"intended_bytes":     stats.IntendedBytes,
			"successful_records": stats.SuccessfulRecords,
			"successful_bytes":   stats.SuccessfulBytes,
		}
	}
	avgTopicPartitions := 0.0
	if bucket.RequestCount > 0 {
		avgTopicPartitions = float64(bucket.TopicPartitionsTotal) / float64(bucket.RequestCount)
	}
	return map[string]any{
		"intended_requests":                bucket.IntendedRequests,
		"intended_records":                 bucket.IntendedRecords,
		"intended_bytes":                   bucket.IntendedBytes,
		"successful_requests":              bucket.SuccessfulRequests,
		"successful_records":               bucket.SuccessfulRecords,
		"successful_bytes":                 bucket.SuccessfulBytes,
		"non_2xx_status_counts":            bucket.Non2xxStatusCounts,
		"timeout_count":                    bucket.TimeoutCount,
		"connect_error_count":              bucket.ConnectErrorCount,
		"json_build_error_count":           bucket.BuildErrorCount,
		"remap_event_count":                bucket.RemapEventCount,
		"unroutable_partition_count":       bucket.UnroutablePartitions,
		"avg_topic_partitions_per_request": avgTopicPartitions,
		"per_broker":                       perBroker,
	}
}

func renderRates(
	totals map[string]any,
	intervalSeconds float64,
	brokerIDs []string,
	targets hammerTargets,
) map[string]any {
	perBrokerRates := make(map[string]any, len(brokerIDs))
	if rawPerBroker, ok := totals["per_broker"].(map[string]any); ok {
		for _, brokerID := range brokerIDs {
			rawTotals, ok := rawPerBroker[brokerID].(map[string]any)
			if !ok {
				rawTotals = map[string]any{}
			}
			successfulMiBPerSec := rateValue(rawTotals["successful_bytes"], intervalSeconds) / mib
			perBrokerRates[brokerID] = map[string]any{
				"intended_requests_per_sec":   rateValue(rawTotals["requests"], intervalSeconds),
				"intended_records_per_sec":    rateValue(rawTotals["intended_records"], intervalSeconds),
				"intended_mib_per_sec":        rateValue(rawTotals["intended_bytes"], intervalSeconds) / mib,
				"successful_requests_per_sec": rateValue(rawTotals["successes"], intervalSeconds),
				"successful_records_per_sec":  rateValue(rawTotals["successful_records"], intervalSeconds),
				"successful_mib_per_sec":      successfulMiBPerSec,
				"target_bytes_per_sec":        targets.TargetBytesPerSecPerBroker,
				"target_mib_per_sec":          targets.TargetMiBPerSecPerBroker,
				"achieved_vs_target_ratio":    ratioValue(successfulMiBPerSec, targets.TargetMiBPerSecPerBroker),
			}
		}
	}
	successfulMiBPerSec := rateValue(totals["successful_bytes"], intervalSeconds) / mib
	return map[string]any{
		"intended_requests_per_sec":      rateValue(totals["intended_requests"], intervalSeconds),
		"intended_records_per_sec":       rateValue(totals["intended_records"], intervalSeconds),
		"intended_mib_per_sec":           rateValue(totals["intended_bytes"], intervalSeconds) / mib,
		"successful_requests_per_sec":    rateValue(totals["successful_requests"], intervalSeconds),
		"successful_records_per_sec":     rateValue(totals["successful_records"], intervalSeconds),
		"successful_mib_per_sec":         successfulMiBPerSec,
		"target_bytes_per_sec_aggregate": targets.TargetBytesPerSecAggregate,
		"target_mib_per_sec_aggregate":   targets.TargetMiBPerSecAggregate,
		"achieved_vs_target_ratio":       ratioValue(successfulMiBPerSec, targets.TargetMiBPerSecAggregate),
		"per_broker":                     perBrokerRates,
	}
}

func renderControl(targets hammerTargets) map[string]any {
	return map[string]any{
		"active_broker_count":               targets.ActiveBrokerCount,
		"configured_records_per_request":    targets.ConfiguredRecordsPerRequest,
		"configured_request_bytes":          targets.ConfiguredRequestBytes,
		"configured_request_mib":            float64(targets.ConfiguredRequestBytes) / mib,
		"max_inflight_requests_per_broker":  targets.MaxInflightRequestsPerBroker,
		"target_bytes_per_sec_per_broker":   targets.TargetBytesPerSecPerBroker,
		"target_bytes_per_sec_aggregate":    targets.TargetBytesPerSecAggregate,
		"target_mib_per_sec_per_broker":     targets.TargetMiBPerSecPerBroker,
		"target_mib_per_sec_aggregate":      targets.TargetMiBPerSecAggregate,
		"target_requests_per_sec_aggregate": targets.TargetRequestsPerSecAggregate,
	}
}

func rateValue(raw any, intervalSeconds float64) float64 {
	value, ok := raw.(int64)
	if !ok || intervalSeconds <= 0 {
		return 0
	}
	return float64(value) / intervalSeconds
}

func ratioValue(achieved float64, target float64) any {
	if target <= 0 {
		return nil
	}
	return achieved / target
}

func latencySummary(latencies []float64) map[string]any {
	if len(latencies) == 0 {
		return map[string]any{
			"count": 0,
			"p50":   nil,
			"p95":   nil,
			"p99":   nil,
			"max":   nil,
		}
	}
	sorted := append([]float64(nil), latencies...)
	sort.Float64s(sorted)
	return map[string]any{
		"count": len(sorted),
		"p50":   quantile(sorted, 0.50),
		"p95":   quantile(sorted, 0.95),
		"p99":   quantile(sorted, 0.99),
		"max":   sorted[len(sorted)-1],
	}
}

func renderTraceStageSummaries(stageDurations map[string][]float64) map[string]any {
	result := make(map[string]any, len(stageDurations))
	for stage, durations := range stageDurations {
		result[stage] = latencySummary(durations)
	}
	return result
}

func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 1 {
		return sorted[0]
	}
	index := int(math.Ceil(float64(len(sorted))*q)) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

type runInputs struct {
	Scenario scenarioConfig
	Brokers  []brokerConfig
	Manifest routingManifest
}

func main() {
	config, err := parseFlags()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := runHammer(config); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func parseFlags() (hammerConfig, error) {
	runDir := flag.String("run-dir", "", "Run directory with resolved-config.json, brokers.json, and routing-manifest.json")
	brokerIDs := flag.String("broker-ids", "", "Optional comma-separated subset of broker ids to target")
	intervalSeconds := flag.Int("interval-seconds", 30, "Client metrics interval in seconds")
	unavailableSeconds := flag.Int("unavailable-seconds", 5, "How long to avoid a broker after a connect error or timeout")
	flag.Parse()

	if strings.TrimSpace(*runDir) == "" {
		return hammerConfig{}, errors.New("--run-dir is required")
	}
	selectedBrokerIDs := map[string]struct{}{}
	if strings.TrimSpace(*brokerIDs) != "" {
		for _, brokerID := range strings.Split(*brokerIDs, ",") {
			trimmed := strings.TrimSpace(brokerID)
			if trimmed == "" {
				continue
			}
			selectedBrokerIDs[trimmed] = struct{}{}
		}
	}

	return hammerConfig{
		RunDir:              *runDir,
		BrokerIDs:           selectedBrokerIDs,
		IntervalSeconds:     time.Duration(*intervalSeconds) * time.Second,
		UnavailableDuration: time.Duration(*unavailableSeconds) * time.Second,
	}, nil
}

func runHammer(config hammerConfig) error {
	inputs, err := loadRunInputs(config.RunDir)
	if err != nil {
		return err
	}
	activeBrokerIDs, brokerByID, err := selectActiveBrokers(inputs.Brokers, config.BrokerIDs)
	if err != nil {
		return err
	}
	brokerLocalPools, err := buildBrokerLocalPartitionPools(inputs.Scenario, inputs.Manifest, activeBrokerIDs)
	if err != nil {
		return err
	}
	router := newRoutingState(inputs.Manifest, setFromSlice(activeBrokerIDs), config.UnavailableDuration)
	targets := buildHammerTargets(inputs.Scenario, len(activeBrokerIDs))
	now := time.Now()
	warmupEnd := now.Add(time.Duration(inputs.Scenario.WarmupSeconds) * time.Second)
	metrics := newClientMetrics(now, warmupEnd)
	intervalWriter, err := openJSONL(filepath.Join(config.RunDir, client30sFilename))
	if err != nil {
		return err
	}
	defer intervalWriter.Close()

	remapWriter, err := openJSONL(filepath.Join(config.RunDir, remapEventsFilename))
	if err != nil {
		return err
	}
	defer remapWriter.Close()

	clientTraceWriter, err := openJSONL(
		filepath.Join(config.RunDir, "logs", clientRequestTraceFilename),
	)
	if err != nil {
		return err
	}
	defer clientTraceWriter.Close()

	quarantineWriter, err := openJSONL(
		filepath.Join(config.RunDir, "logs", quarantineEventsFilename),
	)
	if err != nil {
		return err
	}
	defer quarantineWriter.Close()

	transport := &http.Transport{
		MaxIdleConns:        maxInt(32, len(activeBrokerIDs)*inputs.Scenario.HTTPClientsPerBroker*2),
		MaxIdleConnsPerHost: maxInt(8, inputs.Scenario.HTTPClientsPerBroker*2),
		MaxConnsPerHost:     maxInt(16, inputs.Scenario.HTTPClientsPerBroker*4),
		IdleConnTimeout:     90 * time.Second,
	}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   time.Duration(inputs.Scenario.RequestTimeoutMS) * time.Millisecond,
	}

	snapshotCtx, cancelSnapshots := context.WithCancel(context.Background())
	defer cancelSnapshots()
	snapshotWG := sync.WaitGroup{}
	snapshotWG.Add(1)
	go func() {
		defer snapshotWG.Done()
		runSnapshotLoop(
			snapshotCtx,
			intervalWriter,
			metrics,
			now,
			inputs.Scenario,
			activeBrokerIDs,
			config.IntervalSeconds,
			targets,
		)
	}()

	trafficEnd := now.Add(time.Duration(inputs.Scenario.WarmupSeconds+inputs.Scenario.DurationSeconds) * time.Second)
	totalEnd := trafficEnd.Add(time.Duration(inputs.Scenario.CooldownSeconds) * time.Second)
	brokerLimiters := make(map[string]chan struct{}, len(activeBrokerIDs))
	for _, brokerID := range activeBrokerIDs {
		brokerLimiters[brokerID] = make(chan struct{}, maxInt(1, inputs.Scenario.HTTPClientsPerBroker))
	}
	requestsWG := sync.WaitGroup{}
	runScheduler(
		now,
		trafficEnd,
		inputs,
		activeBrokerIDs,
		brokerByID,
		brokerLocalPools,
		router,
		metrics,
		remapWriter,
		clientTraceWriter,
		quarantineWriter,
		httpClient,
		targets,
		brokerLimiters,
		&requestsWG,
	)
	requestsWG.Wait()
	if remaining := time.Until(totalEnd); remaining > 0 {
		time.Sleep(remaining)
	}

	cancelSnapshots()
	snapshotWG.Wait()
	finalSnapshot := metrics.snapshotAndReset(
		time.Now(),
		phaseForTime(now, totalEnd, inputs.Scenario),
		activeBrokerIDs,
		targets,
	)
	if counts, ok := finalSnapshot["counts"].(map[string]any); ok {
		if counts["intended_requests"].(int64) > 0 || counts["timeout_count"].(int64) > 0 || counts["connect_error_count"].(int64) > 0 {
			if err := intervalWriter.write(finalSnapshot); err != nil {
				return err
			}
		}
	}

	summary := metrics.finalSummary(
		warmupEnd,
		trafficEnd,
		activeBrokerIDs,
		targets,
	)
	if err := writeJSONFile(filepath.Join(config.RunDir, clientSummaryFilename), summary); err != nil {
		return err
	}
	return nil
}

func runScheduler(
	startedAt time.Time,
	trafficEnd time.Time,
	inputs runInputs,
	activeBrokerIDs []string,
	brokerByID map[string]brokerConfig,
	brokerLocalPools map[string][]routingManifestEntry,
	router *routingState,
	metrics *clientMetrics,
	remapWriter *jsonlWriter,
	clientTraceWriter *jsonlWriter,
	quarantineWriter *jsonlWriter,
	httpClient *http.Client,
	targets hammerTargets,
	brokerLimiters map[string]chan struct{},
	requestsWG *sync.WaitGroup,
) {
	rng := rand.New(rand.NewSource(inputs.Scenario.LoadShapeSeed + 17))
	zipf := newZipfSampler(rng, len(inputs.Manifest.Partitions))
	dispatchInterval := time.Duration(0)
	if targets.TargetRequestsPerSecAggregate > 0 {
		dispatchInterval = time.Duration((1.0 / targets.TargetRequestsPerSecAggregate) * float64(time.Second))
	}
	nextDispatchAt := startedAt
	requestSequence := int64(0)

	for {
		now := time.Now()
		if !now.Before(trafficEnd) {
			return
		}
		if now.Before(nextDispatchAt) {
			time.Sleep(time.Until(nextDispatchAt))
			continue
		}
		requestSequence++
		scheduledAt := nextDispatchAt
		if dispatchInterval > 0 {
			nextDispatchAt = nextDispatchAt.Add(dispatchInterval)
		} else {
			nextDispatchAt = now
		}
		measured := !now.Before(startedAt.Add(time.Duration(inputs.Scenario.WarmupSeconds) * time.Second))
		partitions := selectTopicPartitions(
			inputs,
			rng,
			zipf,
			activeBrokerIDs,
			requestSequence,
			brokerLocalPools,
		)
		groups, remaps, unroutable := router.route(partitions)
		if len(remaps) > 0 {
			metrics.recordRemapEvents(len(remaps), measured)
			for _, event := range remaps {
				_ = remapWriter.write(event)
			}
		}
		if len(unroutable) > 0 {
			metrics.recordUnroutablePartitions(len(unroutable), measured)
		}

		for groupIndex, group := range groups {
			limiter := brokerLimiters[group.BrokerID]
			limiter <- struct{}{}
			requestsWG.Add(1)
			go launchProduceRequest(
				limiter,
				brokerByID[group.BrokerID],
				inputs.Scenario,
				group,
				requestSequence,
				groupIndex,
				scheduledAt,
				startedAt.Add(time.Duration(inputs.Scenario.WarmupSeconds)*time.Second),
				router,
				metrics,
				clientTraceWriter,
				quarantineWriter,
				httpClient,
				requestsWG,
			)
		}
	}
}

func launchProduceRequest(
	limiter chan struct{},
	broker brokerConfig,
	scenario scenarioConfig,
	group requestGroup,
	requestSequence int64,
	groupIndex int,
	scheduledAt time.Time,
	warmupEnd time.Time,
	router *routingState,
	metrics *clientMetrics,
	clientTraceWriter *jsonlWriter,
	quarantineWriter *jsonlWriter,
	httpClient *http.Client,
	requestsWG *sync.WaitGroup,
) {
	defer requestsWG.Done()
	defer func() {
		<-limiter
	}()
	measured := !time.Now().Before(warmupEnd)

	body, recordCount, payloadBytes, err := buildRequestBody(
		scenario,
		group,
		requestSequence,
		groupIndex,
	)
	if err != nil {
		metrics.recordBuildError(measured)
		return
	}
	launchLag := time.Since(scheduledAt)
	metrics.recordRequestBuilt(
		group.BrokerID,
		len(group.TopicPartitions),
		recordCount,
		payloadBytes,
		launchLag,
		measured,
	)
	router.requestStarted(group.BrokerID)
	metrics.requestStarted(group.BrokerID, measured)
	requestStartedAt := time.Now()
	requestID := fmt.Sprintf(
		"%s-r%09d-g%02d",
		scenario.ScenarioName,
		requestSequence,
		groupIndex,
	)
	defer func() {
		router.requestFinished(group.BrokerID)
		metrics.requestFinished(group.BrokerID, measured)
	}()
	statusCode, successfulRecords, successfulBytes, requestSucceeded, traceStages, requestErr := doProduceRequest(
		httpClient,
		broker.produceURL(),
		time.Duration(scenario.RequestTimeoutMS)*time.Millisecond,
		requestID,
		body,
		recordCount,
		payloadBytes,
	)
	latency := time.Since(requestStartedAt)
	traceStages["client_total"] = latency.Seconds() * 1000.0
	metrics.recordClientTraceStages(traceStages, measured)
	_ = clientTraceWriter.write(renderClientRequestTrace(
		requestID,
		group.BrokerID,
		requestStartedAt,
		statusCode,
		latency,
		len(group.TopicPartitions),
		recordCount,
		payloadBytes,
		traceStages,
		requestErr,
	))
	if requestErr != nil {
		requestFinishedAt := time.Now()
		if isTimeoutError(requestErr) {
			metrics.recordTimeout(group.BrokerID, measured)
			unavailableUntil := router.markBrokerUnavailable(group.BrokerID, requestFinishedAt)
			_ = quarantineWriter.write(renderQuarantineEvent(
				group.BrokerID,
				"timeout",
				unavailableUntil,
				requestFinishedAt,
				requestID,
				statusCode,
				traceStages,
				requestErr,
			))
		} else if isConnectError(requestErr) {
			metrics.recordConnectError(group.BrokerID, measured)
			unavailableUntil := router.markBrokerUnavailable(group.BrokerID, requestFinishedAt)
			_ = quarantineWriter.write(renderQuarantineEvent(
				group.BrokerID,
				"connect_error",
				unavailableUntil,
				requestFinishedAt,
				requestID,
				statusCode,
				traceStages,
				requestErr,
			))
		} else {
			metrics.recordConnectError(group.BrokerID, measured)
		}
		return
	}
	metrics.recordResponse(
		group.BrokerID,
		statusCode,
		latency,
		successfulRecords,
		successfulBytes,
		requestSucceeded,
		measured,
	)
}

func buildRequestBody(
	scenario scenarioConfig,
	group requestGroup,
	requestSequence int64,
	groupIndex int,
) ([]byte, int, int, error) {
	payload := produceRequest{
		TopicPartitions: make([]produceTopicPartition, 0, len(group.TopicPartitions)),
	}
	totalRecords := 0
	for _, tp := range group.TopicPartitions {
		records := make([]string, 0, scenario.RecordsPerTopicPartitionPerRequest)
		for recordIndex := 0; recordIndex < scenario.RecordsPerTopicPartitionPerRequest; recordIndex++ {
			records = append(
				records,
				deterministicRecord(
					scenario.LoadShapeSeed,
					tp.Topic,
					tp.Partition,
					requestSequence,
					groupIndex,
					recordIndex,
					scenario.RecordSizeBytes,
				),
			)
		}
		totalRecords += len(records)
		payload.TopicPartitions = append(payload.TopicPartitions, produceTopicPartition{
			Topic:     tp.Topic,
			Partition: tp.Partition,
			Records:   records,
		})
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, 0, err
	}
	return body, totalRecords, totalRecords * scenario.RecordSizeBytes, nil
}

func deterministicRecord(
	seed int64,
	topic string,
	partition int,
	requestSequence int64,
	groupIndex int,
	recordIndex int,
	size int,
) string {
	base := fmt.Sprintf(
		"%d|%s|%d|%d|%d|%d",
		seed,
		topic,
		partition,
		requestSequence,
		groupIndex,
		recordIndex,
	)
	var builder strings.Builder
	builder.Grow(size)
	counter := 0
	for builder.Len() < size {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d", base, counter)))
		builder.WriteString(hex.EncodeToString(sum[:]))
		counter++
	}
	return builder.String()[:size]
}

type clientHTTPTraceRecorder struct {
	mu              sync.Mutex
	getConnAt       time.Time
	gotConnAt       time.Time
	connectStartAt  time.Time
	connectDoneAt   time.Time
	wroteHeadersAt  time.Time
	wroteRequestAt  time.Time
	firstResponseAt time.Time
	connectError    string
}

func (r *clientHTTPTraceRecorder) trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GetConn: func(_ string) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.getConnAt = time.Now()
		},
		GotConn: func(_ httptrace.GotConnInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.gotConnAt = time.Now()
		},
		ConnectStart: func(_, _ string) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.connectStartAt = time.Now()
		},
		ConnectDone: func(_, _ string, err error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.connectDoneAt = time.Now()
			if err != nil {
				r.connectError = err.Error()
			}
		},
		WroteHeaders: func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.wroteHeadersAt = time.Now()
		},
		WroteRequest: func(_ httptrace.WroteRequestInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.wroteRequestAt = time.Now()
		},
		GotFirstResponseByte: func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.firstResponseAt = time.Now()
		},
	}
}

func (r *clientHTTPTraceRecorder) stages() map[string]float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	stages := map[string]float64{}
	addDuration := func(stage string, start time.Time, end time.Time) {
		if start.IsZero() || end.IsZero() || end.Before(start) {
			return
		}
		stages[stage] = end.Sub(start).Seconds() * 1000.0
	}
	addDuration("get_conn", r.getConnAt, r.gotConnAt)
	addDuration("tcp_connect", r.connectStartAt, r.connectDoneAt)
	addDuration("got_conn_to_wrote_headers", r.gotConnAt, r.wroteHeadersAt)
	addDuration("request_write", r.wroteHeadersAt, r.wroteRequestAt)
	addDuration("request_write_to_first_byte", r.wroteRequestAt, r.firstResponseAt)
	return stages
}

func renderClientRequestTrace(
	requestID string,
	brokerID string,
	startedAt time.Time,
	statusCode int,
	latency time.Duration,
	topicPartitionCount int,
	recordCount int,
	payloadBytes int,
	stages map[string]float64,
	requestErr error,
) map[string]any {
	payload := map[string]any{
		"request_id":            requestID,
		"broker_id":             brokerID,
		"started_at_ms":         startedAt.UnixMilli(),
		"status_code":           statusCode,
		"latency_ms":            latency.Seconds() * 1000.0,
		"topic_partition_count": topicPartitionCount,
		"record_count":          recordCount,
		"payload_bytes":         payloadBytes,
		"stages":                stages,
	}
	if requestErr != nil {
		payload["error"] = requestErr.Error()
		payload["error_type"] = fmt.Sprintf("%T", requestErr)
	}
	return payload
}

func renderQuarantineEvent(
	brokerID string,
	reason string,
	unavailableUntil time.Time,
	occurredAt time.Time,
	requestID string,
	statusCode int,
	traceStages map[string]float64,
	requestErr error,
) map[string]any {
	payload := map[string]any{
		"occurred_at_ms":       occurredAt.UnixMilli(),
		"broker_id":            brokerID,
		"reason":               reason,
		"error_kind":           classifyRequestError(requestErr),
		"unavailable_until_ms": unavailableUntil.UnixMilli(),
		"request_id":           requestID,
		"status_code":          statusCode,
		"trace_stages":         traceStages,
	}
	if requestErr != nil {
		payload["error"] = requestErr.Error()
		payload["error_type"] = fmt.Sprintf("%T", requestErr)
	}
	return payload
}

func doProduceRequest(
	httpClient *http.Client,
	produceURL string,
	timeout time.Duration,
	requestID string,
	body []byte,
	recordCount int,
	payloadBytes int,
) (int, int, int, bool, map[string]float64, error) {
	startedAt := time.Now()
	traceRecorder := &clientHTTPTraceRecorder{}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, traceRecorder.trace())

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, produceURL, bytes.NewReader(body))
	if err != nil {
		stages := traceRecorder.stages()
		stages["round_trip"] = time.Since(startedAt).Seconds() * 1000.0
		return 0, 0, 0, false, stages, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Llog-Request-Id", requestID)
	response, err := httpClient.Do(request)
	if err != nil {
		stages := traceRecorder.stages()
		stages["round_trip"] = time.Since(startedAt).Seconds() * 1000.0
		return 0, 0, 0, false, stages, err
	}
	defer response.Body.Close()

	readStartedAt := time.Now()
	responseBody, err := io.ReadAll(response.Body)
	stages := traceRecorder.stages()
	stages["response_body_read"] = time.Since(readStartedAt).Seconds() * 1000.0
	stages["round_trip"] = time.Since(startedAt).Seconds() * 1000.0
	if err != nil {
		return response.StatusCode, 0, 0, false, stages, err
	}

	requestSucceeded := response.StatusCode >= 200 && response.StatusCode < 300
	successfulRecords := 0
	successfulBytes := 0
	var payload produceResponse
	if err := json.Unmarshal(responseBody, &payload); err == nil && len(payload.Results) > 0 {
		requestSucceeded = response.StatusCode >= 200 && response.StatusCode < 300 && payload.ErrorCount == 0
		for _, result := range payload.Results {
			if result.OK {
				successfulRecords += result.Count
			}
		}
		successfulBytes = successfulRecords * (payloadBytes / maxInt(1, payloadSuccessCount(payload.Results)))
	} else if requestSucceeded {
		successfulRecords = recordCount
		successfulBytes = payloadBytes
	}
	return response.StatusCode, successfulRecords, successfulBytes, requestSucceeded, stages, nil
}

func payloadSuccessCount(results []produceResult) int {
	total := 0
	for _, result := range results {
		total += result.Count
	}
	return total
}

func loadRunInputs(runDir string) (runInputs, error) {
	var inputs runInputs
	if err := readJSONFile(filepath.Join(runDir, "resolved-config.json"), &inputs.Scenario); err != nil {
		return inputs, err
	}
	if err := readJSONFile(filepath.Join(runDir, "brokers.json"), &inputs.Brokers); err != nil {
		return inputs, err
	}
	if err := readJSONFile(filepath.Join(runDir, "routing-manifest.json"), &inputs.Manifest); err != nil {
		return inputs, err
	}
	return inputs, nil
}

func selectActiveBrokers(brokers []brokerConfig, selected map[string]struct{}) ([]string, map[string]brokerConfig, error) {
	brokerByID := make(map[string]brokerConfig, len(brokers))
	active := make([]string, 0, len(brokers))
	for _, broker := range brokers {
		brokerByID[broker.BrokerID] = broker
		if len(selected) == 0 {
			active = append(active, broker.BrokerID)
			continue
		}
		if _, ok := selected[broker.BrokerID]; ok {
			active = append(active, broker.BrokerID)
		}
	}
	if len(active) == 0 {
		return nil, nil, errors.New("no active brokers selected for hammer")
	}
	sort.Strings(active)
	return active, brokerByID, nil
}

func selectTopicPartitions(
	inputs runInputs,
	rng *rand.Rand,
	zipf *rand.Zipf,
	activeBrokerIDs []string,
	requestSequence int64,
	brokerLocalPools map[string][]routingManifestEntry,
) []topicPartition {
	if inputs.Scenario.BrokerLocalityMode == "paired_broker" {
		selectedBrokerID := activeBrokerIDs[int((requestSequence-1)%int64(len(activeBrokerIDs)))]
		return selectTopicPartitionsFromEntries(
			inputs.Scenario,
			brokerLocalPools[selectedBrokerID],
			rng,
			newZipfSampler(rng, len(brokerLocalPools[selectedBrokerID])),
		)
	}
	return selectTopicPartitionsFromEntries(inputs.Scenario, inputs.Manifest.Partitions, rng, zipf)
}

func selectTopicPartitionsFromEntries(
	scenario scenarioConfig,
	entries []routingManifestEntry,
	rng *rand.Rand,
	zipf *rand.Zipf,
) []topicPartition {
	count := scenario.TopicPartitionsPerRequest
	partitions := make([]topicPartition, 0, count)
	switch scenario.RequestDistribution {
	case "single_hot_partition":
		entry := entries[0]
		return []topicPartition{{Topic: entry.Topic, Partition: entry.Partition}}
	case "zipf_skew":
		seen := map[string]struct{}{}
		for len(partitions) < count {
			index := int(zipf.Uint64())
			entry := entries[index]
			tp := topicPartition{Topic: entry.Topic, Partition: entry.Partition}
			if _, ok := seen[tp.key()]; ok {
				continue
			}
			seen[tp.key()] = struct{}{}
			partitions = append(partitions, tp)
		}
		return partitions
	default:
		perm := rng.Perm(len(entries))
		for _, index := range perm[:count] {
			entry := entries[index]
			partitions = append(partitions, topicPartition{Topic: entry.Topic, Partition: entry.Partition})
		}
		return partitions
	}
}

func buildBrokerLocalPartitionPools(
	scenario scenarioConfig,
	manifest routingManifest,
	activeBrokerIDs []string,
) (map[string][]routingManifestEntry, error) {
	if scenario.BrokerLocalityMode != "paired_broker" {
		return map[string][]routingManifestEntry{}, nil
	}
	allowed := setFromSlice(activeBrokerIDs)
	pools := make(map[string][]routingManifestEntry, len(activeBrokerIDs))
	for _, entry := range manifest.Partitions {
		if len(entry.OwnerSet) != 1 || entry.OwnerSet[0] == "" {
			return nil, fmt.Errorf(
				"paired_broker locality requires exactly one owner per partition; %s:%d has owner_set=%v",
				entry.Topic,
				entry.Partition,
				entry.OwnerSet,
			)
		}
		brokerID := entry.OwnerSet[0]
		if _, ok := allowed[brokerID]; !ok {
			continue
		}
		pools[brokerID] = append(pools[brokerID], entry)
	}
	for _, brokerID := range activeBrokerIDs {
		if len(pools[brokerID]) < scenario.TopicPartitionsPerRequest {
			return nil, fmt.Errorf(
				"broker %s only has %d partitions in its local pool, need at least %d",
				brokerID,
				len(pools[brokerID]),
				scenario.TopicPartitionsPerRequest,
			)
		}
	}
	return pools, nil
}

func newZipfSampler(rng *rand.Rand, count int) *rand.Zipf {
	if count < 2 {
		return rand.NewZipf(rng, 1.1, 1, 0)
	}
	return rand.NewZipf(rng, 1.1, 1, uint64(count-1))
}

func phaseForTime(startedAt time.Time, now time.Time, scenario scenarioConfig) string {
	elapsed := now.Sub(startedAt)
	if elapsed < time.Duration(scenario.WarmupSeconds)*time.Second {
		return "warmup"
	}
	if elapsed < time.Duration(scenario.WarmupSeconds+scenario.DurationSeconds)*time.Second {
		return "steady"
	}
	return "cooldown"
}

func runSnapshotLoop(
	ctx context.Context,
	writer *jsonlWriter,
	metrics *clientMetrics,
	startedAt time.Time,
	scenario scenarioConfig,
	brokerIDs []string,
	interval time.Duration,
	targets hammerTargets,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case tickAt := <-ticker.C:
			snapshot := metrics.snapshotAndReset(
				tickAt,
				phaseForTime(startedAt, tickAt, scenario),
				brokerIDs,
				targets,
			)
			_ = writer.write(snapshot)
		}
	}
}

func buildHammerTargets(scenario scenarioConfig, activeBrokerCount int) hammerTargets {
	configuredRequestBytes := scenario.RecordSizeBytes *
		scenario.RecordsPerTopicPartitionPerRequest *
		scenario.TopicPartitionsPerRequest
	targetBytesPerSecPerBroker := scenario.TargetMiBPerSecPerBroker * float64(mib)
	targetBytesPerSecAggregate := targetBytesPerSecPerBroker * float64(activeBrokerCount)
	targetRequestsPerSecAggregate := 0.0
	if configuredRequestBytes > 0 {
		targetRequestsPerSecAggregate = targetBytesPerSecAggregate / float64(configuredRequestBytes)
	}
	return hammerTargets{
		ActiveBrokerCount:             activeBrokerCount,
		ConfiguredRecordsPerRequest:   scenario.RecordsPerTopicPartitionPerRequest * scenario.TopicPartitionsPerRequest,
		ConfiguredRequestBytes:        configuredRequestBytes,
		MaxInflightRequestsPerBroker:  scenario.HTTPClientsPerBroker,
		TargetBytesPerSecAggregate:    targetBytesPerSecAggregate,
		TargetBytesPerSecPerBroker:    targetBytesPerSecPerBroker,
		TargetMiBPerSecAggregate:      scenario.TargetMiBPerSecPerBroker * float64(activeBrokerCount),
		TargetMiBPerSecPerBroker:      scenario.TargetMiBPerSecPerBroker,
		TargetRequestsPerSecAggregate: targetRequestsPerSecAggregate,
	}
}

type jsonlWriter struct {
	mu     sync.Mutex
	handle *os.File
}

func openJSONL(path string) (*jsonlWriter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	handle, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &jsonlWriter{handle: handle}, nil
}

func (w *jsonlWriter) write(payload any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = w.handle.Write(append(body, '\n'))
	return err
}

func (w *jsonlWriter) Close() error {
	return w.handle.Close()
}

func writeJSONFile(path string, payload any) error {
	body, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	return os.WriteFile(path, body, 0o644)
}

func readJSONFile(path string, target any) error {
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(body, target)
}

func setFromSlice(values []string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, value := range values {
		result[value] = struct{}{}
	}
	return result
}

func intersectStrings(left []string, right []string) []string {
	if len(left) == 0 || len(right) == 0 {
		return nil
	}
	rightSet := make(map[string]struct{}, len(right))
	for _, value := range right {
		rightSet[value] = struct{}{}
	}
	result := make([]string, 0, minInt(len(left), len(right)))
	for _, value := range left {
		if _, ok := rightSet[value]; ok {
			result = append(result, value)
		}
	}
	return result
}

func isTimeoutError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Timeout() {
		return true
	}
	return false
}

func isConnectError(err error) bool {
	if isTimeoutError(err) {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr)
}

func classifyRequestError(err error) string {
	if err == nil {
		return "none"
	}
	if isTimeoutError(err) {
		return "timeout"
	}
	message := err.Error()
	switch {
	case strings.Contains(message, "connection reset by peer"):
		return "connection_reset"
	case strings.Contains(message, "broken pipe"):
		return "broken_pipe"
	}
	if isConnectError(err) {
		return "connect_error"
	}
	return fmt.Sprintf("%T", err)
}

func maxInt(left int, right int) int {
	if left > right {
		return left
	}
	return right
}

func minInt(left int, right int) int {
	if left < right {
		return left
	}
	return right
}

func maxFloat64(left float64, right float64) float64 {
	if left > right {
		return left
	}
	return right
}

func copyInt64Map(source map[string]int64) map[string]int64 {
	result := make(map[string]int64, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}
