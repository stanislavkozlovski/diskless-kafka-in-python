package main

import (
	"bytes"
	"context"
	"encoding/base64"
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
	consumeClient30sFilename          = "consume-client-30s.jsonl"
	consumeClientSummaryFilename      = "consume-client-summary.json"
	consumeClientRequestTraceFilename = "consume-hammer-request-trace.jsonl"
	mib                               = 1024 * 1024
)

type scenarioConfig struct {
	ScenarioName                       string  `json:"scenario_name"`
	DurationSeconds                    int     `json:"duration_seconds"`
	WarmupSeconds                      int     `json:"warmup_seconds"`
	CooldownSeconds                    int     `json:"cooldown_seconds"`
	RequestTimeoutMS                   int     `json:"request_timeout_ms"`
	RecordSizeBytes                    int     `json:"record_size_bytes"`
	TopicPartitionsPerRequest          int     `json:"topic_partitions_per_request"`
	RecordsPerTopicPartitionPerRequest int     `json:"records_per_topic_partition_per_request"`
	RequestDistribution                string  `json:"request_distribution"`
	LoadShapeSeed                      int64   `json:"load_shape_seed"`
	ConsumeHTTPClientsPerBroker        int     `json:"consume_http_clients_per_broker"`
	ConsumeTargetMiBPerSecPerBroker    float64 `json:"consume_target_mib_per_sec_per_broker"`
	ConsumeMaxWaitMS                   int     `json:"consume_max_wait_ms"`
	ConsumePartitionMaxBytes           int     `json:"consume_partition_max_bytes"`
	BrokerLocalityMode                 string  `json:"broker_locality_mode"`
}

type consumerConfig struct {
	ConsumerID     string `json:"consumer_id"`
	Host           string `json:"host"`
	Port           int    `json:"port"`
	PairedBrokerID string `json:"paired_broker_id"`
}

func (c consumerConfig) consumeURL() string {
	return fmt.Sprintf("http://%s:%d/consume", c.Host, c.Port)
}

type stackMetadata struct {
	Brokers   []brokerConfig   `json:"brokers"`
	Consumers []consumerConfig `json:"consumers"`
}

type brokerConfig struct {
	BrokerID string `json:"broker_id"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
}

func (b brokerConfig) asConsumerTarget() consumerConfig {
	return consumerConfig{
		ConsumerID: b.BrokerID,
		Host:       b.Host,
		Port:       b.Port,
	}
}

type routingManifest struct {
	Partitions []routingManifestEntry `json:"partitions"`
}

type routingManifestEntry struct {
	Topic     string   `json:"topic"`
	Partition int      `json:"partition"`
	OwnerSet  []string `json:"owner_set"`
}

type topicPartition struct {
	Topic     string
	Partition int
}

func (tp topicPartition) key() string {
	return fmt.Sprintf("%s:%d", tp.Topic, tp.Partition)
}

type consumeTopicPartition struct {
	Topic             string `json:"topic"`
	Partition         int    `json:"partition"`
	FetchOffset       int64  `json:"fetch_offset"`
	PartitionMaxBytes int    `json:"partition_max_bytes"`
}

type consumeRequest struct {
	TopicPartitions []consumeTopicPartition `json:"topic_partitions"`
	MaxWaitMS       int                     `json:"max_wait_ms"`
	MinBytes        int                     `json:"min_bytes"`
	MaxBytes        int                     `json:"max_bytes"`
}

type consumeResponse struct {
	Results      []consumeResult `json:"results"`
	SuccessCount int             `json:"success_count"`
	ErrorCount   int             `json:"error_count"`
}

type consumeResponseSummary struct {
	SuccessCount        int                             `json:"success_count"`
	ErrorCount          int                             `json:"error_count"`
	ResultCount         int                             `json:"result_count"`
	OKPartitionCount    int                             `json:"ok_partition_count"`
	ErrorPartitionCount int                             `json:"error_partition_count"`
	EmptyPartitionCount int                             `json:"empty_partition_count"`
	ReturnedRecordCount int                             `json:"returned_record_count"`
	ReturnedBytes       int                             `json:"returned_bytes"`
	ErrorTypes          map[string]int                  `json:"error_types"`
	Partitions          []consumeResponsePartitionTrace `json:"partitions"`
}

type consumeResponsePartitionTrace struct {
	Topic           string `json:"topic"`
	Partition       int    `json:"partition"`
	OK              bool   `json:"ok"`
	RecordCount     int    `json:"record_count"`
	ReturnedBytes   int    `json:"returned_bytes"`
	HighWatermark   *int64 `json:"high_watermark,omitempty"`
	StartOffset     *int64 `json:"start_offset,omitempty"`
	EndOffset       *int64 `json:"end_offset,omitempty"`
	NextFetchOffset *int64 `json:"next_fetch_offset,omitempty"`
	ErrorType       string `json:"error_type,omitempty"`
	Error           string `json:"error,omitempty"`
}

type consumeResult struct {
	Topic           string          `json:"topic"`
	Partition       int             `json:"partition"`
	OK              bool            `json:"ok"`
	HighWatermark   *int64          `json:"high_watermark"`
	StartOffset     *int64          `json:"start_offset"`
	EndOffset       *int64          `json:"end_offset"`
	NextFetchOffset *int64          `json:"next_fetch_offset"`
	RecordCount     int             `json:"record_count"`
	Records         []consumeRecord `json:"records"`
	ErrorType       string          `json:"error_type"`
	Error           string          `json:"error"`
}

type consumeRecord struct {
	Offset  int64  `json:"offset"`
	Payload string `json:"payload"`
	Base64  string `json:"base64"`
}

type hammerConfig struct {
	RunDir          string
	ConsumerIDs     map[string]struct{}
	IntervalSeconds time.Duration
}

type consumeTargets struct {
	ActiveConsumerCount            int
	ConfiguredRecordsPerRequest    int
	ConfiguredRequestBytes         int
	MaxInflightRequestsPerConsumer int
	MaxWaitMS                      int
	TargetBytesPerSecAggregate     float64
	TargetBytesPerSecPerConsumer   float64
	TargetMiBPerSecAggregate       float64
	TargetMiBPerSecPerConsumer     float64
	TargetRequestsPerSecAggregate  float64
}

type perConsumerStats struct {
	Requests          int64 `json:"requests"`
	Successes         int64 `json:"successes"`
	Failures          int64 `json:"failures"`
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
	EmptyResponseCount           int64
	Non2xxStatusCounts           map[string]int64
	TimeoutCount                 int64
	ConnectErrorCount            int64
	BuildErrorCount              int64
	RequestCount                 int64
	TopicPartitionsTotal         int64
	LatencyMilliseconds          []float64
	PacingLagMilliseconds        []float64
	ClientTraceStageMilliseconds map[string][]float64
	PerConsumer                  map[string]*perConsumerStats
}

func newStatsBucket() statsBucket {
	return statsBucket{
		Non2xxStatusCounts:           map[string]int64{},
		LatencyMilliseconds:          make([]float64, 0, 1024),
		PacingLagMilliseconds:        make([]float64, 0, 1024),
		ClientTraceStageMilliseconds: map[string][]float64{},
		PerConsumer:                  map[string]*perConsumerStats{},
	}
}

func (s *statsBucket) consumerStats(consumerID string) *perConsumerStats {
	stats, ok := s.PerConsumer[consumerID]
	if !ok {
		stats = &perConsumerStats{}
		s.PerConsumer[consumerID] = stats
	}
	return stats
}

type clientMetrics struct {
	mu                             sync.Mutex
	startedAt                      time.Time
	measuredStartedAt              time.Time
	intervalStartedAt              time.Time
	overall                        statsBucket
	measured                       statsBucket
	interval                       statsBucket
	currentInflight                int64
	currentInflightByConsumer      map[string]int64
	currentMeasuredInflight        int64
	currentMeasuredByConsumer      map[string]int64
	overallInflightPeak            int64
	overallInflightPeakByConsumer  map[string]int64
	measuredInflightPeak           int64
	measuredInflightPeakByConsumer map[string]int64
	intervalInflightPeak           int64
	intervalInflightPeakByConsumer map[string]int64
}

func newClientMetrics(now time.Time, measuredStartedAt time.Time) *clientMetrics {
	if measuredStartedAt.Before(now) {
		measuredStartedAt = now
	}
	return &clientMetrics{
		startedAt:                      now,
		measuredStartedAt:              measuredStartedAt,
		intervalStartedAt:              now,
		overall:                        newStatsBucket(),
		measured:                       newStatsBucket(),
		interval:                       newStatsBucket(),
		currentInflightByConsumer:      map[string]int64{},
		currentMeasuredByConsumer:      map[string]int64{},
		overallInflightPeakByConsumer:  map[string]int64{},
		measuredInflightPeakByConsumer: map[string]int64{},
		intervalInflightPeakByConsumer: map[string]int64{},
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
	consumerID string,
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
		stats := bucket.consumerStats(consumerID)
		stats.Requests++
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
		stats := m.measured.consumerStats(consumerID)
		stats.Requests++
		stats.IntendedRecords += int64(recordCount)
		stats.IntendedBytes += int64(payloadBytes)
	}
}

func (m *clientMetrics) recordResponse(
	consumerID string,
	statusCode int,
	latency time.Duration,
	successfulRecords int,
	successfulBytes int,
	requestSucceeded bool,
	emptyResponse bool,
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
			if emptyResponse {
				bucket.EmptyResponseCount++
			}
		} else {
			bucket.consumerStats(consumerID).Failures++
		}
		bucket.SuccessfulRecords += int64(successfulRecords)
		bucket.SuccessfulBytes += int64(successfulBytes)
		stats := bucket.consumerStats(consumerID)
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
			m.measured.consumerStats(consumerID).Failures++
		}
		if emptyResponse {
			m.measured.EmptyResponseCount++
		}
		m.measured.SuccessfulRecords += int64(successfulRecords)
		m.measured.SuccessfulBytes += int64(successfulBytes)
		stats := m.measured.consumerStats(consumerID)
		if requestSucceeded {
			stats.Successes++
		}
		stats.SuccessfulRecords += int64(successfulRecords)
		stats.SuccessfulBytes += int64(successfulBytes)
	}
}

func (m *clientMetrics) recordTimeout(consumerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		bucket.TimeoutCount++
		bucket.consumerStats(consumerID).Failures++
	}
	if measured {
		m.measured.TimeoutCount++
		m.measured.consumerStats(consumerID).Failures++
	}
}

func (m *clientMetrics) recordConnectError(consumerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, bucket := range []*statsBucket{&m.overall, &m.interval} {
		bucket.ConnectErrorCount++
		bucket.consumerStats(consumerID).Failures++
	}
	if measured {
		m.measured.ConnectErrorCount++
		m.measured.consumerStats(consumerID).Failures++
	}
}

func (m *clientMetrics) requestStarted(consumerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.currentInflight++
	if m.currentInflight > m.overallInflightPeak {
		m.overallInflightPeak = m.currentInflight
	}
	if m.currentInflight > m.intervalInflightPeak {
		m.intervalInflightPeak = m.currentInflight
	}
	current := m.currentInflightByConsumer[consumerID] + 1
	m.currentInflightByConsumer[consumerID] = current
	if current > m.overallInflightPeakByConsumer[consumerID] {
		m.overallInflightPeakByConsumer[consumerID] = current
	}
	if current > m.intervalInflightPeakByConsumer[consumerID] {
		m.intervalInflightPeakByConsumer[consumerID] = current
	}
	if measured {
		m.currentMeasuredInflight++
		if m.currentMeasuredInflight > m.measuredInflightPeak {
			m.measuredInflightPeak = m.currentMeasuredInflight
		}
		measuredCurrent := m.currentMeasuredByConsumer[consumerID] + 1
		m.currentMeasuredByConsumer[consumerID] = measuredCurrent
		if measuredCurrent > m.measuredInflightPeakByConsumer[consumerID] {
			m.measuredInflightPeakByConsumer[consumerID] = measuredCurrent
		}
	}
}

func (m *clientMetrics) requestFinished(consumerID string, measured bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.currentInflight > 0 {
		m.currentInflight--
	}
	current := m.currentInflightByConsumer[consumerID]
	if current <= 1 {
		delete(m.currentInflightByConsumer, consumerID)
	} else {
		m.currentInflightByConsumer[consumerID] = current - 1
	}
	if measured {
		if m.currentMeasuredInflight > 0 {
			m.currentMeasuredInflight--
		}
		measuredCurrent := m.currentMeasuredByConsumer[consumerID]
		if measuredCurrent <= 1 {
			delete(m.currentMeasuredByConsumer, consumerID)
		} else {
			m.currentMeasuredByConsumer[consumerID] = measuredCurrent - 1
		}
	}
}

func (m *clientMetrics) snapshotAndReset(
	now time.Time,
	phase string,
	consumerIDs []string,
	targets consumeTargets,
) map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	interval := m.interval
	startedAt := m.intervalStartedAt
	inflight := m.inflightSnapshotLocked(consumerIDs, true)
	m.interval = newStatsBucket()
	m.intervalStartedAt = now
	m.intervalInflightPeak = m.currentInflight
	m.intervalInflightPeakByConsumer = copyInt64Map(m.currentInflightByConsumer)
	return renderSnapshot(now, startedAt, phase, interval, consumerIDs, targets, inflight)
}

func (m *clientMetrics) finalSummary(
	measuredStartedAt time.Time,
	trafficEnd time.Time,
	consumerIDs []string,
	targets consumeTargets,
) map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	measuredTotals := renderTotals(m.measured, consumerIDs)
	measuredDurationSeconds := trafficEnd.Sub(measuredStartedAt).Seconds()
	if measuredDurationSeconds <= 0 {
		measuredDurationSeconds = 1e-9
	}
	fullWindowTotals := renderTotals(m.overall, consumerIDs)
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
		"rates":                 renderRates(measuredTotals, measuredDurationSeconds, consumerIDs, targets),
		"latency_ms":            latencySummary(m.measured.LatencyMilliseconds),
		"pacing_lag_ms":         latencySummary(m.measured.PacingLagMilliseconds),
		"client_trace_stage_ms": renderTraceStageSummaries(m.measured.ClientTraceStageMilliseconds),
		"inflight_requests":     m.measuredInflightSnapshotLocked(consumerIDs),
		"active_consumer_ids":   consumerIDs,
		"full_window": map[string]any{
			"started_at_ms":         m.startedAt.UnixMilli(),
			"finished_at_ms":        trafficEnd.UnixMilli(),
			"phase":                 "full_traffic_window",
			"duration_seconds":      fullWindowDurationSeconds,
			"totals":                fullWindowTotals,
			"rates":                 renderRates(fullWindowTotals, fullWindowDurationSeconds, consumerIDs, targets),
			"latency_ms":            latencySummary(m.overall.LatencyMilliseconds),
			"pacing_lag_ms":         latencySummary(m.overall.PacingLagMilliseconds),
			"client_trace_stage_ms": renderTraceStageSummaries(m.overall.ClientTraceStageMilliseconds),
			"inflight_requests":     m.fullWindowInflightSnapshotLocked(consumerIDs),
		},
		"client_summary_version": 2,
	}
}

func (m *clientMetrics) fullWindowInflightSnapshotLocked(consumerIDs []string) map[string]any {
	return m.inflightSnapshotForStateLocked(
		consumerIDs,
		m.currentInflight,
		m.currentInflightByConsumer,
		m.overallInflightPeak,
		m.overallInflightPeakByConsumer,
	)
}

func (m *clientMetrics) measuredInflightSnapshotLocked(consumerIDs []string) map[string]any {
	return m.inflightSnapshotForStateLocked(
		consumerIDs,
		m.currentMeasuredInflight,
		m.currentMeasuredByConsumer,
		m.measuredInflightPeak,
		m.measuredInflightPeakByConsumer,
	)
}

func (m *clientMetrics) inflightSnapshotLocked(consumerIDs []string, interval bool) map[string]any {
	peak := m.overallInflightPeak
	perConsumerPeak := m.overallInflightPeakByConsumer
	if interval {
		peak = m.intervalInflightPeak
		perConsumerPeak = m.intervalInflightPeakByConsumer
	}
	return m.inflightSnapshotForStateLocked(
		consumerIDs,
		m.currentInflight,
		m.currentInflightByConsumer,
		peak,
		perConsumerPeak,
	)
}

func (m *clientMetrics) inflightSnapshotForStateLocked(
	consumerIDs []string,
	currentInflight int64,
	currentInflightByConsumer map[string]int64,
	peak int64,
	perConsumerPeak map[string]int64,
) map[string]any {
	perConsumer := make(map[string]any, len(consumerIDs))
	for _, consumerID := range consumerIDs {
		current := currentInflightByConsumer[consumerID]
		consumerPeak := perConsumerPeak[consumerID]
		if consumerPeak < current {
			consumerPeak = current
		}
		perConsumer[consumerID] = map[string]any{
			"current": current,
			"peak":    consumerPeak,
		}
	}
	if peak < currentInflight {
		peak = currentInflight
	}
	return map[string]any{
		"current":      currentInflight,
		"peak":         peak,
		"per_consumer": perConsumer,
	}
}

func renderSnapshot(
	now time.Time,
	startedAt time.Time,
	phase string,
	bucket statsBucket,
	consumerIDs []string,
	targets consumeTargets,
	inflight map[string]any,
) map[string]any {
	intervalSeconds := now.Sub(startedAt).Seconds()
	if intervalSeconds <= 0 {
		intervalSeconds = 1e-9
	}
	totals := renderTotals(bucket, consumerIDs)
	return map[string]any{
		"collected_at_ms":         now.UnixMilli(),
		"phase":                   phase,
		"interval_seconds":        intervalSeconds,
		"control":                 renderControl(targets),
		"counts":                  totals,
		"rates":                   renderRates(totals, intervalSeconds, consumerIDs, targets),
		"latency_ms":              latencySummary(bucket.LatencyMilliseconds),
		"pacing_lag_ms":           latencySummary(bucket.PacingLagMilliseconds),
		"client_trace_stage_ms":   renderTraceStageSummaries(bucket.ClientTraceStageMilliseconds),
		"inflight_requests":       inflight,
		"active_consumer_ids":     consumerIDs,
		"client_snapshot_version": 1,
	}
}

func renderTotals(bucket statsBucket, consumerIDs []string) map[string]any {
	perConsumer := make(map[string]any, len(consumerIDs))
	for _, consumerID := range consumerIDs {
		stats, ok := bucket.PerConsumer[consumerID]
		if !ok {
			stats = &perConsumerStats{}
		}
		perConsumer[consumerID] = map[string]any{
			"requests":           stats.Requests,
			"successes":          stats.Successes,
			"failures":           stats.Failures,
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
		"empty_response_count":             bucket.EmptyResponseCount,
		"non_2xx_status_counts":            bucket.Non2xxStatusCounts,
		"timeout_count":                    bucket.TimeoutCount,
		"connect_error_count":              bucket.ConnectErrorCount,
		"json_build_error_count":           bucket.BuildErrorCount,
		"avg_topic_partitions_per_request": avgTopicPartitions,
		"per_consumer":                     perConsumer,
	}
}

func renderRates(
	totals map[string]any,
	intervalSeconds float64,
	consumerIDs []string,
	targets consumeTargets,
) map[string]any {
	perConsumerRates := make(map[string]any, len(consumerIDs))
	if rawPerConsumer, ok := totals["per_consumer"].(map[string]any); ok {
		for _, consumerID := range consumerIDs {
			rawTotals, ok := rawPerConsumer[consumerID].(map[string]any)
			if !ok {
				rawTotals = map[string]any{}
			}
			successfulMiBPerSec := rateValue(rawTotals["successful_bytes"], intervalSeconds) / mib
			perConsumerRates[consumerID] = map[string]any{
				"intended_requests_per_sec":   rateValue(rawTotals["requests"], intervalSeconds),
				"intended_records_per_sec":    rateValue(rawTotals["intended_records"], intervalSeconds),
				"intended_mib_per_sec":        rateValue(rawTotals["intended_bytes"], intervalSeconds) / mib,
				"successful_requests_per_sec": rateValue(rawTotals["successes"], intervalSeconds),
				"successful_records_per_sec":  rateValue(rawTotals["successful_records"], intervalSeconds),
				"successful_mib_per_sec":      successfulMiBPerSec,
				"target_bytes_per_sec":        targets.TargetBytesPerSecPerConsumer,
				"target_mib_per_sec":          targets.TargetMiBPerSecPerConsumer,
				"achieved_vs_target_ratio":    ratioValue(successfulMiBPerSec, targets.TargetMiBPerSecPerConsumer),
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
		"per_consumer":                   perConsumerRates,
	}
}

func renderControl(targets consumeTargets) map[string]any {
	return map[string]any{
		"active_consumer_count":              targets.ActiveConsumerCount,
		"configured_records_per_request":     targets.ConfiguredRecordsPerRequest,
		"configured_request_bytes":           targets.ConfiguredRequestBytes,
		"configured_request_mib":             float64(targets.ConfiguredRequestBytes) / mib,
		"max_inflight_requests_per_consumer": targets.MaxInflightRequestsPerConsumer,
		"max_wait_ms":                        targets.MaxWaitMS,
		"target_bytes_per_sec_per_consumer":  targets.TargetBytesPerSecPerConsumer,
		"target_bytes_per_sec_aggregate":     targets.TargetBytesPerSecAggregate,
		"target_mib_per_sec_per_consumer":    targets.TargetMiBPerSecPerConsumer,
		"target_mib_per_sec_aggregate":       targets.TargetMiBPerSecAggregate,
		"target_requests_per_sec_aggregate":  targets.TargetRequestsPerSecAggregate,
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
	Scenario  scenarioConfig
	Consumers []consumerConfig
	Manifest  routingManifest
}

const bootstrapTailFetchOffset int64 = 1 << 60

type partitionOffsetState struct {
	nextOffset int64
	inFlight   bool
}

type consumeReservation struct {
	Reserved        []topicPartition
	TopicPartitions []consumeTopicPartition
}

type offsetTracker struct {
	mu     sync.Mutex
	offset map[string]*partitionOffsetState
}

func newOffsetTracker(partitions []routingManifestEntry) *offsetTracker {
	offsets := make(map[string]*partitionOffsetState, len(partitions))
	for _, entry := range partitions {
		offsets[fmt.Sprintf("%s:%d", entry.Topic, entry.Partition)] = &partitionOffsetState{
			nextOffset: 1,
		}
	}
	return &offsetTracker{offset: offsets}
}

func (t *offsetTracker) stateLocked(tp topicPartition) *partitionOffsetState {
	key := tp.key()
	state, ok := t.offset[key]
	if !ok {
		state = &partitionOffsetState{nextOffset: 1}
		t.offset[key] = state
	}
	if state.nextOffset < 1 {
		state.nextOffset = 1
	}
	return state
}

func (t *offsetTracker) setOffset(tp topicPartition, nextOffset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	state := t.stateLocked(tp)
	if nextOffset < 1 {
		nextOffset = 1
	}
	state.nextOffset = nextOffset
}

func (t *offsetTracker) reserveRequestFromEntries(
	scenario scenarioConfig,
	entries []routingManifestEntry,
	rng *rand.Rand,
) consumeReservation {
	partitionMaxBytes := resolveConsumePartitionMaxBytes(scenario)

	t.mu.Lock()
	defer t.mu.Unlock()

	availableEntries := make([]routingManifestEntry, 0, len(entries))
	for _, entry := range entries {
		tp := topicPartition{Topic: entry.Topic, Partition: entry.Partition}
		if t.stateLocked(tp).inFlight {
			continue
		}
		availableEntries = append(availableEntries, entry)
	}
	if len(availableEntries) == 0 {
		return consumeReservation{}
	}

	selected := selectTopicPartitionsFromEntries(
		scenario,
		availableEntries,
		rng,
		newZipfSampler(rng, len(availableEntries)),
	)
	if len(selected) == 0 {
		return consumeReservation{}
	}

	topicPartitions := make([]consumeTopicPartition, 0, len(selected))
	for _, tp := range selected {
		state := t.stateLocked(tp)
		state.inFlight = true
		topicPartitions = append(topicPartitions, consumeTopicPartition{
			Topic:             tp.Topic,
			Partition:         tp.Partition,
			FetchOffset:       state.nextOffset,
			PartitionMaxBytes: partitionMaxBytes,
		})
	}

	return consumeReservation{
		Reserved:        selected,
		TopicPartitions: topicPartitions,
	}
}

func (t *offsetTracker) releaseReservation(reservation consumeReservation) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, tp := range reservation.Reserved {
		t.stateLocked(tp).inFlight = false
	}
}

func (t *offsetTracker) completeReservation(
	reservation consumeReservation,
	response consumeResponse,
) {
	t.mu.Lock()
	defer t.mu.Unlock()
	resultsByKey := make(map[string]consumeResult, len(response.Results))
	for _, result := range response.Results {
		resultsByKey[fmt.Sprintf("%s:%d", result.Topic, result.Partition)] = result
	}
	for _, tp := range reservation.Reserved {
		state := t.stateLocked(tp)
		if result, ok := resultsByKey[tp.key()]; ok {
			if result.NextFetchOffset != nil && *result.NextFetchOffset > state.nextOffset {
				state.nextOffset = *result.NextFetchOffset
			}
		}
		state.inFlight = false
	}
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
	runDir := flag.String("run-dir", "", "Run directory with resolved-config.json, stack.json, and routing-manifest.json")
	consumerIDs := flag.String("consumer-ids", "", "Optional comma-separated subset of consumer ids to target")
	intervalSeconds := flag.Int("interval-seconds", 30, "Client metrics interval in seconds")
	flag.Parse()

	if strings.TrimSpace(*runDir) == "" {
		return hammerConfig{}, errors.New("--run-dir is required")
	}
	selectedConsumerIDs := map[string]struct{}{}
	if strings.TrimSpace(*consumerIDs) != "" {
		for _, consumerID := range strings.Split(*consumerIDs, ",") {
			trimmed := strings.TrimSpace(consumerID)
			if trimmed == "" {
				continue
			}
			selectedConsumerIDs[trimmed] = struct{}{}
		}
	}

	return hammerConfig{
		RunDir:          *runDir,
		ConsumerIDs:     selectedConsumerIDs,
		IntervalSeconds: time.Duration(*intervalSeconds) * time.Second,
	}, nil
}

func runHammer(config hammerConfig) error {
	inputs, err := loadRunInputs(config.RunDir)
	if err != nil {
		return err
	}
	if inputs.Scenario.ConsumeTargetMiBPerSecPerBroker <= 0 {
		return nil
	}
	activeConsumerIDs, consumerByID, err := selectActiveConsumers(inputs.Consumers, config.ConsumerIDs)
	if err != nil {
		return err
	}
	consumerLocalPools, err := buildConsumerLocalPartitionPools(inputs.Scenario, inputs.Consumers, inputs.Manifest)
	if err != nil {
		return err
	}
	targets := buildConsumeTargets(inputs.Scenario, len(activeConsumerIDs))
	offsets := newOffsetTracker(inputs.Manifest.Partitions)

	intervalWriter, err := openJSONL(filepath.Join(config.RunDir, consumeClient30sFilename))
	if err != nil {
		return err
	}
	defer intervalWriter.Close()

	clientTraceWriter, err := openJSONL(
		filepath.Join(config.RunDir, "logs", consumeClientRequestTraceFilename),
	)
	if err != nil {
		return err
	}
	defer clientTraceWriter.Close()

	transport := &http.Transport{
		MaxIdleConns:        maxInt(32, len(activeConsumerIDs)*inputs.Scenario.ConsumeHTTPClientsPerBroker*2),
		MaxIdleConnsPerHost: maxInt(8, inputs.Scenario.ConsumeHTTPClientsPerBroker*2),
		MaxConnsPerHost:     maxInt(16, inputs.Scenario.ConsumeHTTPClientsPerBroker*4),
		IdleConnTimeout:     90 * time.Second,
	}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{
		Transport: transport,
		Timeout:   time.Duration(inputs.Scenario.RequestTimeoutMS) * time.Millisecond,
	}

	if err := bootstrapConsumeOffsets(
		inputs,
		activeConsumerIDs,
		consumerByID,
		consumerLocalPools,
		offsets,
		httpClient,
	); err != nil {
		return err
	}

	now := time.Now()
	warmupEnd := now.Add(time.Duration(inputs.Scenario.WarmupSeconds) * time.Second)
	metrics := newClientMetrics(now, warmupEnd)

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
			activeConsumerIDs,
			config.IntervalSeconds,
			targets,
		)
	}()

	trafficEnd := now.Add(time.Duration(inputs.Scenario.WarmupSeconds+inputs.Scenario.DurationSeconds) * time.Second)
	totalEnd := trafficEnd.Add(time.Duration(inputs.Scenario.CooldownSeconds) * time.Second)
	consumerLimiters := make(map[string]chan struct{}, len(activeConsumerIDs))
	for _, consumerID := range activeConsumerIDs {
		consumerLimiters[consumerID] = make(chan struct{}, maxInt(1, inputs.Scenario.ConsumeHTTPClientsPerBroker))
	}
	requestsWG := sync.WaitGroup{}
	runScheduler(
		now,
		trafficEnd,
		inputs,
		consumerByID,
		consumerLocalPools,
		offsets,
		metrics,
		clientTraceWriter,
		httpClient,
		targets,
		consumerLimiters,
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
		activeConsumerIDs,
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
		activeConsumerIDs,
		targets,
	)
	return writeJSONFile(filepath.Join(config.RunDir, consumeClientSummaryFilename), summary)
}

func runScheduler(
	startedAt time.Time,
	trafficEnd time.Time,
	inputs runInputs,
	consumerByID map[string]consumerConfig,
	consumerLocalPools map[string][]routingManifestEntry,
	offsets *offsetTracker,
	metrics *clientMetrics,
	clientTraceWriter *jsonlWriter,
	httpClient *http.Client,
	targets consumeTargets,
	consumerLimiters map[string]chan struct{},
	requestsWG *sync.WaitGroup,
) {
	activeConsumerIDs := sortedKeys(consumerByID)
	rng := rand.New(rand.NewSource(inputs.Scenario.LoadShapeSeed + 101))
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
		consumerID := activeConsumerIDs[int((requestSequence-1)%int64(len(activeConsumerIDs)))]
		candidateEntries := inputs.Manifest.Partitions
		if inputs.Scenario.BrokerLocalityMode == "paired_broker" {
			candidateEntries = consumerLocalPools[consumerID]
		}
		reservation := offsets.reserveRequestFromEntries(
			inputs.Scenario,
			candidateEntries,
			rng,
		)
		if len(reservation.Reserved) == 0 {
			if dispatchInterval <= 0 {
				time.Sleep(time.Millisecond)
			}
			continue
		}
		limiter := consumerLimiters[consumerID]
		limiter <- struct{}{}
		requestsWG.Add(1)
		go launchConsumeRequest(
			limiter,
			consumerByID[consumerID],
			inputs.Scenario,
			reservation,
			offsets,
			requestSequence,
			scheduledAt,
			startedAt.Add(time.Duration(inputs.Scenario.WarmupSeconds)*time.Second),
			metrics,
			clientTraceWriter,
			httpClient,
			requestsWG,
		)
	}
}

func launchConsumeRequest(
	limiter chan struct{},
	consumer consumerConfig,
	scenario scenarioConfig,
	reservation consumeReservation,
	offsets *offsetTracker,
	requestSequence int64,
	scheduledAt time.Time,
	warmupEnd time.Time,
	metrics *clientMetrics,
	clientTraceWriter *jsonlWriter,
	httpClient *http.Client,
	requestsWG *sync.WaitGroup,
) {
	defer requestsWG.Done()
	defer func() {
		<-limiter
	}()
	measured := !time.Now().Before(warmupEnd)

	body, expectedRecords, expectedBytes, requestPayload, err := buildConsumeRequestBody(
		scenario,
		reservation.TopicPartitions,
	)
	if err != nil {
		offsets.releaseReservation(reservation)
		metrics.recordBuildError(measured)
		return
	}
	launchLag := time.Since(scheduledAt)
	metrics.recordRequestBuilt(
		consumer.ConsumerID,
		len(reservation.Reserved),
		expectedRecords,
		expectedBytes,
		launchLag,
		measured,
	)
	metrics.requestStarted(consumer.ConsumerID, measured)
	requestStartedAt := time.Now()
	requestID := fmt.Sprintf("%s-c%09d", scenario.ScenarioName, requestSequence)
	defer metrics.requestFinished(consumer.ConsumerID, measured)

	statusCode, successfulRecords, successfulBytes, requestSucceeded, emptyResponse, responseBodyBytes, responsePayload, traceStages, requestErr := doConsumeRequest(
		httpClient,
		consumer.consumeURL(),
		time.Duration(scenario.RequestTimeoutMS)*time.Millisecond,
		requestID,
		body,
	)
	latency := time.Since(requestStartedAt)
	traceStages["client_total"] = latency.Seconds() * 1000.0
	metrics.recordClientTraceStages(traceStages, measured)
	_ = clientTraceWriter.write(renderClientRequestTrace(
		requestID,
		consumer.ConsumerID,
		requestStartedAt,
		statusCode,
		latency,
		len(reservation.Reserved),
		expectedRecords,
		expectedBytes,
		successfulRecords,
		successfulBytes,
		requestSucceeded,
		emptyResponse,
		responseBodyBytes,
		traceStages,
		requestErr,
		requestPayload,
		responsePayload,
	))
	if requestErr != nil {
		offsets.releaseReservation(reservation)
		if isTimeoutError(requestErr) {
			metrics.recordTimeout(consumer.ConsumerID, measured)
		} else if isConnectError(requestErr) {
			metrics.recordConnectError(consumer.ConsumerID, measured)
		} else {
			metrics.recordConnectError(consumer.ConsumerID, measured)
		}
		return
	}
	offsets.completeReservation(reservation, responsePayload)
	metrics.recordResponse(
		consumer.ConsumerID,
		statusCode,
		latency,
		successfulRecords,
		successfulBytes,
		requestSucceeded,
		emptyResponse,
		measured,
	)
}

func buildConsumeRequestBody(
	scenario scenarioConfig,
	topicPartitions []consumeTopicPartition,
) ([]byte, int, int, consumeRequest, error) {
	partitionMaxBytes := resolveConsumePartitionMaxBytes(scenario)
	maxBytes := 0
	for _, batch := range topicPartitions {
		if batch.PartitionMaxBytes > 0 {
			maxBytes += batch.PartitionMaxBytes
			continue
		}
		maxBytes += partitionMaxBytes
	}
	requestPayload := consumeRequest{
		TopicPartitions: topicPartitions,
		MaxWaitMS:       scenario.ConsumeMaxWaitMS,
		MinBytes:        maxBytes,
		MaxBytes:        maxBytes,
	}
	body, err := json.Marshal(requestPayload)
	if err != nil {
		return nil, 0, 0, consumeRequest{}, err
	}
	recordsPerPartition := maxInt(1, partitionMaxBytes/maxInt(1, scenario.RecordSizeBytes))
	expectedRecords := recordsPerPartition * len(topicPartitions)
	expectedBytes := maxBytes
	return body, expectedRecords, expectedBytes, requestPayload, nil
}

func resolveConsumePartitionMaxBytes(scenario scenarioConfig) int {
	partitionMaxBytes := scenario.ConsumePartitionMaxBytes
	if partitionMaxBytes <= 0 {
		partitionMaxBytes = scenario.RecordSizeBytes * scenario.RecordsPerTopicPartitionPerRequest
	}
	if partitionMaxBytes <= 0 {
		partitionMaxBytes = scenario.RecordSizeBytes
	}
	return maxInt(1, partitionMaxBytes)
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
		ConnectDone: func(_, _ string, _ error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.connectDoneAt = time.Now()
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
	consumerID string,
	startedAt time.Time,
	statusCode int,
	latency time.Duration,
	topicPartitionCount int,
	expectedRecords int,
	expectedBytes int,
	successfulRecords int,
	successfulBytes int,
	requestSucceeded bool,
	emptyResponse bool,
	responseBodyBytes int,
	stages map[string]float64,
	requestErr error,
	requestPayload consumeRequest,
	responsePayload consumeResponse,
) map[string]any {
	payload := map[string]any{
		"request_id":             requestID,
		"consumer_id":            consumerID,
		"started_at_ms":          startedAt.UnixMilli(),
		"status_code":            statusCode,
		"latency_ms":             latency.Seconds() * 1000.0,
		"topic_partition_count":  topicPartitionCount,
		"expected_record_count":  expectedRecords,
		"expected_payload_bytes": expectedBytes,
		"successful_records":     successfulRecords,
		"successful_bytes":       successfulBytes,
		"request_succeeded":      requestSucceeded,
		"empty_response":         emptyResponse,
		"response_body_bytes":    responseBodyBytes,
		"stages":                 stages,
		"request":                requestPayload,
	}
	if responseBodyBytes > 0 || len(responsePayload.Results) > 0 || responsePayload.SuccessCount > 0 || responsePayload.ErrorCount > 0 {
		payload["response"] = summarizeConsumeResponse(responsePayload)
	}
	if requestErr != nil {
		payload["error"] = requestErr.Error()
		payload["error_type"] = fmt.Sprintf("%T", requestErr)
	}
	return payload
}

func doConsumeRequest(
	httpClient *http.Client,
	consumeURL string,
	timeout time.Duration,
	requestID string,
	body []byte,
) (int, int, int, bool, bool, int, consumeResponse, map[string]float64, error) {
	startedAt := time.Now()
	traceRecorder := &clientHTTPTraceRecorder{}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, traceRecorder.trace())

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, consumeURL, bytes.NewReader(body))
	if err != nil {
		stages := traceRecorder.stages()
		stages["round_trip"] = time.Since(startedAt).Seconds() * 1000.0
		return 0, 0, 0, false, false, 0, consumeResponse{}, stages, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Llog-Request-Id", requestID)
	response, err := httpClient.Do(request)
	if err != nil {
		stages := traceRecorder.stages()
		stages["round_trip"] = time.Since(startedAt).Seconds() * 1000.0
		return 0, 0, 0, false, false, 0, consumeResponse{}, stages, err
	}
	defer response.Body.Close()

	readStartedAt := time.Now()
	responseBody, err := io.ReadAll(response.Body)
	stages := traceRecorder.stages()
	stages["response_body_read"] = time.Since(readStartedAt).Seconds() * 1000.0
	stages["round_trip"] = time.Since(startedAt).Seconds() * 1000.0
	if err != nil {
		return response.StatusCode, 0, 0, false, false, 0, consumeResponse{}, stages, err
	}
	responseBodyBytes := len(responseBody)

	var payload consumeResponse
	if err := json.Unmarshal(responseBody, &payload); err != nil {
		return response.StatusCode, 0, 0, false, false, responseBodyBytes, consumeResponse{}, stages, err
	}

	requestSucceeded := response.StatusCode >= 200 && response.StatusCode < 300 && payload.ErrorCount == 0
	successfulRecords := 0
	successfulBytes := 0
	for _, result := range payload.Results {
		if !result.OK {
			continue
		}
		successfulRecords += result.RecordCount
		for _, record := range result.Records {
			successfulBytes += consumeRecordBytes(record)
		}
	}
	emptyResponse := requestSucceeded && successfulRecords == 0
	return response.StatusCode, successfulRecords, successfulBytes, requestSucceeded, emptyResponse, responseBodyBytes, payload, stages, nil
}

func summarizeConsumeResponse(response consumeResponse) consumeResponseSummary {
	summary := consumeResponseSummary{
		SuccessCount: response.SuccessCount,
		ErrorCount:   response.ErrorCount,
		ResultCount:  len(response.Results),
		ErrorTypes:   map[string]int{},
		Partitions:   make([]consumeResponsePartitionTrace, 0, len(response.Results)),
	}
	for _, result := range response.Results {
		returnedBytes := 0
		for _, record := range result.Records {
			returnedBytes += consumeRecordBytes(record)
		}
		if result.OK {
			summary.OKPartitionCount++
			if result.RecordCount == 0 {
				summary.EmptyPartitionCount++
			}
		} else {
			summary.ErrorPartitionCount++
			if result.ErrorType != "" {
				summary.ErrorTypes[result.ErrorType]++
			}
		}
		summary.ReturnedRecordCount += result.RecordCount
		summary.ReturnedBytes += returnedBytes
		summary.Partitions = append(summary.Partitions, consumeResponsePartitionTrace{
			Topic:           result.Topic,
			Partition:       result.Partition,
			OK:              result.OK,
			RecordCount:     result.RecordCount,
			ReturnedBytes:   returnedBytes,
			HighWatermark:   result.HighWatermark,
			StartOffset:     result.StartOffset,
			EndOffset:       result.EndOffset,
			NextFetchOffset: result.NextFetchOffset,
			ErrorType:       result.ErrorType,
			Error:           result.Error,
		})
	}
	return summary
}

func consumeRecordBytes(record consumeRecord) int {
	if record.Payload != "" {
		return len(record.Payload)
	}
	if record.Base64 == "" {
		return 0
	}
	decoded, err := base64.StdEncoding.DecodeString(record.Base64)
	if err != nil {
		return 0
	}
	return len(decoded)
}

func loadRunInputs(runDir string) (runInputs, error) {
	var inputs runInputs
	var stack stackMetadata
	if err := readJSONFile(filepath.Join(runDir, "resolved-config.json"), &inputs.Scenario); err != nil {
		return inputs, err
	}
	if err := readJSONFile(filepath.Join(runDir, "stack.json"), &stack); err != nil {
		return inputs, err
	}
	if err := readJSONFile(filepath.Join(runDir, "routing-manifest.json"), &inputs.Manifest); err != nil {
		return inputs, err
	}
	inputs.Consumers = stack.Consumers
	if len(inputs.Consumers) == 0 {
		inputs.Consumers = make([]consumerConfig, 0, len(stack.Brokers))
		for _, broker := range stack.Brokers {
			inputs.Consumers = append(inputs.Consumers, broker.asConsumerTarget())
		}
	}
	return inputs, nil
}

func selectActiveConsumers(consumers []consumerConfig, selected map[string]struct{}) ([]string, map[string]consumerConfig, error) {
	consumerByID := make(map[string]consumerConfig, len(consumers))
	active := make([]string, 0, len(consumers))
	for _, consumer := range consumers {
		consumerByID[consumer.ConsumerID] = consumer
		if len(selected) == 0 {
			active = append(active, consumer.ConsumerID)
			continue
		}
		if _, ok := selected[consumer.ConsumerID]; ok {
			active = append(active, consumer.ConsumerID)
		}
	}
	if len(active) == 0 {
		return nil, nil, errors.New("no active consumers selected for consume hammer")
	}
	sort.Strings(active)
	return active, consumerByID, nil
}

func selectTopicPartitions(
	scenario scenarioConfig,
	manifest routingManifest,
	rng *rand.Rand,
	zipf *rand.Zipf,
) []topicPartition {
	return selectTopicPartitionsFromEntries(
		scenario,
		manifest.Partitions,
		rng,
		zipf,
	)
}

func selectTopicPartitionsForConsumer(
	scenario scenarioConfig,
	manifest routingManifest,
	localPool []routingManifestEntry,
	rng *rand.Rand,
	zipf *rand.Zipf,
) []topicPartition {
	if scenario.BrokerLocalityMode == "paired_broker" {
		return selectTopicPartitionsFromEntries(
			scenario,
			localPool,
			rng,
			newZipfSampler(rng, len(localPool)),
		)
	}
	return selectTopicPartitions(scenario, manifest, rng, zipf)
}

func selectTopicPartitionsFromEntries(
	scenario scenarioConfig,
	entries []routingManifestEntry,
	rng *rand.Rand,
	zipf *rand.Zipf,
) []topicPartition {
	count := scenario.TopicPartitionsPerRequest
	if len(entries) == 0 || count <= 0 {
		return nil
	}
	if count > len(entries) {
		count = len(entries)
	}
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

func buildConsumerLocalPartitionPools(
	scenario scenarioConfig,
	consumers []consumerConfig,
	manifest routingManifest,
) (map[string][]routingManifestEntry, error) {
	if scenario.BrokerLocalityMode != "paired_broker" {
		return map[string][]routingManifestEntry{}, nil
	}
	byBroker := map[string][]routingManifestEntry{}
	for _, entry := range manifest.Partitions {
		if len(entry.OwnerSet) != 1 || entry.OwnerSet[0] == "" {
			return nil, fmt.Errorf(
				"paired_broker locality requires exactly one owner per partition; %s:%d has owner_set=%v",
				entry.Topic,
				entry.Partition,
				entry.OwnerSet,
			)
		}
		byBroker[entry.OwnerSet[0]] = append(byBroker[entry.OwnerSet[0]], entry)
	}
	pools := make(map[string][]routingManifestEntry, len(consumers))
	for _, consumer := range consumers {
		if consumer.PairedBrokerID == "" {
			return nil, fmt.Errorf(
				"paired_broker locality requires paired_broker_id for consumer %s",
				consumer.ConsumerID,
			)
		}
		pool := byBroker[consumer.PairedBrokerID]
		if len(pool) < scenario.TopicPartitionsPerRequest {
			return nil, fmt.Errorf(
				"consumer %s paired broker %s only has %d partitions, need at least %d",
				consumer.ConsumerID,
				consumer.PairedBrokerID,
				len(pool),
				scenario.TopicPartitionsPerRequest,
			)
		}
		pools[consumer.ConsumerID] = pool
	}
	return pools, nil
}

func newZipfSampler(rng *rand.Rand, count int) *rand.Zipf {
	if count < 2 {
		return rand.NewZipf(rng, 1.1, 1, 0)
	}
	return rand.NewZipf(rng, 1.1, 1, uint64(count-1))
}

func bootstrapConsumeOffsets(
	inputs runInputs,
	activeConsumerIDs []string,
	consumerByID map[string]consumerConfig,
	consumerLocalPools map[string][]routingManifestEntry,
	offsets *offsetTracker,
	httpClient *http.Client,
) error {
	assignments := make(map[string][]routingManifestEntry, len(activeConsumerIDs))
	if inputs.Scenario.BrokerLocalityMode == "paired_broker" {
		for _, consumerID := range activeConsumerIDs {
			assignments[consumerID] = consumerLocalPools[consumerID]
		}
	} else if len(activeConsumerIDs) > 0 {
		assignments[activeConsumerIDs[0]] = inputs.Manifest.Partitions
	}

	for _, consumerID := range activeConsumerIDs {
		entries := assignments[consumerID]
		if len(entries) == 0 {
			continue
		}
		if err := bootstrapConsumerOffsets(
			inputs.Scenario,
			consumerByID[consumerID],
			entries,
			offsets,
			httpClient,
		); err != nil {
			return err
		}
	}
	return nil
}

func bootstrapConsumerOffsets(
	scenario scenarioConfig,
	consumer consumerConfig,
	entries []routingManifestEntry,
	offsets *offsetTracker,
	httpClient *http.Client,
) error {
	requestPayload := consumeRequest{
		TopicPartitions: make([]consumeTopicPartition, 0, len(entries)),
		MaxWaitMS:       0,
		MinBytes:        0,
		MaxBytes:        maxInt(1, len(entries)),
	}
	for _, entry := range entries {
		requestPayload.TopicPartitions = append(requestPayload.TopicPartitions, consumeTopicPartition{
			Topic:             entry.Topic,
			Partition:         entry.Partition,
			FetchOffset:       bootstrapTailFetchOffset,
			PartitionMaxBytes: 1,
		})
	}
	body, err := json.Marshal(requestPayload)
	if err != nil {
		return err
	}
	requestID := fmt.Sprintf("%s-bootstrap-%s", scenario.ScenarioName, consumer.ConsumerID)
	statusCode, _, _, _, _, _, responsePayload, _, requestErr := doConsumeRequest(
		httpClient,
		consumer.consumeURL(),
		time.Duration(scenario.RequestTimeoutMS)*time.Millisecond,
		requestID,
		body,
	)
	if requestErr != nil {
		return fmt.Errorf(
			"bootstrap consume against %s failed: %w",
			consumer.ConsumerID,
			requestErr,
		)
	}
	if statusCode < 200 || statusCode >= 300 {
		return fmt.Errorf(
			"bootstrap consume against %s returned HTTP %d",
			consumer.ConsumerID,
			statusCode,
		)
	}
	if responsePayload.ErrorCount > 0 {
		return fmt.Errorf(
			"bootstrap consume against %s returned %d partition errors",
			consumer.ConsumerID,
			responsePayload.ErrorCount,
		)
	}
	for _, result := range responsePayload.Results {
		if !result.OK {
			return fmt.Errorf(
				"bootstrap consume against %s failed for %s:%d: %s: %s",
				consumer.ConsumerID,
				result.Topic,
				result.Partition,
				result.ErrorType,
				result.Error,
			)
		}
		nextOffset := int64(1)
		if result.HighWatermark != nil && *result.HighWatermark >= 1 {
			nextOffset = *result.HighWatermark + 1
		}
		offsets.setOffset(
			topicPartition{Topic: result.Topic, Partition: result.Partition},
			nextOffset,
		)
	}
	return nil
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
	consumerIDs []string,
	interval time.Duration,
	targets consumeTargets,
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
				consumerIDs,
				targets,
			)
			_ = writer.write(snapshot)
		}
	}
}

func buildConsumeTargets(scenario scenarioConfig, activeConsumerCount int) consumeTargets {
	partitionMaxBytes := scenario.ConsumePartitionMaxBytes
	if partitionMaxBytes <= 0 {
		partitionMaxBytes = scenario.RecordSizeBytes * scenario.RecordsPerTopicPartitionPerRequest
	}
	configuredRequestBytes := partitionMaxBytes * scenario.TopicPartitionsPerRequest
	configuredRecordsPerRequest := maxInt(1, partitionMaxBytes/maxInt(1, scenario.RecordSizeBytes)) *
		scenario.TopicPartitionsPerRequest
	targetBytesPerSecPerConsumer := scenario.ConsumeTargetMiBPerSecPerBroker * float64(mib)
	targetBytesPerSecAggregate := targetBytesPerSecPerConsumer * float64(activeConsumerCount)
	targetRequestsPerSecAggregate := 0.0
	if configuredRequestBytes > 0 {
		targetRequestsPerSecAggregate = targetBytesPerSecAggregate / float64(configuredRequestBytes)
	}
	return consumeTargets{
		ActiveConsumerCount:            activeConsumerCount,
		ConfiguredRecordsPerRequest:    configuredRecordsPerRequest,
		ConfiguredRequestBytes:         configuredRequestBytes,
		MaxInflightRequestsPerConsumer: scenario.ConsumeHTTPClientsPerBroker,
		MaxWaitMS:                      scenario.ConsumeMaxWaitMS,
		TargetBytesPerSecAggregate:     targetBytesPerSecAggregate,
		TargetBytesPerSecPerConsumer:   targetBytesPerSecPerConsumer,
		TargetMiBPerSecAggregate:       scenario.ConsumeTargetMiBPerSecPerBroker * float64(activeConsumerCount),
		TargetMiBPerSecPerConsumer:     scenario.ConsumeTargetMiBPerSecPerBroker,
		TargetRequestsPerSecAggregate:  targetRequestsPerSecAggregate,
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

func sortedKeys(values map[string]consumerConfig) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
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
