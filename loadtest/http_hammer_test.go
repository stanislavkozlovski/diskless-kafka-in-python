package main

import (
	"errors"
	"math"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestBuildHammerTargetsKeepsRateAndInflightSeparate(t *testing.T) {
	scenario := scenarioConfig{
		HTTPClientsPerBroker:               7,
		TargetMiBPerSecPerBroker:           32,
		RecordSizeBytes:                    1024,
		TopicPartitionsPerRequest:          4,
		RecordsPerTopicPartitionPerRequest: 16,
	}

	targets := buildHammerTargets(scenario, 3)

	if targets.MaxInflightRequestsPerBroker != 7 {
		t.Fatalf("expected inflight cap 7, got %d", targets.MaxInflightRequestsPerBroker)
	}
	if targets.ConfiguredRequestBytes != 65536 {
		t.Fatalf("expected configured request bytes 65536, got %d", targets.ConfiguredRequestBytes)
	}
	if diff := math.Abs(targets.TargetMiBPerSecAggregate - 96.0); diff > 1e-9 {
		t.Fatalf("expected aggregate target 96 MiB/s, got %.9f", targets.TargetMiBPerSecAggregate)
	}
	if diff := math.Abs(targets.TargetRequestsPerSecAggregate - 1536.0); diff > 1e-9 {
		t.Fatalf("expected 1536 target requests/sec, got %.9f", targets.TargetRequestsPerSecAggregate)
	}
}

func TestBuildBrokerLocalPartitionPoolsUsesSingleOwnerAssignments(t *testing.T) {
	pools, err := buildBrokerLocalPartitionPools(
		scenarioConfig{
			BrokerLocalityMode:        "paired_broker",
			TopicPartitionsPerRequest: 2,
		},
		routingManifest{
			Partitions: []routingManifestEntry{
				{Topic: "orders", Partition: 0, OwnerSet: []string{"broker-000"}},
				{Topic: "orders", Partition: 1, OwnerSet: []string{"broker-000"}},
				{Topic: "orders", Partition: 2, OwnerSet: []string{"broker-001"}},
				{Topic: "orders", Partition: 3, OwnerSet: []string{"broker-001"}},
			},
		},
		[]string{"broker-000", "broker-001"},
	)
	if err != nil {
		t.Fatalf("buildBrokerLocalPartitionPools failed: %v", err)
	}
	if len(pools["broker-000"]) != 2 {
		t.Fatalf("expected broker-000 pool size 2, got %d", len(pools["broker-000"]))
	}
	if len(pools["broker-001"]) != 2 {
		t.Fatalf("expected broker-001 pool size 2, got %d", len(pools["broker-001"]))
	}
}

func TestClientSummaryIncludesPacingInflightAndPerBrokerTargetRates(t *testing.T) {
	startedAt := time.Unix(0, 0)
	metrics := newClientMetrics(startedAt, startedAt)
	targets := hammerTargets{
		ActiveBrokerCount:             1,
		ConfiguredRecordsPerRequest:   8,
		ConfiguredRequestBytes:        2 * mib,
		MaxInflightRequestsPerBroker:  4,
		TargetBytesPerSecAggregate:    8 * mib,
		TargetBytesPerSecPerBroker:    8 * mib,
		TargetMiBPerSecAggregate:      8,
		TargetMiBPerSecPerBroker:      8,
		TargetRequestsPerSecAggregate: 4,
	}

	metrics.recordRequestBuilt("broker-000", 2, 8, 2*mib, 25*time.Millisecond, true)
	metrics.requestStarted("broker-000", true)
	metrics.recordResponse("broker-000", 200, 40*time.Millisecond, 8, 2*mib, true, true)
	metrics.requestFinished("broker-000", true)

	summary := metrics.finalSummary(
		startedAt,
		startedAt.Add(time.Second),
		[]string{"broker-000"},
		targets,
	)

	control := summary["control"].(map[string]any)
	if control["configured_request_bytes"].(int) != 2*mib {
		t.Fatalf("expected configured request bytes %d, got %#v", 2*mib, control["configured_request_bytes"])
	}
	if control["max_inflight_requests_per_broker"].(int) != 4 {
		t.Fatalf("expected max inflight 4, got %#v", control["max_inflight_requests_per_broker"])
	}

	inflight := summary["inflight_requests"].(map[string]any)
	if inflight["current"].(int64) != 0 {
		t.Fatalf("expected no requests in flight at summary time, got %d", inflight["current"].(int64))
	}
	if inflight["peak"].(int64) != 1 {
		t.Fatalf("expected inflight peak 1, got %d", inflight["peak"].(int64))
	}

	pacing := summary["pacing_lag_ms"].(map[string]any)
	if pacing["count"].(int) != 1 {
		t.Fatalf("expected one pacing lag sample, got %#v", pacing["count"])
	}
	if diff := math.Abs(pacing["p50"].(float64) - 25.0); diff > 0.001 {
		t.Fatalf("expected pacing p50 near 25ms, got %.6f", pacing["p50"].(float64))
	}

	totals := summary["totals"].(map[string]any)
	perBrokerTotals := totals["per_broker"].(map[string]any)["broker-000"].(map[string]any)
	if perBrokerTotals["successful_bytes"].(int64) != 2*mib {
		t.Fatalf("expected broker successful bytes %d, got %d", 2*mib, perBrokerTotals["successful_bytes"].(int64))
	}

	rates := summary["rates"].(map[string]any)
	if diff := math.Abs(rates["successful_mib_per_sec"].(float64) - 2.0); diff > 1e-9 {
		t.Fatalf("expected overall successful throughput 2 MiB/s, got %.9f", rates["successful_mib_per_sec"].(float64))
	}
	if diff := math.Abs(rates["achieved_vs_target_ratio"].(float64) - 0.25); diff > 1e-9 {
		t.Fatalf("expected overall achieved-vs-target ratio 0.25, got %.9f", rates["achieved_vs_target_ratio"].(float64))
	}

	perBrokerRates := rates["per_broker"].(map[string]any)["broker-000"].(map[string]any)
	if diff := math.Abs(perBrokerRates["target_mib_per_sec"].(float64) - 8.0); diff > 1e-9 {
		t.Fatalf("expected broker target throughput 8 MiB/s, got %.9f", perBrokerRates["target_mib_per_sec"].(float64))
	}
	if diff := math.Abs(perBrokerRates["achieved_vs_target_ratio"].(float64) - 0.25); diff > 1e-9 {
		t.Fatalf("expected broker achieved-vs-target ratio 0.25, got %.9f", perBrokerRates["achieved_vs_target_ratio"].(float64))
	}
}

func TestClientSummaryExcludesWarmupFromDefaultTotals(t *testing.T) {
	startedAt := time.Unix(0, 0)
	measuredStartedAt := startedAt.Add(10 * time.Second)
	trafficEnd := startedAt.Add(20 * time.Second)
	metrics := newClientMetrics(startedAt, measuredStartedAt)
	targets := hammerTargets{
		ActiveBrokerCount:             1,
		ConfiguredRecordsPerRequest:   1,
		ConfiguredRequestBytes:        mib,
		MaxInflightRequestsPerBroker:  1,
		TargetBytesPerSecAggregate:    mib,
		TargetBytesPerSecPerBroker:    mib,
		TargetMiBPerSecAggregate:      1,
		TargetMiBPerSecPerBroker:      1,
		TargetRequestsPerSecAggregate: 1,
	}

	metrics.recordRequestBuilt("broker-000", 1, 1, mib, 5*time.Millisecond, false)
	metrics.recordResponse("broker-000", 200, 10*time.Millisecond, 1, mib, true, false)
	metrics.recordRequestBuilt("broker-000", 1, 1, mib, 7*time.Millisecond, true)
	metrics.recordResponse("broker-000", 200, 20*time.Millisecond, 1, mib, true, true)

	summary := metrics.finalSummary(
		measuredStartedAt,
		trafficEnd,
		[]string{"broker-000"},
		targets,
	)

	totals := summary["totals"].(map[string]any)
	if totals["successful_requests"].(int64) != 1 {
		t.Fatalf("expected one measured successful request, got %d", totals["successful_requests"].(int64))
	}
	if totals["successful_bytes"].(int64) != mib {
		t.Fatalf("expected measured successful bytes %d, got %d", mib, totals["successful_bytes"].(int64))
	}
	fullWindow := summary["full_window"].(map[string]any)
	fullWindowTotals := fullWindow["totals"].(map[string]any)
	if fullWindowTotals["successful_requests"].(int64) != 2 {
		t.Fatalf("expected two full-window successful requests, got %d", fullWindowTotals["successful_requests"].(int64))
	}
	if fullWindowTotals["successful_bytes"].(int64) != 2*mib {
		t.Fatalf("expected full-window successful bytes %d, got %d", 2*mib, fullWindowTotals["successful_bytes"].(int64))
	}
}

func TestRenderQuarantineEventCapturesTriggerDetails(t *testing.T) {
	requestErr := &url.Error{Err: errors.New("write: connection reset by peer")}
	traceStages := map[string]float64{"round_trip": 1000.0}
	occurredAt := time.UnixMilli(1000)
	until := occurredAt.Add(5 * time.Second)

	event := renderQuarantineEvent(
		"broker-000",
		"connect_error",
		until,
		occurredAt,
		"req-1",
		0,
		traceStages,
		requestErr,
	)

	if event["broker_id"].(string) != "broker-000" {
		t.Fatalf("expected broker-000, got %#v", event["broker_id"])
	}
	if event["reason"].(string) != "connect_error" {
		t.Fatalf("expected connect_error, got %#v", event["reason"])
	}
	if event["error_kind"].(string) != "connection_reset" {
		t.Fatalf("expected connection_reset, got %#v", event["error_kind"])
	}
	if event["unavailable_until_ms"].(int64) != until.UnixMilli() {
		t.Fatalf("expected unavailable_until_ms %d, got %#v", until.UnixMilli(), event["unavailable_until_ms"])
	}
}

func TestClassifyRequestErrorRecognizesBrokenPipeAndReset(t *testing.T) {
	resetErr := &url.Error{Err: errors.New("write: connection reset by peer")}
	if got := classifyRequestError(resetErr); got != "connection_reset" {
		t.Fatalf("expected connection_reset, got %q", got)
	}

	brokenPipeErr := &url.Error{Err: errors.New("write: broken pipe")}
	if got := classifyRequestError(brokenPipeErr); got != "broken_pipe" {
		t.Fatalf("expected broken_pipe, got %q", got)
	}

	otherErr := errors.New(strings.Repeat("x", 3))
	if got := classifyRequestError(otherErr); got == "broken_pipe" || got == "connection_reset" {
		t.Fatalf("expected non-network-specific classification, got %q", got)
	}
}
