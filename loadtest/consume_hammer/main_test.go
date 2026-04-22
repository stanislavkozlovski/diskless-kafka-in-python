package main

import (
	"encoding/json"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBuildConsumeTargetsKeepsRateAndInflightSeparate(t *testing.T) {
	scenario := scenarioConfig{
		ConsumeHTTPClientsPerBroker:        9,
		ConsumeTargetMiBPerSecPerBroker:    32,
		ConsumeMaxWaitMS:                   250,
		ConsumePartitionMaxBytes:           1024 * 1024,
		RecordSizeBytes:                    1024,
		TopicPartitionsPerRequest:          4,
		RecordsPerTopicPartitionPerRequest: 16,
	}

	targets := buildConsumeTargets(scenario, 2)

	if targets.MaxInflightRequestsPerConsumer != 9 {
		t.Fatalf("expected inflight cap 9, got %d", targets.MaxInflightRequestsPerConsumer)
	}
	if targets.ConfiguredRequestBytes != 4*1024*1024 {
		t.Fatalf("expected configured request bytes %d, got %d", 4*1024*1024, targets.ConfiguredRequestBytes)
	}
	if targets.MaxWaitMS != 250 {
		t.Fatalf("expected max_wait_ms 250, got %d", targets.MaxWaitMS)
	}
	if diff := math.Abs(targets.TargetMiBPerSecAggregate - 64.0); diff > 1e-9 {
		t.Fatalf("expected aggregate target 64 MiB/s, got %.9f", targets.TargetMiBPerSecAggregate)
	}
	if diff := math.Abs(targets.TargetRequestsPerSecAggregate - 16.0); diff > 1e-9 {
		t.Fatalf("expected 16 target requests/sec, got %.9f", targets.TargetRequestsPerSecAggregate)
	}
}

func TestConsumeClientSummaryExcludesWarmupFromDefaultTotals(t *testing.T) {
	startedAt := time.Unix(0, 0)
	measuredStartedAt := startedAt.Add(10 * time.Second)
	trafficEnd := startedAt.Add(20 * time.Second)
	metrics := newClientMetrics(startedAt, measuredStartedAt)
	targets := consumeTargets{
		ActiveConsumerCount:            1,
		ConfiguredRecordsPerRequest:    1,
		ConfiguredRequestBytes:         mib,
		MaxInflightRequestsPerConsumer: 1,
		TargetBytesPerSecAggregate:     mib,
		TargetBytesPerSecPerConsumer:   mib,
		TargetMiBPerSecAggregate:       1,
		TargetMiBPerSecPerConsumer:     1,
		TargetRequestsPerSecAggregate:  1,
	}

	metrics.recordRequestBuilt("consumer-000", 1, 1, mib, 5*time.Millisecond, false)
	metrics.recordResponse("consumer-000", 200, 10*time.Millisecond, 1, mib, true, false, false)
	metrics.recordRequestBuilt("consumer-000", 1, 1, mib, 7*time.Millisecond, true)
	metrics.recordResponse("consumer-000", 200, 20*time.Millisecond, 1, mib, true, false, true)

	summary := metrics.finalSummary(
		measuredStartedAt,
		trafficEnd,
		[]string{"consumer-000"},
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

func TestLoadRunInputsFallsBackToBrokersWhenNoDedicatedConsumers(t *testing.T) {
	runDir := t.TempDir()
	mustWriteJSON(t, filepath.Join(runDir, "resolved-config.json"), scenarioConfig{
		ScenarioName:                    "single-broker-32mib",
		ConsumeTargetMiBPerSecPerBroker: 32,
		ConsumeHTTPClientsPerBroker:     4,
		ConsumePartitionMaxBytes:        1024,
		RecordSizeBytes:                 1024,
		TopicPartitionsPerRequest:       1,
	})
	mustWriteJSON(t, filepath.Join(runDir, "stack.json"), stackMetadata{
		Brokers: []brokerConfig{
			{BrokerID: "broker-000", Host: "127.0.0.1", Port: 19081},
		},
	})
	mustWriteJSON(t, filepath.Join(runDir, "routing-manifest.json"), routingManifest{
		Partitions: []routingManifestEntry{
			{Topic: "orders", Partition: 0},
		},
	})

	inputs, err := loadRunInputs(runDir)
	if err != nil {
		t.Fatalf("loadRunInputs failed: %v", err)
	}
	if len(inputs.Consumers) != 1 {
		t.Fatalf("expected one fallback target, got %d", len(inputs.Consumers))
	}
	if inputs.Consumers[0].ConsumerID != "broker-000" {
		t.Fatalf("expected broker target, got %+v", inputs.Consumers[0])
	}
	if inputs.Consumers[0].consumeURL() != "http://127.0.0.1:19081/consume" {
		t.Fatalf("unexpected consume URL %q", inputs.Consumers[0].consumeURL())
	}
}

func TestBuildConsumerLocalPartitionPoolsUsesPairedBrokerIDs(t *testing.T) {
	pools, err := buildConsumerLocalPartitionPools(
		scenarioConfig{
			BrokerLocalityMode:        "paired_broker",
			TopicPartitionsPerRequest: 2,
		},
		[]consumerConfig{
			{ConsumerID: "consumer-000", PairedBrokerID: "broker-000"},
			{ConsumerID: "consumer-001", PairedBrokerID: "broker-001"},
		},
		routingManifest{
			Partitions: []routingManifestEntry{
				{Topic: "orders", Partition: 0, OwnerSet: []string{"broker-000"}},
				{Topic: "orders", Partition: 1, OwnerSet: []string{"broker-000"}},
				{Topic: "orders", Partition: 2, OwnerSet: []string{"broker-001"}},
				{Topic: "orders", Partition: 3, OwnerSet: []string{"broker-001"}},
			},
		},
	)
	if err != nil {
		t.Fatalf("buildConsumerLocalPartitionPools failed: %v", err)
	}
	if len(pools["consumer-000"]) != 2 {
		t.Fatalf("expected consumer-000 pool size 2, got %d", len(pools["consumer-000"]))
	}
	if len(pools["consumer-001"]) != 2 {
		t.Fatalf("expected consumer-001 pool size 2, got %d", len(pools["consumer-001"]))
	}
	if pools["consumer-001"][0].Partition != 2 || pools["consumer-001"][1].Partition != 3 {
		t.Fatalf("unexpected consumer-001 pool: %+v", pools["consumer-001"])
	}
}

func TestOffsetTrackerAdvancesOnlyForward(t *testing.T) {
	tracker := newOffsetTracker([]routingManifestEntry{
		{Topic: "orders", Partition: 0},
	})
	rng := randForTest()
	reservation := tracker.reserveRequestFromEntries(
		scenarioConfig{
			TopicPartitionsPerRequest: 1,
			ConsumePartitionMaxBytes:  1024,
			RecordSizeBytes:           1024,
		},
		[]routingManifestEntry{{Topic: "orders", Partition: 0}},
		rng,
	)
	if len(reservation.TopicPartitions) != 1 {
		t.Fatalf("expected one reserved topic partition, got %d", len(reservation.TopicPartitions))
	}

	tracker.completeReservation(reservation, consumeResponse{
		Results: []consumeResult{
			{
				Topic:           "orders",
				Partition:       0,
				OK:              true,
				NextFetchOffset: int64Ptr(5),
			},
		},
	})
	reservation = tracker.reserveRequestFromEntries(
		scenarioConfig{
			TopicPartitionsPerRequest: 1,
			ConsumePartitionMaxBytes:  1024,
			RecordSizeBytes:           1024,
		},
		[]routingManifestEntry{{Topic: "orders", Partition: 0}},
		rng,
	)
	tracker.completeReservation(reservation, consumeResponse{
		Results: []consumeResult{
			{
				Topic:           "orders",
				Partition:       0,
				OK:              true,
				NextFetchOffset: int64Ptr(3),
			},
		},
	})

	reservation = tracker.reserveRequestFromEntries(
		scenarioConfig{
			TopicPartitionsPerRequest: 1,
			ConsumePartitionMaxBytes:  1024,
			RecordSizeBytes:           1024,
		},
		[]routingManifestEntry{{Topic: "orders", Partition: 0}},
		rng,
	)
	if len(reservation.TopicPartitions) != 1 {
		t.Fatalf("expected one request partition, got %d", len(reservation.TopicPartitions))
	}
	if reservation.TopicPartitions[0].FetchOffset != 5 {
		t.Fatalf("expected fetch offset to stay at 5, got %d", reservation.TopicPartitions[0].FetchOffset)
	}
}

func TestOffsetTrackerDoesNotOverlapInFlightPartitions(t *testing.T) {
	tracker := newOffsetTracker([]routingManifestEntry{
		{Topic: "orders", Partition: 0},
		{Topic: "orders", Partition: 1},
	})
	scenario := scenarioConfig{
		TopicPartitionsPerRequest: 2,
		ConsumePartitionMaxBytes:  1024,
		RecordSizeBytes:           1024,
	}
	entries := []routingManifestEntry{
		{Topic: "orders", Partition: 0},
		{Topic: "orders", Partition: 1},
	}

	first := tracker.reserveRequestFromEntries(scenario, entries, randForTest())
	if len(first.Reserved) != 2 {
		t.Fatalf("expected first reservation to claim both partitions, got %d", len(first.Reserved))
	}
	second := tracker.reserveRequestFromEntries(scenario, entries, randForTest())
	if len(second.Reserved) != 0 {
		t.Fatalf("expected second reservation to be blocked by in-flight partitions, got %d", len(second.Reserved))
	}

	tracker.releaseReservation(first)
	third := tracker.reserveRequestFromEntries(scenario, entries, randForTest())
	if len(third.Reserved) != 2 {
		t.Fatalf("expected reservation after release to claim both partitions, got %d", len(third.Reserved))
	}
}

func TestBootstrapConsumerOffsetsSeedsTailPlusOne(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("expected POST, got %s", r.Method)
		}
		if r.URL.Path != "/consume" {
			t.Fatalf("expected /consume path, got %s", r.URL.Path)
		}

		var request consumeRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if request.MaxWaitMS != 0 {
			t.Fatalf("expected bootstrap max_wait_ms=0, got %d", request.MaxWaitMS)
		}
		if len(request.TopicPartitions) != 2 {
			t.Fatalf("expected 2 bootstrap partitions, got %d", len(request.TopicPartitions))
		}
		for _, batch := range request.TopicPartitions {
			if batch.FetchOffset != bootstrapTailFetchOffset {
				t.Fatalf("expected bootstrap fetch offset %d, got %d", bootstrapTailFetchOffset, batch.FetchOffset)
			}
		}

		_ = json.NewEncoder(w).Encode(consumeResponse{
			Results: []consumeResult{
				{
					Topic:         "orders",
					Partition:     0,
					OK:            true,
					HighWatermark: int64Ptr(7),
				},
				{
					Topic:         "orders",
					Partition:     1,
					OK:            true,
					HighWatermark: int64Ptr(0),
				},
			},
			SuccessCount: 2,
			ErrorCount:   0,
		})
	}))
	defer server.Close()

	tracker := newOffsetTracker([]routingManifestEntry{
		{Topic: "orders", Partition: 0},
		{Topic: "orders", Partition: 1},
	})
	consumer := consumerConfig{ConsumerID: "consumer-000", Host: server.Listener.Addr().(*net.TCPAddr).IP.String(), Port: server.Listener.Addr().(*net.TCPAddr).Port}
	if consumer.Host == "<nil>" || consumer.Host == "" || consumer.Host == "::" {
		consumer.Host = "127.0.0.1"
	}

	err := bootstrapConsumerOffsets(
		scenarioConfig{
			ScenarioName:     "bootstrap-test",
			RequestTimeoutMS: 1000,
		},
		consumer,
		[]routingManifestEntry{
			{Topic: "orders", Partition: 0},
			{Topic: "orders", Partition: 1},
		},
		tracker,
		server.Client(),
	)
	if err != nil {
		t.Fatalf("bootstrapConsumerOffsets failed: %v", err)
	}

	reservation := tracker.reserveRequestFromEntries(
		scenarioConfig{
			TopicPartitionsPerRequest: 2,
			ConsumePartitionMaxBytes:  1024,
			RecordSizeBytes:           1024,
		},
		[]routingManifestEntry{
			{Topic: "orders", Partition: 0},
			{Topic: "orders", Partition: 1},
		},
		randForTest(),
	)
	if len(reservation.TopicPartitions) != 2 {
		t.Fatalf("expected two topic partitions after bootstrap, got %d", len(reservation.TopicPartitions))
	}
	fetchByPartition := map[int]int64{}
	for _, batch := range reservation.TopicPartitions {
		fetchByPartition[batch.Partition] = batch.FetchOffset
	}
	if fetchByPartition[0] != 8 {
		t.Fatalf("expected partition 0 fetch offset 8, got %d", fetchByPartition[0])
	}
	if fetchByPartition[1] != 1 {
		t.Fatalf("expected partition 1 fetch offset 1, got %d", fetchByPartition[1])
	}
}

func TestConsumeRecordBytesHandlesPayloadAndBase64(t *testing.T) {
	if got := consumeRecordBytes(consumeRecord{Payload: "alpha"}); got != 5 {
		t.Fatalf("expected payload bytes 5, got %d", got)
	}
	if got := consumeRecordBytes(consumeRecord{Base64: "AAE="}); got != 2 {
		t.Fatalf("expected decoded bytes 2, got %d", got)
	}
}

func TestSummarizeConsumeResponseIncludesPerPartitionDetails(t *testing.T) {
	summary := summarizeConsumeResponse(consumeResponse{
		Results: []consumeResult{
			{
				Topic:           "orders",
				Partition:       0,
				OK:              true,
				HighWatermark:   int64Ptr(8),
				StartOffset:     int64Ptr(1),
				EndOffset:       int64Ptr(2),
				NextFetchOffset: int64Ptr(3),
				RecordCount:     2,
				Records: []consumeRecord{
					{Payload: "alpha"},
					{Base64: "AAE="},
				},
			},
			{
				Topic:       "orders",
				Partition:   1,
				OK:          false,
				ErrorType:   "OffsetOutOfRange",
				Error:       "offset 12 is past the high watermark",
				RecordCount: 0,
			},
		},
		SuccessCount: 1,
		ErrorCount:   1,
	})

	if summary.ResultCount != 2 {
		t.Fatalf("expected 2 results, got %d", summary.ResultCount)
	}
	if summary.OKPartitionCount != 1 || summary.ErrorPartitionCount != 1 {
		t.Fatalf("expected 1 ok and 1 error partition, got %+v", summary)
	}
	if summary.ReturnedRecordCount != 2 {
		t.Fatalf("expected 2 returned records, got %d", summary.ReturnedRecordCount)
	}
	if summary.ReturnedBytes != 7 {
		t.Fatalf("expected 7 returned bytes, got %d", summary.ReturnedBytes)
	}
	if summary.ErrorTypes["OffsetOutOfRange"] != 1 {
		t.Fatalf("expected OffsetOutOfRange count 1, got %+v", summary.ErrorTypes)
	}
	if len(summary.Partitions) != 2 {
		t.Fatalf("expected 2 partition summaries, got %d", len(summary.Partitions))
	}
	if summary.Partitions[0].ReturnedBytes != 7 {
		t.Fatalf("expected first partition returned bytes 7, got %d", summary.Partitions[0].ReturnedBytes)
	}
	if summary.Partitions[1].ErrorType != "OffsetOutOfRange" {
		t.Fatalf("expected second partition error type OffsetOutOfRange, got %q", summary.Partitions[1].ErrorType)
	}
}

func TestRenderClientRequestTraceIncludesResponseSummary(t *testing.T) {
	trace := renderClientRequestTrace(
		"req-123",
		"consumer-000",
		time.UnixMilli(1700000000000),
		200,
		250*time.Millisecond,
		2,
		1024,
		2048,
		2,
		7,
		false,
		false,
		512,
		map[string]float64{"round_trip": 250},
		nil,
		consumeRequest{
			TopicPartitions: []consumeTopicPartition{
				{Topic: "orders", Partition: 0, FetchOffset: 1, PartitionMaxBytes: 1024},
			},
			MaxWaitMS: 250,
			MinBytes:  1024,
			MaxBytes:  2048,
		},
		consumeResponse{
			Results: []consumeResult{
				{
					Topic:       "orders",
					Partition:   0,
					OK:          false,
					ErrorType:   "OffsetOutOfRange",
					Error:       "offset 12 is past the high watermark",
					RecordCount: 0,
				},
			},
			SuccessCount: 0,
			ErrorCount:   1,
		},
	)

	if trace["request_succeeded"] != false {
		t.Fatalf("expected request_succeeded false, got %#v", trace["request_succeeded"])
	}
	if trace["response_body_bytes"] != 512 {
		t.Fatalf("expected response_body_bytes 512, got %#v", trace["response_body_bytes"])
	}
	response, ok := trace["response"].(consumeResponseSummary)
	if !ok {
		t.Fatalf("expected typed response summary, got %T", trace["response"])
	}
	if response.ErrorCount != 1 {
		t.Fatalf("expected response error count 1, got %d", response.ErrorCount)
	}
	if response.ErrorTypes["OffsetOutOfRange"] != 1 {
		t.Fatalf("expected OffsetOutOfRange count 1, got %+v", response.ErrorTypes)
	}
}

func int64Ptr(value int64) *int64 {
	return &value
}

func randForTest() *rand.Rand {
	return rand.New(rand.NewSource(7))
}

func mustWriteJSON(t *testing.T, path string, value any) {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}
