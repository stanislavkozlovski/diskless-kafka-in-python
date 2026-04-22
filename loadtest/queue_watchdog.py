from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path
import time
from typing import Any, Callable, Mapping
from urllib import request as urllib_request

from loadtest.orchestrate import load_stack_resources

MIB = 1024 * 1024
WATCHDOG_EVENTS_FILENAME = "queue-watchdog.jsonl"
WATCHDOG_SUMMARY_FILENAME = "queue-watchdog-summary.json"


@dataclass(frozen=True, slots=True)
class WatchdogConfig:
    poll_interval_seconds: float = 1.0
    queue_threshold_bytes: int = 64 * MIB
    min_queue_growth_bytes: int = 8 * MIB
    oldest_pending_threshold_seconds: float = 2.0
    min_service_gap_mib_per_sec: float = 8.0
    min_consecutive_breaches: int = 3
    post_trigger_seconds: float = 12.0
    max_runtime_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class BrokerMetricsSample:
    broker_id: str
    collected_at_ms: int
    queued_payload_bytes_current: int
    inflight_flush_bytes_current: int
    pending_batches_current: int
    sealed_batches_current: int
    oldest_pending_batch_age_seconds: float
    waiters_current: int
    connections_current: int
    inflight_requests: int
    append_payload_bytes_enqueued_total: int
    batch_bytes_per_flush_total: int
    batch_flush_count: int
    backpressure_rejections: int
    append_shared_success_count: int
    append_shared_success_total: float
    request_total_success_count: int
    request_total_success_total: float
    batch_flush_duration_count: int
    batch_flush_duration_total: float
    batch_queue_wait_count: int
    batch_queue_wait_total: float
    metadata_loop_success_count: int
    metadata_loop_success_total: float
    write_shared_wal_blob_success_count: int
    write_shared_wal_blob_success_total: float
    encode_shared_blob_success_count: int
    encode_shared_blob_success_total: float


@dataclass(frozen=True, slots=True)
class TraceIntervalSummary:
    flush_count: int = 0
    waiter_count: int = 0
    queue_wait_seconds_total: float = 0.0
    payload_bytes_total: int = 0
    tail_cache_publish_seconds_total: float = 0.0

    @property
    def queue_wait_mean_ms(self) -> float | None:
        if self.waiter_count <= 0:
            return None
        return (self.queue_wait_seconds_total / self.waiter_count) * 1000.0

    @property
    def tail_cache_publish_mean_ms(self) -> float | None:
        if self.flush_count <= 0:
            return None
        return (self.tail_cache_publish_seconds_total / self.flush_count) * 1000.0


@dataclass(frozen=True, slots=True)
class BrokerInterval:
    broker_id: str
    interval_seconds: float
    queue_delta_bytes: int
    ingest_mib_per_sec: float
    flush_mib_per_sec: float
    service_gap_mib_per_sec: float
    backpressure_rejections_delta: int
    append_shared_mean_ms: float | None
    request_total_mean_ms: float | None
    batch_flush_mean_ms: float | None
    batch_queue_wait_mean_ms: float | None
    metadata_loop_mean_ms: float | None
    write_shared_wal_blob_mean_ms: float | None
    encode_shared_blob_mean_ms: float | None
    tail_cache_publish_mean_ms: float | None
    flush_trace_count: int


@dataclass(frozen=True, slots=True)
class TriggerDecision:
    triggered: bool
    reasons: tuple[str, ...]
    cause: str


class _JsonlTailReader:
    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)
        self._offset = 0

    def read_new(self) -> list[dict[str, Any]]:
        if not self._path.exists():
            return []
        with self._path.open("r", encoding="utf-8") as handle:
            handle.seek(self._offset)
            lines = handle.readlines()
            self._offset = handle.tell()
        payloads: list[dict[str, Any]] = []
        for line in lines:
            stripped = line.strip()
            if not stripped:
                continue
            raw = json.loads(stripped)
            if isinstance(raw, dict):
                payloads.append(raw)
        return payloads


def watch_run(
    run_dir: str | Path,
    config: WatchdogConfig,
    *,
    should_stop: Callable[[], bool] | None = None,
    terminate_callback: Callable[[], None] | None = None,
    emit: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    resolved_run_dir = Path(run_dir)
    resources = load_stack_resources(resolved_run_dir)
    logs_dir = resolved_run_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    event_path = logs_dir / WATCHDOG_EVENTS_FILENAME
    summary_path = resolved_run_dir / WATCHDOG_SUMMARY_FILENAME
    tails = {
        broker.broker_id: _JsonlTailReader(
            logs_dir / f"{broker.broker_id}-batch-flush-trace.jsonl"
        )
        for broker in resources.brokers
    }
    previous_samples: dict[str, BrokerMetricsSample] = {}
    breach_counts: dict[str, int] = defaultdict(int)
    max_state: dict[str, dict[str, float | int]] = {
        broker.broker_id: {
            "max_queued_payload_bytes_current": 0,
            "max_oldest_pending_batch_age_seconds": 0.0,
            "max_pending_batches_current": 0,
            "max_sealed_batches_current": 0,
            "max_waiters_current": 0,
        }
        for broker in resources.brokers
    }
    trigger_event: dict[str, Any] | None = None
    terminate_sent = False
    emitted_trigger = False
    sample_index = 0
    started = time.monotonic()

    with event_path.open("a", encoding="utf-8") as handle:
        while True:
            sample_index += 1
            sampled_at_ms = int(time.time() * 1000)
            poll_payload: dict[str, Any] = {
                "sample_index": sample_index,
                "sampled_at_ms": sampled_at_ms,
                "brokers": [],
                "warnings": [],
            }
            trigger_candidates: list[dict[str, Any]] = []
            for broker in resources.brokers:
                try:
                    metrics = _fetch_json(f"http://{broker.host}:{broker.port}/metrics")
                except Exception as exc:
                    poll_payload["warnings"].append(
                        f"{broker.broker_id} metrics unavailable: {exc}"
                    )
                    continue

                current = _parse_broker_metrics(
                    broker_id=broker.broker_id,
                    payload=metrics,
                    collected_at_ms=sampled_at_ms,
                )
                trace_interval = _summarize_flush_traces(
                    tails[broker.broker_id].read_new()
                )
                previous = previous_samples.get(broker.broker_id)
                interval = (
                    _compute_broker_interval(previous, current, trace_interval)
                    if previous is not None
                    else None
                )
                previous_samples[broker.broker_id] = current
                state = max_state[broker.broker_id]
                state["max_queued_payload_bytes_current"] = max(
                    int(state["max_queued_payload_bytes_current"]),
                    current.queued_payload_bytes_current,
                )
                state["max_oldest_pending_batch_age_seconds"] = max(
                    float(state["max_oldest_pending_batch_age_seconds"]),
                    current.oldest_pending_batch_age_seconds,
                )
                state["max_pending_batches_current"] = max(
                    int(state["max_pending_batches_current"]),
                    current.pending_batches_current,
                )
                state["max_sealed_batches_current"] = max(
                    int(state["max_sealed_batches_current"]),
                    current.sealed_batches_current,
                )
                state["max_waiters_current"] = max(
                    int(state["max_waiters_current"]),
                    current.waiters_current,
                )

                broker_payload: dict[str, Any] = {
                    "broker_id": broker.broker_id,
                    "current": asdict(current),
                    "trace_interval": asdict(trace_interval),
                }
                if interval is not None:
                    decision = _evaluate_interval(current, interval, config)
                    if decision.triggered:
                        breach_counts[broker.broker_id] += 1
                    else:
                        breach_counts[broker.broker_id] = 0
                    broker_payload["interval"] = asdict(interval)
                    broker_payload["decision"] = {
                        "triggered": decision.triggered,
                        "reasons": list(decision.reasons),
                        "cause": decision.cause,
                        "consecutive_breaches": breach_counts[broker.broker_id],
                    }
                    if breach_counts[broker.broker_id] >= config.min_consecutive_breaches:
                        trigger_candidates.append(
                            {
                                "broker_id": broker.broker_id,
                                "sampled_at_ms": sampled_at_ms,
                                "decision": {
                                    "reasons": list(decision.reasons),
                                    "cause": decision.cause,
                                },
                                "current": asdict(current),
                                "interval": asdict(interval),
                                "trace_interval": asdict(trace_interval),
                            }
                        )
                poll_payload["brokers"].append(broker_payload)

            handle.write(json.dumps(poll_payload, sort_keys=True) + "\n")
            handle.flush()

            if trigger_event is None and trigger_candidates:
                trigger_event = max(
                    trigger_candidates,
                    key=lambda candidate: (
                        int(candidate["current"]["queued_payload_bytes_current"]),
                        float(candidate["interval"]["service_gap_mib_per_sec"]),
                    ),
                )
                trigger_event["sample_index"] = sample_index
                trigger_event["post_trigger_seconds"] = config.post_trigger_seconds
                trigger_event["consecutive_breaches_required"] = (
                    config.min_consecutive_breaches
                )

            if trigger_event is not None and not emitted_trigger:
                emitted_trigger = True
                if emit is not None:
                    emit(_render_trigger_message(trigger_event))

            if (
                trigger_event is not None
                and not terminate_sent
                and ((sampled_at_ms - int(trigger_event["sampled_at_ms"])) / 1000.0)
                >= config.post_trigger_seconds
            ):
                terminate_sent = True
                if emit is not None:
                    emit(
                        "queue-watchdog stopping load after post-trigger capture window"
                    )
                if terminate_callback is not None:
                    terminate_callback()

            if should_stop is not None and should_stop():
                break
            if (
                config.max_runtime_seconds is not None
                and (time.monotonic() - started) >= config.max_runtime_seconds
            ):
                break
            time.sleep(config.poll_interval_seconds)

    summary = {
        "triggered": trigger_event is not None,
        "trigger_event": trigger_event,
        "terminate_sent": terminate_sent,
        "config": asdict(config),
        "max_state_by_broker": max_state,
        "event_log_path": str(event_path),
    }
    summary_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return summary


def _render_trigger_message(trigger_event: Mapping[str, object]) -> str:
    broker_id = str(trigger_event["broker_id"])
    current = _as_mapping(trigger_event.get("current"))
    interval = _as_mapping(trigger_event.get("interval"))
    decision = _as_mapping(trigger_event.get("decision"))
    queue_mib = _bytes_to_mib(int(current.get("queued_payload_bytes_current", 0)))
    age = float(current.get("oldest_pending_batch_age_seconds", 0.0))
    ingest = float(interval.get("ingest_mib_per_sec", 0.0))
    flush = float(interval.get("flush_mib_per_sec", 0.0))
    cause = str(decision.get("cause", "mixed"))
    return (
        f"queue-watchdog trigger on {broker_id}: queue={queue_mib:.2f} MiB "
        f"oldest_pending={age:.2f}s ingest={ingest:.2f} MiB/s "
        f"flush={flush:.2f} MiB/s cause={cause}"
    )


def _fetch_json(url: str) -> dict[str, Any]:
    with urllib_request.urlopen(url, timeout=2.0) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict):
        raise RuntimeError(f"{url} did not return a JSON object")
    return payload


def _parse_broker_metrics(
    *,
    broker_id: str,
    payload: Mapping[str, object],
    collected_at_ms: int,
) -> BrokerMetricsSample:
    http = _as_mapping(payload.get("http"))
    batching = _as_mapping(payload.get("batching"))
    writer = _as_mapping(payload.get("writer"))
    http_stages = _as_mapping(http.get("request_stage_duration_seconds"))
    writer_stages = _as_mapping(writer.get("stage_duration_seconds"))

    append_shared_count, append_shared_total = _hist_count_total(
        http_stages.get("append_shared:success")
    )
    request_total_count, request_total_total = _hist_count_total(
        http_stages.get("request_total:success")
    )
    batch_flush_count_hist, batch_flush_total = _hist_count_total(
        batching.get("batch_flush_duration_seconds")
    )
    batch_queue_wait_count, batch_queue_wait_total = _hist_count_total(
        batching.get("batch_queue_wait_seconds")
    )
    metadata_loop_count, metadata_loop_total = _hist_count_total(
        writer_stages.get("metadata_loop:success")
    )
    write_shared_wal_blob_count, write_shared_wal_blob_total = _hist_count_total(
        writer_stages.get("write_shared_wal_blob:success")
    )
    encode_shared_blob_count, encode_shared_blob_total = _hist_count_total(
        writer_stages.get("encode_shared_blob:success")
    )

    return BrokerMetricsSample(
        broker_id=broker_id,
        collected_at_ms=collected_at_ms,
        queued_payload_bytes_current=_int_value(
            batching.get("queued_payload_bytes_current")
        ),
        inflight_flush_bytes_current=_int_value(
            batching.get("inflight_flush_bytes_current")
        ),
        pending_batches_current=_int_value(
            batching.get("pending_batches_current")
        ),
        sealed_batches_current=_int_value(
            batching.get("sealed_batches_current")
        ),
        oldest_pending_batch_age_seconds=_float_value(
            batching.get("oldest_pending_batch_age_seconds")
        ),
        waiters_current=_int_value(batching.get("waiters_current")),
        connections_current=_int_value(http.get("connections_current")),
        inflight_requests=_int_value(http.get("inflight_requests")),
        append_payload_bytes_enqueued_total=_int_value(
            batching.get("append_payload_bytes_enqueued_total")
        ),
        batch_bytes_per_flush_total=_int_value(batching.get("bytes_per_flush_total")),
        batch_flush_count=_int_value(batching.get("batch_flush_count")),
        backpressure_rejections=_int_value(batching.get("backpressure_rejections")),
        append_shared_success_count=append_shared_count,
        append_shared_success_total=append_shared_total,
        request_total_success_count=request_total_count,
        request_total_success_total=request_total_total,
        batch_flush_duration_count=batch_flush_count_hist,
        batch_flush_duration_total=batch_flush_total,
        batch_queue_wait_count=batch_queue_wait_count,
        batch_queue_wait_total=batch_queue_wait_total,
        metadata_loop_success_count=metadata_loop_count,
        metadata_loop_success_total=metadata_loop_total,
        write_shared_wal_blob_success_count=write_shared_wal_blob_count,
        write_shared_wal_blob_success_total=write_shared_wal_blob_total,
        encode_shared_blob_success_count=encode_shared_blob_count,
        encode_shared_blob_success_total=encode_shared_blob_total,
    )


def _summarize_flush_traces(payloads: list[Mapping[str, object]]) -> TraceIntervalSummary:
    flush_count = 0
    waiter_count = 0
    queue_wait_seconds_total = 0.0
    payload_bytes_total = 0
    tail_cache_publish_seconds_total = 0.0
    for payload in payloads:
        flush_count += 1
        payload_bytes_total += _int_value(payload.get("payload_bytes"))
        tail_cache_publish_seconds_total += _float_value(
            payload.get("tail_cache_publish_seconds")
        )
        queue_wait = _as_mapping(payload.get("queue_wait_seconds"))
        count = _int_value(queue_wait.get("count"))
        mean = queue_wait.get("mean")
        if count > 0 and isinstance(mean, (int, float)):
            waiter_count += count
            queue_wait_seconds_total += float(mean) * count
    return TraceIntervalSummary(
        flush_count=flush_count,
        waiter_count=waiter_count,
        queue_wait_seconds_total=queue_wait_seconds_total,
        payload_bytes_total=payload_bytes_total,
        tail_cache_publish_seconds_total=tail_cache_publish_seconds_total,
    )


def _compute_broker_interval(
    previous: BrokerMetricsSample,
    current: BrokerMetricsSample,
    trace_interval: TraceIntervalSummary,
) -> BrokerInterval | None:
    interval_seconds = (current.collected_at_ms - previous.collected_at_ms) / 1000.0
    if interval_seconds <= 0:
        return None
    ingest_mib_per_sec = (
        current.append_payload_bytes_enqueued_total
        - previous.append_payload_bytes_enqueued_total
    ) / interval_seconds / MIB
    flush_mib_per_sec = (
        current.batch_bytes_per_flush_total - previous.batch_bytes_per_flush_total
    ) / interval_seconds / MIB
    return BrokerInterval(
        broker_id=current.broker_id,
        interval_seconds=interval_seconds,
        queue_delta_bytes=(
            current.queued_payload_bytes_current - previous.queued_payload_bytes_current
        ),
        ingest_mib_per_sec=ingest_mib_per_sec,
        flush_mib_per_sec=flush_mib_per_sec,
        service_gap_mib_per_sec=ingest_mib_per_sec - flush_mib_per_sec,
        backpressure_rejections_delta=(
            current.backpressure_rejections - previous.backpressure_rejections
        ),
        append_shared_mean_ms=_delta_mean_ms(
            previous.append_shared_success_count,
            previous.append_shared_success_total,
            current.append_shared_success_count,
            current.append_shared_success_total,
        ),
        request_total_mean_ms=_delta_mean_ms(
            previous.request_total_success_count,
            previous.request_total_success_total,
            current.request_total_success_count,
            current.request_total_success_total,
        ),
        batch_flush_mean_ms=_delta_mean_ms(
            previous.batch_flush_duration_count,
            previous.batch_flush_duration_total,
            current.batch_flush_duration_count,
            current.batch_flush_duration_total,
        ),
        batch_queue_wait_mean_ms=_delta_mean_ms(
            previous.batch_queue_wait_count,
            previous.batch_queue_wait_total,
            current.batch_queue_wait_count,
            current.batch_queue_wait_total,
        ),
        metadata_loop_mean_ms=_delta_mean_ms(
            previous.metadata_loop_success_count,
            previous.metadata_loop_success_total,
            current.metadata_loop_success_count,
            current.metadata_loop_success_total,
        ),
        write_shared_wal_blob_mean_ms=_delta_mean_ms(
            previous.write_shared_wal_blob_success_count,
            previous.write_shared_wal_blob_success_total,
            current.write_shared_wal_blob_success_count,
            current.write_shared_wal_blob_success_total,
        ),
        encode_shared_blob_mean_ms=_delta_mean_ms(
            previous.encode_shared_blob_success_count,
            previous.encode_shared_blob_success_total,
            current.encode_shared_blob_success_count,
            current.encode_shared_blob_success_total,
        ),
        tail_cache_publish_mean_ms=trace_interval.tail_cache_publish_mean_ms,
        flush_trace_count=trace_interval.flush_count,
    )


def _evaluate_interval(
    current: BrokerMetricsSample,
    interval: BrokerInterval,
    config: WatchdogConfig,
) -> TriggerDecision:
    reasons: list[str] = []
    if current.queued_payload_bytes_current >= config.queue_threshold_bytes:
        reasons.append("queue_bytes")
    if interval.queue_delta_bytes >= config.min_queue_growth_bytes:
        reasons.append("queue_growth")
    if (
        current.oldest_pending_batch_age_seconds
        >= config.oldest_pending_threshold_seconds
    ):
        reasons.append("oldest_pending_age")
    if interval.service_gap_mib_per_sec >= config.min_service_gap_mib_per_sec:
        reasons.append("service_gap")
    if interval.backpressure_rejections_delta > 0:
        reasons.append("backpressure")
    triggered = (
        "service_gap" in reasons
        and ("queue_growth" in reasons or "queue_bytes" in reasons or "oldest_pending_age" in reasons)
    )
    return TriggerDecision(
        triggered=triggered,
        reasons=tuple(reasons),
        cause=_classify_cause(interval),
    )


def _classify_cause(interval: BrokerInterval) -> str:
    candidates = [
        ("write_shared_wal_blob", interval.write_shared_wal_blob_mean_ms),
        ("metadata_loop", interval.metadata_loop_mean_ms),
        ("tail_cache_publish", interval.tail_cache_publish_mean_ms),
        ("encode_shared_blob", interval.encode_shared_blob_mean_ms),
    ]
    present = [(name, value) for name, value in candidates if value is not None]
    if not present:
        return "no_stage_signal"
    present.sort(key=lambda item: item[1], reverse=True)
    dominant_name, dominant_value = present[0]
    if len(present) == 1:
        return dominant_name
    second_value = present[1][1]
    if dominant_value >= second_value * 1.2:
        return dominant_name
    return "mixed"


def _hist_count_total(payload: object) -> tuple[int, float]:
    mapping = _as_mapping(payload)
    return _int_value(mapping.get("count")), _float_value(mapping.get("total"))


def _delta_mean_ms(
    previous_count: int,
    previous_total: float,
    current_count: int,
    current_total: float,
) -> float | None:
    delta_count = current_count - previous_count
    if delta_count <= 0:
        return None
    delta_total = current_total - previous_total
    return (delta_total / delta_count) * 1000.0


def _as_mapping(payload: object) -> Mapping[str, object]:
    if isinstance(payload, Mapping):
        return payload
    return {}


def _int_value(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0
    return int(value)


def _float_value(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    return float(value)


def _bytes_to_mib(value: int) -> float:
    return float(value) / MIB


__all__ = [
    "BrokerInterval",
    "BrokerMetricsSample",
    "TraceIntervalSummary",
    "TriggerDecision",
    "WATCHDOG_EVENTS_FILENAME",
    "WATCHDOG_SUMMARY_FILENAME",
    "WatchdogConfig",
    "_classify_cause",
    "_compute_broker_interval",
    "_evaluate_interval",
    "_parse_broker_metrics",
    "_summarize_flush_traces",
    "watch_run",
]
