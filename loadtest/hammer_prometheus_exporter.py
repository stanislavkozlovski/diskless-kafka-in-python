from __future__ import annotations

import argparse
import json
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlsplit


PRODUCER_CLIENT_30S_FILENAME = "client-30s.jsonl"
CONSUMER_CLIENT_30S_FILENAME = "consume-client-30s.jsonl"
PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

_HAMMER_SNAPSHOT_FILES = {
    "producer": PRODUCER_CLIENT_30S_FILENAME,
    "consumer": CONSUMER_CLIENT_30S_FILENAME,
}
_QUANTILES = ("p50", "p95", "p99")
_METRIC_DEFINITIONS = (
    (
        "leaderless_log_hammer_snapshot_present",
        "Whether the exporter found a latest hammer 30-second snapshot for this hammer.",
    ),
    (
        "leaderless_log_hammer_phase_info",
        "Current hammer phase carried as a one-hot info gauge.",
    ),
    (
        "leaderless_log_hammer_snapshot_collected_at_ms",
        "Timestamp of the latest hammer 30-second snapshot in Unix milliseconds.",
    ),
    (
        "leaderless_log_hammer_snapshot_age_seconds",
        "Age of the latest hammer 30-second snapshot at scrape time.",
    ),
    (
        "leaderless_log_hammer_interval_seconds",
        "Interval duration represented by the latest hammer 30-second snapshot.",
    ),
    (
        "leaderless_log_hammer_successful_mib_per_sec",
        "Successful throughput from the latest hammer 30-second snapshot.",
    ),
    (
        "leaderless_log_hammer_latency_ms",
        "Hammer request latency percentile from the latest hammer 30-second snapshot.",
    ),
    (
        "leaderless_log_hammer_inflight_requests",
        "Current or peak hammer inflight request count from the latest hammer 30-second snapshot.",
    ),
    (
        "leaderless_log_hammer_empty_response_count",
        "Consumer hammer empty response count from the latest hammer 30-second snapshot.",
    ),
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Expose the latest loadtest hammer snapshots as Prometheus metrics.",
    )
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    return parser.parse_args(argv)


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _escape_label_value(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_number(value: float | int) -> str:
    rendered = float(value)
    if rendered.is_integer():
        return str(int(rendered))
    return format(rendered, ".17g")


def _metric_line(name: str, labels: Mapping[str, str], value: float | int) -> str:
    if labels:
        rendered_labels = ",".join(
            f'{key}="{_escape_label_value(label_value)}"'
            for key, label_value in sorted(labels.items())
        )
        return f"{name}{{{rendered_labels}}} {_format_number(value)}"
    return f"{name} {_format_number(value)}"


def _number(value: object) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value


def _nested_get(payload: Mapping[str, object], *path: str) -> object | None:
    current: object = payload
    for key in path:
        if not isinstance(current, Mapping):
            return None
        current = current.get(key)
    return current


def _read_latest_snapshot(path: str | Path) -> dict[str, object] | None:
    snapshot_path = Path(path)
    if not snapshot_path.exists():
        return None
    lines = snapshot_path.read_text(encoding="utf-8").splitlines()
    for raw_line in reversed(lines):
        stripped = raw_line.strip()
        if not stripped:
            continue
        payload = json.loads(stripped)
        if isinstance(payload, dict):
            return payload
        raise ValueError(f"{snapshot_path} must contain JSON objects")
    return None


def render_prometheus(run_dir: str | Path) -> bytes:
    lines = []
    for metric_name, help_text in _METRIC_DEFINITIONS:
        lines.append(f"# HELP {metric_name} {_escape_help(help_text)}")
        lines.append(f"# TYPE {metric_name} gauge")

    now_ms = int(time.time() * 1000)
    resolved_run_dir = Path(run_dir)

    for hammer, filename in _HAMMER_SNAPSHOT_FILES.items():
        snapshot = _read_latest_snapshot(resolved_run_dir / filename)
        lines.append(
            _metric_line(
                "leaderless_log_hammer_snapshot_present",
                {"hammer": hammer},
                0 if snapshot is None else 1,
            )
        )
        if snapshot is None:
            continue

        scenario_name = snapshot.get("scenario_name")
        if not isinstance(scenario_name, str) or not scenario_name:
            scenario_name = "unknown"
        labels = {"hammer": hammer, "scenario_name": scenario_name}

        phase = snapshot.get("phase")
        if isinstance(phase, str) and phase:
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_phase_info",
                    {**labels, "phase": phase},
                    1,
                )
            )

        collected_at_ms = _number(snapshot.get("collected_at_ms"))
        if collected_at_ms is not None:
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_snapshot_collected_at_ms",
                    labels,
                    collected_at_ms,
                )
            )
            age_seconds = max((now_ms - float(collected_at_ms)) / 1000.0, 0.0)
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_snapshot_age_seconds",
                    labels,
                    age_seconds,
                )
            )

        interval_seconds = _number(snapshot.get("interval_seconds"))
        if interval_seconds is not None:
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_interval_seconds",
                    labels,
                    interval_seconds,
                )
            )

        successful_mib_per_sec = _number(
            _nested_get(snapshot, "rates", "successful_mib_per_sec")
        )
        if successful_mib_per_sec is not None:
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_successful_mib_per_sec",
                    labels,
                    successful_mib_per_sec,
                )
            )

        for quantile in _QUANTILES:
            latency_ms = _number(_nested_get(snapshot, "latency_ms", quantile))
            if latency_ms is None:
                continue
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_latency_ms",
                    {**labels, "quantile": quantile},
                    latency_ms,
                )
            )

        for kind in ("current", "peak"):
            inflight = _number(_nested_get(snapshot, "inflight_requests", kind))
            if inflight is None:
                continue
            lines.append(
                _metric_line(
                    "leaderless_log_hammer_inflight_requests",
                    {**labels, "kind": kind},
                    inflight,
                )
            )

        if hammer == "consumer":
            empty_response_count = _number(_nested_get(snapshot, "counts", "empty_response_count"))
            if empty_response_count is not None:
                lines.append(
                    _metric_line(
                        "leaderless_log_hammer_empty_response_count",
                        labels,
                        empty_response_count,
                    )
                )

    lines.append("")
    return "\n".join(lines).encode("utf-8")


class _ExporterServer(ThreadingHTTPServer):
    def __init__(self, server_address: tuple[str, int], run_dir: Path) -> None:
        super().__init__(server_address, _Handler)
        self.run_dir = run_dir


class _Handler(BaseHTTPRequestHandler):
    server: _ExporterServer

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == "/health":
            self._write_response(HTTPStatus.OK, b"ok\n", "text/plain; charset=utf-8")
            return
        if path == "/metrics/prometheus":
            body = render_prometheus(self.server.run_dir)
            self._write_response(HTTPStatus.OK, body, PROMETHEUS_CONTENT_TYPE)
            return
        self._write_response(
            HTTPStatus.NOT_FOUND,
            json.dumps({"error": "not found"}).encode("utf-8") + b"\n",
            "application/json",
        )

    def log_message(self, format: str, *args: object) -> None:  # noqa: A003
        return

    def _write_response(self, status: HTTPStatus, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    server = _ExporterServer((args.host, args.port), Path(args.run_dir).resolve())
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        return 0
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
