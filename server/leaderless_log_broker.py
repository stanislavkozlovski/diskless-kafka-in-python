from __future__ import annotations

import argparse
import base64
import binascii
import json
import os
import socket
import sys
import threading
import time
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

from .leaderless_log_consume import (
    BrokerConsumeService,
    ConsumeRequest,
    ConsumeBackpressureRejected,
    ConsumeRequestValidationError,
    parse_consume_request,
)
from .leaderless_log_metrics import LeaderlessLogMetrics
from .leaderless_log_tail_cache import build_tail_cache_from_env
from .s3_billing import (
    S3BucketUsageRefreshResult,
    S3BucketUsageRefresher,
    build_bucket_usage_refresher_from_env,
)


VALID_BROKER_ROLES = ("write", "read", "both")


class RequestValidationError(Exception):
    pass


class AppendResultLike(Protocol):
    topic: str
    partition: int
    start_offset: int
    end_offset: int
    count: int
    index_key: str
    wal_uri: str


@dataclass(frozen=True)
class _BufferedProduceGroup:
    topic: str
    partition: int
    payloads: list[bytes]


class BatchWriter(Protocol):
    def initialize_partition(self, topic: str, partition: int) -> None: ...

    def append_shared(
        self,
        groups: list[_BufferedProduceGroup],
    ) -> list[AppendResultLike | Exception]: ...

    def close(self) -> None: ...


class TailCacheWriter(Protocol):
    def append_records(
        self,
        topic: str,
        partition: int,
        start_offset: int,
        payloads: list[bytes],
    ) -> None: ...


class RequestTraceWriter:
    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self._path.open("a", encoding="utf-8")
        self._lock = threading.Lock()
        self._closed = False

    @property
    def path(self) -> Path:
        return self._path

    def write(self, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        with self._lock:
            self._handle.write(body + "\n")
            self._handle.flush()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._handle.close()
            self._closed = True


class TransportTraceWriter:
    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self._path.open("a", encoding="utf-8")
        self._lock = threading.Lock()
        self._closed = False

    def write(self, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        with self._lock:
            self._handle.write(body + "\n")
            self._handle.flush()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._handle.close()
            self._closed = True


@dataclass(frozen=True)
class _HTTPConnectionInfo:
    connection_id: int
    accepted_at_ms: int
    client_host: str | None
    client_port: int | None
    server_host: str | None
    server_port: int | None


@dataclass(frozen=True)
class ProduceBatch:
    topic: str
    partition: int
    records: list[bytes]


@dataclass(frozen=True)
class ProduceResultItem:
    topic: str
    partition: int
    ok: bool
    start_offset: int | None = None
    end_offset: int | None = None
    count: int | None = None
    index_key: str | None = None
    wal_uri: str | None = None
    error_type: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "topic": self.topic,
            "partition": self.partition,
            "ok": self.ok,
        }
        if self.ok:
            data.update(
                start_offset=self.start_offset,
                end_offset=self.end_offset,
                count=self.count,
                index_key=self.index_key,
                wal_uri=self.wal_uri,
            )
            return data
        data.update(
            error_type=self.error_type,
            error=self.error,
        )
        return data


def parse_produce_request(payload: Any) -> list[ProduceBatch]:
    if not isinstance(payload, dict):
        raise RequestValidationError("request body must be a JSON object")

    raw_batches = payload.get("topic_partitions")
    if not isinstance(raw_batches, list) or not raw_batches:
        raise RequestValidationError("topic_partitions must be a non-empty list")

    batches: list[ProduceBatch] = []
    for index, raw_batch in enumerate(raw_batches):
        batches.append(_parse_batch(raw_batch, index))
    return batches


def _parse_batch(raw_batch: Any, index: int) -> ProduceBatch:
    if not isinstance(raw_batch, dict):
        raise RequestValidationError(f"topic_partitions[{index}] must be an object")

    topic = raw_batch.get("topic")
    if not isinstance(topic, str) or topic == "":
        raise RequestValidationError(
            f"topic_partitions[{index}].topic must be a non-empty string"
        )

    partition = raw_batch.get("partition")
    if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
        raise RequestValidationError(
            f"topic_partitions[{index}].partition must be a non-negative integer"
        )

    raw_records = raw_batch.get("records")
    if not isinstance(raw_records, list) or not raw_records:
        raise RequestValidationError(
            f"topic_partitions[{index}].records must be a non-empty list"
        )

    records = [
        _decode_record(
            record,
            path=f"topic_partitions[{index}].records[{record_index}]",
        )
        for record_index, record in enumerate(raw_records)
    ]
    return ProduceBatch(topic=topic, partition=partition, records=records)


def _decode_record(record: Any, *, path: str) -> bytes:
    if isinstance(record, str):
        return record.encode("utf-8")

    if isinstance(record, dict) and set(record.keys()) == {"base64"}:
        encoded = record["base64"]
        if not isinstance(encoded, str):
            raise RequestValidationError(f"{path}.base64 must be a string")
        try:
            return base64.b64decode(encoded, validate=True)
        except binascii.Error as exc:
            raise RequestValidationError(f"{path}.base64 must be valid base64") from exc

    raise RequestValidationError(
        f"{path} must be a string or an object with a single base64 field"
    )


class BrokerProduceService:
    def __init__(
        self,
        writer: BatchWriter,
        metrics: LeaderlessLogMetrics | None = None,
        tail_cache: TailCacheWriter | None = None,
    ) -> None:
        self._writer = writer
        self._metrics = metrics
        self._tail_cache = tail_cache

    def produce(
        self,
        batches: list[ProduceBatch],
        stage_durations: dict[str, float] | None = None,
    ) -> dict[str, Any]:
        results: list[ProduceResultItem | None] = [None] * len(batches)
        append_groups: list[_BufferedProduceGroup] = []
        append_indices: list[int] = []

        initialized_started = time.perf_counter()
        for index, batch in enumerate(batches):
            try:
                self._writer.initialize_partition(batch.topic, batch.partition)
            except Exception as exc:
                results[index] = ProduceResultItem(
                    topic=batch.topic,
                    partition=batch.partition,
                    ok=False,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
                continue

            append_indices.append(index)
            append_groups.append(
                _BufferedProduceGroup(
                    topic=batch.topic,
                    partition=batch.partition,
                    payloads=batch.records,
                )
            )
        if stage_durations is not None:
            stage_durations["initialize_partitions"] = (
                stage_durations.get("initialize_partitions", 0.0)
                + (time.perf_counter() - initialized_started)
            )

        if append_groups:
            append_started = time.perf_counter()
            try:
                append_outcomes = self._writer.append_shared(append_groups)
            except Exception as exc:
                append_outcomes = [exc for _ in append_groups]
            finally:
                if stage_durations is not None:
                    stage_durations["append_shared"] = (
                        stage_durations.get("append_shared", 0.0)
                        + (time.perf_counter() - append_started)
                    )

            if len(append_outcomes) != len(append_groups):
                raise RuntimeError("writer returned a mismatched number of append results")

            for batch_index, batch, outcome in zip(append_indices, append_groups, append_outcomes):
                if isinstance(outcome, Exception):
                    results[batch_index] = ProduceResultItem(
                        topic=batch.topic,
                        partition=batch.partition,
                        ok=False,
                        error_type=type(outcome).__name__,
                        error=str(outcome),
                    )
                    continue

                results[batch_index] = ProduceResultItem(
                    topic=outcome.topic,
                    partition=outcome.partition,
                    ok=True,
                    start_offset=outcome.start_offset,
                    end_offset=outcome.end_offset,
                    count=outcome.count,
                    index_key=outcome.index_key,
                    wal_uri=outcome.wal_uri,
                )
                if self._tail_cache is not None:
                    try:
                        self._tail_cache.append_records(
                            outcome.topic,
                            outcome.partition,
                            outcome.start_offset,
                            batch.payloads,
                        )
                    except Exception:
                        pass

        finalized_results = [
            result
            if result is not None
            else ProduceResultItem(
                topic=batch.topic,
                partition=batch.partition,
                ok=False,
                error_type="InternalError",
                error="missing produce result",
            )
            for batch, result in zip(batches, results)
        ]
        success_count = sum(1 for result in finalized_results if result.ok)
        response = {
            "results": [result.to_dict() for result in finalized_results],
            "success_count": success_count,
            "error_count": len(finalized_results) - success_count,
        }
        if self._metrics is not None:
            self._metrics.observe_produce_response(
                batches=batches,
                results=response["results"],
            )
        return response


class BrokerHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        produce_service: BrokerProduceService | None,
        *,
        s3_bucket_usage_refresher: S3BucketUsageRefresher,
        consume_service: BrokerConsumeService | None = None,
        roles: tuple[str, ...] = ("write",),
        metrics: LeaderlessLogMetrics | None = None,
        broker_id: str | None = None,
        request_trace_path: str | os.PathLike[str] | None = None,
        request_tracer: RequestTraceWriter | None = None,
        transport_trace_path: str | os.PathLike[str] | None = None,
        transport_tracer: TransportTraceWriter | None = None,
        request_queue_size: int | None = None,
    ) -> None:
        if request_queue_size is not None:
            if request_queue_size <= 0:
                raise ValueError("request_queue_size must be greater than 0")
            self.request_queue_size = request_queue_size
        super().__init__(server_address, BrokerRequestHandler)
        self.produce_service = produce_service
        self.consume_service = consume_service
        self.roles = tuple(roles)
        resolved_metrics = (
            metrics
            or (produce_service._metrics if produce_service is not None else None)
            or LeaderlessLogMetrics()
        )
        if produce_service is not None and produce_service._metrics is None:
            produce_service._metrics = resolved_metrics
        self.metrics = resolved_metrics
        self.s3_bucket_usage_refresher = s3_bucket_usage_refresher
        resolved_host, resolved_port = self.server_address
        self.broker_id = broker_id or _default_broker_id(resolved_host, resolved_port)
        self.metrics.configure_broker(
            broker_id=self.broker_id,
            host=resolved_host,
            port=resolved_port,
            request_queue_size=self.request_queue_size,
            roles=self.roles,
        )
        self._connection_infos_lock = threading.Lock()
        self._connection_infos: dict[int, _HTTPConnectionInfo] = {}
        self._next_connection_id = 1
        if request_tracer is not None:
            self.request_tracer = request_tracer
        elif request_trace_path is not None:
            self.request_tracer = RequestTraceWriter(request_trace_path)
        else:
            self.request_tracer = None
        if transport_tracer is not None:
            self.transport_tracer = transport_tracer
        elif transport_trace_path is not None:
            self.transport_tracer = TransportTraceWriter(transport_trace_path)
        else:
            self.transport_tracer = None

    def get_request(self) -> tuple[socket.socket, Any]:
        request, client_address = super().get_request()
        self._register_connection(request, client_address)
        self.metrics.observe_http_connection_accepted()
        return request, client_address

    def close_request(self, request: socket.socket) -> None:
        accepted_at_ms = self._pop_connection(request)
        if accepted_at_ms is not None:
            self.metrics.observe_http_connection_closed(
                duration_seconds=max((time.time() * 1000 - accepted_at_ms) / 1000.0, 0.0)
            )
        super().close_request(request)

    def server_close(self) -> None:
        try:
            super().server_close()
        finally:
            if self.consume_service is not None:
                self.consume_service.close()
            if self.request_tracer is not None:
                self.request_tracer.close()
            if self.transport_tracer is not None:
                self.transport_tracer.close()

    def connection_info_for(self, request: socket.socket) -> _HTTPConnectionInfo | None:
        with self._connection_infos_lock:
            return self._connection_infos.get(id(request))

    def _register_connection(self, request: socket.socket, client_address: Any) -> None:
        client_host, client_port = _address_host_port(client_address)
        server_host, server_port = _address_host_port(self.server_address)
        with self._connection_infos_lock:
            connection_id = self._next_connection_id
            self._next_connection_id += 1
            self._connection_infos[id(request)] = _HTTPConnectionInfo(
                connection_id=connection_id,
                accepted_at_ms=int(time.time() * 1000),
                client_host=client_host,
                client_port=client_port,
                server_host=server_host,
                server_port=server_port,
            )

    def _pop_connection(self, request: socket.socket) -> int | None:
        with self._connection_infos_lock:
            info = self._connection_infos.pop(id(request), None)
        if info is None:
            return None
        return info.accepted_at_ms


class BrokerRequestHandler(BaseHTTPRequestHandler):
    server_version = "LeaderlessLogBroker/0.1"

    def setup(self) -> None:
        super().setup()
        self._connection_info = self.server.connection_info_for(self.connection)  # type: ignore[attr-defined]
        self._reset_transport_request_state()

    def handle_one_request(self) -> None:
        self._reset_transport_request_state()
        try:
            self._set_transport_stage("read_requestline")
            self.raw_requestline = self.rfile.readline(65537)
            if len(self.raw_requestline) > 65536:
                self.requestline = ""
                self.request_version = ""
                self.command = ""
                self.send_error(HTTPStatus.REQUEST_URI_TOO_LONG)
                self._record_transport_issue(
                    stage="read_requestline",
                    result="error",
                    error_kind="request_uri_too_long",
                    error_type="RequestURITooLong",
                    error_message="request line exceeded 65536 bytes",
                )
                return
            if not self.raw_requestline:
                self.close_connection = True
                return
            self._transport_requestline = str(self.raw_requestline, "iso-8859-1").rstrip(
                "\r\n"
            )
            if not self.parse_request():
                self._record_transport_issue(
                    stage="parse_request",
                    result="error",
                    error_kind="rejected",
                    error_type="ParseRequestRejected",
                    error_message="parse_request returned false",
                )
                return
            self._set_transport_stage("dispatch")
            mname = "do_" + self.command
            if not hasattr(self, mname):
                self.send_error(
                    HTTPStatus.NOT_IMPLEMENTED,
                    f"Unsupported method ({self.command!r})",
                )
                self._record_transport_issue(
                    stage="dispatch",
                    result="error",
                    error_kind="unsupported_method",
                    error_type="UnsupportedMethod",
                    error_message=f"unsupported method {self.command!r}",
                )
                return
            method = getattr(self, mname)
            method()
            self._set_transport_stage("response_flush")
            self.wfile.flush()
        except TimeoutError as exc:
            self.close_connection = True
            self._record_transport_issue_from_exception("timeout", exc)
            self.log_error("Request timed out: %r", exc)
            return
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            self.close_connection = True
            self._record_transport_issue_from_exception("error", exc)
            return
        except Exception as exc:
            self._record_transport_issue_from_exception("error", exc)
            raise

    def parse_request(self) -> bool:
        ok = super().parse_request()
        self._transport_requestline = getattr(self, "requestline", None)
        self._transport_method = getattr(self, "command", None)
        raw_path = getattr(self, "path", None)
        self._transport_path = urlsplit(raw_path).path if isinstance(raw_path, str) else None
        headers = getattr(self, "headers", None)
        if headers is not None:
            self._transport_content_length = headers.get("Content-Length")
            self._transport_request_id = headers.get("X-Llog-Request-Id")
        return ok

    def send_error(
        self,
        code: int,
        message: str | None = None,
        explain: str | None = None,
    ) -> None:
        self._transport_status = int(code)
        super().send_error(code, message, explain)

    def do_GET(self) -> None:
        path = self._request_path()
        started = time.perf_counter()
        status = HTTPStatus.INTERNAL_SERVER_ERROR
        self._set_transport_stage("do_get")
        try:
            if path == "/health":
                status = HTTPStatus.OK
                self._write_json(status, self.server.metrics.health_snapshot())  # type: ignore[attr-defined]
                return
            if path == "/metrics":
                status = HTTPStatus.OK
                self._write_metrics(status)
                return
            if path == "/metrics/prometheus":
                status = HTTPStatus.OK
                self._write_metrics_prometheus(status)
                return
            status = HTTPStatus.NOT_FOUND
            self._write_json(status, {"error": "not found"})
        finally:
            self._observe_http_request("GET", path, status, time.perf_counter() - started)

    def do_POST(self) -> None:
        path = self._request_path()
        started = time.perf_counter()
        started_at_ms = int(time.time() * 1000)
        status = HTTPStatus.INTERNAL_SERVER_ERROR
        inflight_tracked = False
        request_id = self.headers.get("X-Llog-Request-Id") or (
            f"{getattr(self.server, 'broker_id', 'broker')}-{time.time_ns()}-"
            f"{threading.get_ident()}"
        )
        self._transport_request_id = request_id
        self._transport_method = "POST"
        self._transport_path = path
        self._transport_content_length = self.headers.get("Content-Length")
        stage_durations: dict[str, float] = {}
        response_payload: dict[str, Any] | None = None
        request_summary: dict[str, Any] = {
            "content_length": self.headers.get("Content-Length"),
            "topic_partition_count": 0,
            "record_count": 0,
            "payload_bytes": 0,
        }
        error_type: str | None = None
        error_message: str | None = None
        try:
            produce_service = getattr(self.server, "produce_service", None)
            consume_service = getattr(self.server, "consume_service", None)
            if path == "/produce" and produce_service is None:
                status = HTTPStatus.NOT_FOUND
                self._transport_status = int(status)
                self._write_json(status, {"error": "not found"})
                return
            if path == "/consume" and consume_service is None:
                status = HTTPStatus.NOT_FOUND
                self._transport_status = int(status)
                self._write_json(status, {"error": "not found"})
                return
            if path not in ("/produce", "/consume"):
                status = HTTPStatus.NOT_FOUND
                self._transport_status = int(status)
                self._write_json(status, {"error": "not found"})
                return

            self.server.metrics.inc_inflight_requests()  # type: ignore[attr-defined]
            inflight_tracked = True
            if path == "/consume":
                (
                    status,
                    request_summary,
                    response_payload,
                    error_type,
                    error_message,
                ) = self._handle_consume(consume_service, stage_durations)
                return
            try:
                self._set_transport_stage("read_body")
                read_started = time.perf_counter()
                raw_body = self._read_body_bytes()
                stage_durations["read_body"] = time.perf_counter() - read_started
                self._set_transport_stage("json_decode")
                decode_started = time.perf_counter()
                payload = self._decode_json_body(raw_body)
                stage_durations["json_decode"] = time.perf_counter() - decode_started
                self._set_transport_stage("parse_batches")
                parse_started = time.perf_counter()
                batches = parse_produce_request(payload)
                stage_durations["parse_batches"] = time.perf_counter() - parse_started
                request_summary = _summarize_batches(
                    batches,
                    content_length=self.headers.get("Content-Length"),
                )
            except RequestValidationError as exc:
                error_type = type(exc).__name__
                error_message = str(exc)
                self.server.metrics.observe_malformed_request()  # type: ignore[attr-defined]
                status = HTTPStatus.BAD_REQUEST
                response_payload = {"error": str(exc)}
                self._write_traced_json(status, response_payload, stage_durations)
                return

            self._set_transport_stage("produce")
            produce_started = time.perf_counter()
            response = produce_service.produce(
                batches,
                stage_durations=stage_durations,
            )
            stage_durations["produce_total"] = time.perf_counter() - produce_started
            status = _response_status(response)
            if status == HTTPStatus.CONFLICT:
                _log_conflict_sample(response)
            response_payload = response
            self._write_traced_json(status, response, stage_durations)
        except Exception as exc:
            error_type = type(exc).__name__
            error_message = str(exc)
            raise
        finally:
            if inflight_tracked:
                self.server.metrics.dec_inflight_requests()  # type: ignore[attr-defined]
            duration_seconds = time.perf_counter() - started
            stage_durations["request_total"] = duration_seconds
            self._observe_http_request("POST", path, status, duration_seconds)
            if path in ("/produce", "/consume"):
                self._observe_request_stages(status, stage_durations)
                self._write_request_trace(
                    request_id=request_id,
                    started_at_ms=started_at_ms,
                    path=path,
                    status=status,
                    duration_seconds=duration_seconds,
                    stages=stage_durations,
                    request_summary=request_summary,
                    response_payload=response_payload,
                    error_type=error_type,
                    error_message=error_message,
                )

    def _handle_consume(
        self,
        consume_service: BrokerConsumeService,
        stage_durations: dict[str, float],
    ) -> tuple[HTTPStatus, dict[str, Any], dict[str, Any] | None, str | None, str | None]:
        request_summary: dict[str, Any] = {
            "content_length": self.headers.get("Content-Length"),
            "topic_partition_count": 0,
            "min_fetch_offset": None,
            "max_fetch_offset": None,
            "total_partition_max_bytes": 0,
            "max_wait_ms": 0,
            "min_bytes": 0,
            "max_bytes": 0,
        }
        try:
            self._set_transport_stage("read_body")
            read_started = time.perf_counter()
            raw_body = self._read_body_bytes()
            stage_durations["read_body"] = time.perf_counter() - read_started
            self._set_transport_stage("json_decode")
            decode_started = time.perf_counter()
            payload = self._decode_json_body(raw_body)
            stage_durations["json_decode"] = time.perf_counter() - decode_started
            self._set_transport_stage("parse_consume")
            parse_started = time.perf_counter()
            request = parse_consume_request(payload)
            stage_durations["parse_consume"] = time.perf_counter() - parse_started
            request_summary = _summarize_consume_request(
                request,
                content_length=self.headers.get("Content-Length"),
            )
        except (RequestValidationError, ConsumeRequestValidationError) as exc:
            self.server.metrics.observe_malformed_request()  # type: ignore[attr-defined]
            status = HTTPStatus.BAD_REQUEST
            response_payload = {"error": str(exc)}
            self._write_traced_json(status, response_payload, stage_durations)
            return status, request_summary, response_payload, type(exc).__name__, str(exc)

        self._set_transport_stage("consume")
        consume_started = time.perf_counter()
        try:
            response = consume_service.consume(request)
        except ConsumeBackpressureRejected as exc:
            stage_durations["consume_total"] = time.perf_counter() - consume_started
            status = HTTPStatus.SERVICE_UNAVAILABLE
            response_payload = {"error": str(exc)}
            self._write_traced_json(status, response_payload, stage_durations)
            return status, request_summary, response_payload, type(exc).__name__, str(exc)
        stage_durations["consume_total"] = time.perf_counter() - consume_started
        status = HTTPStatus.OK
        self._write_traced_json(status, response, stage_durations)
        return status, request_summary, response, None, None

    def _request_path(self) -> str:
        return urlsplit(self.path).path

    def _read_body_bytes(self) -> bytes:
        content_length_header = self.headers.get("Content-Length")
        if content_length_header is None:
            raise RequestValidationError("Content-Length header is required")

        try:
            content_length = int(content_length_header)
        except ValueError as exc:
            raise RequestValidationError("Content-Length header must be an integer") from exc

        if content_length <= 0:
            raise RequestValidationError("request body must not be empty")

        self._transport_body_bytes_expected = content_length
        body = self.rfile.read(content_length)
        self._transport_body_bytes_read = len(body)
        return body

    def _decode_json_body(self, raw_body: bytes) -> Any:
        try:
            return json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RequestValidationError("request body must be valid UTF-8 JSON") from exc

    def _write_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = self._encode_json_body(payload)
        self._write_json_body(status, body)

    def _write_traced_json(
        self,
        status: HTTPStatus,
        payload: dict[str, Any],
        stage_durations: dict[str, float],
    ) -> None:
        self._transport_status = int(status)
        self._set_transport_stage("response_encode")
        encode_started = time.perf_counter()
        body = self._encode_json_body(payload)
        stage_durations["response_encode"] = time.perf_counter() - encode_started
        self._set_transport_stage("response_write")
        write_started = time.perf_counter()
        self._write_json_body(status, body)
        stage_durations["response_write"] = time.perf_counter() - write_started

    @staticmethod
    def _encode_json_body(payload: dict[str, Any]) -> bytes:
        return json.dumps(payload, separators=(",", ":")).encode("utf-8")

    def _write_json_body(self, status: HTTPStatus, body: bytes) -> None:
        self._transport_status = int(status)
        self._transport_response_bytes = len(body)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _write_metrics(self, status: HTTPStatus) -> None:
        self.server.s3_bucket_usage_refresher.schedule_refresh_if_stale()  # type: ignore[attr-defined]
        body = self.server.metrics.render_latest()  # type: ignore[attr-defined]
        self.send_response(status)
        self.send_header("Content-Type", LeaderlessLogMetrics.CONTENT_TYPE)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _write_metrics_prometheus(self, status: HTTPStatus) -> None:
        self.server.s3_bucket_usage_refresher.schedule_refresh_if_stale()  # type: ignore[attr-defined]
        body = self.server.metrics.render_prometheus()  # type: ignore[attr-defined]
        self.send_response(status)
        self.send_header("Content-Type", LeaderlessLogMetrics.PROMETHEUS_CONTENT_TYPE)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _observe_http_request(
        self,
        method: str,
        path: str,
        status: HTTPStatus,
        duration_seconds: float,
    ) -> None:
        self.server.metrics.observe_http_request(  # type: ignore[attr-defined]
            method=method,
            path=path,
            status=int(status),
            duration_seconds=duration_seconds,
        )

    def _observe_request_stages(
        self,
        status: HTTPStatus,
        stage_durations: dict[str, float],
    ) -> None:
        result = _request_stage_result(status)
        for stage, duration_seconds in stage_durations.items():
            self.server.metrics.observe_http_request_stage(  # type: ignore[attr-defined]
                stage=stage,
                result=result,
                duration_seconds=duration_seconds,
            )

    def _write_request_trace(
        self,
        *,
        request_id: str,
        started_at_ms: int,
        path: str,
        status: HTTPStatus,
        duration_seconds: float,
        stages: dict[str, float],
        request_summary: dict[str, Any],
        response_payload: dict[str, Any] | None,
        error_type: str | None,
        error_message: str | None,
    ) -> None:
        tracer = self.server.request_tracer  # type: ignore[attr-defined]
        if tracer is None:
            return
        response_summary = _summarize_trace_response(path, response_payload)
        payload: dict[str, Any] = {
            "request_id": request_id,
            "broker_id": self.server.broker_id,  # type: ignore[attr-defined]
            "method": "POST",
            "path": path,
            "status": int(status),
            "result": _request_stage_result(status),
            "started_at_ms": started_at_ms,
            "duration_seconds": duration_seconds,
            "stages": dict(sorted(stages.items())),
            "request": request_summary,
            "response": response_summary,
        }
        if error_type is not None:
            payload["error_type"] = error_type
        if error_message is not None:
            payload["error"] = error_message
        try:
            tracer.write(payload)
        except Exception as exc:  # pragma: no cover - tracing must not affect requests
            sys.stderr.write(f"REQUEST_TRACE_WRITE_FAILED error={exc!r}\n")
            sys.stderr.flush()

    def _reset_transport_request_state(self) -> None:
        self._transport_request_started_at_ms = int(time.time() * 1000)
        self._transport_request_started_monotonic = time.perf_counter()
        self._transport_stage = "read_requestline"
        self._transport_trace_written = False
        self._transport_method: str | None = None
        self._transport_path: str | None = None
        self._transport_requestline: str | None = None
        self._transport_request_id: str | None = None
        self._transport_content_length: str | None = None
        self._transport_body_bytes_expected: int | None = None
        self._transport_body_bytes_read: int | None = None
        self._transport_response_bytes: int | None = None
        self._transport_status: int | None = None

    def _set_transport_stage(self, stage: str) -> None:
        self._transport_stage = stage

    def _record_transport_issue_from_exception(self, result: str, exc: BaseException) -> None:
        self._record_transport_issue(
            stage=self._transport_stage,
            result=result,
            error_kind=_classify_transport_exception(exc),
            error_type=type(exc).__name__,
            error_message=str(exc),
            exc=exc,
        )

    def _record_transport_issue(
        self,
        *,
        stage: str,
        result: str,
        error_kind: str,
        error_type: str,
        error_message: str,
        exc: BaseException | None = None,
    ) -> None:
        if self._transport_trace_written:
            return
        self._transport_trace_written = True
        self.server.metrics.observe_http_transport_error(  # type: ignore[attr-defined]
            stage=stage,
            error_kind=error_kind,
            error_type=error_type,
        )
        tracer = self.server.transport_tracer  # type: ignore[attr-defined]
        if tracer is None:
            return
        payload: dict[str, Any] = {
            "broker_id": self.server.broker_id,  # type: ignore[attr-defined]
            "result": result,
            "stage": stage,
            "error_kind": error_kind,
            "error_type": error_type,
            "error": error_message,
            "started_at_ms": self._transport_request_started_at_ms,
            "ended_at_ms": int(time.time() * 1000),
            "duration_seconds": time.perf_counter() - self._transport_request_started_monotonic,
            "thread_id": threading.get_ident(),
            "method": self._transport_method,
            "path": self._transport_path,
            "requestline": self._transport_requestline,
            "request_id": self._transport_request_id,
            "content_length": self._transport_content_length,
            "body_bytes_expected": self._transport_body_bytes_expected,
            "body_bytes_read": self._transport_body_bytes_read,
            "response_bytes": self._transport_response_bytes,
            "status": self._transport_status,
            "close_connection": self.close_connection,
        }
        if self._connection_info is not None:
            payload.update(
                connection_id=self._connection_info.connection_id,
                accepted_at_ms=self._connection_info.accepted_at_ms,
                client={
                    "host": self._connection_info.client_host,
                    "port": self._connection_info.client_port,
                },
                server={
                    "host": self._connection_info.server_host,
                    "port": self._connection_info.server_port,
                },
            )
        if isinstance(exc, OSError):
            payload["errno"] = exc.errno
        so_error = _socket_so_error(self.connection)
        if so_error is not None:
            payload["socket_so_error"] = so_error
        try:
            tracer.write(payload)
        except Exception as write_exc:  # pragma: no cover - tracing must not affect requests
            sys.stderr.write(f"TRANSPORT_TRACE_WRITE_FAILED error={write_exc!r}\n")
            sys.stderr.flush()


def build_writer_from_env(
    metrics: LeaderlessLogMetrics | None = None,
    tail_cache: TailCacheWriter | None = None,
) -> BatchWriter:
    from .leaderless_log_writer import BatchingProducer, LeaderlessLogWriter

    return BatchingProducer.from_env(
        LeaderlessLogWriter.from_env(metrics=metrics),
        metrics=metrics,
        tail_cache=tail_cache,
    )


def build_reader_from_env(metrics: LeaderlessLogMetrics | None = None):
    from .leaderless_log_reader import LeaderlessLogReader

    return LeaderlessLogReader.from_env(metrics=metrics)


def resolve_broker_roles(value: str | None) -> tuple[str, ...]:
    if value is None or value.strip() == "":
        value = "both"
    value = value.strip().lower()
    if value not in VALID_BROKER_ROLES:
        raise ValueError(
            f"invalid broker role {value!r}; expected one of {VALID_BROKER_ROLES}"
        )
    if value == "both":
        return ("write", "read")
    return (value,)


def _optional_positive_int_from_env(name: str) -> int | None:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return None
    parsed = int(value)
    if parsed <= 0:
        raise ValueError(f"{name} must be greater than 0")
    return parsed


def _observe_s3_bucket_usage_refresh(
    metrics: LeaderlessLogMetrics,
    result: S3BucketUsageRefreshResult,
) -> None:
    if not result.refreshed or result.refreshed_at_ms is None or result.success is None:
        return
    snapshot = result.snapshot
    metrics.observe_s3_bucket_usage_refresh(
        refreshed_at_ms=result.refreshed_at_ms,
        success=result.success,
        object_count=None if snapshot is None else snapshot.object_count,
        stored_bytes=None if snapshot is None else snapshot.stored_bytes,
        error=result.error,
    )


_CONFLICT_LOG_COUNTS: dict[str, int] = {}
_CONFLICT_LOG_LIMIT = 20


def _log_conflict_sample(response: dict[str, Any]) -> None:
    for result in response.get("results", []):
        if result.get("ok"):
            continue
        et = str(result.get("error_type") or "Unknown")
        count = _CONFLICT_LOG_COUNTS.get(et, 0)
        if count >= _CONFLICT_LOG_LIMIT:
            continue
        _CONFLICT_LOG_COUNTS[et] = count + 1
        sys.stderr.write(
            f"CONFLICT_SAMPLE error_type={et} topic={result.get('topic')!r} "
            f"partition={result.get('partition')} error={result.get('error')!r}\n"
        )
        sys.stderr.flush()


def _response_status(response: dict[str, Any]) -> HTTPStatus:
    if response["error_count"] == 0:
        return HTTPStatus.OK
    results = response.get("results", [])
    if results and all(
        (not result.get("ok")) and result.get("error_type") == "BackPressureRejected"
        for result in results
    ):
        return HTTPStatus.SERVICE_UNAVAILABLE
    return HTTPStatus.CONFLICT


def _request_stage_result(status: HTTPStatus) -> str:
    if 200 <= int(status) < 300:
        return "success"
    if status == HTTPStatus.BAD_REQUEST:
        return "bad_request"
    if status == HTTPStatus.CONFLICT:
        return "conflict"
    if status == HTTPStatus.SERVICE_UNAVAILABLE:
        return "service_unavailable"
    if status == HTTPStatus.NOT_FOUND:
        return "not_found"
    return "error"


def _address_host_port(address: Any) -> tuple[str | None, int | None]:
    if isinstance(address, tuple) and len(address) >= 2:
        host = address[0]
        port = address[1]
        return (
            host if isinstance(host, str) else None,
            port if isinstance(port, int) else None,
        )
    return None, None


def _socket_so_error(conn: socket.socket) -> int | None:
    try:
        return int(conn.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR))
    except OSError:
        return None


def _classify_transport_exception(exc: BaseException) -> str:
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, BrokenPipeError):
        return "broken_pipe"
    if isinstance(exc, ConnectionResetError):
        return "connection_reset"
    if isinstance(exc, ConnectionAbortedError):
        return "connection_aborted"
    if isinstance(exc, OSError):
        return "os_error"
    return type(exc).__name__.lower()


def _summarize_batches(
    batches: list[ProduceBatch],
    *,
    content_length: str | None,
) -> dict[str, Any]:
    return {
        "content_length": content_length,
        "topic_partition_count": len(batches),
        "record_count": sum(len(batch.records) for batch in batches),
        "payload_bytes": sum(sum(len(record) for record in batch.records) for batch in batches),
    }


def _summarize_consume_request(
    request: ConsumeRequest,
    *,
    content_length: str | None,
) -> dict[str, Any]:
    fetch_offsets = [batch.fetch_offset for batch in request.batches]
    partition_max_bytes = [batch.partition_max_bytes for batch in request.batches]
    return {
        "content_length": content_length,
        "topic_partition_count": len(request.batches),
        "min_fetch_offset": min(fetch_offsets) if fetch_offsets else None,
        "max_fetch_offset": max(fetch_offsets) if fetch_offsets else None,
        "min_partition_max_bytes": min(partition_max_bytes) if partition_max_bytes else None,
        "max_partition_max_bytes": max(partition_max_bytes) if partition_max_bytes else None,
        "total_partition_max_bytes": sum(partition_max_bytes),
        "max_wait_ms": request.max_wait_ms,
        "min_bytes": request.min_bytes,
        "max_bytes": request.max_bytes,
        "topic_partitions": [
            {
                "topic": batch.topic,
                "partition": batch.partition,
                "fetch_offset": batch.fetch_offset,
                "partition_max_bytes": batch.partition_max_bytes,
            }
            for batch in request.batches
        ],
    }


def _summarize_trace_response(
    path: str,
    response_payload: dict[str, Any] | None,
) -> dict[str, Any]:
    if response_payload is None:
        return {}
    if path == "/consume":
        return _summarize_consume_trace_response(response_payload)

    summary: dict[str, Any] = {}
    for key in ("success_count", "error_count"):
        value = response_payload.get(key)
        if value is not None:
            summary[key] = value
    return summary


def _summarize_consume_trace_response(response_payload: dict[str, Any]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for key in ("success_count", "error_count"):
        value = response_payload.get(key)
        if value is not None:
            summary[key] = value

    raw_results = response_payload.get("results")
    if not isinstance(raw_results, list):
        return summary

    ok_partition_count = 0
    error_partition_count = 0
    empty_partition_count = 0
    returned_record_count = 0
    returned_bytes = 0
    error_types: dict[str, int] = {}
    partitions: list[dict[str, Any]] = []

    for raw_result in raw_results:
        if not isinstance(raw_result, dict):
            continue
        ok = raw_result.get("ok") is True
        record_count = raw_result.get("record_count")
        if isinstance(record_count, bool) or not isinstance(record_count, int):
            record_count = 0

        if ok:
            ok_partition_count += 1
            if record_count == 0:
                empty_partition_count += 1
        else:
            error_partition_count += 1

        records = raw_result.get("records")
        if not isinstance(records, list):
            records = []
        partition_bytes = sum(
            _estimate_consume_record_bytes(record)
            for record in records
            if isinstance(record, dict)
        )
        returned_record_count += record_count
        returned_bytes += partition_bytes

        partition_summary: dict[str, Any] = {
            "topic": raw_result.get("topic"),
            "partition": raw_result.get("partition"),
            "ok": ok,
            "record_count": record_count,
            "returned_bytes": partition_bytes,
        }
        for field in (
            "high_watermark",
            "start_offset",
            "end_offset",
            "next_fetch_offset",
        ):
            value = raw_result.get(field)
            if value is not None:
                partition_summary[field] = value
        error_type = raw_result.get("error_type")
        if isinstance(error_type, str) and error_type:
            partition_summary["error_type"] = error_type
            error_types[error_type] = error_types.get(error_type, 0) + 1
        error_value = raw_result.get("error")
        if isinstance(error_value, str) and error_value:
            partition_summary["error"] = error_value
        partitions.append(partition_summary)

    summary.update(
        result_count=len(raw_results),
        ok_partition_count=ok_partition_count,
        error_partition_count=error_partition_count,
        empty_partition_count=empty_partition_count,
        returned_record_count=returned_record_count,
        returned_bytes=returned_bytes,
        error_types=error_types,
        partitions=partitions,
    )
    return summary


def _estimate_consume_record_bytes(record: dict[str, Any]) -> int:
    payload = record.get("payload")
    if isinstance(payload, str):
        return len(payload.encode("utf-8"))

    encoded = record.get("base64")
    if not isinstance(encoded, str) or encoded == "":
        return 0
    try:
        return len(base64.b64decode(encoded, validate=True))
    except binascii.Error:
        return 0


def _default_broker_id(host: str, port: int) -> str:
    return f"{host}:{port}"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Minimal HTTP broker for the leaderless log writer."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--broker-id")
    parser.add_argument(
        "--role",
        choices=VALID_BROKER_ROLES,
        default=None,
        help="Broker role: write, read, or both (default: both, override via LLOG_BROKER_ROLE).",
    )
    return parser.parse_args(argv)


def main() -> int:
    from .broker_runtime import configure_loadtest_metrics_from_env

    args = parse_args()
    metrics = LeaderlessLogMetrics()
    configure_loadtest_metrics_from_env(metrics)
    role_value = args.role or os.environ.get("LLOG_BROKER_ROLE")
    roles = resolve_broker_roles(role_value)

    writer = None
    produce_service = None
    consume_service = None
    reader = None
    tail_cache = build_tail_cache_from_env(enable_memory=set(roles) == {"write", "read"})
    if "write" in roles:
        writer = build_writer_from_env(metrics=metrics, tail_cache=tail_cache)
        produce_service = BrokerProduceService(
            writer,
            metrics=metrics,
        )
    if "read" in roles:
        reader = build_reader_from_env(metrics=metrics)
        consume_service = BrokerConsumeService.from_env(
            reader,
            metrics=metrics,
            tail_cache=tail_cache,
        )

    s3_bucket_usage_refresher = build_bucket_usage_refresher_from_env(
        result_callback=lambda result: _observe_s3_bucket_usage_refresh(metrics, result),
        operation_observer=lambda operation, result, duration_seconds: metrics.observe_s3_operation(
            operation=operation,
            result=result,
            duration_seconds=duration_seconds,
        ),
    )
    metrics.set_s3_bucket_usage_refresh_interval_seconds(
        s3_bucket_usage_refresher.refresh_interval_seconds
    )
    s3_bucket_usage_refresher.refresh_now()
    broker_id = args.broker_id or os.environ.get("LLOG_BROKER_ID") or _default_broker_id(
        args.host,
        args.port,
    )
    server = BrokerHTTPServer(
        (args.host, args.port),
        produce_service,
        consume_service=consume_service,
        roles=roles,
        metrics=metrics,
        broker_id=broker_id,
        s3_bucket_usage_refresher=s3_bucket_usage_refresher,
        request_trace_path=os.environ.get("LLOG_REQUEST_TRACE_PATH"),
        transport_trace_path=os.environ.get("LLOG_HTTP_TRANSPORT_TRACE_PATH"),
        request_queue_size=_optional_positive_int_from_env("LLOG_HTTP_REQUEST_QUEUE_SIZE"),
    )

    print(
        f"listening on http://{args.host}:{args.port} "
        f"broker_id={server.broker_id} roles={','.join(roles)}"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        if writer is not None:
            writer.close()
        if reader is not None:
            reader.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
