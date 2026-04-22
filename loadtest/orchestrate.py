from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import time
from typing import Callable, Iterable, Mapping, Sequence
from urllib import error as urllib_error
from urllib import request as urllib_request

from loadtest.precreate import PARTITION_MANIFEST_FILENAME
from loadtest.ports import (
    ReservedPort,
    release_port_reservations,
    reserve_tcp_ports,
)
from loadtest.processes import (
    ManagedProcess,
    ManagedProcessSpec,
    is_pid_running,
    shutdown_processes,
    start_managed_process,
    terminate_process_group_pid,
)
from loadtest.routing import ROUTING_MANIFEST_FILENAME, build_routing_manifest
from loadtest.scenario import BrokerLocalityMode, LoadTestScenario, OxiaMode

DEFAULT_RESULTS_DIR = Path("loadtest/results")
DEFAULT_BROKER_HOST = "127.0.0.1"
DEFAULT_FIRST_MINIO_PORT = 19_000
DEFAULT_FIRST_COORDINATOR_PORT = 19_020
DEFAULT_FIRST_DATASERVER_PORT = 19_040
DEFAULT_FIRST_COMPACTOR_PORT = 19_060
DEFAULT_FIRST_CONSUMER_PORT = 19_070
DEFAULT_FIRST_BROKER_PORT = 19_080
DEFAULT_FIRST_HAMMER_METRICS_PORT = 19_100
DEFAULT_MINIO_ROOT_USER = "minioadmin"
DEFAULT_MINIO_ROOT_PASSWORD = "minioadmin"
DEFAULT_MINIO_REGION = "us-east-1"
DEFAULT_MINIO_IMAGE = "quay.io/minio/minio"
DEFAULT_MINIO_CLIENT_IMAGE = "minio/mc"
DEFAULT_STARTUP_TIMEOUT_SECONDS = 60.0
DEFAULT_RUN_GRACE_SECONDS = 15.0
DEFAULT_LOOPBACK_PROMETHEUS_SYNC_SCRIPT = (
    Path.home() / "scripts" / "sync-loopback-prometheus-targets.py"
)
PROCESS_METADATA_FILENAME = "processes.json"
STACK_METADATA_FILENAME = "stack.json"
PRECREATE_LOG_FILENAME = "precreate.log"
HAMMER_LOG_FILENAME = "http-hammer.log"
CONSUME_HAMMER_LOG_FILENAME = "consume-hammer.log"
HAMMER_METRICS_EXPORTER_LOG_FILENAME = "hammer-metrics-exporter.log"
METRICS_COLLECTOR_LOG_FILENAME = "metrics-collector.log"
KERNEL_SAMPLER_LOG_FILENAME = "kernel-sampler.log"
KERNEL_NETSTAT_LOG_FILENAME = "kernel-netstat.jsonl"
IOSTAT_LOG_FILENAME = "iostat.log"
MINIO_PIDSTAT_LOG_FILENAME = "pidstat-minio.log"
MINIO_IO_SAMPLER_LOG_FILENAME = "minio-io-sampler.log"
MINIO_IO_SNAPSHOTS_FILENAME = "minio-io-snapshots.jsonl"
DEFAULT_HTTP_REQUEST_QUEUE_SIZE = "1024"
DEFAULT_TAIL_CACHE_RETENTION_SECONDS = 64
DEFAULT_TAIL_CACHE_MIN_BYTES = 512 * 1024 * 1024
DEFAULT_MINIO_TMPFS_ROOT = Path("/dev/shm/llog-tests")
DEFAULT_MINIO_TMPFS_HEADROOM_FACTOR = 1.5
PROMETHEUS_TARGET_SYNC_LOG_PREFIX = "prometheus-target-sync"
_LOADTEST_RUNTIME_MODULES = ("oxia", "boto3")
_DEFAULT_ENV_KEYS = {
    "HOME",
    "PATH",
}
_DEFAULT_ENV_PREFIXES = (
    "AWS_",
    "LLOG_",
    "MINIO_",
    "OXIA_",
)
_REDACTED_ENV_KEYS = frozenset(
    {
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "LLOG_S3_ACCESS_KEY_ID",
        "LLOG_S3_SECRET_ACCESS_KEY",
        "LLOG_S3_SESSION_TOKEN",
        "MINIO_ROOT_PASSWORD",
        "LLOG_LOADTEST_MINIO_ROOT_PASSWORD",
    }
)
_FALSEY_ENV_VALUES = frozenset({"", "0", "false", "no", "off"})


class LoadtestOrchestratorError(RuntimeError):
    """Raised when the local load-test stack cannot be prepared or started."""


def _env_enabled(name: str) -> bool:
    value = os.environ.get(name)
    if value is None:
        return False
    return value.strip().lower() not in _FALSEY_ENV_VALUES


def _optional_env_value(*names: str) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value is None:
            continue
        stripped = value.strip()
        if stripped:
            return stripped
    return None


def external_s3_enabled() -> bool:
    return _env_enabled("LLOG_LOADTEST_EXTERNAL_S3")


def _require_minio_bucket(scenario: LoadTestScenario) -> str:
    bucket = scenario.minio_bucket
    if isinstance(bucket, str):
        stripped = bucket.strip()
        if stripped:
            return stripped
    raise LoadtestOrchestratorError(
        "managed MinIO runs require scenario.minio_bucket to be set"
    )


def _external_s3_runtime_env() -> dict[str, str]:
    bucket = _optional_env_value("LLOG_S3_BUCKET")
    if bucket is None:
        raise LoadtestOrchestratorError(
            "LLOG_LOADTEST_EXTERNAL_S3 requires LLOG_S3_BUCKET to be set"
        )

    env = {
        "LLOG_S3_BUCKET": bucket,
        "LLOG_S3_REGION_NAME": _optional_env_value(
            "LLOG_S3_REGION_NAME",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
        )
        or DEFAULT_MINIO_REGION,
    }
    endpoint_url = _optional_env_value("LLOG_S3_ENDPOINT_URL")
    if endpoint_url is not None:
        env["LLOG_S3_ENDPOINT_URL"] = endpoint_url
    access_key_id = _optional_env_value("LLOG_S3_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID")
    if access_key_id is not None:
        env["LLOG_S3_ACCESS_KEY_ID"] = access_key_id
    secret_access_key = _optional_env_value(
        "LLOG_S3_SECRET_ACCESS_KEY",
        "AWS_SECRET_ACCESS_KEY",
    )
    if secret_access_key is not None:
        env["LLOG_S3_SECRET_ACCESS_KEY"] = secret_access_key
    session_token = _optional_env_value("LLOG_S3_SESSION_TOKEN", "AWS_SESSION_TOKEN")
    if session_token is not None:
        env["LLOG_S3_SESSION_TOKEN"] = session_token
    return env


def ensure_external_s3_bucket_accessible(
    repo_python: str | Path,
    repo_root: str | Path,
) -> None:
    script = """
import os

import boto3
from botocore.config import Config

bucket = os.environ["LLOG_S3_BUCKET"]
region_name = (
    os.environ.get("LLOG_S3_REGION_NAME")
    or os.environ.get("AWS_REGION")
    or os.environ.get("AWS_DEFAULT_REGION")
    or "us-east-1"
)

kwargs = {
    "region_name": region_name,
    "config": Config(s3={"addressing_style": "path"}),
}

endpoint_url = os.environ.get("LLOG_S3_ENDPOINT_URL")
if endpoint_url:
    kwargs["endpoint_url"] = endpoint_url

access_key_id = os.environ.get("LLOG_S3_ACCESS_KEY_ID") or os.environ.get("AWS_ACCESS_KEY_ID")
if access_key_id:
    kwargs["aws_access_key_id"] = access_key_id

secret_access_key = (
    os.environ.get("LLOG_S3_SECRET_ACCESS_KEY")
    or os.environ.get("AWS_SECRET_ACCESS_KEY")
)
if secret_access_key:
    kwargs["aws_secret_access_key"] = secret_access_key

session_token = os.environ.get("LLOG_S3_SESSION_TOKEN") or os.environ.get("AWS_SESSION_TOKEN")
if session_token:
    kwargs["aws_session_token"] = session_token

boto3.client("s3", **kwargs).head_bucket(Bucket=bucket)
"""
    env = dict(os.environ)
    env.update(_external_s3_runtime_env())
    completed = subprocess.run(
        [str(Path(repo_python)), "-c", script],
        cwd=str(Path(repo_root)),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        raise LoadtestOrchestratorError(
            "failed to validate external S3 bucket access: " + detail
        )


def resolve_loopback_prometheus_sync_script() -> Path | None:
    override = os.environ.get("LLOG_LOADTEST_PROMETHEUS_SYNC_SCRIPT")
    if override is not None:
        stripped = override.strip()
        if stripped.lower() in {"", "0", "false", "off", "none", "disabled"}:
            return None
        return Path(stripped)

    if DEFAULT_LOOPBACK_PROMETHEUS_SYNC_SCRIPT.exists():
        return DEFAULT_LOOPBACK_PROMETHEUS_SYNC_SCRIPT
    return None


def sync_loopback_prometheus_targets(
    run_dir: str | Path,
    *,
    reason: str,
    python_bin: str | Path | None = None,
) -> bool:
    script_path = resolve_loopback_prometheus_sync_script()
    if script_path is None:
        return False

    command = [
        str(Path(python_bin) if python_bin is not None else Path(sys.executable)),
        str(script_path),
    ]
    completed = subprocess.run(
        command,
        cwd=str(Path(run_dir)),
        capture_output=True,
        text=True,
        check=False,
    )
    log_slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", reason).strip("-") or "sync"
    log_path = (
        Path(run_dir)
        / "logs"
        / f"{PROMETHEUS_TARGET_SYNC_LOG_PREFIX}-{log_slug}.log"
    )
    log_path.parent.mkdir(parents=True, exist_ok=True)
    _write_subprocess_log(log_path, command=command, completed=completed)
    if completed.returncode != 0:
        print(
            f"warning: loopback Prometheus sync failed during {reason}; see {log_path}",
            file=sys.stderr,
            flush=True,
        )
    return completed.returncode == 0


def _resolve_python_bin_path(value: str | Path, *, repo_root: str | Path) -> Path:
    candidate = Path(value).expanduser()
    if candidate.is_absolute():
        return candidate
    return Path(repo_root).resolve() / candidate


def _cached_loadtest_binary(repo_root: str | Path, binary_name: str) -> Path | None:
    candidate = Path(repo_root).resolve() / ".cache" / "loadtest" / "bin" / binary_name
    return candidate if candidate.is_file() else None


@dataclass(frozen=True, slots=True)
class BrokerConfig:
    broker_id: str
    host: str
    port: int

    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def health_url(self) -> str:
        return f"http://{self.host}:{self.port}/health"

    def to_dict(self) -> dict[str, object]:
        return {
            "broker_id": self.broker_id,
            "host": self.host,
            "port": self.port,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "BrokerConfig":
        broker_id = payload.get("broker_id")
        host = payload.get("host")
        port = payload.get("port")
        if not isinstance(broker_id, str) or not broker_id:
            raise ValueError("broker_id must be a non-empty string")
        if not isinstance(host, str) or not host:
            raise ValueError("host must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or port < 1:
            raise ValueError("port must be a positive integer")
        return cls(broker_id=broker_id, host=host, port=port)


@dataclass(frozen=True, slots=True)
class MinioConfig:
    host: str
    api_port: int
    console_port: int
    root_user: str
    root_password: str
    data_dir: Path

    def endpoint_url(self) -> str:
        return f"http://{self.host}:{self.api_port}"

    def live_url(self) -> str:
        return f"{self.endpoint_url()}/minio/health/live"

    def to_dict(self) -> dict[str, object]:
        return {
            "host": self.host,
            "api_port": self.api_port,
            "console_port": self.console_port,
            "endpoint_url": self.endpoint_url(),
            "root_user": self.root_user,
            "root_password": self.root_password,
            "data_dir": str(self.data_dir),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "MinioConfig":
        host = payload.get("host")
        api_port = payload.get("api_port")
        console_port = payload.get("console_port")
        root_user = payload.get("root_user")
        root_password = payload.get("root_password")
        data_dir = payload.get("data_dir")
        if not isinstance(host, str) or not host:
            raise ValueError("MinIO host must be a non-empty string")
        if isinstance(api_port, bool) or not isinstance(api_port, int) or api_port < 1:
            raise ValueError("MinIO api_port must be a positive integer")
        if isinstance(console_port, bool) or not isinstance(console_port, int) or console_port < 1:
            raise ValueError("MinIO console_port must be a positive integer")
        if not isinstance(root_user, str) or not root_user:
            raise ValueError("MinIO root_user must be a non-empty string")
        if not isinstance(root_password, str) or not root_password:
            raise ValueError("MinIO root_password must be a non-empty string")
        if not isinstance(data_dir, str) or not data_dir:
            raise ValueError("MinIO data_dir must be a non-empty string")
        return cls(
            host=host,
            api_port=api_port,
            console_port=console_port,
            root_user=root_user,
            root_password=root_password,
            data_dir=Path(data_dir),
        )


@dataclass(frozen=True, slots=True)
class CompactorConfig:
    index: int
    host: str
    port: int
    compactor_id: str
    workers: int

    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def health_url(self) -> str:
        return f"http://{self.host}:{self.port}/health"

    def to_dict(self) -> dict[str, object]:
        return {
            "index": self.index,
            "host": self.host,
            "port": self.port,
            "compactor_id": self.compactor_id,
            "workers": self.workers,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "CompactorConfig":
        index = payload.get("index")
        host = payload.get("host")
        port = payload.get("port")
        compactor_id = payload.get("compactor_id")
        workers = payload.get("workers")
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise ValueError("compactor index must be >= 0")
        if not isinstance(host, str) or not host:
            raise ValueError("compactor host must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or port < 1:
            raise ValueError("compactor port must be a positive integer")
        if not isinstance(compactor_id, str) or not compactor_id:
            raise ValueError("compactor_id must be a non-empty string")
        if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
            raise ValueError("compactor workers must be a positive integer")
        return cls(
            index=index,
            host=host,
            port=port,
            compactor_id=compactor_id,
            workers=workers,
        )


@dataclass(frozen=True, slots=True)
class ConsumerConfig:
    index: int
    host: str
    port: int
    consumer_id: str
    paired_broker_id: str | None = None

    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def health_url(self) -> str:
        return f"http://{self.host}:{self.port}/health"

    def to_dict(self) -> dict[str, object]:
        return {
            "index": self.index,
            "host": self.host,
            "port": self.port,
            "consumer_id": self.consumer_id,
            "paired_broker_id": self.paired_broker_id,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "ConsumerConfig":
        index = payload.get("index")
        host = payload.get("host")
        port = payload.get("port")
        consumer_id = payload.get("consumer_id")
        paired_broker_id = payload.get("paired_broker_id")
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise ValueError("consumer index must be >= 0")
        if not isinstance(host, str) or not host:
            raise ValueError("consumer host must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or port < 1:
            raise ValueError("consumer port must be a positive integer")
        if not isinstance(consumer_id, str) or not consumer_id:
            raise ValueError("consumer_id must be a non-empty string")
        if paired_broker_id is not None and (
            not isinstance(paired_broker_id, str) or not paired_broker_id
        ):
            raise ValueError("paired_broker_id must be a non-empty string when present")
        return cls(
            index=index,
            host=host,
            port=port,
            consumer_id=consumer_id,
            paired_broker_id=paired_broker_id,
        )


@dataclass(frozen=True, slots=True)
class HammerMetricsExporterConfig:
    host: str
    port: int

    @property
    def target_id(self) -> str:
        return "loadtest-hammer"

    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def health_url(self) -> str:
        return f"http://{self.host}:{self.port}/health"

    def to_dict(self) -> dict[str, object]:
        return {
            "host": self.host,
            "port": self.port,
            "target_id": self.target_id,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "HammerMetricsExporterConfig":
        host = payload.get("host")
        port = payload.get("port")
        if not isinstance(host, str) or not host:
            raise ValueError("hammer metrics exporter host must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or port < 1:
            raise ValueError("hammer metrics exporter port must be a positive integer")
        return cls(host=host, port=port)


@dataclass(frozen=True, slots=True)
class OxiaCoordinatorConfig:
    host: str
    internal_port: int
    admin_port: int
    metrics_port: int
    config_path: Path
    cluster_config_path: Path
    metadata_path: Path

    def internal_address(self) -> str:
        return f"{self.host}:{self.internal_port}"

    def admin_address(self) -> str:
        return f"{self.host}:{self.admin_port}"

    def metrics_address(self) -> str:
        return f"{self.host}:{self.metrics_port}"

    def to_dict(self) -> dict[str, object]:
        return {
            "host": self.host,
            "internal_port": self.internal_port,
            "admin_port": self.admin_port,
            "metrics_port": self.metrics_port,
            "config_path": str(self.config_path),
            "cluster_config_path": str(self.cluster_config_path),
            "metadata_path": str(self.metadata_path),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "OxiaCoordinatorConfig":
        host = payload.get("host")
        internal_port = payload.get("internal_port")
        admin_port = payload.get("admin_port")
        metrics_port = payload.get("metrics_port")
        config_path = payload.get("config_path")
        cluster_config_path = payload.get("cluster_config_path")
        metadata_path = payload.get("metadata_path")
        if not isinstance(host, str) or not host:
            raise ValueError("Oxia coordinator host must be a non-empty string")
        numeric_fields = {
            "internal_port": internal_port,
            "admin_port": admin_port,
            "metrics_port": metrics_port,
        }
        for field_name, value in numeric_fields.items():
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"Oxia coordinator {field_name} must be a positive integer")
        if not isinstance(config_path, str) or not config_path:
            raise ValueError("Oxia coordinator config_path must be a non-empty string")
        if not isinstance(cluster_config_path, str) or not cluster_config_path:
            raise ValueError("Oxia coordinator cluster_config_path must be a non-empty string")
        if not isinstance(metadata_path, str) or not metadata_path:
            raise ValueError("Oxia coordinator metadata_path must be a non-empty string")
        return cls(
            host=host,
            internal_port=internal_port,
            admin_port=admin_port,
            metrics_port=metrics_port,
            config_path=Path(config_path),
            cluster_config_path=Path(cluster_config_path),
            metadata_path=Path(metadata_path),
        )


@dataclass(frozen=True, slots=True)
class OxiaDataServerConfig:
    index: int
    name: str
    host: str
    public_port: int
    internal_port: int
    metrics_port: int
    config_path: Path
    wal_dir: Path
    data_dir: Path

    def public_address(self) -> str:
        return f"{self.host}:{self.public_port}"

    def internal_address(self) -> str:
        return f"{self.host}:{self.internal_port}"

    def metrics_address(self) -> str:
        return f"{self.host}:{self.metrics_port}"

    def to_dict(self) -> dict[str, object]:
        return {
            "index": self.index,
            "name": self.name,
            "host": self.host,
            "public_port": self.public_port,
            "internal_port": self.internal_port,
            "metrics_port": self.metrics_port,
            "config_path": str(self.config_path),
            "wal_dir": str(self.wal_dir),
            "data_dir": str(self.data_dir),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "OxiaDataServerConfig":
        required_str_fields = {
            "name": payload.get("name"),
            "host": payload.get("host"),
            "config_path": payload.get("config_path"),
            "wal_dir": payload.get("wal_dir"),
            "data_dir": payload.get("data_dir"),
        }
        for field_name, value in required_str_fields.items():
            if not isinstance(value, str) or not value:
                raise ValueError(f"Oxia dataserver {field_name} must be a non-empty string")
        numeric_fields = {
            "index": payload.get("index"),
            "public_port": payload.get("public_port"),
            "internal_port": payload.get("internal_port"),
            "metrics_port": payload.get("metrics_port"),
        }
        for field_name, value in numeric_fields.items():
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"Oxia dataserver {field_name} must be >= 0")
        return cls(
            index=numeric_fields["index"],
            name=required_str_fields["name"],
            host=required_str_fields["host"],
            public_port=numeric_fields["public_port"],
            internal_port=numeric_fields["internal_port"],
            metrics_port=numeric_fields["metrics_port"],
            config_path=Path(required_str_fields["config_path"]),
            wal_dir=Path(required_str_fields["wal_dir"]),
            data_dir=Path(required_str_fields["data_dir"]),
        )


@dataclass(frozen=True, slots=True)
class OxiaLayout:
    mode: str
    namespace: str
    service_address: str
    coordinator: OxiaCoordinatorConfig | None
    data_servers: list[OxiaDataServerConfig]
    standalone_shard_count: int | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "mode": self.mode,
            "namespace": self.namespace,
            "service_address": self.service_address,
            "coordinator": None if self.coordinator is None else self.coordinator.to_dict(),
            "data_servers": [server.to_dict() for server in self.data_servers],
            "standalone_shard_count": self.standalone_shard_count,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "OxiaLayout":
        mode = payload.get("mode")
        namespace = payload.get("namespace")
        service_address = payload.get("service_address")
        if not isinstance(mode, str) or not mode:
            raise ValueError("Oxia layout mode must be a non-empty string")
        if not isinstance(namespace, str) or not namespace:
            raise ValueError("Oxia layout namespace must be a non-empty string")
        if not isinstance(service_address, str) or not service_address:
            raise ValueError("Oxia layout service_address must be a non-empty string")
        coordinator_payload = payload.get("coordinator")
        data_servers_payload = payload.get("data_servers")
        standalone_shard_count = payload.get("standalone_shard_count")
        if coordinator_payload is not None and not isinstance(coordinator_payload, dict):
            raise ValueError("Oxia layout coordinator must be an object or null")
        if not isinstance(data_servers_payload, list):
            raise ValueError("Oxia layout data_servers must be a list")
        if (
            standalone_shard_count is not None
            and (isinstance(standalone_shard_count, bool) or not isinstance(standalone_shard_count, int))
        ):
            raise ValueError("Oxia layout standalone_shard_count must be an integer or null")
        return cls(
            mode=mode,
            namespace=namespace,
            service_address=service_address,
            coordinator=None
            if coordinator_payload is None
            else OxiaCoordinatorConfig.from_dict(coordinator_payload),
            data_servers=[_oxia_data_server_from_payload(item) for item in data_servers_payload],
            standalone_shard_count=standalone_shard_count,
        )


@dataclass(frozen=True, slots=True)
class StackResources:
    run_dir: Path
    repo_root: Path
    repo_python: Path
    brokers: list[BrokerConfig]
    minio: MinioConfig
    consumers: list[ConsumerConfig]
    compactors: list[CompactorConfig]
    hammer_metrics_exporter: HammerMetricsExporterConfig | None
    oxia: OxiaLayout

    def to_dict(self) -> dict[str, object]:
        return {
            "run_dir": str(self.run_dir),
            "repo_root": str(self.repo_root),
            "repo_python": str(self.repo_python),
            "brokers": [broker.to_dict() for broker in self.brokers],
            "minio": self.minio.to_dict(),
            "consumers": [consumer.to_dict() for consumer in self.consumers],
            "compactors": [compactor.to_dict() for compactor in self.compactors],
            "hammer_metrics_exporter": None
            if self.hammer_metrics_exporter is None
            else self.hammer_metrics_exporter.to_dict(),
            "oxia": self.oxia.to_dict(),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "StackResources":
        run_dir = payload.get("run_dir")
        repo_root = payload.get("repo_root")
        repo_python = payload.get("repo_python")
        brokers = payload.get("brokers")
        minio = payload.get("minio")
        consumers = payload.get("consumers")
        compactors = payload.get("compactors")
        legacy_compactor = payload.get("compactor")
        hammer_metrics_exporter = payload.get("hammer_metrics_exporter")
        oxia = payload.get("oxia")
        if not isinstance(run_dir, str) or not run_dir:
            raise ValueError("stack run_dir must be a non-empty string")
        if not isinstance(repo_root, str) or not repo_root:
            raise ValueError("stack repo_root must be a non-empty string")
        if not isinstance(repo_python, str) or not repo_python:
            raise ValueError("stack repo_python must be a non-empty string")
        if not isinstance(brokers, list):
            raise ValueError("stack brokers must be a list")
        if not isinstance(minio, dict):
            raise ValueError("stack minio must be an object")
        if consumers is None:
            consumers_payload: list[object] = []
        elif not isinstance(consumers, list):
            raise ValueError("stack consumers must be a list")
        else:
            consumers_payload = consumers
        if compactors is None:
            if legacy_compactor is None:
                compactors_payload: list[object] = []
            elif not isinstance(legacy_compactor, dict):
                raise ValueError("stack compactor must be an object or null")
            else:
                compactors_payload = [legacy_compactor]
        elif not isinstance(compactors, list):
            raise ValueError("stack compactors must be a list")
        else:
            compactors_payload = compactors
        if hammer_metrics_exporter is not None and not isinstance(hammer_metrics_exporter, dict):
            raise ValueError("stack hammer_metrics_exporter must be an object or null")
        if not isinstance(oxia, dict):
            raise ValueError("stack oxia must be an object")
        return cls(
            run_dir=Path(run_dir),
            repo_root=Path(repo_root),
            repo_python=_resolve_python_bin_path(repo_python, repo_root=repo_root),
            brokers=[_broker_from_payload(item) for item in brokers],
            minio=MinioConfig.from_dict(minio),
            consumers=[_consumer_from_payload(item) for item in consumers_payload],
            compactors=[_compactor_from_payload(item) for item in compactors_payload],
            hammer_metrics_exporter=None
            if hammer_metrics_exporter is None
            else _hammer_metrics_exporter_from_payload(hammer_metrics_exporter),
            oxia=OxiaLayout.from_dict(oxia),
        )


def broker_id_for_index(index: int) -> str:
    if index < 0:
        raise ValueError("index must be >= 0")
    return f"broker-{index:03d}"


def consumer_id_for_index(index: int) -> str:
    if index < 0:
        raise ValueError("index must be >= 0")
    return f"consumer-{index:03d}"


def build_broker_configs(*, host: str, ports: Sequence[int]) -> list[BrokerConfig]:
    return [
        BrokerConfig(
            broker_id=broker_id_for_index(index),
            host=host,
            port=port,
        )
        for index, port in enumerate(ports)
    ]


def build_consumer_configs(
    *,
    host: str,
    ports: Sequence[int],
    paired_broker_ids: Sequence[str] | None = None,
) -> list[ConsumerConfig]:
    paired_brokers = list(paired_broker_ids or ())
    return [
        ConsumerConfig(
            index=index,
            host=host,
            port=port,
            consumer_id=consumer_id_for_index(index),
            paired_broker_id=(
                paired_brokers[index % len(paired_brokers)]
                if paired_brokers
                else None
            ),
        )
        for index, port in enumerate(ports)
    ]


def reserve_broker_ports(
    broker_count: int,
    *,
    host: str = DEFAULT_BROKER_HOST,
    first_port: int = DEFAULT_FIRST_BROKER_PORT,
) -> list[ReservedPort]:
    return reserve_tcp_ports(broker_count, host=host, start_port=first_port)


def create_run_id(
    scenario_name: str,
    *,
    now: datetime | None = None,
) -> str:
    current = now or datetime.now(timezone.utc)
    return f"{current.strftime('%Y%m%dT%H%M%SZ')}-{scenario_name}"


def prepare_run_directory(
    scenario: LoadTestScenario,
    *,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
) -> Path:
    resolved_run_id = run_id or create_run_id(scenario.scenario_name)
    run_dir = (Path(results_dir) / resolved_run_id).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "logs").mkdir(parents=True, exist_ok=True)
    scenario.write_json(run_dir / "resolved-config.json")
    return run_dir


def prepare_run_artifacts(
    scenario: LoadTestScenario,
    *,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
    broker_host: str = DEFAULT_BROKER_HOST,
    first_broker_port: int = DEFAULT_FIRST_BROKER_PORT,
    extra_environment_keys: Iterable[str] = (),
    repo_root: str | Path = ".",
) -> tuple[Path, list[BrokerConfig], list[ReservedPort]]:
    run_dir = prepare_run_directory(
        scenario,
        results_dir=results_dir,
        run_id=run_id,
    )

    reservations = reserve_broker_ports(
        scenario.broker_count,
        host=broker_host,
        first_port=first_broker_port,
    )
    brokers = build_broker_configs(
        host=broker_host,
        ports=[reservation.port for reservation in reservations],
    )

    _write_json(run_dir / "brokers.json", [broker.to_dict() for broker in brokers])
    _write_json(run_dir / "ports.json", [reservation.to_dict() for reservation in reservations])
    _write_json(
        run_dir / "environment.json",
        snapshot_environment(extra_keys=extra_environment_keys),
    )
    _write_json(run_dir / "git.json", snapshot_git(repo_root))
    return run_dir, brokers, reservations


def prepare_stack_resources(
    scenario: LoadTestScenario,
    *,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
    host: str = DEFAULT_BROKER_HOST,
    repo_root: str | Path = ".",
) -> tuple[StackResources, list[ReservedPort]]:
    resolved_repo_root = Path(repo_root).resolve()
    run_dir = prepare_run_directory(
        scenario,
        results_dir=results_dir,
        run_id=run_id,
    )
    repo_python_override = os.environ.get("LLOG_LOADTEST_PYTHON")
    if repo_python_override:
        repo_python = _resolve_python_bin_path(
            repo_python_override,
            repo_root=resolved_repo_root,
        )
    else:
        repo_python = Path(sys.executable).resolve()

    reservations: list[ReservedPort] = []
    try:
        broker_reservations = reserve_broker_ports(
            scenario.broker_count,
            host=host,
            first_port=DEFAULT_FIRST_BROKER_PORT,
        )
        reservations.extend(broker_reservations)
        brokers = build_broker_configs(
            host=host,
            ports=[reservation.port for reservation in broker_reservations],
        )

        consumers: list[ConsumerConfig] = []
        if scenario.consumer_count > 0:
            consumer_ports = reserve_tcp_ports(
                scenario.consumer_count,
                host=host,
                start_port=DEFAULT_FIRST_CONSUMER_PORT,
            )
            reservations.extend(consumer_ports)
            consumers = build_consumer_configs(
                host=host,
                ports=[reservation.port for reservation in consumer_ports],
                paired_broker_ids=[broker.broker_id for broker in brokers],
            )

        minio_ports = reserve_tcp_ports(2, host=host, start_port=DEFAULT_FIRST_MINIO_PORT)
        reservations.extend(minio_ports)
        minio = MinioConfig(
            host=host,
            api_port=minio_ports[0].port,
            console_port=minio_ports[1].port,
            root_user=os.environ.get(
                "LLOG_LOADTEST_MINIO_ROOT_USER",
                os.environ.get("MINIO_ROOT_USER", DEFAULT_MINIO_ROOT_USER),
            ),
            root_password=os.environ.get(
                "LLOG_LOADTEST_MINIO_ROOT_PASSWORD",
                os.environ.get("MINIO_ROOT_PASSWORD", DEFAULT_MINIO_ROOT_PASSWORD),
            ),
            data_dir=_resolve_minio_data_dir(
                scenario=scenario,
                run_dir=run_dir,
                repo_root=resolved_repo_root,
            ),
        )
        compactors: list[CompactorConfig] = []
        if scenario.compactor_count > 0:
            compactor_ports = reserve_tcp_ports(
                scenario.compactor_count,
                host=host,
                start_port=DEFAULT_FIRST_COMPACTOR_PORT,
            )
            reservations.extend(compactor_ports)
            compactors = [
                CompactorConfig(
                    index=index,
                    host=host,
                    port=reservation.port,
                    compactor_id=f"compactor-{index:03d}",
                    workers=scenario.compactor_workers,
                )
                for index, reservation in enumerate(compactor_ports)
            ]

        hammer_metrics_exporter_reservation = reserve_tcp_ports(
            1,
            host=host,
            start_port=DEFAULT_FIRST_HAMMER_METRICS_PORT,
        )[0]
        reservations.append(hammer_metrics_exporter_reservation)
        hammer_metrics_exporter = HammerMetricsExporterConfig(
            host=host,
            port=hammer_metrics_exporter_reservation.port,
        )

        namespace = os.environ.get("LLOG_OXIA_NAMESPACE", "default")
        oxia = _build_oxia_layout(
            scenario,
            run_dir=run_dir,
            host=host,
            namespace=namespace,
            reservations=reservations,
        )

        resources = StackResources(
            run_dir=run_dir,
            repo_root=resolved_repo_root,
            repo_python=repo_python,
            brokers=brokers,
            minio=minio,
            consumers=consumers,
            compactors=compactors,
            hammer_metrics_exporter=hammer_metrics_exporter,
            oxia=oxia,
        )
        build_routing_manifest(
            scenario,
            [broker.broker_id for broker in brokers],
        ).write_json(run_dir / ROUTING_MANIFEST_FILENAME)
        _write_json(run_dir / "brokers.json", [broker.to_dict() for broker in brokers])
        _write_json(run_dir / "environment.json", snapshot_environment())
        _write_json(run_dir / "git.json", snapshot_git(resolved_repo_root))
        _write_json(run_dir / "ports.json", _stack_ports_payload(resources))
        _write_json(run_dir / STACK_METADATA_FILENAME, resources.to_dict())
        return resources, reservations
    except Exception:
        release_port_reservations(reservations)
        raise


def up_stack(
    scenario: LoadTestScenario,
    *,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
    repo_root: str | Path = ".",
) -> Path:
    resources, _ = start_stack(
        scenario,
        results_dir=results_dir,
        run_id=run_id,
        repo_root=repo_root,
    )
    return resources.run_dir


def start_stack(
    scenario: LoadTestScenario,
    *,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
    repo_root: str | Path = ".",
) -> tuple[StackResources, list[ManagedProcess]]:
    resources, reservations = prepare_stack_resources(
        scenario,
        results_dir=results_dir,
        run_id=run_id,
        repo_root=repo_root,
    )
    ensure_repo_python_runtime(resources.repo_python)
    using_external_s3 = external_s3_enabled()
    if using_external_s3:
        ensure_external_s3_bucket_accessible(
            resources.repo_python,
            resources.repo_root,
        )
    processes: list[ManagedProcess] = []
    _write_processes_snapshot(resources.run_dir, processes)
    try:
        release_port_reservations(reservations)
        reservations = []

        if not using_external_s3:
            minio_process = start_managed_process(build_minio_process_spec(resources))
            processes.append(minio_process)
            _write_processes_snapshot(resources.run_dir, processes)
            wait_for_http_ok(resources.minio.live_url())
            ensure_minio_bucket(resources, _require_minio_bucket(scenario))

        oxia_processes = start_oxia_processes(resources)
        processes.extend(oxia_processes)
        _write_processes_snapshot(resources.run_dir, processes)
        wait_for_oxia_ready(resources)
        wait_for_oxia_balancer_converge(resources)
        if scenario.precreate_partitions:
            run_precreate(resources, scenario)
        for compactor in resources.compactors:
            compactor_process = start_managed_process(
                build_compactor_process_spec(resources, scenario, compactor)
            )
            processes.append(compactor_process)
            _write_processes_snapshot(resources.run_dir, processes)
            wait_for_http_ok(compactor.health_url())

        broker_processes = start_broker_processes(resources, scenario)
        processes.extend(broker_processes)
        _write_processes_snapshot(resources.run_dir, processes)
        for broker in resources.brokers:
            wait_for_http_ok(broker.health_url())
        consumer_processes = start_consumer_processes(resources, scenario)
        processes.extend(consumer_processes)
        _write_processes_snapshot(resources.run_dir, processes)
        for consumer in resources.consumers:
            wait_for_http_ok(consumer.health_url())
        sync_loopback_prometheus_targets(
            resources.run_dir,
            reason="after-broker-start",
            python_bin=resources.repo_python,
        )

        _write_processes_snapshot(resources.run_dir, processes)
        return resources, processes
    except Exception:
        _write_processes_snapshot(resources.run_dir, processes)
        if not scenario.keep_stack_running:
            shutdown_processes(processes)
            sync_loopback_prometheus_targets(
                resources.run_dir,
                reason="after-shutdown",
                python_bin=resources.repo_python,
            )
            _write_processes_snapshot(resources.run_dir, processes)
        raise
    finally:
        release_port_reservations(reservations)


def run_stack(
    scenario: LoadTestScenario,
    *,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
    repo_root: str | Path = ".",
    before_traffic: Callable[[StackResources], None] | None = None,
) -> Path:
    resolve_hammer_command_prefix(repo_root)
    if scenario.consume_target_mib_per_sec_per_broker > 0:
        resolve_consume_hammer_command_prefix(repo_root)
    resources, processes = start_stack(
        scenario,
        results_dir=results_dir,
        run_id=run_id,
        repo_root=repo_root,
    )
    return _run_started_stack(
        resources,
        processes,
        scenario,
        before_traffic=before_traffic,
    )


def _run_started_stack(
    resources: StackResources,
    processes: list[ManagedProcess],
    scenario: LoadTestScenario,
    *,
    before_traffic: Callable[[StackResources], None] | None = None,
) -> Path:
    hammer_metrics_exporter_process: ManagedProcess | None = None
    collector_process: ManagedProcess | None = None
    kernel_sampler_process: ManagedProcess | None = None
    hammer_process: ManagedProcess | None = None
    consume_hammer_process: ManagedProcess | None = None
    final_metrics_collected = False
    try:
        if before_traffic is not None:
            before_traffic(resources)

        hammer_metrics_exporter_process = start_managed_process(
            build_hammer_metrics_exporter_process_spec(resources, scenario)
        )
        processes.append(hammer_metrics_exporter_process)
        _write_processes_snapshot(resources.run_dir, processes)

        collector_process = start_managed_process(
            build_metrics_collector_process_spec(resources, scenario)
        )
        processes.append(collector_process)
        _write_processes_snapshot(resources.run_dir, processes)

        kernel_sampler_process = start_managed_process(
            build_kernel_sampler_process_spec(resources, scenario)
        )
        processes.append(kernel_sampler_process)
        _write_processes_snapshot(resources.run_dir, processes)

        hammer_process = start_managed_process(
            build_hammer_process_spec(resources, scenario)
        )
        processes.append(hammer_process)
        _write_processes_snapshot(resources.run_dir, processes)

        if scenario.consume_target_mib_per_sec_per_broker > 0:
            consume_hammer_process = start_managed_process(
                build_consume_hammer_process_spec(resources, scenario)
            )
            processes.append(consume_hammer_process)
            _write_processes_snapshot(resources.run_dir, processes)

        hammer_timeout_seconds = (
            scenario.warmup_seconds
            + scenario.duration_seconds
            + scenario.cooldown_seconds
            + DEFAULT_RUN_GRACE_SECONDS
        )
        hammer_returncode = hammer_process.wait(timeout_seconds=hammer_timeout_seconds)
        _write_processes_snapshot(resources.run_dir, processes)
        if hammer_returncode != 0:
            raise LoadtestOrchestratorError(
                f"http hammer exited with status {hammer_returncode}; see "
                f"{resources.run_dir / 'logs' / HAMMER_LOG_FILENAME}"
            )
        if consume_hammer_process is not None:
            consume_hammer_returncode = consume_hammer_process.wait(
                timeout_seconds=hammer_timeout_seconds
            )
            _write_processes_snapshot(resources.run_dir, processes)
            if consume_hammer_returncode != 0:
                raise LoadtestOrchestratorError(
                    f"consume hammer exited with status {consume_hammer_returncode}; see "
                    f"{resources.run_dir / 'logs' / CONSUME_HAMMER_LOG_FILENAME}"
                )

        if kernel_sampler_process.is_running():
            kernel_sampler_process.terminate(timeout_seconds=5.0)
        _write_processes_snapshot(resources.run_dir, processes)
        if collector_process.is_running():
            collector_process.terminate(timeout_seconds=5.0)
        _write_processes_snapshot(resources.run_dir, processes)
        collect_final_metrics_snapshot(resources.run_dir)
        final_metrics_collected = True
        return resources.run_dir
    except Exception:
        _write_processes_snapshot(resources.run_dir, processes)
        raise
    finally:
        try:
            if (
                hammer_metrics_exporter_process is not None
                and hammer_metrics_exporter_process.is_running()
            ):
                hammer_metrics_exporter_process.terminate(timeout_seconds=5.0)
            if kernel_sampler_process is not None and kernel_sampler_process.is_running():
                kernel_sampler_process.terminate(timeout_seconds=5.0)
            if collector_process is not None and collector_process.is_running():
                collector_process.terminate(timeout_seconds=5.0)
            if consume_hammer_process is not None and consume_hammer_process.is_running():
                consume_hammer_process.terminate(timeout_seconds=5.0)
        finally:
            _write_processes_snapshot(resources.run_dir, processes)
            try:
                if not final_metrics_collected:
                    collect_final_metrics_snapshot(resources.run_dir)
            except Exception:
                pass
            if not scenario.keep_stack_running:
                shutdown_processes(processes, timeout_seconds=5.0)
                sync_loopback_prometheus_targets(
                    resources.run_dir,
                    reason="after-shutdown",
                    python_bin=resources.repo_python,
                )
                _write_processes_snapshot(resources.run_dir, processes)


def down_stack(run_dir: str | Path, *, timeout_seconds: float = 10.0) -> list[dict[str, object]]:
    process_payload = _read_process_metadata(run_dir)
    for process in reversed(process_payload):
        pid = process.get("pid")
        if isinstance(pid, int):
            terminate_process_group_pid(pid, timeout_seconds=timeout_seconds)

    updated = _snapshot_process_metadata(process_payload)
    _write_json(Path(run_dir) / PROCESS_METADATA_FILENAME, updated)
    stack_python: Path | None = None
    stack_path = Path(run_dir) / STACK_METADATA_FILENAME
    if stack_path.exists():
        try:
            stack_python = load_stack_resources(run_dir).repo_python
        except LoadtestOrchestratorError:
            stack_python = None
    sync_loopback_prometheus_targets(
        Path(run_dir),
        reason="after-shutdown",
        python_bin=stack_python,
    )
    return updated


def status_stack(run_dir: str | Path) -> dict[str, object]:
    stack_path = Path(run_dir) / STACK_METADATA_FILENAME
    stack_payload: dict[str, object] | None = None
    if stack_path.exists():
        stack_payload = json.loads(stack_path.read_text(encoding="utf-8"))
    processes = _snapshot_process_metadata(_read_process_metadata(run_dir))
    return {
        "run_dir": str(Path(run_dir)),
        "stack": stack_payload,
        "processes": processes,
    }


def load_stack_resources(run_dir: str | Path) -> StackResources:
    stack_path = Path(run_dir) / STACK_METADATA_FILENAME
    if not stack_path.exists():
        raise LoadtestOrchestratorError(f"missing stack metadata: {stack_path}")
    payload = json.loads(stack_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise LoadtestOrchestratorError(f"{stack_path} must contain a JSON object")
    try:
        return StackResources.from_dict(payload)
    except ValueError as exc:
        raise LoadtestOrchestratorError(f"invalid stack metadata in {stack_path}: {exc}") from exc


def load_run_scenario(run_dir: str | Path) -> LoadTestScenario:
    scenario_path = Path(run_dir) / "resolved-config.json"
    try:
        return LoadTestScenario.from_path(scenario_path)
    except FileNotFoundError as exc:
        raise LoadtestOrchestratorError(f"missing resolved scenario config: {scenario_path}") from exc


def precreate_stack(run_dir: str | Path) -> Path:
    resources = load_stack_resources(run_dir)
    scenario = load_run_scenario(run_dir)
    return run_precreate(resources, scenario)


def collect_final_metrics_snapshot(run_dir: str | Path) -> None:
    from loadtest.metrics_collector import (
        append_metrics_sample,
        collect_sample,
        read_metrics_samples,
        write_summary,
    )

    samples = read_metrics_samples(run_dir)
    sample = collect_sample(
        run_dir,
        previous_sample=samples[-1] if samples else None,
        sample_index=len(samples) + 1,
    )
    append_metrics_sample(run_dir, sample)
    write_summary(run_dir, [*samples, sample])


def start_oxia_processes(resources: StackResources) -> list[ManagedProcess]:
    runtime_cwd, prefix = resolve_oxia_command_prefix(resources.repo_root)
    processes: list[ManagedProcess] = []
    logs_dir = resources.run_dir / "logs"

    if resources.oxia.mode == OxiaMode.CLUSTERED.value:
        coordinator = resources.oxia.coordinator
        if coordinator is None:
            raise LoadtestOrchestratorError("clustered Oxia layout is missing coordinator config")
        # Start data servers first and wait until every public port is
        # reachable. If the coordinator comes up before the data servers are
        # listening, its initial shard-leader elections concentrate on
        # whichever servers happen to be up; the load balancer then has to
        # swap ~half the shards ~30s later, cascading into a FENCED/re-elect
        # storm under load.
        for data_server in resources.oxia.data_servers:
            processes.append(
                start_managed_process(
                    ManagedProcessSpec.from_args(
                        name=f"oxia-dataserver-{data_server.index:03d}",
                        argv=[*prefix, "server", "--sconfig", str(data_server.config_path)],
                        cwd=runtime_cwd,
                        log_path=logs_dir / f"oxia-dataserver-{data_server.index:03d}.log",
                    )
                )
            )
        for data_server in resources.oxia.data_servers:
            wait_for_tcp_listen(data_server.host, data_server.public_port)
        processes.append(
            start_managed_process(
                ManagedProcessSpec.from_args(
                    name="oxia-coordinator",
                    argv=[*prefix, "coordinator", "--sconfig", str(coordinator.config_path)],
                    cwd=runtime_cwd,
                    log_path=logs_dir / "oxia-coordinator.log",
                )
            )
        )
        return processes

    standalone = resources.oxia.data_servers[0]
    processes.append(
        start_managed_process(
            ManagedProcessSpec.from_args(
                name="oxia-standalone",
                argv=[
                    *prefix,
                    "standalone",
                    "--public-addr",
                    standalone.public_address(),
                    "--metrics-addr",
                    standalone.metrics_address(),
                    "--shards",
                    str(resources.oxia.standalone_shard_count or 1),
                    "--wal-dir",
                    str(standalone.wal_dir),
                    "--data-dir",
                    str(standalone.data_dir),
                ],
                cwd=runtime_cwd,
                log_path=logs_dir / "oxia-standalone.log",
            )
        )
    )
    return processes


def start_broker_processes(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> list[ManagedProcess]:
    processes: list[ManagedProcess] = []
    for broker in resources.brokers:
        processes.append(
            start_managed_process(
                build_broker_process_spec(resources, scenario, broker)
            )
        )
    return processes


def start_consumer_processes(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> list[ManagedProcess]:
    processes: list[ManagedProcess] = []
    for consumer in resources.consumers:
        processes.append(
            start_managed_process(
                build_consumer_process_spec(resources, scenario, consumer)
            )
        )
    return processes


def build_compactor_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
    compactor: CompactorConfig,
) -> ManagedProcessSpec:
    argv = [
        str(resources.repo_python),
        "-m",
        "server.leaderless_log_compactor_server",
        "--host",
        compactor.host,
        "--port",
        str(compactor.port),
        "--compactor-id",
        compactor.compactor_id,
        "--workers",
        str(compactor.workers),
    ]
    if scenario.precreate_partitions:
        argv.extend(
            [
                "--targets",
                ",".join(
                    f"{topic}:{partition}"
                    for topic, partition in scenario.iter_topic_partition_names()
                ),
            ]
        )

    return ManagedProcessSpec.from_args(
        name=compactor.compactor_id,
        argv=argv,
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / f"{compactor.compactor_id}.log",
        env_overrides=build_compactor_env(resources, scenario, compactor),
    )


def build_broker_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
    broker: BrokerConfig,
) -> ManagedProcessSpec:
    repo_python = str(resources.repo_python)
    return ManagedProcessSpec.from_args(
        name=broker.broker_id,
        argv=[
            repo_python,
            "-m",
            "server.leaderless_log_broker",
            "--host",
            broker.host,
            "--port",
            str(broker.port),
            "--broker-id",
            broker.broker_id,
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / f"{broker.broker_id}.log",
        env_overrides=build_broker_env(resources, scenario, broker),
    )


def build_consumer_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
    consumer: ConsumerConfig,
) -> ManagedProcessSpec:
    repo_python = str(resources.repo_python)
    return ManagedProcessSpec.from_args(
        name=consumer.consumer_id,
        argv=[
            repo_python,
            "-m",
            "server.leaderless_log_broker",
            "--host",
            consumer.host,
            "--port",
            str(consumer.port),
            "--broker-id",
            consumer.consumer_id,
            "--role",
            "read",
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / f"{consumer.consumer_id}.log",
        env_overrides=build_consumer_env(resources, scenario, consumer),
    )


def build_compactor_env(
    resources: StackResources,
    scenario: LoadTestScenario,
    compactor: CompactorConfig,
) -> dict[str, str]:
    env = build_stack_python_env(
        resources,
        scenario,
        client_identifier=compactor.compactor_id,
    )
    env.update(_build_loadtest_metric_env(resources, scenario))
    return env


def build_consumer_env(
    resources: StackResources,
    scenario: LoadTestScenario,
    consumer: ConsumerConfig,
) -> dict[str, str]:
    env = build_stack_python_env(
        resources,
        scenario,
        client_identifier=consumer.consumer_id,
    )
    env["LLOG_BROKER_ID"] = consumer.consumer_id
    env["LLOG_BROKER_ROLE"] = "read"
    if consumer.paired_broker_id is not None:
        env["LLOG_LOADTEST_PAIRED_BROKER_ID"] = consumer.paired_broker_id
    env.update(_build_loadtest_metric_env(resources, scenario))
    env["LLOG_REQUEST_TRACE_PATH"] = str(
        resources.run_dir / "logs" / f"{consumer.consumer_id}-request-trace.jsonl"
    )
    env["LLOG_HTTP_TRANSPORT_TRACE_PATH"] = str(
        resources.run_dir / "logs" / f"{consumer.consumer_id}-http-transport-trace.jsonl"
    )
    env["LLOG_BATCH_FLUSH_TRACE_PATH"] = str(
        resources.run_dir / "logs" / f"{consumer.consumer_id}-batch-flush-trace.jsonl"
    )
    env["LLOG_HTTP_REQUEST_QUEUE_SIZE"] = os.environ.get(
        "LLOG_HTTP_REQUEST_QUEUE_SIZE",
        DEFAULT_HTTP_REQUEST_QUEUE_SIZE,
    )
    paired_locality = scenario.broker_locality_mode is BrokerLocalityMode.PAIRED_BROKER
    tail_cache_dir = _tail_cache_dir_env(
        resources,
        scenario,
        cache_group_id=consumer.paired_broker_id if paired_locality else None,
    )
    if tail_cache_dir is not None:
        env["LLOG_TAIL_CACHE_DIR"] = tail_cache_dir
        env["LLOG_TAIL_CACHE_MAX_BYTES"] = _tail_cache_max_bytes_env(
            scenario,
            per_broker_locality=paired_locality,
        )
    return env


def build_broker_env(
    resources: StackResources,
    scenario: LoadTestScenario,
    broker: BrokerConfig,
) -> dict[str, str]:
    env = build_stack_python_env(
        resources,
        scenario,
        client_identifier=broker.broker_id,
    )
    env["LLOG_BROKER_ID"] = broker.broker_id
    env.update(_build_loadtest_metric_env(resources, scenario))
    env["LLOG_REQUEST_TRACE_PATH"] = str(
        resources.run_dir / "logs" / f"{broker.broker_id}-request-trace.jsonl"
    )
    env["LLOG_HTTP_TRANSPORT_TRACE_PATH"] = str(
        resources.run_dir / "logs" / f"{broker.broker_id}-http-transport-trace.jsonl"
    )
    env["LLOG_BATCH_FLUSH_TRACE_PATH"] = str(
        resources.run_dir / "logs" / f"{broker.broker_id}-batch-flush-trace.jsonl"
    )
    env["LLOG_HTTP_REQUEST_QUEUE_SIZE"] = os.environ.get(
        "LLOG_HTTP_REQUEST_QUEUE_SIZE",
        DEFAULT_HTTP_REQUEST_QUEUE_SIZE,
    )
    paired_locality = scenario.broker_locality_mode is BrokerLocalityMode.PAIRED_BROKER
    tail_cache_dir = _tail_cache_dir_env(
        resources,
        scenario,
        cache_group_id=broker.broker_id if paired_locality else None,
    )
    if tail_cache_dir is not None:
        env["LLOG_TAIL_CACHE_DIR"] = tail_cache_dir
        env["LLOG_TAIL_CACHE_MAX_BYTES"] = _tail_cache_max_bytes_env(
            scenario,
            per_broker_locality=paired_locality,
        )
    return env


def _tail_cache_dir_env(
    resources: StackResources,
    scenario: LoadTestScenario,
    *,
    cache_group_id: str | None = None,
) -> str | None:
    override = os.environ.get("LLOG_TAIL_CACHE_DIR")
    if override is not None:
        return override or None
    if scenario.consume_target_mib_per_sec_per_broker <= 0:
        return None
    if scenario.broker_locality_mode is BrokerLocalityMode.PAIRED_BROKER:
        if cache_group_id is None:
            return None
        return str(resources.run_dir / "tail-cache" / cache_group_id)
    return str(resources.run_dir / "tail-cache")


def _tail_cache_max_bytes_env(
    scenario: LoadTestScenario,
    *,
    per_broker_locality: bool = False,
) -> str:
    override = os.environ.get("LLOG_TAIL_CACHE_MAX_BYTES")
    if override is not None:
        return override
    aggregate_bytes_per_second = (
        scenario.target_mib_per_sec_per_broker
        * (1 if per_broker_locality else scenario.broker_count)
        * 1024
        * 1024
    )
    retention_bytes = int(
        aggregate_bytes_per_second * DEFAULT_TAIL_CACHE_RETENTION_SECONDS
    )
    return str(max(DEFAULT_TAIL_CACHE_MIN_BYTES, retention_bytes))


def _build_loadtest_metric_env(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> dict[str, str]:
    env = {
        "LLOG_LOADTEST_RUN_ID": resources.run_dir.name,
        "LLOG_LOADTEST_SCENARIO_NAME": scenario.scenario_name,
        "LLOG_LOADTEST_DURATION_SECONDS": str(scenario.duration_seconds),
        "LLOG_LOADTEST_WARMUP_SECONDS": str(scenario.warmup_seconds),
        "LLOG_LOADTEST_COOLDOWN_SECONDS": str(scenario.cooldown_seconds),
        "LLOG_LOADTEST_BROKER_COUNT": str(scenario.broker_count),
        "LLOG_LOADTEST_HTTP_CLIENTS_PER_BROKER": str(scenario.http_clients_per_broker),
        "LLOG_LOADTEST_TARGET_MIB_PER_SEC_PER_BROKER": str(
            scenario.target_mib_per_sec_per_broker
        ),
        "LLOG_LOADTEST_REQUEST_TIMEOUT_MS": str(scenario.request_timeout_ms),
        "LLOG_LOADTEST_RECORD_SIZE_BYTES": str(scenario.record_size_bytes),
        "LLOG_LOADTEST_TOPIC_PARTITIONS_PER_REQUEST": str(
            scenario.topic_partitions_per_request
        ),
        "LLOG_LOADTEST_RECORDS_PER_TOPIC_PARTITION_PER_REQUEST": str(
            scenario.records_per_topic_partition_per_request
        ),
        "LLOG_LOADTEST_TOPIC_COUNT": str(scenario.topic_count),
        "LLOG_LOADTEST_TOTAL_PARTITION_COUNT": str(scenario.total_partition_count),
        "LLOG_LOADTEST_REQUEST_DISTRIBUTION": scenario.request_distribution.value,
        "LLOG_LOADTEST_OWNER_SET_SIZE": str(scenario.owner_set_size),
        "LLOG_LOADTEST_ROUTING_POLICY": scenario.routing_policy.value,
        "LLOG_LOADTEST_REQUEST_GROUPING_POLICY": scenario.request_grouping_policy.value,
        "LLOG_LOADTEST_BROKER_LOCALITY_MODE": scenario.broker_locality_mode.value,
        "LLOG_LOADTEST_LOAD_SHAPE_SEED": str(scenario.load_shape_seed),
        "LLOG_LOADTEST_OXIA_MODE": scenario.oxia_mode.value,
        "LLOG_LOADTEST_OXIA_DATASERVER_COUNT": str(scenario.oxia_dataserver_count),
        "LLOG_LOADTEST_OXIA_REPLICATION_FACTOR": str(scenario.oxia_replication_factor),
        "LLOG_LOADTEST_OXIA_INITIAL_SHARD_COUNT": str(scenario.oxia_initial_shard_count),
        "LLOG_LOADTEST_BATCH_MAX_BYTES": str(scenario.batch_max_bytes),
        "LLOG_LOADTEST_BATCH_MAX_DELAY_MS": str(scenario.batch_max_delay_ms),
        "LLOG_LOADTEST_BATCH_MAX_BUFFER_BYTES": str(scenario.batch_max_buffer_bytes),
        "LLOG_LOADTEST_PRECREATE_PARTITIONS": str(scenario.precreate_partitions).lower(),
        "LLOG_LOADTEST_KEEP_STACK_RUNNING": str(scenario.keep_stack_running).lower(),
        "LLOG_LOADTEST_CONSUMER_ENABLED": str(scenario.consumer_enabled).lower(),
        "LLOG_LOADTEST_CONSUMER_COUNT": str(scenario.consumer_count),
        "LLOG_LOADTEST_CONSUME_HTTP_CLIENTS_PER_BROKER": str(
            scenario.consume_http_clients_per_broker
        ),
        "LLOG_LOADTEST_CONSUME_TARGET_MIB_PER_SEC_PER_BROKER": str(
            scenario.consume_target_mib_per_sec_per_broker
        ),
        "LLOG_LOADTEST_CONSUME_MAX_WAIT_MS": str(scenario.consume_max_wait_ms),
        "LLOG_LOADTEST_CONSUME_PARTITION_MAX_BYTES": str(scenario.consume_partition_max_bytes),
        "LLOG_LOADTEST_COMPACTOR_ENABLED": str(scenario.compactor_enabled).lower(),
        "LLOG_LOADTEST_COMPACTOR_COUNT": str(scenario.compactor_count),
        "LLOG_LOADTEST_COMPACTOR_WORKERS": str(scenario.compactor_workers),
    }
    if scenario.partitions_per_topic is not None:
        env["LLOG_LOADTEST_PARTITIONS_PER_TOPIC"] = str(scenario.partitions_per_topic)
    return env


def build_stack_python_env(
    resources: StackResources,
    scenario: LoadTestScenario,
    *,
    client_identifier: str,
) -> dict[str, str]:
    env = {
        "LLOG_OXIA_SERVICE_ADDRESS": resources.oxia.service_address,
        "LLOG_OXIA_NAMESPACE": resources.oxia.namespace,
        "LLOG_ROOT_PREFIX": os.environ.get("LLOG_ROOT_PREFIX", "llog"),
        "LLOG_OXIA_SESSION_TIMEOUT_MS": os.environ.get("LLOG_OXIA_SESSION_TIMEOUT_MS", "30000"),
        "LLOG_CLIENT_IDENTIFIER": client_identifier,
        "LLOG_BATCH_MAX_BYTES": str(scenario.batch_max_bytes),
        "LLOG_BATCH_MAX_DELAY_MS": str(scenario.batch_max_delay_ms),
        "LLOG_BATCH_MAX_BUFFER_BYTES": str(scenario.batch_max_buffer_bytes),
        "LLOG_WRITER_METADATA_PARALLELISM": str(scenario.writer_metadata_parallelism),
    }
    if external_s3_enabled():
        env.update(_external_s3_runtime_env())
    else:
        bucket = _require_minio_bucket(scenario)
        env.update(
            {
                "LLOG_S3_BUCKET": bucket,
                "LLOG_S3_ENDPOINT_URL": resources.minio.endpoint_url(),
                "LLOG_S3_REGION_NAME": os.environ.get(
                    "LLOG_S3_REGION_NAME",
                    DEFAULT_MINIO_REGION,
                ),
                "LLOG_S3_ACCESS_KEY_ID": resources.minio.root_user,
                "LLOG_S3_SECRET_ACCESS_KEY": resources.minio.root_password,
            }
        )
        session_token = os.environ.get("LLOG_S3_SESSION_TOKEN")
        if session_token:
            env["LLOG_S3_SESSION_TOKEN"] = session_token
    return env


def run_precreate(resources: StackResources, scenario: LoadTestScenario) -> Path:
    command = [
        str(resources.repo_python),
        "-m",
        "loadtest.precreate",
        "--scenario",
        str(resources.run_dir / "resolved-config.json"),
        "--run-dir",
        str(resources.run_dir),
    ]
    env = dict(os.environ)
    env.update(
        build_stack_python_env(
            resources,
            scenario,
            client_identifier="loadtest-precreate",
        )
    )
    completed = subprocess.run(
        command,
        cwd=str(resources.repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    _write_subprocess_log(
        resources.run_dir / "logs" / PRECREATE_LOG_FILENAME,
        command=command,
        completed=completed,
    )
    if completed.returncode != 0:
        raise LoadtestOrchestratorError(
            "partition pre-create failed: " + (completed.stderr or completed.stdout).strip()
        )
    manifest_path = resources.run_dir / PARTITION_MANIFEST_FILENAME
    if not manifest_path.exists():
        raise LoadtestOrchestratorError(
            f"partition pre-create succeeded but did not write {manifest_path}"
        )
    return manifest_path


def build_minio_process_spec(resources: StackResources) -> ManagedProcessSpec:
    runtime = resolve_minio_runtime()
    minio = resources.minio
    log_path = resources.run_dir / "logs" / "minio.log"
    minio.data_dir.mkdir(parents=True, exist_ok=True)

    if runtime["kind"] == "binary":
        binary = str(runtime["command"])
        argv = [
            binary,
            "server",
            str(minio.data_dir),
            "--address",
            f"{minio.host}:{minio.api_port}",
            "--console-address",
            f"{minio.host}:{minio.console_port}",
        ]
        env_overrides = {
            "MINIO_ROOT_USER": minio.root_user,
            "MINIO_ROOT_PASSWORD": minio.root_password,
        }
        return ManagedProcessSpec.from_args(
            name="minio",
            argv=argv,
            cwd=resources.repo_root,
            log_path=log_path,
            env_overrides=env_overrides,
        )

    argv = [
        str(runtime["command"]),
        "run",
        "--rm",
        "--name",
        f"llog-minio-{resources.run_dir.name}",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "-p",
        f"{minio.api_port}:9000",
        "-p",
        f"{minio.console_port}:9001",
        "-e",
        f"MINIO_ROOT_USER={minio.root_user}",
        "-e",
        f"MINIO_ROOT_PASSWORD={minio.root_password}",
        "-v",
        f"{Path(minio.data_dir).resolve()}:/data",
        os.environ.get("LLOG_LOADTEST_MINIO_IMAGE", DEFAULT_MINIO_IMAGE),
        "server",
        "/data",
        "--console-address",
        ":9001",
    ]
    return ManagedProcessSpec.from_args(
        name="minio",
        argv=argv,
        cwd=resources.repo_root,
        log_path=log_path,
    )


def build_minio_admin_trace_process_spec(
    resources: StackResources,
    *,
    name: str,
    log_filename: str,
    call: str,
    response_duration: str,
    method: str | None = None,
) -> ManagedProcessSpec:
    runtime = resolve_minio_client_runtime()
    minio = resources.minio
    log_path = resources.run_dir / "logs" / log_filename
    alias_name = "llogminio"
    target = alias_name
    endpoint = (
        f"http://{minio.root_user}:{minio.root_password}@{minio.host}:{minio.api_port}"
    )
    trace_argv = [
        "admin",
        "trace",
        "--json",
        "--verbose",
        "--call",
        call,
        "--response-duration",
        response_duration,
    ]
    if method is not None:
        trace_argv.extend(["--method", method])
    trace_argv.append(target)

    if runtime["kind"] == "binary":
        env_overrides = {
            f"MC_HOST_{alias_name}": endpoint,
        }
        return ManagedProcessSpec.from_args(
            name=name,
            argv=[str(runtime["command"]), *trace_argv],
            cwd=resources.repo_root,
            log_path=log_path,
            env_overrides=env_overrides,
        )

    container_name = re.sub(r"[^A-Za-z0-9_.-]+", "-", f"{name}-{resources.run_dir.name}")
    argv = [
        str(runtime["command"]),
        "run",
        "--rm",
        "--name",
        container_name,
        "--network",
        "host",
        "-e",
        f"MC_HOST_{alias_name}={endpoint}",
        os.environ.get("LLOG_LOADTEST_MINIO_CLIENT_IMAGE", DEFAULT_MINIO_CLIENT_IMAGE),
        *trace_argv,
    ]
    return ManagedProcessSpec.from_args(
        name=name,
        argv=argv,
        cwd=resources.repo_root,
        log_path=log_path,
    )


def build_iostat_process_spec(resources: StackResources) -> ManagedProcessSpec:
    binary = _resolve_host_tool("iostat", "LLOG_LOADTEST_IOSTAT_BIN")
    return ManagedProcessSpec.from_args(
        name="iostat",
        argv=[
            binary,
            "-x",
            "-t",
            "-m",
            "-y",
            os.environ.get("LLOG_IOSTAT_INTERVAL_SECONDS", "1"),
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / IOSTAT_LOG_FILENAME,
    )


def build_pidstat_process_spec(
    resources: StackResources,
    *,
    pid: int,
    name: str = "pidstat-minio",
    log_filename: str = MINIO_PIDSTAT_LOG_FILENAME,
) -> ManagedProcessSpec:
    if pid <= 0:
        raise ValueError("pid must be greater than 0")
    binary = _resolve_host_tool("pidstat", "LLOG_LOADTEST_PIDSTAT_BIN")
    return ManagedProcessSpec.from_args(
        name=name,
        argv=[
            binary,
            "-d",
            "-r",
            "-u",
            "-h",
            "-p",
            str(pid),
            os.environ.get("LLOG_PIDSTAT_INTERVAL_SECONDS", "1"),
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / log_filename,
    )


def build_minio_io_sampler_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
    *,
    pid: int,
) -> ManagedProcessSpec:
    if pid <= 0:
        raise ValueError("pid must be greater than 0")
    return ManagedProcessSpec.from_args(
        name="minio-io-sampler",
        argv=[
            str(resources.repo_python),
            "-m",
            "loadtest.io_sampler",
            "--output",
            str(resources.run_dir / "logs" / MINIO_IO_SNAPSHOTS_FILENAME),
            "--path",
            str(resources.minio.data_dir),
            "--pid",
            str(pid),
            "--interval-seconds",
            os.environ.get("LLOG_IO_SAMPLER_INTERVAL_SECONDS", "1"),
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / MINIO_IO_SAMPLER_LOG_FILENAME,
        env_overrides=build_stack_python_env(
            resources,
            scenario,
            client_identifier="loadtest-minio-io-sampler",
        ),
    )


def build_metrics_collector_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> ManagedProcessSpec:
    total_duration_seconds = (
        scenario.warmup_seconds + scenario.duration_seconds + scenario.cooldown_seconds
    )
    return ManagedProcessSpec.from_args(
        name="metrics-collector",
        argv=[
            str(resources.repo_python),
            "-m",
            "loadtest.metrics_collector",
            "--run-dir",
            str(resources.run_dir),
            "--interval-seconds",
            "30",
            "--duration-seconds",
            str(total_duration_seconds + DEFAULT_RUN_GRACE_SECONDS),
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / METRICS_COLLECTOR_LOG_FILENAME,
        env_overrides=build_stack_python_env(
            resources,
            scenario,
            client_identifier="loadtest-metrics-collector",
        ),
    )


def build_hammer_metrics_exporter_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> ManagedProcessSpec:
    if resources.hammer_metrics_exporter is None:
        raise LoadtestOrchestratorError("stack resources did not reserve a hammer metrics port")
    return ManagedProcessSpec.from_args(
        name="hammer-metrics-exporter",
        argv=[
            str(resources.repo_python),
            "-m",
            "loadtest.hammer_prometheus_exporter",
            "--run-dir",
            str(resources.run_dir),
            "--host",
            resources.hammer_metrics_exporter.host,
            "--port",
            str(resources.hammer_metrics_exporter.port),
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / HAMMER_METRICS_EXPORTER_LOG_FILENAME,
        env_overrides=build_stack_python_env(
            resources,
            scenario,
            client_identifier="loadtest-hammer-metrics-exporter",
        ),
    )


def build_kernel_sampler_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> ManagedProcessSpec:
    return ManagedProcessSpec.from_args(
        name="kernel-sampler",
        argv=[
            str(resources.repo_python),
            "-m",
            "loadtest.kernel_sampler",
            "--output",
            str(resources.run_dir / "logs" / KERNEL_NETSTAT_LOG_FILENAME),
            "--interval-seconds",
            os.environ.get("LLOG_KERNEL_SAMPLER_INTERVAL_SECONDS", "1"),
        ],
        cwd=resources.repo_root,
        log_path=resources.run_dir / "logs" / KERNEL_SAMPLER_LOG_FILENAME,
        env_overrides=build_stack_python_env(
            resources,
            scenario,
            client_identifier="loadtest-kernel-sampler",
        ),
    )


def build_hammer_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> ManagedProcessSpec:
    runtime_cwd, prefix = resolve_hammer_command_prefix(resources.repo_root)
    return ManagedProcessSpec.from_args(
        name="http-hammer",
        argv=[
            *prefix,
            "--run-dir",
            str(resources.run_dir),
        ],
        cwd=runtime_cwd,
        log_path=resources.run_dir / "logs" / HAMMER_LOG_FILENAME,
    )


def build_consume_hammer_process_spec(
    resources: StackResources,
    scenario: LoadTestScenario,
) -> ManagedProcessSpec:
    runtime_cwd, prefix = resolve_consume_hammer_command_prefix(resources.repo_root)
    return ManagedProcessSpec.from_args(
        name="consume-hammer",
        argv=[
            *prefix,
            "--run-dir",
            str(resources.run_dir),
        ],
        cwd=runtime_cwd,
        log_path=resources.run_dir / "logs" / CONSUME_HAMMER_LOG_FILENAME,
    )
def ensure_repo_python_runtime(repo_python: str | Path) -> None:
    missing = _missing_python_modules(repo_python, _LOADTEST_RUNTIME_MODULES)
    if not missing:
        return
    module_list = ", ".join(missing)
    raise LoadtestOrchestratorError(
        f"python runtime {repo_python} is missing required modules: {module_list}. "
        "Install them into that interpreter from requirements.txt or PyPI."
    )


def _missing_python_modules(
    python_executable: str | Path,
    modules: Sequence[str],
) -> list[str]:
    script = (
        "from importlib.util import find_spec\n"
        "import json, sys\n"
        "missing = [name for name in sys.argv[1:] if find_spec(name) is None]\n"
        "print(json.dumps(missing))\n"
        "raise SystemExit(0 if not missing else 1)\n"
    )
    try:
        completed = subprocess.run(
            [str(python_executable), "-c", script, *modules],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return list(modules)

    output = completed.stdout.strip()
    if not output:
        return list(modules) if completed.returncode != 0 else []

    try:
        payload = json.loads(output)
    except json.JSONDecodeError:
        return list(modules) if completed.returncode != 0 else []
    if not isinstance(payload, list):
        return list(modules) if completed.returncode != 0 else []
    return [value for value in payload if isinstance(value, str)]


def resolve_hammer_command_prefix(repo_root: str | Path = ".") -> tuple[Path, tuple[str, ...]]:
    override = os.environ.get("LLOG_LOADTEST_HAMMER_BIN")
    if override:
        return Path(repo_root).resolve(), (override,)

    cached_binary = _cached_loadtest_binary(repo_root, "http_hammer")
    if cached_binary is not None:
        return Path(repo_root).resolve(), (str(cached_binary),)

    go_binary = shutil.which(os.environ.get("LLOG_LOADTEST_GO_BIN", "go"))
    if go_binary is not None:
        return Path(repo_root).resolve(), (go_binary, "run", "./loadtest/http_hammer.go")

    raise LoadtestOrchestratorError(
        "Go launcher for http_hammer.go not found. Set LLOG_LOADTEST_HAMMER_BIN "
        "or install go."
    )


def resolve_consume_hammer_command_prefix(repo_root: str | Path = ".") -> tuple[Path, tuple[str, ...]]:
    override = os.environ.get("LLOG_LOADTEST_CONSUME_HAMMER_BIN")
    if override:
        return Path(repo_root).resolve(), (override,)

    cached_binary = _cached_loadtest_binary(repo_root, "consume_hammer")
    if cached_binary is not None:
        return Path(repo_root).resolve(), (str(cached_binary),)

    go_binary = shutil.which(os.environ.get("LLOG_LOADTEST_GO_BIN", "go"))
    if go_binary is not None:
        return Path(repo_root).resolve(), (go_binary, "run", "./loadtest/consume_hammer/main.go")

    raise LoadtestOrchestratorError(
        "Go launcher for consume_hammer not found. Set LLOG_LOADTEST_CONSUME_HAMMER_BIN "
        "or install go."
    )


def resolve_oxia_command_prefix(repo_root: str | Path = ".") -> tuple[Path, tuple[str, ...]]:
    override = os.environ.get("LLOG_LOADTEST_OXIA_BIN")
    if override:
        return Path(repo_root).resolve(), (override,)

    cached_binary = _cached_loadtest_binary(repo_root, "oxia")
    if cached_binary is not None:
        return Path(repo_root).resolve(), (str(cached_binary),)

    oxia_binary = shutil.which("oxia")
    if oxia_binary is not None:
        return Path(repo_root).resolve(), (oxia_binary,)

    oxia_repo_root = Path(repo_root).resolve() / "oxia-server"
    go_binary = shutil.which("go")
    if go_binary is not None and oxia_repo_root.exists():
        return oxia_repo_root, (go_binary, "run", "./cmd/main.go")

    raise LoadtestOrchestratorError(
        "Oxia launcher not found. Set LLOG_LOADTEST_OXIA_BIN or install go/oxia."
    )


def resolve_minio_runtime() -> dict[str, object]:
    override = os.environ.get("LLOG_LOADTEST_MINIO_BIN")
    if override:
        return {
            "kind": "binary",
            "command": override,
        }

    binary = shutil.which("minio")
    if binary is not None:
        return {
            "kind": "binary",
            "command": binary,
        }

    docker = shutil.which("docker")
    if docker is not None:
        return {
            "kind": "docker",
            "command": docker,
        }

    raise LoadtestOrchestratorError(
        "MinIO launcher not found. Set LLOG_LOADTEST_MINIO_BIN or install minio/docker."
    )


def resolve_minio_client_runtime() -> dict[str, object]:
    override = os.environ.get("LLOG_LOADTEST_MC_BIN")
    if override:
        return {
            "kind": "binary",
            "command": override,
        }

    binary = shutil.which("mc")
    if binary is not None:
        return {
            "kind": "binary",
            "command": binary,
        }

    docker = shutil.which("docker")
    if docker is not None:
        return {
            "kind": "docker",
            "command": docker,
        }

    raise LoadtestOrchestratorError(
        "MinIO admin trace launcher not found. Set LLOG_LOADTEST_MC_BIN or install mc/docker."
    )


def _resolve_host_tool(binary_name: str, env_var: str) -> str:
    override = os.environ.get(env_var)
    if override:
        return override
    binary = shutil.which(binary_name)
    if binary is not None:
        return binary
    raise LoadtestOrchestratorError(
        f"{binary_name} not found. Set {env_var} or install {binary_name}."
    )


def resolve_minio_observed_pid(
    resources: StackResources,
    *,
    fallback_pid: int,
) -> int:
    if fallback_pid <= 0:
        raise ValueError("fallback_pid must be greater than 0")
    runtime = resolve_minio_runtime()
    if runtime["kind"] != "docker":
        return fallback_pid

    container_name = f"llog-minio-{resources.run_dir.name}"
    completed = subprocess.run(
        [
            str(runtime["command"]),
            "inspect",
            "-f",
            "{{.State.Pid}}",
            container_name,
        ],
        cwd=str(resources.repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise LoadtestOrchestratorError(
            "failed to resolve MinIO container pid for stats: "
            + (completed.stderr or completed.stdout).strip()
        )
    try:
        resolved_pid = int(completed.stdout.strip())
    except ValueError as exc:
        raise LoadtestOrchestratorError(
            f"MinIO container inspect did not return a pid: {completed.stdout!r}"
        ) from exc
    if resolved_pid <= 0:
        raise LoadtestOrchestratorError(
            f"MinIO container pid must be > 0, got {resolved_pid}"
        )
    return resolved_pid


def _resolve_minio_data_dir(
    *,
    scenario: LoadTestScenario,
    run_dir: Path,
    repo_root: Path,
) -> Path:
    override = os.environ.get("LLOG_LOADTEST_MINIO_DATA_DIR_ROOT")
    base_dir: Path | None = None
    if override:
        base_dir = Path(override).expanduser()
    else:
        base_dir = _default_minio_data_dir_root(scenario)
    if base_dir is None:
        return run_dir / "minio" / "data"
    if not base_dir.is_absolute():
        base_dir = (repo_root / base_dir).resolve()
    return base_dir / run_dir.name / "minio" / "data"


def _default_minio_data_dir_root(scenario: LoadTestScenario) -> Path | None:
    tmpfs_root = DEFAULT_MINIO_TMPFS_ROOT
    if not tmpfs_root.exists():
        return None
    try:
        free_bytes = shutil.disk_usage(tmpfs_root).free
    except OSError:
        return None
    required_bytes = _estimate_minio_local_storage_bytes(scenario)
    required_with_headroom = int(required_bytes * DEFAULT_MINIO_TMPFS_HEADROOM_FACTOR)
    if required_with_headroom > free_bytes:
        return None
    return tmpfs_root


def _estimate_minio_local_storage_bytes(scenario: LoadTestScenario) -> int:
    total_runtime_seconds = (
        scenario.warmup_seconds + scenario.duration_seconds + scenario.cooldown_seconds
    )
    aggregate_target_mib_per_sec = (
        scenario.broker_count * scenario.target_mib_per_sec_per_broker
    )
    return int(aggregate_target_mib_per_sec * total_runtime_seconds * 1024 * 1024)


def wait_for_http_ok(
    url: str,
    *,
    timeout_seconds: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urllib_request.urlopen(url, timeout=1.0) as response:
                if 200 <= response.status < 300:
                    return
                last_error = LoadtestOrchestratorError(
                    f"received HTTP {response.status} from {url}"
                )
        except (urllib_error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
        time.sleep(0.25)
    raise LoadtestOrchestratorError(
        f"timed out waiting for HTTP readiness at {url}: {last_error}"
    )


# Older Oxia builds log ``propose to swap the shard`` when the balancer decides
# a shard should move. The build used by this harness logs ``Applying swap
# action`` instead, so treat either line as a quiet-window reset.
_OXIA_SWAP_LINE = re.compile(r"(?:propose to swap the shard|Applying swap action)")
_OXIA_SWAP_FROM_NAME = re.compile(r'from=\{[^}]*"name":"([^"]+)"')
_OXIA_SWAP_TO_NAME = re.compile(r"to=([A-Za-z0-9_.\-]+)")
# Oxia's coordinator emits its slog lines wrapped in ANSI colour escapes
# (``\x1b[36mkey=\x1b[0mvalue``). We strip those before running the swap
# regexes so they don't match the escape bytes instead of the key name.
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")


def wait_for_oxia_balancer_converge(
    resources: StackResources,
    *,
    quiet_window_seconds: float = 45.0,
    max_wait_seconds: float = 300.0,
    poll_interval_seconds: float = 2.0,
    progress_interval_seconds: float = 10.0,
) -> None:
    """Idle until Oxia's load-balancer has stopped proposing swaps.

    Why this phase exists
    =====================
    On a fresh namespace Oxia's `ApplyClusterChanges` picks each shard's
    ensemble without seeing the shards it placed earlier in the same init
    cycle (see upstream patch submitted from this branch). Initial leader
    placement is therefore effectively random. Seconds later the balancer
    (count-based, threshold ``max - min > 1/totalShards``) fires a batch of
    swaps to even it out. Each swap flips the affected shard through a
    brief FENCED window during which produce traffic fails with gRPC
    UNKNOWN → HTTP 409. If brokers come up before convergence, a pump of
    traffic arrives exactly when the coordinator is churning, which
    cascades into a full-cluster error storm.

    Strategy
    ========
    Tail the coordinator log and count shard-swap lines. When no new swap has
    been observed for ``quiet_window_seconds`` we consider the balancer
    converged. The metric is monotone — without load there is no reason for it
    to re-fire once the count inequality is cleared — so the quiet window is a
    genuine convergence signal, not a sleep-and-pray.

    The phase is chatty on purpose: it writes progress lines to stderr so
    a human running the orchestrator can see what it is doing, and it
    appends the same lines to ``run_dir/logs/oxia-settle.log`` so the
    timeline is preserved alongside other run artefacts. Upstream's
    balancer typically ticks every 30s; ``quiet_window_seconds=45`` gives
    the scheduler a full tick of silence before we call it converged.

    Once the upstream `ApplyClusterChanges` fix lands, initial placement
    should already be even and this whole phase should become a no-op
    (convergence reached on the first poll). At that point the function
    can be removed.
    """
    if resources.oxia.mode != OxiaMode.CLUSTERED.value:
        return

    coordinator_log_path = resources.run_dir / "logs" / "oxia-coordinator.log"
    settle_log_path = resources.run_dir / "logs" / "oxia-settle.log"
    settle_log_path.parent.mkdir(parents=True, exist_ok=True)

    def emit(line: str) -> None:
        stamped = f"[{datetime.now(timezone.utc).strftime('%H:%M:%SZ')}] [oxia-settle] {line}"
        print(stamped, file=sys.stderr, flush=True)
        with settle_log_path.open("a", encoding="utf-8") as handle:
            handle.write(stamped + "\n")

    emit(
        f"waiting for Oxia load-balancer to converge "
        f"(quiet_window={quiet_window_seconds:.0f}s, max_wait={max_wait_seconds:.0f}s)"
    )
    emit(
        "rationale: fresh namespaces get uneven initial shard placement; the balancer "
        "will swap shards to even it out. Starting brokers during that churn causes "
        "a FENCED / 409 storm. Holding here until no swaps have been proposed for a "
        "full balancer tick."
    )
    emit(f"tailing {coordinator_log_path}")

    started_at = time.monotonic()
    deadline = started_at + max_wait_seconds
    last_swap_at = started_at
    last_progress_at = started_at
    total_swaps = 0
    from_counts: dict[str, int] = {}
    to_counts: dict[str, int] = {}
    file_position = 0
    trailing_buffer = ""

    # Seed the position at the current end of the coordinator log so we
    # only react to swaps proposed *after* we started waiting. Stale lines
    # from an earlier settle pass (unlikely but possible if the phase is
    # re-run) would otherwise trip the quiet-window reset indefinitely.
    if coordinator_log_path.exists():
        file_position = coordinator_log_path.stat().st_size
        emit(f"starting at log offset {file_position} bytes")
    else:
        emit("coordinator log does not exist yet; will tail once it appears")

    while True:
        now = time.monotonic()
        if coordinator_log_path.exists():
            try:
                with coordinator_log_path.open("rb") as handle:
                    handle.seek(file_position)
                    chunk = handle.read()
                    file_position = handle.tell()
            except OSError as exc:
                emit(f"warning: failed to read coordinator log: {exc}")
                chunk = b""
            if chunk:
                text = trailing_buffer + chunk.decode("utf-8", errors="replace")
                lines = text.split("\n")
                trailing_buffer = lines[-1]
                for raw_line in lines[:-1]:
                    line = _ANSI_ESCAPE.sub("", raw_line)
                    if not _OXIA_SWAP_LINE.search(line):
                        continue
                    total_swaps += 1
                    last_swap_at = now
                    from_match = _OXIA_SWAP_FROM_NAME.search(line)
                    to_match = _OXIA_SWAP_TO_NAME.search(line)
                    from_name = from_match.group(1) if from_match else "?"
                    to_name = to_match.group(1) if to_match else "?"
                    from_counts[from_name] = from_counts.get(from_name, 0) + 1
                    to_counts[to_name] = to_counts.get(to_name, 0) + 1
                    emit(
                        f"observed swap #{total_swaps}: {from_name} -> {to_name} "
                        f"(resetting quiet window)"
                    )

        quiet_for = now - last_swap_at
        elapsed = now - started_at

        if now - last_progress_at >= progress_interval_seconds:
            emit(
                f"still waiting: elapsed={elapsed:.0f}s, "
                f"quiet_for={quiet_for:.0f}s/{quiet_window_seconds:.0f}s, "
                f"total_swaps_seen={total_swaps}"
            )
            last_progress_at = now

        if quiet_for >= quiet_window_seconds and total_swaps >= 0 and elapsed >= quiet_window_seconds:
            emit(
                f"converged: no swaps for {quiet_for:.0f}s "
                f"(elapsed={elapsed:.0f}s, total_swaps_seen={total_swaps})"
            )
            if total_swaps > 0:
                emit(
                    "swap tally by 'from' node: "
                    + ", ".join(
                        f"{name}={count}" for name, count in sorted(from_counts.items())
                    )
                )
                emit(
                    "swap tally by 'to' node:   "
                    + ", ".join(
                        f"{name}={count}" for name, count in sorted(to_counts.items())
                    )
                )
            return

        if now >= deadline:
            emit(
                f"WARNING: reached max_wait={max_wait_seconds:.0f}s without a full "
                f"{quiet_window_seconds:.0f}s quiet window "
                f"(quiet_for={quiet_for:.0f}s, total_swaps_seen={total_swaps}). "
                f"Proceeding anyway; expect error noise."
            )
            return

        time.sleep(poll_interval_seconds)


def wait_for_tcp_listen(
    host: str,
    port: int,
    *,
    timeout_seconds: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError as exc:
            last_error = exc
        time.sleep(0.1)
    raise LoadtestOrchestratorError(
        f"timed out waiting for TCP listener on {host}:{port}: {last_error}"
    )


def wait_for_oxia_ready(
    resources: StackResources,
    *,
    timeout_seconds: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
) -> None:
    script = (
        "import oxia\n"
        f"client = oxia.Client({resources.oxia.service_address!r}, namespace={resources.oxia.namespace!r})\n"
        "client.close()\n"
    )
    deadline = time.monotonic() + timeout_seconds
    last_error: str | None = None
    while time.monotonic() < deadline:
        remaining = max(5.0, deadline - time.monotonic())
        completed = subprocess.run(
            [str(resources.repo_python), "-c", script],
            cwd=str(resources.repo_root),
            capture_output=True,
            text=True,
            check=False,
            timeout=min(35.0, remaining),
        )
        if completed.returncode == 0:
            return
        last_error = (completed.stderr or completed.stdout).strip()
        time.sleep(0.5)
    raise LoadtestOrchestratorError(
        f"timed out waiting for Oxia readiness at {resources.oxia.service_address}: {last_error}"
    )


def ensure_minio_bucket(resources: StackResources, bucket: str) -> None:
    script = """
import boto3
from botocore.exceptions import ClientError
import sys

bucket = sys.argv[1]
endpoint_url = sys.argv[2]
region_name = sys.argv[3]
access_key_id = sys.argv[4]
secret_access_key = sys.argv[5]

client = boto3.client(
    "s3",
    endpoint_url=endpoint_url,
    region_name=region_name,
    aws_access_key_id=access_key_id,
    aws_secret_access_key=secret_access_key,
)

try:
    client.head_bucket(Bucket=bucket)
except ClientError as exc:
    code = str(exc.response.get("Error", {}).get("Code", ""))
    if code not in {"404", "NoSuchBucket", "NotFound"}:
        raise
    client.create_bucket(Bucket=bucket)
"""
    completed = subprocess.run(
        [
            str(resources.repo_python),
            "-c",
            script,
            bucket,
            resources.minio.endpoint_url(),
            os.environ.get("LLOG_S3_REGION_NAME", DEFAULT_MINIO_REGION),
            resources.minio.root_user,
            resources.minio.root_password,
        ],
        cwd=str(resources.repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise LoadtestOrchestratorError(
            "failed to create or verify MinIO bucket: "
            + (completed.stderr or completed.stdout).strip()
        )


def snapshot_environment(*, extra_keys: Iterable[str] = ()) -> dict[str, str]:
    keys = set(_DEFAULT_ENV_KEYS)
    keys.update(extra_keys)
    for key in os.environ:
        if key.startswith(_DEFAULT_ENV_PREFIXES):
            keys.add(key)
    return {
        key: os.environ[key]
        for key in sorted(keys)
        if key in os.environ and key not in _REDACTED_ENV_KEYS
    }


def snapshot_git(repo_root: str | Path = ".") -> dict[str, object]:
    root = Path(repo_root)
    return {
        "branch": _git_capture(root, ["rev-parse", "--abbrev-ref", "HEAD"]),
        "commit_sha": _git_capture(root, ["rev-parse", "HEAD"]),
        "dirty_worktree": bool(_git_capture(root, ["status", "--short"])),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Local-process load-test stack orchestration.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    up_parser = subparsers.add_parser(
        "up",
        help="Start the object-store backend, Oxia, and brokers for one scenario.",
    )
    up_parser.add_argument("--scenario", required=True)
    up_parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))
    up_parser.add_argument("--run-id")

    run_parser = subparsers.add_parser(
        "run",
        help="Start the stack, run the metrics collector and HTTP hammer, then tear down.",
    )
    run_parser.add_argument("--scenario", required=True)
    run_parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))
    run_parser.add_argument("--run-id")
    run_parser.add_argument(
        "--cleanup",
        action="store_true",
        help=(
            "After the run completes, delete bucket objects under the configured "
            "root prefix and wipe the local MinIO data dir and Oxia tree. Same as "
            "running `python -m loadtest.cleanup` against the resulting run-dir."
        ),
    )

    status_parser = subparsers.add_parser("status", help="Show process status for one run directory.")
    status_parser.add_argument("--run-dir", required=True)

    precreate_parser = subparsers.add_parser(
        "precreate",
        help="Run idempotent partition pre-create against an existing stack run directory.",
    )
    precreate_parser.add_argument("--run-dir", required=True)

    down_parser = subparsers.add_parser("down", help="Stop all tracked processes for one run directory.")
    down_parser.add_argument("--run-dir", required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.command == "up":
        scenario = LoadTestScenario.from_path(args.scenario)
        run_dir = up_stack(
            scenario,
            results_dir=args.results_dir,
            run_id=args.run_id,
        )
        print(str(run_dir))
        return 0

    if args.command == "run":
        scenario = LoadTestScenario.from_path(args.scenario)
        run_dir = run_stack(
            scenario,
            results_dir=args.results_dir,
            run_id=args.run_id,
        )
        print(str(run_dir))
        if args.cleanup:
            from loadtest.cleanup import cleanup_run

            cleanup_report = cleanup_run(run_dir)
            print(json.dumps(cleanup_report, indent=2, sort_keys=True))
        return 0

    if args.command == "status":
        print(json.dumps(status_stack(args.run_dir), indent=2, sort_keys=True))
        return 0

    if args.command == "precreate":
        print(str(precreate_stack(args.run_dir)))
        return 0

    if args.command == "down":
        print(json.dumps(down_stack(args.run_dir), indent=2, sort_keys=True))
        return 0

    raise LoadtestOrchestratorError(f"unsupported command: {args.command}")


def _build_oxia_layout(
    scenario: LoadTestScenario,
    *,
    run_dir: Path,
    host: str,
    namespace: str,
    reservations: list[ReservedPort],
) -> OxiaLayout:
    oxia_root = run_dir / "oxia"
    oxia_root.mkdir(parents=True, exist_ok=True)
    configs_dir = oxia_root / "configs"
    configs_dir.mkdir(parents=True, exist_ok=True)

    if scenario.oxia_mode == OxiaMode.CLUSTERED:
        coordinator_ports = reserve_tcp_ports(3, host=host, start_port=DEFAULT_FIRST_COORDINATOR_PORT)
        reservations.extend(coordinator_ports)
        coordinator = OxiaCoordinatorConfig(
            host=host,
            internal_port=coordinator_ports[0].port,
            admin_port=coordinator_ports[1].port,
            metrics_port=coordinator_ports[2].port,
            config_path=configs_dir / "coordinator.yaml",
            cluster_config_path=configs_dir / "cluster.yaml",
            metadata_path=oxia_root / "cluster-status.json",
        )

        data_server_ports = reserve_tcp_ports(
            scenario.oxia_dataserver_count * 3,
            host=host,
            start_port=DEFAULT_FIRST_DATASERVER_PORT,
        )
        reservations.extend(data_server_ports)

        data_servers: list[OxiaDataServerConfig] = []
        for index in range(scenario.oxia_dataserver_count):
            offset = index * 3
            data_server = OxiaDataServerConfig(
                index=index,
                name=f"oxia-dataserver-{index:03d}",
                host=host,
                public_port=data_server_ports[offset].port,
                internal_port=data_server_ports[offset + 1].port,
                metrics_port=data_server_ports[offset + 2].port,
                config_path=configs_dir / f"dataserver-{index:03d}.yaml",
                wal_dir=oxia_root / f"dataserver-{index:03d}" / "wal",
                data_dir=oxia_root / f"dataserver-{index:03d}" / "db",
            )
            data_servers.append(data_server)

        _write_yaml(
            coordinator.cluster_config_path,
            _cluster_config_payload(
                namespace=namespace,
                replication_factor=scenario.oxia_replication_factor,
                initial_shard_count=scenario.oxia_initial_shard_count,
                data_servers=data_servers,
            ),
        )
        _write_yaml(
            coordinator.config_path,
            {
                "cluster": {
                    "configPath": str(coordinator.cluster_config_path),
                },
                "server": {
                    "admin": {"bindAddress": coordinator.admin_address()},
                    "internal": {"bindAddress": coordinator.internal_address()},
                },
                "metadata": {
                    "providerName": "file",
                    "file": {"path": str(coordinator.metadata_path)},
                },
                "observability": {
                    "metric": {
                        "enabled": True,
                        "bindAddress": coordinator.metrics_address(),
                    },
                    "log": {"level": "info"},
                },
            },
        )
        for data_server in data_servers:
            _write_yaml(
                data_server.config_path,
                {
                    "server": {
                        "public": {"bindAddress": data_server.public_address()},
                        "internal": {"bindAddress": data_server.internal_address()},
                    },
                    "storage": {
                        "wal": {
                            "dir": str(data_server.wal_dir),
                            "sync": True,
                            "retention": "1h",
                        },
                        "database": {
                            "dir": str(data_server.data_dir),
                            "readCacheSizeMB": 100,
                        },
                        "notification": {"retention": "1h"},
                    },
                    "scheduler": {
                        "checksum": {
                            "interval": "5m",
                        }
                    },
                    "observability": {
                        "metric": {
                            "enabled": True,
                            "bindAddress": data_server.metrics_address(),
                        },
                        "log": {"level": "info"},
                    },
                },
            )

        return OxiaLayout(
            mode=OxiaMode.CLUSTERED.value,
            namespace=namespace,
            service_address=data_servers[0].public_address(),
            coordinator=coordinator,
            data_servers=data_servers,
            standalone_shard_count=None,
        )

    standalone_ports = reserve_tcp_ports(2, host=host, start_port=DEFAULT_FIRST_DATASERVER_PORT)
    reservations.extend(standalone_ports)
    standalone = OxiaDataServerConfig(
        index=max(scenario.oxia_initial_shard_count, 1) - 1,
        name="oxia-standalone",
        host=host,
        public_port=standalone_ports[0].port,
        internal_port=0,
        metrics_port=standalone_ports[1].port,
        config_path=configs_dir / "standalone-unused.yaml",
        wal_dir=oxia_root / "standalone" / "wal",
        data_dir=oxia_root / "standalone" / "db",
    )
    return OxiaLayout(
        mode=OxiaMode.STANDALONE.value,
        namespace=namespace,
        service_address=standalone.public_address(),
        coordinator=None,
        data_servers=[standalone],
        standalone_shard_count=scenario.oxia_initial_shard_count,
    )


def _cluster_config_payload(
    *,
    namespace: str,
    replication_factor: int,
    initial_shard_count: int,
    data_servers: Sequence[OxiaDataServerConfig],
) -> dict[str, object]:
    return {
        "namespaces": [
            {
                "name": namespace,
                "initialShardCount": initial_shard_count,
                "replicationFactor": replication_factor,
                "notificationsEnabled": True,
            }
        ],
        "servers": [
            {
                "name": server.name,
                "public": server.public_address(),
                "internal": server.internal_address(),
            }
            for server in data_servers
        ],
    }


def _read_process_metadata(run_dir: str | Path) -> list[dict[str, object]]:
    path = Path(run_dir) / PROCESS_METADATA_FILENAME
    if not path.exists():
        return []
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise LoadtestOrchestratorError(f"{path} must contain a JSON list")
    return payload


def _snapshot_process_metadata(process_payload: list[dict[str, object]]) -> list[dict[str, object]]:
    updated: list[dict[str, object]] = []
    for process in process_payload:
        current = dict(process)
        pid = current.get("pid")
        current["running"] = bool(isinstance(pid, int) and is_pid_running(pid))
        updated.append(current)
    return updated


def _write_processes_snapshot(run_dir: Path, processes: Sequence[ManagedProcess]) -> None:
    _write_json(run_dir / PROCESS_METADATA_FILENAME, [process.to_dict() for process in processes])


def _stack_ports_payload(resources: StackResources) -> dict[str, object]:
    return {
        "minio": {
            "api_port": resources.minio.api_port,
            "console_port": resources.minio.console_port,
        },
        "hammer_metrics_exporter": None
        if resources.hammer_metrics_exporter is None
        else {
            "port": resources.hammer_metrics_exporter.port,
        },
        "consumers": [
            {
                "index": consumer.index,
                "port": consumer.port,
            }
            for consumer in resources.consumers
        ],
        "compactors": [
            {
                "index": compactor.index,
                "port": compactor.port,
                "workers": compactor.workers,
            }
            for compactor in resources.compactors
        ],
        "oxia": {
            "mode": resources.oxia.mode,
            "service_address": resources.oxia.service_address,
            "coordinator": None
            if resources.oxia.coordinator is None
            else {
                "internal_port": resources.oxia.coordinator.internal_port,
                "admin_port": resources.oxia.coordinator.admin_port,
                "metrics_port": resources.oxia.coordinator.metrics_port,
            },
            "data_servers": [
                {
                    "index": server.index,
                    "public_port": server.public_port,
                    "internal_port": server.internal_port,
                    "metrics_port": server.metrics_port,
                }
                for server in resources.oxia.data_servers
            ],
        },
        "brokers": [broker.to_dict() for broker in resources.brokers],
    }


def _git_capture(repo_root: Path, args: Sequence[str]) -> str | None:
    completed = subprocess.run(
        ["git", *args],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        return None
    return completed.stdout.strip()


def _write_subprocess_log(
    path: str | Path,
    *,
    command: Sequence[str],
    completed: subprocess.CompletedProcess[str],
) -> None:
    lines = [
        "command: " + " ".join(command),
        f"returncode: {completed.returncode}",
        "",
        "stdout:",
        completed.stdout.rstrip(),
        "",
        "stderr:",
        completed.stderr.rstrip(),
        "",
    ]
    Path(path).write_text("\n".join(lines), encoding="utf-8")


def _broker_from_payload(payload: object) -> BrokerConfig:
    if not isinstance(payload, dict):
        raise ValueError("stack brokers entries must be objects")
    return BrokerConfig.from_dict(payload)


def _consumer_from_payload(payload: object) -> ConsumerConfig:
    if not isinstance(payload, dict):
        raise ValueError("stack consumer entries must be objects")
    return ConsumerConfig.from_dict(payload)


def _compactor_from_payload(payload: object) -> CompactorConfig:
    if not isinstance(payload, dict):
        raise ValueError("stack compactor entries must be objects")
    return CompactorConfig.from_dict(payload)


def _hammer_metrics_exporter_from_payload(payload: object) -> HammerMetricsExporterConfig:
    if not isinstance(payload, dict):
        raise ValueError("stack hammer_metrics_exporter must be an object")
    return HammerMetricsExporterConfig.from_dict(payload)


def _oxia_data_server_from_payload(payload: object) -> OxiaDataServerConfig:
    if not isinstance(payload, dict):
        raise ValueError("Oxia dataserver entries must be objects")
    return OxiaDataServerConfig.from_dict(payload)


def _write_json(path: str | Path, payload: object) -> None:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _write_yaml(path: str | Path, payload: object) -> None:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(_render_yaml(payload) + "\n", encoding="utf-8")


def _render_yaml(payload: object) -> str:
    return "\n".join(_render_yaml_lines(payload, indent=0))


def _render_yaml_lines(payload: object, *, indent: int) -> list[str]:
    prefix = " " * indent
    if isinstance(payload, dict):
        lines: list[str] = []
        for key, value in payload.items():
            if isinstance(value, (dict, list)):
                lines.append(f"{prefix}{key}:")
                lines.extend(_render_yaml_lines(value, indent=indent + 2))
            else:
                lines.append(f"{prefix}{key}: {_render_yaml_scalar(value)}")
        return lines
    if isinstance(payload, list):
        lines = []
        for item in payload:
            if isinstance(item, (dict, list)):
                nested = _render_yaml_lines(item, indent=indent + 2)
                first, *rest = nested
                lines.append(f"{prefix}- {first.strip()}")
                lines.extend(rest)
            else:
                lines.append(f"{prefix}- {_render_yaml_scalar(item)}")
        return lines
    return [f"{prefix}{_render_yaml_scalar(payload)}"]


def _render_yaml_scalar(value: object) -> str:
    if value is True:
        return "true"
    if value is False:
        return "false"
    if value is None:
        return "null"
    if isinstance(value, (int, float)):
        return str(value)
    return json.dumps(str(value))


__all__ = [
    "BrokerConfig",
    "CompactorConfig",
    "ConsumerConfig",
    "DEFAULT_BROKER_HOST",
    "DEFAULT_FIRST_BROKER_PORT",
    "DEFAULT_RESULTS_DIR",
    "HammerMetricsExporterConfig",
    "LoadtestOrchestratorError",
    "MinioConfig",
    "OxiaCoordinatorConfig",
    "OxiaDataServerConfig",
    "OxiaLayout",
    "StackResources",
    "broker_id_for_index",
    "build_broker_configs",
    "build_broker_env",
    "build_consumer_configs",
    "build_consumer_env",
    "build_consumer_process_spec",
    "build_consume_hammer_process_spec",
    "build_hammer_metrics_exporter_process_spec",
    "build_hammer_process_spec",
    "build_iostat_process_spec",
    "build_kernel_sampler_process_spec",
    "build_metrics_collector_process_spec",
    "build_minio_io_sampler_process_spec",
    "build_minio_admin_trace_process_spec",
    "build_pidstat_process_spec",
    "build_compactor_process_spec",
    "build_broker_process_spec",
    "collect_final_metrics_snapshot",
    "create_run_id",
    "down_stack",
    "load_run_scenario",
    "load_stack_resources",
    "main",
    "parse_args",
    "precreate_stack",
    "prepare_run_artifacts",
    "prepare_run_directory",
    "prepare_stack_resources",
    "reserve_broker_ports",
    "resolve_consume_hammer_command_prefix",
    "resolve_hammer_command_prefix",
    "resolve_loopback_prometheus_sync_script",
    "resolve_minio_observed_pid",
    "resolve_minio_client_runtime",
    "resolve_minio_runtime",
    "resolve_oxia_command_prefix",
    "run_stack",
    "snapshot_environment",
    "snapshot_git",
    "sync_loopback_prometheus_targets",
    "start_stack",
    "status_stack",
    "up_stack",
]


if __name__ == "__main__":
    raise SystemExit(main())
