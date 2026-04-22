from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tarfile
import urllib.error
import urllib.request
import venv
from typing import Any, Iterator

from loadtest.cleanup import cleanup_run
from loadtest.orchestrate import (
    DEFAULT_RESULTS_DIR,
    LoadtestOrchestratorError,
    ensure_repo_python_runtime,
    resolve_consume_hammer_command_prefix,
    resolve_hammer_command_prefix,
    resolve_oxia_command_prefix,
    run_stack,
)
from loadtest.quick_observability import (
    STATE_PATH as QUICK_OBSERVABILITY_STATE_PATH,
    down_command as quick_observability_down_command,
    run_command as quick_observability_run_command,
)
from loadtest.scenario import LoadTestScenario

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_VENV_DIR = REPO_ROOT / ".venv-loadtest"
DEFAULT_VENV_PYTHON = DEFAULT_VENV_DIR / "bin" / "python"
DEFAULT_CACHE_BIN_DIR = REPO_ROOT / ".cache" / "loadtest" / "bin"
DEFAULT_DOTENV_PATH = REPO_ROOT / ".env"
DEFAULT_EC2_CONTEXT_FILENAME = "ec2-context.json"
DEFAULT_REPORT_FILENAME = "ec2-report.json"
DEFAULT_HOST_PROMETHEUS_PORT = 9090
DEFAULT_HOST_GRAFANA_PORT = 3000
DEFAULT_SMOKE_SCENARIO = "loadtest/run-configs/public-s3-demo-5m.json"
DEFAULT_SMOKE_WARMUP_SECONDS = 5
DEFAULT_SMOKE_DURATION_SECONDS = 20
DEFAULT_SMOKE_COOLDOWN_SECONDS = 5


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="EC2-oriented wrapper for the loadtest harness.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    bootstrap_parser = subparsers.add_parser(
        "bootstrap",
        help="Create the repo venv, install Python deps, and build cached binaries when possible.",
    )
    bootstrap_parser.add_argument("--venv-path", default=str(DEFAULT_VENV_DIR))
    bootstrap_parser.add_argument(
        "--skip-go-build",
        action="store_true",
        help="Skip building cached Go binaries even if Go is available.",
    )

    preflight_parser = subparsers.add_parser(
        "preflight",
        help="Validate runtime, launchers, S3 access, and optional observability prerequisites.",
    )
    _add_common_run_args(preflight_parser)
    preflight_parser.add_argument(
        "--with-observability",
        action="store_true",
        help="Also validate Docker and the observability host ports.",
    )

    run_parser = subparsers.add_parser(
        "run",
        help="Run one external-S3 scenario with EC2-friendly defaults.",
    )
    _add_common_run_args(run_parser)
    run_parser.add_argument("--warmup-seconds", type=int)
    run_parser.add_argument("--duration-seconds", type=int)
    run_parser.add_argument("--cooldown-seconds", type=int)
    run_parser.add_argument(
        "--with-observability",
        action="store_true",
        help="Run through quick_observability instead of the headless stack runner.",
    )
    run_parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Delete only this run's S3 prefix and local Oxia/MinIO state after the run.",
    )

    smoke_parser = subparsers.add_parser(
        "smoke",
        help="Run a short external-S3 smoke scenario and clean its prefix up by default.",
    )
    _add_common_run_args(
        smoke_parser,
        scenario_required=False,
        default_scenario=DEFAULT_SMOKE_SCENARIO,
    )
    smoke_parser.add_argument(
        "--warmup-seconds",
        type=int,
        default=DEFAULT_SMOKE_WARMUP_SECONDS,
    )
    smoke_parser.add_argument(
        "--duration-seconds",
        type=int,
        default=DEFAULT_SMOKE_DURATION_SECONDS,
    )
    smoke_parser.add_argument(
        "--cooldown-seconds",
        type=int,
        default=DEFAULT_SMOKE_COOLDOWN_SECONDS,
    )
    smoke_parser.add_argument(
        "--with-observability",
        action="store_true",
        help="Run the smoke through quick_observability instead of the headless stack runner.",
    )
    smoke_parser.add_argument(
        "--keep-artifacts",
        action="store_true",
        help="Keep the run prefix and local stack state instead of cleaning up automatically.",
    )

    report_parser = subparsers.add_parser(
        "report",
        help="Print a concise JSON report for one run directory or for the latest run.",
    )
    report_parser.add_argument("run_dir", nargs="?", default="latest")
    report_parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))

    bundle_parser = subparsers.add_parser(
        "bundle",
        help="Create one tar.gz bundle from a run directory or from the latest run.",
    )
    bundle_parser.add_argument("run_dir", nargs="?", default="latest")
    bundle_parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))
    bundle_parser.add_argument("--output")

    cleanup_parser = subparsers.add_parser(
        "cleanup",
        help="Cleanup one run directory or the latest run using the current credential chain.",
    )
    cleanup_parser.add_argument("run_dir", nargs="?", default="latest")
    cleanup_parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))

    return parser.parse_args(argv)


def _add_common_run_args(
    parser: argparse.ArgumentParser,
    *,
    scenario_required: bool = True,
    default_scenario: str | None = None,
) -> None:
    parser.add_argument(
        "--scenario",
        required=scenario_required,
        default=default_scenario,
    )
    parser.add_argument("--bucket")
    parser.add_argument("--region")
    parser.add_argument("--prefix")
    parser.add_argument("--endpoint-url")
    parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))
    parser.add_argument("--python")
    parser.add_argument("--dotenv-path", default=str(DEFAULT_DOTENV_PATH))


def _print_json(payload: object) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True))


def _load_dotenv(path: str | Path) -> dict[str, str]:
    dotenv_path = Path(path)
    if not dotenv_path.exists():
        return {}
    payload: dict[str, str] = {}
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        payload[key] = value
    return payload


def _first_non_empty(*values: str | None) -> str | None:
    for value in values:
        if value is None:
            continue
        stripped = value.strip()
        if stripped:
            return stripped
    return None


def _default_repo_python() -> Path:
    override = os.environ.get("LLOG_LOADTEST_PYTHON")
    if override:
        return Path(override).expanduser()
    if DEFAULT_VENV_PYTHON.exists():
        return DEFAULT_VENV_PYTHON
    return Path(sys.executable).resolve()


def _resolve_repo_python(args: argparse.Namespace) -> Path:
    if args.python:
        return Path(args.python).expanduser()
    return _default_repo_python()


def _build_runtime_env(
    args: argparse.Namespace,
    dotenv: dict[str, str],
    *,
    scenario_name: str,
) -> dict[str, str]:
    bucket = _first_non_empty(
        args.bucket,
        os.environ.get("LLOG_S3_BUCKET"),
        os.environ.get("S3_BUCKET"),
        dotenv.get("LLOG_S3_BUCKET"),
        dotenv.get("S3_BUCKET"),
    )
    if bucket is None:
        raise LoadtestOrchestratorError(
            "missing S3 bucket. Pass --bucket or set LLOG_S3_BUCKET/S3_BUCKET."
        )

    region = _first_non_empty(
        args.region,
        os.environ.get("LLOG_S3_REGION_NAME"),
        os.environ.get("AWS_REGION"),
        os.environ.get("AWS_DEFAULT_REGION"),
        os.environ.get("S3_REGION"),
        dotenv.get("LLOG_S3_REGION_NAME"),
        dotenv.get("AWS_REGION"),
        dotenv.get("AWS_DEFAULT_REGION"),
        dotenv.get("S3_REGION"),
    )
    endpoint_url = _first_non_empty(
        args.endpoint_url,
        os.environ.get("LLOG_S3_ENDPOINT_URL"),
        os.environ.get("S3_ENDPOINT_URL"),
        dotenv.get("LLOG_S3_ENDPOINT_URL"),
        dotenv.get("S3_ENDPOINT_URL"),
    )
    prefix = _first_non_empty(
        args.prefix,
        os.environ.get("LLOG_ROOT_PREFIX"),
        dotenv.get("LLOG_ROOT_PREFIX"),
    )
    if prefix is None:
        prefix = (
            f"ec2-{scenario_name}-"
            f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
        )

    repo_python = _resolve_repo_python(args)
    runtime_env = dict(dotenv)
    runtime_env.update(
        {
            "LLOG_LOADTEST_EXTERNAL_S3": "1",
            "LLOG_LOADTEST_PYTHON": str(repo_python),
            "LLOG_S3_BUCKET": bucket,
            "LLOG_ROOT_PREFIX": prefix,
        }
    )
    if region is not None:
        runtime_env["LLOG_S3_REGION_NAME"] = region
        runtime_env.setdefault("AWS_REGION", region)
    if endpoint_url is not None:
        runtime_env["LLOG_S3_ENDPOINT_URL"] = endpoint_url
    return runtime_env


@contextmanager
def _temporary_environ(overrides: dict[str, str]) -> Iterator[None]:
    previous: dict[str, str | None] = {}
    try:
        for key, value in overrides.items():
            previous[key] = os.environ.get(key)
            os.environ[key] = value
        yield
    finally:
        for key, old_value in previous.items():
            if old_value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old_value


def _build_python_env_probe_script() -> str:
    return """
import json
import os

import boto3
from botocore.config import Config

session = boto3.session.Session()
credentials = session.get_credentials()
credential_source = None if credentials is None else getattr(credentials, "method", None)

region_name = (
    os.environ.get("LLOG_S3_REGION_NAME")
    or os.environ.get("AWS_REGION")
    or os.environ.get("AWS_DEFAULT_REGION")
    or "us-east-1"
)

client_kwargs = {
    "region_name": region_name,
    "config": Config(s3={"addressing_style": "path"}),
}
endpoint_url = os.environ.get("LLOG_S3_ENDPOINT_URL")
if endpoint_url:
    client_kwargs["endpoint_url"] = endpoint_url

access_key_id = os.environ.get("LLOG_S3_ACCESS_KEY_ID") or os.environ.get("AWS_ACCESS_KEY_ID")
if access_key_id:
    client_kwargs["aws_access_key_id"] = access_key_id

secret_access_key = (
    os.environ.get("LLOG_S3_SECRET_ACCESS_KEY")
    or os.environ.get("AWS_SECRET_ACCESS_KEY")
)
if secret_access_key:
    client_kwargs["aws_secret_access_key"] = secret_access_key

session_token = os.environ.get("LLOG_S3_SESSION_TOKEN") or os.environ.get("AWS_SESSION_TOKEN")
if session_token:
    client_kwargs["aws_session_token"] = session_token

bucket = os.environ["LLOG_S3_BUCKET"]
client = session.client("s3", **client_kwargs)
client.head_bucket(Bucket=bucket)
location = client.get_bucket_location(Bucket=bucket).get("LocationConstraint")
if not location:
    resolved_region = "us-east-1"
elif location == "EU":
    resolved_region = "eu-west-1"
else:
    resolved_region = location

print(
    json.dumps(
        {
            "bucket": bucket,
            "client_region": region_name,
            "resolved_region": resolved_region,
            "credential_source": credential_source,
        }
    )
)
"""


def _probe_s3_access(repo_python: Path, runtime_env: dict[str, str]) -> dict[str, str | None]:
    completed = subprocess.run(
        [str(repo_python), "-c", _build_python_env_probe_script()],
        cwd=str(REPO_ROOT),
        env={**os.environ, **runtime_env},
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        raise LoadtestOrchestratorError(f"failed to validate S3 bucket access: {detail}")
    payload = json.loads(completed.stdout)
    if not isinstance(payload, dict):
        raise LoadtestOrchestratorError("invalid S3 probe payload")
    return {
        "bucket": payload.get("bucket"),
        "client_region": payload.get("client_region"),
        "resolved_region": payload.get("resolved_region"),
        "credential_source": payload.get("credential_source"),
    }


def _ensure_results_dir_writable(results_dir: str | Path) -> Path:
    path = Path(results_dir).resolve()
    path.mkdir(parents=True, exist_ok=True)
    probe = path / ".write-probe"
    probe.write_text("ok", encoding="utf-8")
    probe.unlink()
    return path


def _free_disk_gib(path: str | Path) -> float:
    usage = shutil.disk_usage(path)
    return usage.free / (1024 ** 3)


def _port_is_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def _find_free_port(start_port: int) -> int:
    port = start_port
    while port < start_port + 1000:
        if _port_is_free(port):
            return port
        port += 1
    raise LoadtestOrchestratorError(
        f"could not find a free TCP port starting at {start_port}"
    )


def _resolve_run_target(
    target: str,
    *,
    results_dir: str | Path,
) -> Path:
    if target != "latest":
        return Path(target).resolve()
    results_root = Path(results_dir).resolve()
    candidates = sorted(
        [path for path in results_root.iterdir() if path.is_dir()],
        key=lambda path: path.name,
    )
    if not candidates:
        raise LoadtestOrchestratorError(f"no runs found under {results_root}")
    return candidates[-1]


def _load_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    payload = json.loads(path.read_text(encoding="utf-8"))
    return payload if isinstance(payload, dict) else None


def _sum_int(values: list[int | None]) -> int | None:
    filtered = [value for value in values if isinstance(value, int)]
    if not filtered:
        return None
    return sum(filtered)


def _sum_float(values: list[float | int | None]) -> float | None:
    filtered = [float(value) for value in values if isinstance(value, (int, float))]
    if not filtered:
        return None
    return sum(filtered)


def _max_int(values: list[int | None]) -> int | None:
    filtered = [value for value in values if isinstance(value, int)]
    if not filtered:
        return None
    return max(filtered)


def _aggregate_counts(entries: list[dict[str, Any]]) -> dict[str, int]:
    totals: dict[str, int] = {}
    for entry in entries:
        for key, value in entry.items():
            if not isinstance(key, str) or not isinstance(value, int):
                continue
            totals[key] = totals.get(key, 0) + value
    return dict(sorted(totals.items()))


def _compactor_report(summary: dict[str, Any]) -> dict[str, Any] | None:
    latest_compactors = summary.get("latest_compactors")
    if not isinstance(latest_compactors, dict) or not latest_compactors:
        return None

    ok_entries = [
        entry
        for entry in latest_compactors.values()
        if isinstance(entry, dict) and bool(entry.get("ok"))
    ]
    compactor_metrics = [
        entry.get("metrics")
        for entry in ok_entries
        if isinstance(entry.get("metrics"), dict)
    ]
    compactor_sections = [
        metrics.get("compactor")
        for metrics in compactor_metrics
        if isinstance(metrics.get("compactor"), dict)
    ]
    compaction_sections = [
        metrics.get("compaction")
        for metrics in compactor_metrics
        if isinstance(metrics.get("compaction"), dict)
    ]
    return {
        "configured_count": len(latest_compactors),
        "sampled_count": len(ok_entries),
        "inflight": _sum_int(
            [section.get("inflight") for section in compactor_sections]
        ),
        "consecutive_error_count_max": _max_int(
            [section.get("consecutive_error_count") for section in compactor_sections]
        ),
        "runs_total": _aggregate_counts(
            [
                section.get("runs_total")
                for section in compaction_sections
                if isinstance(section.get("runs_total"), dict)
            ]
        ),
        "max_lag_offsets": _max_int(
            [section.get("max_lag_offsets") for section in compaction_sections]
        ),
        "output_mib_total": (
            _sum_float([section.get("output_bytes_total") for section in compaction_sections])
            or 0.0
        )
        / (1024 * 1024),
    }


def _report_payload(run_dir: str | Path) -> dict[str, Any]:
    resolved_run_dir = Path(run_dir).resolve()
    scenario = _load_json(resolved_run_dir / "resolved-config.json") or {}
    client_summary = _load_json(resolved_run_dir / "client-summary.json") or {}
    consume_summary = _load_json(resolved_run_dir / "consume-client-summary.json") or {}
    summary = _load_json(resolved_run_dir / "summary.json") or {}
    ec2_context = _load_json(resolved_run_dir / DEFAULT_EC2_CONTEXT_FILENAME) or {}
    latest_totals = summary.get("latest_totals") if isinstance(summary, dict) else {}
    if not isinstance(latest_totals, dict):
        latest_totals = {}
    warnings = summary.get("warnings") if isinstance(summary, dict) else []
    if not isinstance(warnings, list):
        warnings = []

    report: dict[str, Any] = {
        "run_dir": str(resolved_run_dir),
        "scenario_name": scenario.get("scenario_name"),
        "producer": {
            "successful_mib_per_sec": _nested_get(client_summary, "rates", "successful_mib_per_sec"),
            "latency_ms": {
                "p50": _nested_get(client_summary, "latency_ms", "p50"),
                "p95": _nested_get(client_summary, "latency_ms", "p95"),
                "p99": _nested_get(client_summary, "latency_ms", "p99"),
            },
            "peak_inflight": _nested_get(client_summary, "inflight_requests", "peak"),
        },
        "consumer": None,
        "compactor": _compactor_report(summary),
        "s3": {
            "put_uploaded_bytes": latest_totals.get("broker_s3_put_uploaded_bytes"),
            "estimated_request_cost_usd": latest_totals.get(
                "broker_s3_estimated_request_cost_usd"
            ),
            "bucket_stored_gb": latest_totals.get("bucket_stored_gb"),
            "estimated_monthly_storage_cost_usd": latest_totals.get(
                "estimated_monthly_storage_cost_usd"
            ),
        },
        "warnings": warnings,
    }
    if consume_summary:
        report["consumer"] = {
            "successful_mib_per_sec": _nested_get(
                consume_summary, "rates", "successful_mib_per_sec"
            ),
            "latency_ms": {
                "p50": _nested_get(consume_summary, "latency_ms", "p50"),
                "p95": _nested_get(consume_summary, "latency_ms", "p95"),
                "p99": _nested_get(consume_summary, "latency_ms", "p99"),
            },
            "empty_response_count": _nested_get(
                consume_summary, "totals", "empty_response_count"
            ),
        }
    if ec2_context:
        report["ec2"] = ec2_context
    return report


def _nested_get(payload: dict[str, Any], *path: str) -> Any:
    current: Any = payload
    for key in path:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def _build_scenario(
    scenario_path: str | Path,
    *,
    warmup_seconds: int | None = None,
    duration_seconds: int | None = None,
    cooldown_seconds: int | None = None,
    keep_stack_running: bool | None = None,
) -> LoadTestScenario:
    scenario = LoadTestScenario.from_path(scenario_path)
    payload = scenario.to_dict()
    if warmup_seconds is not None:
        payload["warmup_seconds"] = warmup_seconds
    if duration_seconds is not None:
        payload["duration_seconds"] = duration_seconds
    if cooldown_seconds is not None:
        payload["cooldown_seconds"] = cooldown_seconds
    if keep_stack_running is not None:
        payload["keep_stack_running"] = keep_stack_running
    return LoadTestScenario.from_dict(payload)


def _preflight_payload(
    args: argparse.Namespace,
    *,
    scenario: LoadTestScenario,
    runtime_env: dict[str, str],
    repo_python: Path,
) -> dict[str, Any]:
    results_dir = _ensure_results_dir_writable(args.results_dir)
    ensure_repo_python_runtime(repo_python)
    s3_info = _probe_s3_access(repo_python, runtime_env)
    if not runtime_env.get("LLOG_S3_REGION_NAME") and isinstance(
        s3_info.get("resolved_region"), str
    ):
        runtime_env["LLOG_S3_REGION_NAME"] = s3_info["resolved_region"]
        runtime_env.setdefault("AWS_REGION", s3_info["resolved_region"])

    with _temporary_environ(runtime_env):
        hammer_cwd, hammer_prefix = resolve_hammer_command_prefix(REPO_ROOT)
        consume_cwd: Path | None = None
        consume_prefix: tuple[str, ...] | None = None
        if scenario.consume_target_mib_per_sec_per_broker > 0:
            consume_cwd, consume_prefix = resolve_consume_hammer_command_prefix(REPO_ROOT)
        oxia_cwd, oxia_prefix = resolve_oxia_command_prefix(REPO_ROOT)

    observability: dict[str, Any] | None = None
    if getattr(args, "with_observability", False):
        docker_binary = shutil.which("docker")
        if docker_binary is None:
            raise LoadtestOrchestratorError(
                "docker is required for --with-observability"
            )
        prometheus_port = int(
            runtime_env.get(
                "LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT",
                str(DEFAULT_HOST_PROMETHEUS_PORT),
            )
        )
        grafana_port = int(
            runtime_env.get(
                "LLOG_OBSERVABILITY_HOST_GRAFANA_PORT",
                str(DEFAULT_HOST_GRAFANA_PORT),
            )
        )
        current_user = os.environ.get("USER") or os.environ.get("LOGNAME") or "ubuntu"
        host = socket.gethostname()
        observability = {
            "docker": docker_binary,
            "prometheus_port": prometheus_port,
            "grafana_port": grafana_port,
            "prometheus_port_free": _port_is_free(prometheus_port),
            "grafana_port_free": _port_is_free(grafana_port),
            "prometheus_url": f"http://127.0.0.1:{prometheus_port}",
            "grafana_url": f"http://127.0.0.1:{grafana_port}",
            "ssh_tunnel_command": (
                f"ssh -L {grafana_port}:127.0.0.1:{grafana_port} "
                f"-L {prometheus_port}:127.0.0.1:{prometheus_port} "
                f"{current_user}@{host}"
            ),
        }

    return {
        "scenario_name": scenario.scenario_name,
        "repo_python": str(repo_python),
        "results_dir": str(results_dir),
        "results_dir_free_gib": round(_free_disk_gib(results_dir), 2),
        "s3": s3_info,
        "launchers": {
            "hammer": {"cwd": str(hammer_cwd), "argv": list(hammer_prefix)},
            "consume_hammer": None
            if consume_cwd is None or consume_prefix is None
            else {"cwd": str(consume_cwd), "argv": list(consume_prefix)},
            "oxia": {"cwd": str(oxia_cwd), "argv": list(oxia_prefix)},
        },
        "observability": observability,
    }


def _imds_request(path: str) -> str | None:
    token_request = urllib.request.Request(
        "http://169.254.169.254/latest/api/token",
        data=b"",
        method="PUT",
        headers={"X-aws-ec2-metadata-token-ttl-seconds": "21600"},
    )
    try:
        with urllib.request.urlopen(token_request, timeout=1.0) as response:
            token = response.read().decode("utf-8")
    except (OSError, urllib.error.URLError):
        return None

    request = urllib.request.Request(
        f"http://169.254.169.254/latest/{path}",
        headers={"X-aws-ec2-metadata-token": token},
    )
    try:
        with urllib.request.urlopen(request, timeout=1.0) as response:
            return response.read().decode("utf-8")
    except (OSError, urllib.error.URLError):
        return None


def _instance_metadata() -> dict[str, Any]:
    identity_document = _imds_request("dynamic/instance-identity/document")
    if identity_document is None:
        return {}
    payload = json.loads(identity_document)
    if not isinstance(payload, dict):
        return {}
    instance_type = _imds_request("meta-data/instance-type")
    if instance_type:
        payload["instanceType"] = instance_type
    return payload


def _write_ec2_context(
    run_dir: str | Path,
    *,
    scenario: LoadTestScenario,
    runtime_env: dict[str, str],
    s3_info: dict[str, str | None],
) -> None:
    payload = {
        "captured_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "hostname": socket.gethostname(),
        "scenario_name": scenario.scenario_name,
        "repo_python": runtime_env.get("LLOG_LOADTEST_PYTHON"),
        "s3": {
            "bucket": runtime_env.get("LLOG_S3_BUCKET"),
            "configured_region": runtime_env.get("LLOG_S3_REGION_NAME"),
            "resolved_region": s3_info.get("resolved_region"),
            "endpoint_url": runtime_env.get("LLOG_S3_ENDPOINT_URL"),
            "credential_source": s3_info.get("credential_source"),
            "root_prefix": runtime_env.get("LLOG_ROOT_PREFIX"),
        },
        "instance": _instance_metadata(),
    }
    path = Path(run_dir) / DEFAULT_EC2_CONTEXT_FILENAME
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _ensure_observability_ports(runtime_env: dict[str, str]) -> None:
    if "LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT" not in runtime_env:
        runtime_env["LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT"] = str(
            _find_free_port(DEFAULT_HOST_PROMETHEUS_PORT)
        )
    if "LLOG_OBSERVABILITY_HOST_GRAFANA_PORT" not in runtime_env:
        runtime_env["LLOG_OBSERVABILITY_HOST_GRAFANA_PORT"] = str(
            _find_free_port(DEFAULT_HOST_GRAFANA_PORT)
        )


def _default_bundle_path(run_dir: Path) -> Path:
    return run_dir.parent / f"{run_dir.name}-artifacts.tar.gz"


def _bundle_filter(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
    path = Path(info.name)
    parts = path.parts
    if "oxia" in parts:
        return None
    for index in range(len(parts) - 1):
        if parts[index : index + 2] == ("minio", "data"):
            return None
    return info


def _bundle_run_dir(run_dir: str | Path, *, output_path: str | Path | None = None) -> Path:
    resolved_run_dir = Path(run_dir).resolve()
    bundle_path = (
        Path(output_path).expanduser().resolve()
        if output_path is not None
        else _default_bundle_path(resolved_run_dir)
    )
    bundle_path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(bundle_path, "w:gz") as archive:
        archive.add(
            str(resolved_run_dir),
            arcname=resolved_run_dir.name,
            filter=_bundle_filter,
        )
    return bundle_path


def bootstrap_command(args: argparse.Namespace) -> int:
    venv_path = Path(args.venv_path).expanduser()
    repo_python = venv_path / "bin" / "python"
    if not repo_python.exists():
        venv.EnvBuilder(with_pip=True).create(venv_path)

    subprocess.run(
        [str(repo_python), "-m", "pip", "install", "--upgrade", "pip", "setuptools", "wheel"],
        cwd=str(REPO_ROOT),
        check=True,
    )
    subprocess.run(
        [str(repo_python), "-m", "pip", "install", "-r", "requirements.txt"],
        cwd=str(REPO_ROOT),
        check=True,
    )

    built: dict[str, Any] = {}
    if not args.skip_go_build:
        go_binary = shutil.which(os.environ.get("LLOG_LOADTEST_GO_BIN", "go"))
        if go_binary is not None:
            DEFAULT_CACHE_BIN_DIR.mkdir(parents=True, exist_ok=True)
            http_hammer_bin = DEFAULT_CACHE_BIN_DIR / "http_hammer"
            consume_hammer_bin = DEFAULT_CACHE_BIN_DIR / "consume_hammer"
            subprocess.run(
                [go_binary, "build", "-o", str(http_hammer_bin), "./loadtest/http_hammer.go"],
                cwd=str(REPO_ROOT),
                check=True,
            )
            subprocess.run(
                [go_binary, "build", "-o", str(consume_hammer_bin), "./loadtest/consume_hammer/main.go"],
                cwd=str(REPO_ROOT),
                check=True,
            )
            built["http_hammer"] = str(http_hammer_bin)
            built["consume_hammer"] = str(consume_hammer_bin)

            oxia_repo = REPO_ROOT / "oxia-server"
            if oxia_repo.exists():
                oxia_bin = DEFAULT_CACHE_BIN_DIR / "oxia"
                subprocess.run(
                    [go_binary, "build", "-o", str(oxia_bin), "./cmd/main.go"],
                    cwd=str(oxia_repo),
                    check=True,
                )
                built["oxia"] = str(oxia_bin)
        else:
            built["go"] = "not found; cached Go binaries were not built"

    _print_json(
        {
            "repo_python": str(repo_python),
            "requirements_installed": True,
            "cached_binaries": built,
        }
    )
    return 0


def preflight_command(args: argparse.Namespace) -> int:
    dotenv = _load_dotenv(args.dotenv_path)
    scenario = _build_scenario(args.scenario)
    runtime_env = _build_runtime_env(args, dotenv, scenario_name=scenario.scenario_name)
    repo_python = _resolve_repo_python(args)
    if getattr(args, "with_observability", False):
        _ensure_observability_ports(runtime_env)
    payload = _preflight_payload(
        args,
        scenario=scenario,
        runtime_env=runtime_env,
        repo_python=repo_python,
    )
    _print_json(payload)
    return 0


def run_command(args: argparse.Namespace) -> int:
    dotenv = _load_dotenv(args.dotenv_path)
    scenario = _build_scenario(
        args.scenario,
        warmup_seconds=args.warmup_seconds,
        duration_seconds=args.duration_seconds,
        cooldown_seconds=args.cooldown_seconds,
        keep_stack_running=True if args.with_observability else False,
    )
    runtime_env = _build_runtime_env(args, dotenv, scenario_name=scenario.scenario_name)
    repo_python = _resolve_repo_python(args)
    if args.with_observability:
        _ensure_observability_ports(runtime_env)
    preflight = _preflight_payload(
        args,
        scenario=scenario,
        runtime_env=runtime_env,
        repo_python=repo_python,
    )
    s3_info = preflight["s3"]
    if isinstance(s3_info, dict):
        resolved_region = s3_info.get("resolved_region")
        if isinstance(resolved_region, str) and resolved_region:
            runtime_env["LLOG_S3_REGION_NAME"] = resolved_region
            runtime_env.setdefault("AWS_REGION", resolved_region)

    with _temporary_environ(runtime_env):
        if args.with_observability:
            quick_args = argparse.Namespace(
                command="run",
                scenario=args.scenario,
                warmup_seconds=scenario.warmup_seconds,
                duration_seconds=scenario.duration_seconds,
                cooldown_seconds=scenario.cooldown_seconds,
            )
            quick_observability_run_command(quick_args)
            state = _load_json(QUICK_OBSERVABILITY_STATE_PATH)
            if not isinstance(state, dict) or not isinstance(state.get("run_dir"), str):
                raise LoadtestOrchestratorError(
                    "quick observability run did not record a run_dir"
                )
            run_dir = Path(state["run_dir"]).resolve()
        else:
            run_dir = run_stack(
                scenario,
                results_dir=args.results_dir,
                repo_root=REPO_ROOT,
            )

        _write_ec2_context(
            run_dir,
            scenario=scenario,
            runtime_env=runtime_env,
            s3_info=s3_info if isinstance(s3_info, dict) else {},
        )
        report = _report_payload(run_dir)
        (Path(run_dir) / DEFAULT_REPORT_FILENAME).write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        _print_json({"preflight": preflight, "report": report})

        if args.cleanup:
            if args.with_observability:
                quick_observability_down_command()
            cleanup_report = cleanup_run(run_dir)
            _print_json({"cleanup": cleanup_report, "run_dir": str(run_dir)})
    return 0


def smoke_command(args: argparse.Namespace) -> int:
    run_args = argparse.Namespace(
        command="run",
        scenario=args.scenario,
        bucket=args.bucket,
        region=args.region,
        prefix=args.prefix,
        endpoint_url=args.endpoint_url,
        results_dir=args.results_dir,
        python=args.python,
        dotenv_path=args.dotenv_path,
        warmup_seconds=args.warmup_seconds,
        duration_seconds=args.duration_seconds,
        cooldown_seconds=args.cooldown_seconds,
        with_observability=args.with_observability,
        cleanup=not args.keep_artifacts,
    )
    return run_command(run_args)


def report_command(args: argparse.Namespace) -> int:
    run_dir = _resolve_run_target(args.run_dir, results_dir=args.results_dir)
    _print_json(_report_payload(run_dir))
    return 0


def bundle_command(args: argparse.Namespace) -> int:
    run_dir = _resolve_run_target(args.run_dir, results_dir=args.results_dir)
    bundle_path = _bundle_run_dir(run_dir, output_path=args.output)
    _print_json(
        {
            "run_dir": str(run_dir),
            "bundle_path": str(bundle_path),
        }
    )
    return 0


def cleanup_command(args: argparse.Namespace) -> int:
    run_dir = _resolve_run_target(args.run_dir, results_dir=args.results_dir)
    _print_json(cleanup_run(run_dir))
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.command == "bootstrap":
        return bootstrap_command(args)
    if args.command == "preflight":
        return preflight_command(args)
    if args.command == "run":
        return run_command(args)
    if args.command == "smoke":
        return smoke_command(args)
    if args.command == "report":
        return report_command(args)
    if args.command == "bundle":
        return bundle_command(args)
    if args.command == "cleanup":
        return cleanup_command(args)
    raise RuntimeError(f"unsupported command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
