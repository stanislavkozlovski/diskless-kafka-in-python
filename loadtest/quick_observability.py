from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from loadtest.orchestrate import (
    down_stack,
    run_stack,
)
from loadtest.scenario import LoadTestScenario

REPO_ROOT = Path(__file__).resolve().parent.parent
OBSERVABILITY_ROOT = REPO_ROOT / "loadtest" / "observability"
COMPOSE_PATH = OBSERVABILITY_ROOT / "docker-compose.yml"
RUNTIME_DIR = OBSERVABILITY_ROOT / "runtime"
PROMETHEUS_TARGETS_PATH = RUNTIME_DIR / "prometheus-targets.json"
STATE_PATH = RUNTIME_DIR / "state.json"

DEFAULT_SCENARIO = "loadtest/run-configs/single-broker-32mib.json"
DEFAULT_PROMETHEUS_URL = "http://127.0.0.1:9090"
DEFAULT_GRAFANA_URL = "http://127.0.0.1:3000"
DEFAULT_DOCKER_TARGET_HOST = "host.docker.internal"
DEFAULT_HOST_PROMETHEUS_PORT = "9090"
DEFAULT_HOST_GRAFANA_PORT = "3000"
DEFAULT_LOOPBACK_PROXY_IMAGE = "alpine/socat"
DEFAULT_LOOPBACK_PROXY_BIND_HOST = "172.17.0.1"
DEFAULT_LOOPBACK_PROXY_TARGET_HOST = "127.0.0.1"
DEFAULT_LOOPBACK_PROXY_PORT_OFFSET = 20_000


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the local loadtest with Prometheus and Grafana wired automatically.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser(
        "run",
        help="Start Prometheus and Grafana, run one loadtest, and keep the stack alive for inspection.",
    )
    run_parser.add_argument("--scenario", default=DEFAULT_SCENARIO)
    run_parser.add_argument("--warmup-seconds", type=int, default=15)
    run_parser.add_argument("--duration-seconds", type=int, default=120)
    run_parser.add_argument("--cooldown-seconds", type=int, default=15)

    subparsers.add_parser(
        "down",
        help="Stop the last quick observability run and tear down Prometheus and Grafana.",
    )
    return parser.parse_args(argv)


def _ensure_runtime_dir() -> None:
    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)


def _scenario_from_args(args: argparse.Namespace) -> LoadTestScenario:
    scenario_path = Path(args.scenario)
    if not scenario_path.is_absolute():
        scenario_path = (REPO_ROOT / scenario_path).resolve()
    scenario = LoadTestScenario.from_path(scenario_path)
    payload = scenario.to_dict()
    payload["warmup_seconds"] = args.warmup_seconds
    payload["duration_seconds"] = args.duration_seconds
    payload["cooldown_seconds"] = args.cooldown_seconds
    payload["keep_stack_running"] = True
    return LoadTestScenario.from_dict(payload)


def _run_compose(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    command = ["docker", "compose", "-f", str(COMPOSE_PATH), *args]
    try:
        completed = subprocess.run(
            command,
            cwd=str(REPO_ROOT),
            check=False,
            text=True,
            capture_output=True,
        )
    except FileNotFoundError as exc:
        raise RuntimeError("docker compose is required for quick observability") from exc
    if check and completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        if detail:
            raise RuntimeError(f"docker compose {' '.join(args)} failed: {detail}")
        raise RuntimeError(
            f"docker compose {' '.join(args)} failed with exit code {completed.returncode}"
        )
    return completed


def _run_docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    command = ["docker", *args]
    try:
        completed = subprocess.run(
            command,
            cwd=str(REPO_ROOT),
            check=False,
            text=True,
            capture_output=True,
        )
    except FileNotFoundError as exc:
        raise RuntimeError("docker is required for quick observability") from exc
    if check and completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        if detail:
            raise RuntimeError(f"docker {' '.join(args)} failed: {detail}")
        raise RuntimeError(
            f"docker {' '.join(args)} failed with exit code {completed.returncode}"
        )
    return completed


def _request_json(url: str) -> dict[str, Any]:
    with urllib.request.urlopen(url, timeout=3) as response:
        return json.loads(response.read().decode("utf-8"))


def _wait_for_http_ok(url: str, *, timeout_seconds: float = 60.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                if 200 <= response.status < 300:
                    return
        except Exception as exc:  # pragma: no cover - best effort polling
            last_error = exc
        time.sleep(1.0)
    message = f"timed out waiting for {url}"
    if last_error is not None:
        message = f"{message}: {last_error}"
    raise RuntimeError(message)


def _prometheus_url(path: str) -> str:
    base_url = os.environ.get("LLOG_OBSERVABILITY_PROMETHEUS_URL")
    if base_url is None:
        host_port = os.environ.get(
            "LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT",
            DEFAULT_HOST_PROMETHEUS_PORT,
        )
        base_url = f"http://127.0.0.1:{host_port}"
    return f"{base_url}{path}"


def _grafana_url() -> str:
    base_url = os.environ.get("LLOG_OBSERVABILITY_GRAFANA_URL")
    if base_url is not None:
        return base_url
    host_port = os.environ.get(
        "LLOG_OBSERVABILITY_HOST_GRAFANA_PORT",
        DEFAULT_HOST_GRAFANA_PORT,
    )
    return f"http://127.0.0.1:{host_port}"


def _docker_target_host() -> str:
    return os.environ.get("LLOG_OBSERVABILITY_TARGET_HOST", DEFAULT_DOCKER_TARGET_HOST)


def _loopback_proxy_bind_host() -> str:
    return os.environ.get(
        "LLOG_OBSERVABILITY_LOOPBACK_BIND_HOST",
        DEFAULT_LOOPBACK_PROXY_BIND_HOST,
    )


def _loopback_proxy_target_host() -> str:
    return os.environ.get(
        "LLOG_OBSERVABILITY_LOOPBACK_TARGET_HOST",
        DEFAULT_LOOPBACK_PROXY_TARGET_HOST,
    )


def _loopback_proxy_port(local_port: int) -> int:
    return local_port + DEFAULT_LOOPBACK_PROXY_PORT_OFFSET


def _loopback_proxy_name(run_id: str, target_id: str) -> str:
    return f"loopback-prometheus-{run_id}-{target_id}"


def _quick_scrape_targets(resources: Any) -> list[dict[str, Any]]:
    targets: list[dict[str, Any]] = []
    for broker in getattr(resources, "brokers", []):
        targets.append(
            {
                "component": "broker",
                "target_id": broker.broker_id,
                "host": broker.host,
                "port": broker.port,
                "labels": {
                    "component": "broker",
                    "broker_id": broker.broker_id,
                    "host": broker.host,
                    "port": str(broker.port),
                },
            }
        )
    for consumer in getattr(resources, "consumers", []):
        targets.append(
            {
                "component": "consumer",
                "target_id": consumer.consumer_id,
                "host": consumer.host,
                "port": consumer.port,
                "labels": {
                    "component": "consumer",
                    "consumer_id": consumer.consumer_id,
                    "host": consumer.host,
                    "port": str(consumer.port),
                },
            }
        )
    for compactor in getattr(resources, "compactors", []):
        targets.append(
            {
                "component": "compactor",
                "target_id": compactor.compactor_id,
                "host": compactor.host,
                "port": compactor.port,
                "labels": {
                    "component": "compactor",
                    "compactor_id": compactor.compactor_id,
                    "host": compactor.host,
                    "port": str(compactor.port),
                },
            }
        )
    hammer_metrics_exporter = getattr(resources, "hammer_metrics_exporter", None)
    if hammer_metrics_exporter is not None:
        targets.append(
            {
                "component": "hammer_metrics",
                "target_id": getattr(hammer_metrics_exporter, "target_id", "loadtest-hammer"),
                "host": hammer_metrics_exporter.host,
                "port": hammer_metrics_exporter.port,
                "labels": {
                    "component": "hammer_metrics",
                    "target_id": getattr(hammer_metrics_exporter, "target_id", "loadtest-hammer"),
                    "host": hammer_metrics_exporter.host,
                    "port": str(hammer_metrics_exporter.port),
                },
            }
        )
    return targets


def _start_loopback_proxies(resources: Any) -> list[dict[str, Any]]:
    bind_host = _loopback_proxy_bind_host()
    target_host = _loopback_proxy_target_host()
    image = os.environ.get(
        "LLOG_OBSERVABILITY_LOOPBACK_PROXY_IMAGE",
        DEFAULT_LOOPBACK_PROXY_IMAGE,
    )
    proxies: list[dict[str, Any]] = []
    for target in _quick_scrape_targets(resources):
        proxy_port = _loopback_proxy_port(target["port"])
        name = _loopback_proxy_name(resources.run_dir.name, target["target_id"])
        _run_docker("rm", "-f", name, check=False)
        _run_docker(
            "run",
            "-d",
            "--name",
            name,
            "--network",
            "host",
            "--restart",
            "unless-stopped",
            "--label",
            "loopback.prometheus.managed=true",
            "--label",
            f"loopback.prometheus.run_id={resources.run_dir.name}",
            "--label",
            f"loopback.prometheus.component={target['component']}",
            "--label",
            f"loopback.prometheus.target_id={target['target_id']}",
            image,
            "-d",
            "-d",
            f"TCP-LISTEN:{proxy_port},bind={bind_host},reuseaddr,fork",
            f"TCP:{target_host}:{target['port']}",
        )
        proxies.append(
            {
                "component": target["component"],
                "target_id": target["target_id"],
                "container_name": name,
                "proxy_port": proxy_port,
                "target_host": target_host,
                "target_port": target["port"],
            }
        )
    return proxies


def _stop_loopback_proxies(proxies: list[dict[str, Any]] | None) -> None:
    if not proxies:
        return
    for proxy in proxies:
        name = proxy.get("container_name")
        if isinstance(name, str) and name:
            _run_docker("rm", "-f", name, check=False)


def _write_prometheus_targets(
    resources: Any,
    proxies: list[dict[str, Any]],
) -> None:
    _ensure_runtime_dir()
    target_host = _docker_target_host()
    proxy_port_by_target = {
        (proxy["component"], proxy["target_id"]): proxy["proxy_port"]
        for proxy in proxies
        if (
            isinstance(proxy.get("component"), str)
            and isinstance(proxy.get("target_id"), str)
            and isinstance(proxy.get("proxy_port"), int)
        )
    }
    payload = [
        {
            "targets": [
                f"{target_host}:{proxy_port_by_target.get((target['component'], target['target_id']), target['port'])}"
            ],
            "labels": target["labels"],
        }
        for target in _quick_scrape_targets(resources)
    ]
    PROMETHEUS_TARGETS_PATH.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _clear_prometheus_targets() -> None:
    _ensure_runtime_dir()
    PROMETHEUS_TARGETS_PATH.write_text("[]\n", encoding="utf-8")


def _reload_prometheus() -> None:
    request = urllib.request.Request(
        _prometheus_url("/-/reload"),
        data=b"",
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=3):
        return


def _wait_for_prometheus_metric(
    query: str,
    *,
    timeout_seconds: float = 30.0,
) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout_seconds
    encoded_query = urllib.parse.urlencode({"query": query})
    url = _prometheus_url(f"/api/v1/query?{encoded_query}")
    last_result: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        try:
            payload = _request_json(url)
        except Exception:
            time.sleep(1.0)
            continue
        if payload.get("status") != "success":
            time.sleep(1.0)
            continue
        data = payload.get("data")
        if not isinstance(data, dict):
            time.sleep(1.0)
            continue
        result = data.get("result")
        if isinstance(result, list) and result:
            return result
        if isinstance(result, list):
            last_result = result
        time.sleep(1.0)
    raise RuntimeError(
        "timed out waiting for Prometheus to scrape broker metrics "
        f"for query {query!r}; last result={last_result!r}"
    )


def _write_state(resources: Any, proxies: list[dict[str, Any]]) -> None:
    _ensure_runtime_dir()
    target_host = _docker_target_host()
    proxy_port_by_target = {
        (proxy["component"], proxy["target_id"]): proxy["proxy_port"]
        for proxy in proxies
        if (
            isinstance(proxy.get("component"), str)
            and isinstance(proxy.get("target_id"), str)
            and isinstance(proxy.get("proxy_port"), int)
        )
    }
    payload = {
        "run_dir": str(resources.run_dir),
        "grafana_url": _grafana_url(),
        "prometheus_url": _prometheus_url(""),
        "proxies": proxies,
        "targets": [
            {
                "component": target["component"],
                "target_id": target["target_id"],
                "host": target["host"],
                "port": target["port"],
                "prometheus_target": (
                    f"{target_host}:{proxy_port_by_target.get((target['component'], target['target_id']), target['port'])}"
                ),
            }
            for target in _quick_scrape_targets(resources)
        ],
    }
    STATE_PATH.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _load_state() -> dict[str, Any] | None:
    if not STATE_PATH.exists():
        return None
    return json.loads(STATE_PATH.read_text(encoding="utf-8"))


def _remove_state() -> None:
    if STATE_PATH.exists():
        STATE_PATH.unlink()


def _wait_for_observability_stack() -> None:
    _wait_for_http_ok(_prometheus_url("/-/ready"))
    _wait_for_http_ok(f"{_grafana_url()}/api/health")


def _print_session_banner(resources: Any) -> None:
    print()
    print(f"run dir: {resources.run_dir}")
    print("broker ports:")
    for broker in resources.brokers:
        print(f"- {broker.broker_id}: {broker.host}:{broker.port}")
    print(f"prometheus: {_prometheus_url('')}")
    print(f"grafana: {_grafana_url()}")
    print("dashboard: leaderless-log-observability")
    print()

def _cleanup_existing_session(*, keep_observability: bool) -> None:
    state = _load_state()
    if state is not None:
        run_dir = state.get("run_dir")
        proxies = state.get("proxies")
        if isinstance(run_dir, str) and run_dir:
            try:
                down_stack(run_dir)
            except Exception as exc:  # pragma: no cover - best effort cleanup
                print(
                    f"warning: failed to stop previous run at {run_dir}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
        if isinstance(proxies, list):
            try:
                _stop_loopback_proxies(proxies)
            except Exception as exc:  # pragma: no cover - best effort cleanup
                print(
                    f"warning: failed to stop loopback proxies: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
    _clear_prometheus_targets()
    try:
        _reload_prometheus()
    except Exception:
        pass
    if not keep_observability:
        _run_compose("down", check=False)
    _remove_state()


def run_command(args: argparse.Namespace) -> int:
    _ensure_runtime_dir()
    _cleanup_existing_session(keep_observability=True)
    _clear_prometheus_targets()
    try:
        _run_compose("up", "-d")
        _wait_for_observability_stack()
    except Exception:
        _run_compose("down", check=False)
        raise

    scenario = _scenario_from_args(args)
    active_run_dir: Path | None = None
    proxies: list[dict[str, Any]] = []

    def _before_traffic(resources: Any) -> None:
        nonlocal active_run_dir, proxies
        active_run_dir = resources.run_dir
        try:
            proxies = _start_loopback_proxies(resources)
            _write_prometheus_targets(resources, proxies)
            _reload_prometheus()
            _wait_for_prometheus_metric(
                f'leaderless_log_loadtest_scenario_info{{scenario_name="{scenario.scenario_name}"}}'
            )
            _write_state(resources, proxies)
            _print_session_banner(resources)
            print("starting loadtest harness...", flush=True)
        except Exception:
            if proxies:
                _stop_loopback_proxies(proxies)
                proxies = []
            _clear_prometheus_targets()
            try:
                _reload_prometheus()
            except Exception:
                pass
            _remove_state()
            raise

    try:
        run_stack(
            scenario,
            repo_root=REPO_ROOT,
            before_traffic=_before_traffic,
        )
        print()
        print("loadtest finished; stack is still running for inspection.")
        print(f"stop everything with: {REPO_ROOT / 'quick_run.sh'} down")
        return 0
    except Exception:
        if active_run_dir is not None:
            try:
                down_stack(active_run_dir)
            except Exception as exc:  # pragma: no cover - best effort cleanup
                print(
                    f"warning: failed to stop run at {active_run_dir}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
        if proxies:
            _stop_loopback_proxies(proxies)
        _clear_prometheus_targets()
        try:
            _reload_prometheus()
        except Exception:
            pass
        _remove_state()
        _run_compose("down", check=False)
        raise


def down_command() -> int:
    _cleanup_existing_session(keep_observability=False)
    print("quick observability stack stopped.")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.command == "run":
        return run_command(args)
    if args.command == "down":
        return down_command()
    raise RuntimeError(f"unsupported command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
