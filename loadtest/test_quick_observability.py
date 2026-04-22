from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest import mock

from loadtest import quick_observability


class QuickObservabilityTest(unittest.TestCase):
    def test_prometheus_url_uses_host_port_override(self) -> None:
        with mock.patch.dict(
            "os.environ",
            {
                "LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT": "19090",
            },
            clear=False,
        ):
            self.assertEqual(
                "http://127.0.0.1:19090/-/ready",
                quick_observability._prometheus_url("/-/ready"),
            )

    def test_grafana_url_uses_host_port_override(self) -> None:
        with mock.patch.dict(
            "os.environ",
            {
                "LLOG_OBSERVABILITY_HOST_GRAFANA_PORT": "13000",
            },
            clear=False,
        ):
            self.assertEqual(
                "http://127.0.0.1:13000",
                quick_observability._grafana_url(),
            )

    def test_write_prometheus_targets_uses_proxy_ports_for_brokers_consumers_compactors_and_hammer_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            with mock.patch.object(
                quick_observability,
                "RUNTIME_DIR",
                Path(tmpdir),
            ), mock.patch.object(
                quick_observability,
                "PROMETHEUS_TARGETS_PATH",
                Path(tmpdir) / "prometheus-targets.json",
            ):
                resources = SimpleNamespace(
                    brokers=[
                        SimpleNamespace(broker_id="broker-000", host="127.0.0.1", port=19080),
                    ],
                    consumers=[
                        SimpleNamespace(
                            consumer_id="consumer-000",
                            host="127.0.0.1",
                            port=19070,
                        ),
                    ],
                    compactors=[
                        SimpleNamespace(
                            compactor_id="compactor-000",
                            host="127.0.0.1",
                            port=19060,
                        ),
                    ],
                    hammer_metrics_exporter=SimpleNamespace(
                        target_id="loadtest-hammer",
                        host="127.0.0.1",
                        port=19100,
                    ),
                )
                proxies = [
                    {
                        "component": "broker",
                        "target_id": "broker-000",
                        "proxy_port": 39080,
                    },
                    {
                        "component": "consumer",
                        "target_id": "consumer-000",
                        "proxy_port": 39070,
                    },
                    {
                        "component": "compactor",
                        "target_id": "compactor-000",
                        "proxy_port": 39060,
                    },
                    {
                        "component": "hammer_metrics",
                        "target_id": "loadtest-hammer",
                        "proxy_port": 39100,
                    }
                ]

                quick_observability._write_prometheus_targets(resources, proxies)

                payload = json.loads(
                    (Path(tmpdir) / "prometheus-targets.json").read_text(encoding="utf-8")
                )
                self.assertEqual(
                    [
                        {
                            "targets": ["host.docker.internal:39080"],
                            "labels": {
                                "component": "broker",
                                "broker_id": "broker-000",
                                "host": "127.0.0.1",
                                "port": "19080",
                            },
                        },
                        {
                            "targets": ["host.docker.internal:39070"],
                            "labels": {
                                "component": "consumer",
                                "consumer_id": "consumer-000",
                                "host": "127.0.0.1",
                                "port": "19070",
                            },
                        },
                        {
                            "targets": ["host.docker.internal:39060"],
                            "labels": {
                                "component": "compactor",
                                "compactor_id": "compactor-000",
                                "host": "127.0.0.1",
                                "port": "19060",
                            },
                        },
                        {
                            "targets": ["host.docker.internal:39100"],
                            "labels": {
                                "component": "hammer_metrics",
                                "host": "127.0.0.1",
                                "port": "19100",
                                "target_id": "loadtest-hammer",
                            },
                        }
                    ],
                    payload,
                )

    def test_run_command_cleans_up_compose_when_startup_fails(self) -> None:
        args = argparse.Namespace(
            command="run",
            scenario="loadtest/run-configs/public-s3-demo-5m.json",
            warmup_seconds=30,
            duration_seconds=300,
            cooldown_seconds=30,
        )

        with mock.patch.dict("os.environ", {}, clear=False), mock.patch(
            "loadtest.quick_observability._ensure_runtime_dir"
        ), mock.patch(
            "loadtest.quick_observability._cleanup_existing_session"
        ), mock.patch(
            "loadtest.quick_observability._clear_prometheus_targets"
        ), mock.patch(
            "loadtest.quick_observability._run_compose",
            side_effect=[None, None],
        ) as compose_mock, mock.patch(
            "loadtest.quick_observability._wait_for_observability_stack",
            side_effect=RuntimeError("boom"),
        ):
            with self.assertRaisesRegex(RuntimeError, "boom"):
                quick_observability.run_command(args)

        self.assertEqual(
            [
                mock.call("up", "-d"),
                mock.call("down", check=False),
            ],
            compose_mock.mock_calls,
        )

    def test_run_command_stops_run_when_metric_wait_fails(self) -> None:
        args = argparse.Namespace(
            command="run",
            scenario="loadtest/run-configs/public-s3-demo-5m.json",
            warmup_seconds=30,
            duration_seconds=300,
            cooldown_seconds=30,
        )
        fake_resources = SimpleNamespace(run_dir=Path("/tmp/run"), brokers=[])
        proxies = [{"container_name": "loopback-prometheus-run-broker-000"}]

        def _fake_run_stack(
            scenario: object,
            *,
            repo_root: Path,
            before_traffic: object = None,
        ) -> Path:
            self.assertEqual(Path(quick_observability.REPO_ROOT), repo_root)
            self.assertIsNotNone(before_traffic)
            before_traffic(fake_resources)
            return fake_resources.run_dir

        with mock.patch.dict("os.environ", {}, clear=False), mock.patch(
            "loadtest.quick_observability._ensure_runtime_dir"
        ), mock.patch(
            "loadtest.quick_observability._cleanup_existing_session"
        ), mock.patch(
            "loadtest.quick_observability._clear_prometheus_targets"
        ), mock.patch(
            "loadtest.quick_observability._run_compose"
        ), mock.patch(
            "loadtest.quick_observability._wait_for_observability_stack"
        ), mock.patch(
            "loadtest.quick_observability._scenario_from_args",
            return_value=SimpleNamespace(scenario_name="public-s3-demo-5m"),
        ), mock.patch(
            "loadtest.quick_observability.run_stack",
            side_effect=_fake_run_stack,
        ), mock.patch(
            "loadtest.quick_observability._start_loopback_proxies",
            return_value=proxies,
        ), mock.patch(
            "loadtest.quick_observability._write_prometheus_targets"
        ), mock.patch(
            "loadtest.quick_observability._reload_prometheus"
        ), mock.patch(
            "loadtest.quick_observability._wait_for_prometheus_metric",
            side_effect=RuntimeError("scrape failed"),
        ), mock.patch(
            "loadtest.quick_observability.down_stack"
        ) as down_mock, mock.patch(
            "loadtest.quick_observability._stop_loopback_proxies"
        ) as stop_proxies_mock, mock.patch(
            "loadtest.quick_observability._remove_state"
        ):
            with self.assertRaisesRegex(RuntimeError, "scrape failed"):
                quick_observability.run_command(args)

        down_mock.assert_called_once_with(fake_resources.run_dir)
        stop_proxies_mock.assert_called_once_with(proxies)


if __name__ == "__main__":
    unittest.main()
