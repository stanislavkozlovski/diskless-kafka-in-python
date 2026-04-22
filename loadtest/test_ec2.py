from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from loadtest import ec2


class Ec2CliTest(unittest.TestCase):
    def test_bootstrap_builds_consume_hammer_from_main_go(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            venv_path = Path(tmpdir) / ".venv-loadtest"
            repo_python = venv_path / "bin" / "python"
            cache_bin_dir = Path(tmpdir) / ".cache" / "loadtest" / "bin"
            args = argparse.Namespace(venv_path=str(venv_path), skip_go_build=False)

            original_exists = Path.exists

            def _fake_exists(path: Path) -> bool:
                if path == repo_python:
                    return True
                return original_exists(path)

            with mock.patch("pathlib.Path.exists", autospec=True, side_effect=_fake_exists), mock.patch(
                "loadtest.ec2.DEFAULT_CACHE_BIN_DIR",
                cache_bin_dir,
            ), mock.patch(
                "loadtest.ec2.shutil.which",
                return_value="/usr/bin/go",
            ), mock.patch(
                "loadtest.ec2.subprocess.run"
            ) as run_mock, mock.patch(
                "loadtest.ec2._print_json"
            ):
                exit_code = ec2.bootstrap_command(args)

        self.assertEqual(0, exit_code)
        consume_build = [
            call
            for call in run_mock.call_args_list
            if call.args and call.args[0][:3] == ["/usr/bin/go", "build", "-o"]
            and call.args[0][-1] == "./loadtest/consume_hammer/main.go"
        ]
        self.assertEqual(1, len(consume_build))

    def test_build_runtime_env_accepts_dotenv_aliases(self) -> None:
        args = argparse.Namespace(
            bucket=None,
            region=None,
            prefix=None,
            endpoint_url=None,
            python=None,
        )

        with mock.patch.dict("os.environ", {}, clear=True):
            runtime_env = ec2._build_runtime_env(
                args,
                {"S3_BUCKET": "demo-bucket", "S3_REGION": "eu-central-1"},
                scenario_name="public-s3-demo",
            )

        self.assertEqual("1", runtime_env["LLOG_LOADTEST_EXTERNAL_S3"])
        self.assertEqual("demo-bucket", runtime_env["LLOG_S3_BUCKET"])
        self.assertEqual("eu-central-1", runtime_env["LLOG_S3_REGION_NAME"])
        self.assertEqual("eu-central-1", runtime_env["AWS_REGION"])
        self.assertIn("LLOG_ROOT_PREFIX", runtime_env)

    def test_run_command_sets_external_s3_env_for_headless_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "run"
            run_dir.mkdir()

            args = argparse.Namespace(
                command="run",
                scenario="loadtest/run-configs/public-s3-demo-5m.json",
                bucket="demo-bucket",
                region="eu-central-1",
                prefix="demo-prefix",
                endpoint_url=None,
                results_dir=str(Path(tmpdir) / "results"),
                python="/tmp/repo-python",
                dotenv_path=str(Path(tmpdir) / ".env"),
                warmup_seconds=10,
                duration_seconds=60,
                cooldown_seconds=10,
                with_observability=False,
                cleanup=False,
            )

            preflight_payload = {
                "s3": {
                    "bucket": "demo-bucket",
                    "resolved_region": "eu-central-1",
                    "credential_source": "env",
                }
            }

            def _fake_run_stack(scenario: object, *, results_dir: str, repo_root: Path) -> Path:
                self.assertEqual("1", os.environ["LLOG_LOADTEST_EXTERNAL_S3"])
                self.assertEqual("demo-bucket", os.environ["LLOG_S3_BUCKET"])
                self.assertEqual("demo-prefix", os.environ["LLOG_ROOT_PREFIX"])
                self.assertEqual("eu-central-1", os.environ["LLOG_S3_REGION_NAME"])
                self.assertEqual(10, scenario.warmup_seconds)
                self.assertEqual(60, scenario.duration_seconds)
                self.assertEqual(10, scenario.cooldown_seconds)
                self.assertEqual(Path(ec2.REPO_ROOT), repo_root)
                self.assertEqual(args.results_dir, results_dir)
                return run_dir

            with mock.patch("loadtest.ec2._load_dotenv", return_value={}), mock.patch(
                "loadtest.ec2._preflight_payload",
                return_value=preflight_payload,
            ), mock.patch(
                "loadtest.ec2.run_stack",
                side_effect=_fake_run_stack,
            ), mock.patch(
                "loadtest.ec2._write_ec2_context"
            ) as write_context_mock, mock.patch(
                "loadtest.ec2._report_payload",
                return_value={"run_dir": str(run_dir)},
            ), mock.patch(
                "loadtest.ec2._print_json"
            ):
                ec2.run_command(args)

        write_context_mock.assert_called_once()

    def test_report_latest_resolves_most_recent_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            results_dir = Path(tmpdir)
            older = results_dir / "20260420T120000Z-demo"
            newer = results_dir / "20260420T130000Z-demo"
            older.mkdir()
            newer.mkdir()

            resolved = ec2._resolve_run_target("latest", results_dir=results_dir)

        self.assertEqual(newer, resolved)

    def test_smoke_command_wraps_run_with_short_defaults_and_cleanup(self) -> None:
        args = argparse.Namespace(
            command="smoke",
            scenario="loadtest/run-configs/public-s3-demo-5m.json",
            bucket="demo-bucket",
            region="eu-central-1",
            prefix="smoke-prefix",
            endpoint_url=None,
            results_dir="loadtest/results",
            python="/tmp/repo-python",
            dotenv_path=".env",
            warmup_seconds=5,
            duration_seconds=20,
            cooldown_seconds=5,
            with_observability=False,
            keep_artifacts=False,
        )

        with mock.patch("loadtest.ec2.run_command", return_value=0) as run_command_mock:
            exit_code = ec2.smoke_command(args)

        self.assertEqual(0, exit_code)
        forwarded = run_command_mock.call_args.args[0]
        self.assertEqual("run", forwarded.command)
        self.assertEqual(args.scenario, forwarded.scenario)
        self.assertTrue(forwarded.cleanup)
        self.assertEqual(5, forwarded.warmup_seconds)
        self.assertEqual(20, forwarded.duration_seconds)
        self.assertEqual(5, forwarded.cooldown_seconds)

    def test_bundle_command_creates_tarball_without_oxia_or_minio_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "20260420T130000Z-demo"
            (run_dir / "logs").mkdir(parents=True)
            (run_dir / "oxia").mkdir(parents=True)
            (run_dir / "minio" / "data").mkdir(parents=True)
            (run_dir / "logs" / "summary.log").write_text("log\n", encoding="utf-8")
            (run_dir / "oxia" / "state.txt").write_text("skip\n", encoding="utf-8")
            (run_dir / "minio" / "data" / "object.bin").write_text("skip\n", encoding="utf-8")

            args = argparse.Namespace(
                run_dir=str(run_dir),
                results_dir=str(Path(tmpdir) / "results"),
                output=None,
            )

            with mock.patch("loadtest.ec2._print_json") as print_json_mock:
                exit_code = ec2.bundle_command(args)

            self.assertEqual(0, exit_code)
            payload = print_json_mock.call_args.args[0]
            bundle_path = Path(payload["bundle_path"])
            self.assertTrue(bundle_path.exists())

            import tarfile

            with tarfile.open(bundle_path, "r:gz") as archive:
                names = archive.getnames()

        self.assertIn(f"{run_dir.name}/logs/summary.log", names)
        self.assertNotIn(f"{run_dir.name}/oxia/state.txt", names)
        self.assertNotIn(f"{run_dir.name}/minio/data/object.bin", names)

    def test_report_payload_includes_hammer_latency_headlines_and_compactor_headline(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir)
            (run_dir / "resolved-config.json").write_text(
                json.dumps({"scenario_name": "public-s3-demo"}) + "\n",
                encoding="utf-8",
            )
            (run_dir / "client-summary.json").write_text(
                json.dumps(
                    {
                        "rates": {"successful_mib_per_sec": 12.5},
                        "latency_ms": {"p50": 10.0, "p95": 20.0, "p99": 30.0},
                        "inflight_requests": {"peak": 9},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            (run_dir / "consume-client-summary.json").write_text(
                json.dumps(
                    {
                        "rates": {"successful_mib_per_sec": 11.25},
                        "latency_ms": {"p50": 15.0, "p95": 25.0, "p99": 35.0},
                        "totals": {"empty_response_count": 7},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            (run_dir / "summary.json").write_text(
                json.dumps(
                    {
                        "latest_totals": {
                            "broker_s3_put_uploaded_bytes": 1024,
                            "broker_s3_estimated_request_cost_usd": 0.25,
                            "bucket_stored_gb": 3.5,
                            "estimated_monthly_storage_cost_usd": 0.08,
                        },
                        "latest_compactors": {
                            "compactor-000": {
                                "ok": True,
                                "metrics": {
                                    "compactor": {
                                        "inflight": 2,
                                        "consecutive_error_count": 0,
                                    },
                                    "compaction": {
                                        "runs_total": {"success": 4, "error": 1},
                                        "max_lag_offsets": 17,
                                        "output_bytes_total": 2 * 1024 * 1024,
                                    },
                                },
                            },
                            "compactor-001": {
                                "ok": True,
                                "metrics": {
                                    "compactor": {
                                        "inflight": 1,
                                        "consecutive_error_count": 3,
                                    },
                                    "compaction": {
                                        "runs_total": {"success": 2},
                                        "max_lag_offsets": 9,
                                        "output_bytes_total": 1024 * 1024,
                                    },
                                },
                            },
                        },
                        "warnings": ["demo warning"],
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            report = ec2._report_payload(run_dir)

        self.assertEqual(12.5, report["producer"]["successful_mib_per_sec"])
        self.assertEqual(
            {"p50": 10.0, "p95": 20.0, "p99": 30.0},
            report["producer"]["latency_ms"],
        )
        self.assertEqual(9, report["producer"]["peak_inflight"])
        self.assertEqual(11.25, report["consumer"]["successful_mib_per_sec"])
        self.assertEqual(
            {"p50": 15.0, "p95": 25.0, "p99": 35.0},
            report["consumer"]["latency_ms"],
        )
        self.assertEqual(7, report["consumer"]["empty_response_count"])
        self.assertEqual(2, report["compactor"]["configured_count"])
        self.assertEqual(2, report["compactor"]["sampled_count"])
        self.assertEqual(3, report["compactor"]["inflight"])
        self.assertEqual(3, report["compactor"]["consecutive_error_count_max"])
        self.assertEqual({"error": 1, "success": 6}, report["compactor"]["runs_total"])
        self.assertEqual(17, report["compactor"]["max_lag_offsets"])
        self.assertAlmostEqual(3.0, report["compactor"]["output_mib_total"])


if __name__ == "__main__":
    unittest.main()
