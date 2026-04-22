from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace
import tempfile
import unittest
from unittest import mock

from loadtest.orchestrate import (
    BrokerConfig,
    CompactorConfig,
    ConsumerConfig,
    _OXIA_SWAP_LINE,
    broker_id_for_index,
    build_minio_admin_trace_process_spec,
    build_broker_env,
    build_consumer_env,
    build_consume_hammer_process_spec,
    build_consumer_process_spec,
    build_compactor_process_spec,
    build_hammer_metrics_exporter_process_spec,
    build_hammer_process_spec,
    build_iostat_process_spec,
    build_kernel_sampler_process_spec,
    build_metrics_collector_process_spec,
    build_minio_io_sampler_process_spec,
    create_run_id,
    down_stack,
    load_stack_resources,
    precreate_stack,
    prepare_run_artifacts,
    prepare_stack_resources,
    resolve_consume_hammer_command_prefix,
    resolve_hammer_command_prefix,
    resolve_minio_client_runtime,
    resolve_minio_observed_pid,
    resolve_minio_runtime,
    resolve_oxia_command_prefix,
    run_stack,
    snapshot_environment,
    start_stack,
)
from loadtest.precreate import PARTITION_MANIFEST_FILENAME
from loadtest.routing import ROUTING_MANIFEST_FILENAME
from loadtest.ports import release_port_reservations, reserve_tcp_port
from loadtest.scenario import LoadTestScenario


def _scenario_config(**overrides: object) -> dict[str, object]:
    config: dict[str, object] = {
        "scenario_name": "orchestrate-dev",
        "duration_seconds": 60,
        "broker_count": 3,
        "http_clients_per_broker": 4,
        "target_mib_per_sec_per_broker": 8,
        "record_size_bytes": 256,
        "topic_partitions_per_request": 2,
        "records_per_topic_partition_per_request": 8,
        "topic_count": 2,
        "partitions_per_topic": 2,
        "request_distribution": "uniform_spread",
        "owner_set_size": 3,
        "routing_policy": "round_robin",
        "load_shape_seed": 11,
        "oxia_mode": "clustered",
        "oxia_dataserver_count": 3,
        "oxia_replication_factor": 3,
        "oxia_initial_shard_count": 2,
        "minio_bucket": "leaderless-log-wal",
        "batch_max_bytes": 1_048_576,
        "batch_max_delay_ms": 25,
        "batch_max_buffer_bytes": 8_388_608,
    }
    config.update(overrides)
    return config


class OrchestrateHelpersTest(unittest.TestCase):
    def test_broker_id_for_index_is_zero_padded(self) -> None:
        self.assertEqual("broker-000", broker_id_for_index(0))
        self.assertEqual("broker-012", broker_id_for_index(12))

    def test_oxia_settle_detects_current_and_legacy_swap_logs(self) -> None:
        self.assertIsNotNone(
            _OXIA_SWAP_LINE.search(
                'INF Applying swap action component=coordinator swap-action={"Shard":2}'
            )
        )
        self.assertIsNotNone(_OXIA_SWAP_LINE.search("propose to swap the shard"))
        self.assertIsNone(_OXIA_SWAP_LINE.search("triggered new election"))

    def test_create_run_id_uses_utc_timestamp(self) -> None:
        run_id = create_run_id(
            "sanity-clustered",
            now=datetime(2026, 4, 11, 12, 30, 45, tzinfo=timezone.utc),
        )

        self.assertEqual("20260411T123045Z-sanity-clustered", run_id)

    def test_prepare_run_artifacts_writes_resolved_config_and_metadata(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())
        seed = reserve_tcp_port()
        first_port = seed.port
        seed.release()

        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir, brokers, reservations = prepare_run_artifacts(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
                first_broker_port=first_port,
            )
            try:
                self.assertEqual(3, len(brokers))
                self.assertTrue((run_dir / "logs").exists())
                self.assertTrue((run_dir / "resolved-config.json").exists())
                self.assertTrue((run_dir / "brokers.json").exists())
                self.assertTrue((run_dir / "ports.json").exists())
                self.assertTrue((run_dir / "environment.json").exists())
                self.assertTrue((run_dir / "git.json").exists())

                broker_payload = json.loads((run_dir / "brokers.json").read_text(encoding="utf-8"))
                port_payload = json.loads((run_dir / "ports.json").read_text(encoding="utf-8"))
                git_payload = json.loads((run_dir / "git.json").read_text(encoding="utf-8"))

                self.assertEqual("broker-000", broker_payload[0]["broker_id"])
                self.assertEqual(
                    [broker["port"] for broker in broker_payload],
                    [port["port"] for port in port_payload],
                )
                self.assertEqual(3, len(port_payload))
                self.assertIn("dirty_worktree", git_payload)
                self.assertIn("commit_sha", git_payload)
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_prefers_llog_loadtest_python(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            with mock.patch.dict(
                "os.environ",
                {"LLOG_LOADTEST_PYTHON": "/tmp/loadtest-python"},
                clear=False,
            ):
                resources, reservations = prepare_stack_resources(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )
            try:
                self.assertEqual(Path("/tmp/loadtest-python"), resources.repo_python)
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_writes_clustered_oxia_configs(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                self.assertTrue((resources.run_dir / "stack.json").exists())
                self.assertTrue((resources.run_dir / "ports.json").exists())
                self.assertTrue((resources.run_dir / ROUTING_MANIFEST_FILENAME).exists())
                self.assertEqual(3, len(resources.oxia.data_servers))
                self.assertIsNotNone(resources.oxia.coordinator)
                self.assertEqual([], resources.consumers)
                self.assertEqual([], resources.compactors)
                self.assertTrue(resources.oxia.coordinator.config_path.exists())
                self.assertTrue(resources.oxia.coordinator.cluster_config_path.exists())

                cluster_payload = resources.oxia.coordinator.cluster_config_path.read_text(
                    encoding="utf-8"
                )
                coordinator_payload = resources.oxia.coordinator.config_path.read_text(
                    encoding="utf-8"
                )
                self.assertIn('name: "default"', cluster_payload)
                self.assertIn('replicationFactor: 3', cluster_payload)
                self.assertIn('initialShardCount: 2', cluster_payload)
                self.assertIn('providerName: "file"', coordinator_payload)
                self.assertIn(str(resources.oxia.coordinator.metadata_path), coordinator_payload)
            finally:
                release_port_reservations(reservations)

    def test_load_stack_resources_round_trips_written_stack_json(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                reloaded = load_stack_resources(resources.run_dir)
                self.assertEqual(resources.repo_root, reloaded.repo_root)
                self.assertEqual(resources.minio.api_port, reloaded.minio.api_port)
                self.assertEqual(resources.oxia.service_address, reloaded.oxia.service_address)
                self.assertIsNotNone(resources.hammer_metrics_exporter)
                self.assertIsNotNone(reloaded.hammer_metrics_exporter)
                self.assertEqual(
                    resources.hammer_metrics_exporter.port,
                    reloaded.hammer_metrics_exporter.port,
                )
                self.assertEqual(
                    [broker.broker_id for broker in resources.brokers],
                    [broker.broker_id for broker in reloaded.brokers],
                )
                self.assertEqual(
                    [consumer.consumer_id for consumer in resources.consumers],
                    [consumer.consumer_id for consumer in reloaded.consumers],
                )
            finally:
                release_port_reservations(reservations)

    def test_load_stack_resources_resolves_relative_repo_python_against_repo_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "run"
            run_dir.mkdir()
            payload = {
                "run_dir": str(run_dir),
                "repo_root": "/tmp/repo",
                "repo_python": ".venv/bin/python",
                "brokers": [{"broker_id": "broker-000", "host": "127.0.0.1", "port": 19081}],
                "minio": {
                    "host": "127.0.0.1",
                    "api_port": 19000,
                    "console_port": 19001,
                    "root_user": "minioadmin",
                    "root_password": "minioadmin",
                    "data_dir": str(run_dir / "minio" / "data"),
                },
                "oxia": {
                    "mode": "clustered",
                    "service_address": "127.0.0.1:19040",
                    "namespace": "default",
                    "coordinator": {
                        "host": "127.0.0.1",
                        "internal_port": 19020,
                        "admin_port": 19021,
                        "metrics_port": 19022,
                        "config_path": str(run_dir / "oxia" / "configs" / "coordinator.yaml"),
                        "cluster_config_path": str(run_dir / "oxia" / "configs" / "cluster.yaml"),
                        "metadata_path": str(run_dir / "oxia" / "cluster-status.json"),
                    },
                    "data_servers": [
                        {
                            "index": 0,
                            "name": "oxia-dataserver-000",
                            "host": "127.0.0.1",
                            "public_port": 19040,
                            "internal_port": 19041,
                            "metrics_port": 19042,
                            "config_path": str(run_dir / "oxia" / "configs" / "dataserver-000.yaml"),
                            "data_dir": str(run_dir / "oxia" / "dataserver-000" / "db"),
                            "wal_dir": str(run_dir / "oxia" / "dataserver-000" / "wal"),
                        }
                    ],
                    "standalone_shard_count": None,
                },
            }
            (run_dir / "stack.json").write_text(json.dumps(payload), encoding="utf-8")

            resources = load_stack_resources(run_dir)

        self.assertEqual(Path("/tmp/repo/.venv/bin/python"), resources.repo_python)

    def test_prepare_stack_resources_uses_standalone_layout(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                oxia_mode="standalone",
                oxia_dataserver_count=1,
                oxia_replication_factor=1,
                owner_set_size=1,
                broker_count=1,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                self.assertEqual("standalone", resources.oxia.mode)
                self.assertEqual(1, len(resources.oxia.data_servers))
                self.assertIsNone(resources.oxia.coordinator)
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_reserves_compactor_when_enabled(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(compactor_enabled=True, compactor_count=2, compactor_workers=2)
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                self.assertEqual(2, len(resources.compactors))
                self.assertEqual(
                    ["compactor-000", "compactor-001"],
                    [compactor.compactor_id for compactor in resources.compactors],
                )
                self.assertEqual([2, 2], [compactor.workers for compactor in resources.compactors])

                port_payload = json.loads((resources.run_dir / "ports.json").read_text(encoding="utf-8"))
                self.assertEqual(
                    [compactor.port for compactor in resources.compactors],
                    [entry["port"] for entry in port_payload["compactors"]],
                )

                stack_payload = json.loads((resources.run_dir / "stack.json").read_text(encoding="utf-8"))
                self.assertEqual(
                    ["compactor-000", "compactor-001"],
                    [entry["compactor_id"] for entry in stack_payload["compactors"]],
                )
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_reserves_consumers_when_enabled(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config(consumer_enabled=True, consumer_count=2))

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                self.assertEqual(2, len(resources.consumers))
                self.assertEqual(
                    ["consumer-000", "consumer-001"],
                    [consumer.consumer_id for consumer in resources.consumers],
                )
                self.assertEqual(
                    ["broker-000", "broker-001"],
                    [consumer.paired_broker_id for consumer in resources.consumers],
                )

                port_payload = json.loads((resources.run_dir / "ports.json").read_text(encoding="utf-8"))
                self.assertEqual(
                    [consumer.port for consumer in resources.consumers],
                    [entry["port"] for entry in port_payload["consumers"]],
                )
                self.assertEqual(
                    resources.hammer_metrics_exporter.port,
                    port_payload["hammer_metrics_exporter"]["port"],
                )

                stack_payload = json.loads((resources.run_dir / "stack.json").read_text(encoding="utf-8"))
                self.assertEqual(
                    ["consumer-000", "consumer-001"],
                    [entry["consumer_id"] for entry in stack_payload["consumers"]],
                )
                self.assertEqual(
                    ["broker-000", "broker-001"],
                    [entry["paired_broker_id"] for entry in stack_payload["consumers"]],
                )
                self.assertEqual(
                    resources.hammer_metrics_exporter.port,
                    stack_payload["hammer_metrics_exporter"]["port"],
                )
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_honors_minio_data_dir_root_override(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            with mock.patch.dict(
                "os.environ",
                {"LLOG_LOADTEST_MINIO_DATA_DIR_ROOT": "/dev/shm/llog-tests"},
                clear=False,
            ):
                resources, reservations = prepare_stack_resources(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )
            try:
                self.assertEqual(
                    Path("/dev/shm/llog-tests/20260411T123045Z-orchestrate-dev/minio/data"),
                    resources.minio.data_dir,
                )
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_defaults_small_runs_to_tmpfs_when_space_allows(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            with (
                mock.patch.dict("os.environ", {}, clear=True),
                mock.patch("loadtest.orchestrate.DEFAULT_MINIO_TMPFS_ROOT", Path("/dev/shm/llog-tests")),
                mock.patch("pathlib.Path.exists", autospec=True, return_value=True),
                mock.patch(
                    "loadtest.orchestrate.shutil.disk_usage",
                    return_value=shutil._ntuple_diskusage(
                        total=32 * 1024 * 1024 * 1024,
                        used=4 * 1024 * 1024 * 1024,
                        free=28 * 1024 * 1024 * 1024,
                    ),
                ),
            ):
                resources, reservations = prepare_stack_resources(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )
            try:
                self.assertEqual(
                    Path("/dev/shm/llog-tests/20260411T123045Z-orchestrate-dev/minio/data"),
                    resources.minio.data_dir,
                )
            finally:
                release_port_reservations(reservations)

    def test_prepare_stack_resources_keeps_large_runs_on_disk_when_tmpfs_is_too_small(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                duration_seconds=600,
                broker_count=4,
                target_mib_per_sec_per_broker=32,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            with (
                mock.patch.dict("os.environ", {}, clear=True),
                mock.patch("loadtest.orchestrate.DEFAULT_MINIO_TMPFS_ROOT", Path("/dev/shm/llog-tests")),
                mock.patch("pathlib.Path.exists", autospec=True, return_value=True),
                mock.patch(
                    "loadtest.orchestrate.shutil.disk_usage",
                    return_value=shutil._ntuple_diskusage(
                        total=32 * 1024 * 1024 * 1024,
                        used=4 * 1024 * 1024 * 1024,
                        free=28 * 1024 * 1024 * 1024,
                    ),
                ),
            ):
                resources, reservations = prepare_stack_resources(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )
            try:
                self.assertEqual(
                    Path(tmpdir)
                    / "20260411T123045Z-orchestrate-dev"
                    / "minio"
                    / "data",
                    resources.minio.data_dir,
                )
            finally:
                release_port_reservations(reservations)

    def test_build_broker_env_points_to_generated_oxia_and_minio(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with mock.patch.dict("os.environ", {}, clear=True):
            with tempfile.TemporaryDirectory() as tmpdir:
                resources, reservations = prepare_stack_resources(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )
                try:
                    env = build_broker_env(resources, scenario, resources.brokers[0])
                    self.assertEqual(resources.oxia.service_address, env["LLOG_OXIA_SERVICE_ADDRESS"])
                    self.assertEqual(resources.minio.endpoint_url(), env["LLOG_S3_ENDPOINT_URL"])
                    self.assertEqual("leaderless-log-wal", env["LLOG_S3_BUCKET"])
                    self.assertEqual(
                        str(
                            resources.run_dir
                            / "logs"
                            / f"{resources.brokers[0].broker_id}-request-trace.jsonl"
                        ),
                        env["LLOG_REQUEST_TRACE_PATH"],
                    )
                    self.assertEqual(
                        str(
                            resources.run_dir
                            / "logs"
                            / f"{resources.brokers[0].broker_id}-http-transport-trace.jsonl"
                        ),
                        env["LLOG_HTTP_TRANSPORT_TRACE_PATH"],
                    )
                    self.assertEqual(
                        str(
                            resources.run_dir
                            / "logs"
                            / f"{resources.brokers[0].broker_id}-batch-flush-trace.jsonl"
                        ),
                        env["LLOG_BATCH_FLUSH_TRACE_PATH"],
                    )
                    self.assertEqual("1024", env["LLOG_HTTP_REQUEST_QUEUE_SIZE"])
                    self.assertNotIn("LLOG_TAIL_CACHE_DIR", env)
                    self.assertNotIn("LLOG_TAIL_CACHE_MAX_BYTES", env)
                    self.assertNotIn("PYTHONPATH", env)
                    self.assertEqual(resources.run_dir.name, env["LLOG_LOADTEST_RUN_ID"])
                    self.assertEqual("orchestrate-dev", env["LLOG_LOADTEST_SCENARIO_NAME"])
                    self.assertEqual("60", env["LLOG_LOADTEST_DURATION_SECONDS"])
                    self.assertEqual("3", env["LLOG_LOADTEST_BROKER_COUNT"])
                    self.assertEqual("4", env["LLOG_LOADTEST_HTTP_CLIENTS_PER_BROKER"])
                    self.assertEqual("8.0", env["LLOG_LOADTEST_TARGET_MIB_PER_SEC_PER_BROKER"])
                    self.assertEqual("2", env["LLOG_LOADTEST_PARTITIONS_PER_TOPIC"])
                    self.assertEqual("uniform_spread", env["LLOG_LOADTEST_REQUEST_DISTRIBUTION"])
                    self.assertEqual("round_robin", env["LLOG_LOADTEST_ROUTING_POLICY"])
                    self.assertEqual(
                        "single_selected_broker",
                        env["LLOG_LOADTEST_REQUEST_GROUPING_POLICY"],
                    )
                    self.assertEqual("shared", env["LLOG_LOADTEST_BROKER_LOCALITY_MODE"])
                    self.assertEqual("clustered", env["LLOG_LOADTEST_OXIA_MODE"])
                    self.assertEqual("true", env["LLOG_LOADTEST_PRECREATE_PARTITIONS"])
                    self.assertEqual("false", env["LLOG_LOADTEST_KEEP_STACK_RUNNING"])
                    self.assertEqual("false", env["LLOG_LOADTEST_CONSUMER_ENABLED"])
                    self.assertEqual("0", env["LLOG_LOADTEST_CONSUMER_COUNT"])
                    self.assertEqual("0", env["LLOG_LOADTEST_CONSUME_HTTP_CLIENTS_PER_BROKER"])
                    self.assertEqual("0.0", env["LLOG_LOADTEST_CONSUME_TARGET_MIB_PER_SEC_PER_BROKER"])
                    self.assertEqual("250", env["LLOG_LOADTEST_CONSUME_MAX_WAIT_MS"])
                    self.assertEqual("1048576", env["LLOG_LOADTEST_CONSUME_PARTITION_MAX_BYTES"])
                    self.assertEqual("false", env["LLOG_LOADTEST_COMPACTOR_ENABLED"])
                    self.assertEqual("0", env["LLOG_LOADTEST_COMPACTOR_COUNT"])
                    self.assertEqual("1", env["LLOG_LOADTEST_COMPACTOR_WORKERS"])
                finally:
                    release_port_reservations(reservations)

    def test_build_broker_env_prefers_external_s3_when_enabled(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch.dict(
                    "os.environ",
                    {
                        "LLOG_LOADTEST_EXTERNAL_S3": "1",
                        "LLOG_S3_BUCKET": "public-demo-bucket",
                        "LLOG_S3_ENDPOINT_URL": "https://s3.example.test",
                        "AWS_REGION": "eu-west-1",
                        "AWS_ACCESS_KEY_ID": "key-id",
                        "AWS_SECRET_ACCESS_KEY": "secret-key",
                    },
                    clear=False,
                ):
                    env = build_broker_env(resources, scenario, resources.brokers[0])

                self.assertEqual("public-demo-bucket", env["LLOG_S3_BUCKET"])
                self.assertEqual("https://s3.example.test", env["LLOG_S3_ENDPOINT_URL"])
                self.assertEqual("eu-west-1", env["LLOG_S3_REGION_NAME"])
                self.assertEqual("key-id", env["LLOG_S3_ACCESS_KEY_ID"])
                self.assertEqual("secret-key", env["LLOG_S3_SECRET_ACCESS_KEY"])
            finally:
                release_port_reservations(reservations)

    def test_build_kernel_sampler_process_spec_writes_kernel_netstat_log(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                spec = build_kernel_sampler_process_spec(resources, scenario)
                self.assertEqual("kernel-sampler", spec.name)
                self.assertIn("loadtest.kernel_sampler", spec.argv)
                self.assertIn(
                    str(resources.run_dir / "logs" / "kernel-netstat.jsonl"),
                    spec.argv,
                )
                self.assertEqual(
                    resources.run_dir / "logs" / "kernel-sampler.log",
                    spec.log_path,
                )
            finally:
                release_port_reservations(reservations)

    def test_build_iostat_process_spec_uses_host_tool(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch(
                    "loadtest.orchestrate.shutil.which",
                    side_effect=lambda name: "/usr/bin/iostat" if name == "iostat" else None,
                ):
                    spec = build_iostat_process_spec(resources)

                self.assertEqual("iostat", spec.name)
                self.assertEqual("/usr/bin/iostat", spec.argv[0])
                self.assertEqual(
                    resources.run_dir / "logs" / "iostat.log",
                    spec.log_path,
                )
            finally:
                release_port_reservations(reservations)

    def test_build_minio_io_sampler_process_spec_targets_minio_data_dir_and_pid(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                spec = build_minio_io_sampler_process_spec(
                    resources,
                    scenario,
                    pid=1234,
                )

                self.assertEqual("minio-io-sampler", spec.name)
                self.assertEqual(str(resources.repo_python), spec.argv[0])
                self.assertEqual("loadtest.io_sampler", spec.argv[2])
                self.assertIn(str(resources.minio.data_dir), spec.argv)
                self.assertIn("1234", spec.argv)
                self.assertEqual(
                    resources.run_dir / "logs" / "minio-io-sampler.log",
                    spec.log_path,
                )
            finally:
                release_port_reservations(reservations)

    def test_build_compactor_process_spec_targets_precreated_partitions(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(compactor_enabled=True, compactor_count=2, compactor_workers=2)
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                spec = build_compactor_process_spec(resources, scenario, resources.compactors[0])

                self.assertEqual("compactor-000", spec.name)
                self.assertEqual(str(resources.repo_python), spec.argv[0])
                self.assertEqual("server.leaderless_log_compactor_server", spec.argv[2])
                self.assertIn("--workers", spec.argv)
                self.assertEqual("2", spec.argv[spec.argv.index("--workers") + 1])
                self.assertIn("--targets", spec.argv)
                self.assertEqual(
                    "orchestrate-dev-topic-0000:0,orchestrate-dev-topic-0000:1,"
                    "orchestrate-dev-topic-0001:0,orchestrate-dev-topic-0001:1",
                    spec.argv[spec.argv.index("--targets") + 1],
                )
                self.assertEqual(
                    resources.run_dir / "logs" / "compactor-000.log",
                    spec.log_path,
                )
                self.assertEqual("true", spec.env_overrides["LLOG_LOADTEST_COMPACTOR_ENABLED"])
                self.assertEqual("2", spec.env_overrides["LLOG_LOADTEST_COMPACTOR_COUNT"])
                self.assertEqual("2", spec.env_overrides["LLOG_LOADTEST_COMPACTOR_WORKERS"])
            finally:
                release_port_reservations(reservations)

    def test_build_consumer_process_spec_uses_read_role(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config(consumer_enabled=True))

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                spec = build_consumer_process_spec(resources, scenario, resources.consumers[0])

                self.assertEqual("consumer-000", spec.name)
                self.assertEqual(str(resources.repo_python), spec.argv[0])
                self.assertEqual("server.leaderless_log_broker", spec.argv[2])
                self.assertEqual("consumer-000", spec.argv[spec.argv.index("--broker-id") + 1])
                self.assertEqual("read", spec.argv[spec.argv.index("--role") + 1])
                self.assertEqual(
                    resources.run_dir / "logs" / "consumer-000.log",
                    spec.log_path,
                )
            finally:
                release_port_reservations(reservations)

    def test_build_consumer_env_sets_read_role_and_paths(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config(consumer_enabled=True, consumer_count=1))

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                env = build_consumer_env(resources, scenario, resources.consumers[0])
                self.assertEqual("consumer-000", env["LLOG_BROKER_ID"])
                self.assertEqual("read", env["LLOG_BROKER_ROLE"])
                self.assertEqual("broker-000", env["LLOG_LOADTEST_PAIRED_BROKER_ID"])
                self.assertEqual("true", env["LLOG_LOADTEST_CONSUMER_ENABLED"])
                self.assertEqual("1", env["LLOG_LOADTEST_CONSUMER_COUNT"])
                self.assertEqual(
                    str(resources.run_dir / "logs" / "consumer-000-request-trace.jsonl"),
                    env["LLOG_REQUEST_TRACE_PATH"],
                )
                self.assertEqual(
                    str(resources.run_dir / "logs" / "consumer-000-http-transport-trace.jsonl"),
                    env["LLOG_HTTP_TRANSPORT_TRACE_PATH"],
                )
                self.assertNotIn("LLOG_TAIL_CACHE_DIR", env)
                self.assertNotIn("LLOG_TAIL_CACHE_MAX_BYTES", env)
            finally:
                release_port_reservations(reservations)

    def test_consume_scenarios_share_file_tail_cache_between_brokers_and_consumers(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                consumer_enabled=True,
                consumer_count=1,
                consume_target_mib_per_sec_per_broker=8,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                broker_env = build_broker_env(resources, scenario, resources.brokers[0])
                consumer_env = build_consumer_env(resources, scenario, resources.consumers[0])
                expected = str(resources.run_dir / "tail-cache")
                expected_max_bytes = str(8 * 3 * 1024 * 1024 * 64)

                self.assertEqual(expected, broker_env["LLOG_TAIL_CACHE_DIR"])
                self.assertEqual(expected, consumer_env["LLOG_TAIL_CACHE_DIR"])
                self.assertEqual(expected_max_bytes, broker_env["LLOG_TAIL_CACHE_MAX_BYTES"])
                self.assertEqual(expected_max_bytes, consumer_env["LLOG_TAIL_CACHE_MAX_BYTES"])
            finally:
                release_port_reservations(reservations)

    def test_consume_scenarios_honor_tail_cache_max_bytes_override(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                consumer_enabled=True,
                consumer_count=1,
                consume_target_mib_per_sec_per_broker=8,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch.dict("os.environ", {"LLOG_TAIL_CACHE_MAX_BYTES": "1234"}):
                    broker_env = build_broker_env(resources, scenario, resources.brokers[0])
                self.assertEqual("1234", broker_env["LLOG_TAIL_CACHE_MAX_BYTES"])
            finally:
                release_port_reservations(reservations)

    def test_paired_broker_locality_uses_per_broker_tail_cache_dirs(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                broker_count=2,
                owner_set_size=1,
                consumer_enabled=True,
                consumer_count=2,
                consume_target_mib_per_sec_per_broker=8,
                broker_locality_mode="paired_broker",
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                broker_env = build_broker_env(resources, scenario, resources.brokers[1])
                consumer_env = build_consumer_env(resources, scenario, resources.consumers[1])
                expected = str(resources.run_dir / "tail-cache" / "broker-001")
                expected_max_bytes = str(8 * 1024 * 1024 * 64)

                self.assertEqual(expected, broker_env["LLOG_TAIL_CACHE_DIR"])
                self.assertEqual(expected, consumer_env["LLOG_TAIL_CACHE_DIR"])
                self.assertEqual(expected_max_bytes, broker_env["LLOG_TAIL_CACHE_MAX_BYTES"])
                self.assertEqual(expected_max_bytes, consumer_env["LLOG_TAIL_CACHE_MAX_BYTES"])
                self.assertEqual("broker-001", consumer_env["LLOG_LOADTEST_PAIRED_BROKER_ID"])
            finally:
                release_port_reservations(reservations)

    def test_build_consume_hammer_process_spec_uses_env_override(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                consumer_enabled=True,
                consumer_count=1,
                consume_target_mib_per_sec_per_broker=8,
                consume_http_clients_per_broker=4,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch.dict(
                    "os.environ",
                    {"LLOG_LOADTEST_CONSUME_HAMMER_BIN": "/tmp/consume-hammer"},
                    clear=False,
                ):
                    spec = build_consume_hammer_process_spec(resources, scenario)

                self.assertEqual("consume-hammer", spec.name)
                self.assertEqual("/tmp/consume-hammer", spec.argv[0])
                self.assertEqual("--run-dir", spec.argv[1])
                self.assertEqual(str(resources.run_dir), spec.argv[2])
            finally:
                release_port_reservations(reservations)

    def test_build_hammer_metrics_exporter_process_spec_uses_reserved_port(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                spec = build_hammer_metrics_exporter_process_spec(resources, scenario)

                self.assertEqual("hammer-metrics-exporter", spec.name)
                self.assertEqual(str(resources.repo_python), spec.argv[0])
                self.assertEqual("loadtest.hammer_prometheus_exporter", spec.argv[2])
                self.assertEqual(
                    str(resources.hammer_metrics_exporter.port),
                    spec.argv[spec.argv.index("--port") + 1],
                )
                self.assertEqual(
                    resources.run_dir / "logs" / "hammer-metrics-exporter.log",
                    spec.log_path,
                )
            finally:
                release_port_reservations(reservations)

    def test_build_broker_env_does_not_propagate_pythonpath(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch.dict(
                    "os.environ",
                    {"PYTHONPATH": "/tmp/vendor-src:/tmp/other-src"},
                    clear=False,
                ):
                    env = build_broker_env(resources, scenario, resources.brokers[0])
                self.assertNotIn("PYTHONPATH", env)
            finally:
                release_port_reservations(reservations)

    def test_resolve_oxia_command_prefix_uses_env_override(self) -> None:
        with mock.patch.dict("os.environ", {"LLOG_LOADTEST_OXIA_BIN": "/tmp/oxia-bin"}, clear=False):
            cwd, prefix = resolve_oxia_command_prefix("/tmp/repo")

        self.assertEqual(Path("/tmp/repo"), cwd)
        self.assertEqual(("/tmp/oxia-bin",), prefix)

    def test_resolve_oxia_command_prefix_prefers_cached_binary(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cache_dir = Path(tmpdir) / ".cache" / "loadtest" / "bin"
            cache_dir.mkdir(parents=True)
            cached_binary = cache_dir / "oxia"
            cached_binary.write_text("", encoding="utf-8")

            cwd, prefix = resolve_oxia_command_prefix(tmpdir)

        self.assertEqual(Path(tmpdir), cwd)
        self.assertEqual((str(cached_binary),), prefix)

    def test_resolve_hammer_command_prefix_uses_env_override(self) -> None:
        with mock.patch.dict("os.environ", {"LLOG_LOADTEST_HAMMER_BIN": "/tmp/http-hammer"}, clear=False):
            cwd, prefix = resolve_hammer_command_prefix("/tmp/repo")

        self.assertEqual(Path("/tmp/repo"), cwd)
        self.assertEqual(("/tmp/http-hammer",), prefix)

    def test_resolve_hammer_command_prefix_prefers_cached_binary(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cache_dir = Path(tmpdir) / ".cache" / "loadtest" / "bin"
            cache_dir.mkdir(parents=True)
            cached_binary = cache_dir / "http_hammer"
            cached_binary.write_text("", encoding="utf-8")

            cwd, prefix = resolve_hammer_command_prefix(tmpdir)

        self.assertEqual(Path(tmpdir), cwd)
        self.assertEqual((str(cached_binary),), prefix)

    def test_snapshot_environment_redacts_s3_credentials(self) -> None:
        with mock.patch.dict(
            "os.environ",
            {
                "HOME": "/tmp/home",
                "PATH": "/usr/bin",
                "AWS_ACCESS_KEY_ID": "AKIA...",
                "AWS_SECRET_ACCESS_KEY": "secret",
                "AWS_REGION": "eu-central-1",
                "LLOG_S3_BUCKET": "demo-bucket",
                "LLOG_S3_ACCESS_KEY_ID": "override-key",
                "LLOG_S3_SECRET_ACCESS_KEY": "override-secret",
                "LLOG_ROOT_PREFIX": "demo-prefix",
            },
            clear=True,
        ):
            snapshot = snapshot_environment()

        self.assertEqual("/tmp/home", snapshot["HOME"])
        self.assertEqual("/usr/bin", snapshot["PATH"])
        self.assertEqual("eu-central-1", snapshot["AWS_REGION"])
        self.assertEqual("demo-bucket", snapshot["LLOG_S3_BUCKET"])
        self.assertEqual("demo-prefix", snapshot["LLOG_ROOT_PREFIX"])
        self.assertNotIn("AWS_ACCESS_KEY_ID", snapshot)
        self.assertNotIn("AWS_SECRET_ACCESS_KEY", snapshot)
        self.assertNotIn("LLOG_S3_ACCESS_KEY_ID", snapshot)
        self.assertNotIn("LLOG_S3_SECRET_ACCESS_KEY", snapshot)

    def test_resolve_minio_runtime_uses_env_override(self) -> None:
        with mock.patch.dict("os.environ", {"LLOG_LOADTEST_MINIO_BIN": "/tmp/minio-bin"}, clear=False):
            runtime = resolve_minio_runtime()

        self.assertEqual("binary", runtime["kind"])
        self.assertEqual("/tmp/minio-bin", runtime["command"])

    def test_resolve_minio_client_runtime_uses_env_override(self) -> None:
        with mock.patch.dict("os.environ", {"LLOG_LOADTEST_MC_BIN": "/tmp/mc-bin"}, clear=False):
            runtime = resolve_minio_client_runtime()

        self.assertEqual("binary", runtime["kind"])
        self.assertEqual("/tmp/mc-bin", runtime["command"])

    def test_resolve_minio_observed_pid_uses_container_pid_for_docker_runtime(self) -> None:
        resources = SimpleNamespace(
            run_dir=Path("/tmp/20260411T123045Z-orchestrate-dev"),
            repo_root=Path("/tmp/repo"),
        )
        completed = mock.Mock(returncode=0, stdout="43210\n", stderr="")
        with mock.patch(
            "loadtest.orchestrate.resolve_minio_runtime",
            return_value={"kind": "docker", "command": "/usr/bin/docker"},
        ), mock.patch(
            "loadtest.orchestrate.subprocess.run",
            return_value=completed,
        ) as run_mock:
            pid = resolve_minio_observed_pid(resources, fallback_pid=1234)

        self.assertEqual(43210, pid)
        self.assertEqual(
            [
                "/usr/bin/docker",
                "inspect",
                "-f",
                "{{.State.Pid}}",
                "llog-minio-20260411T123045Z-orchestrate-dev",
            ],
            run_mock.call_args.args[0],
        )

    def test_build_minio_admin_trace_process_spec_uses_binary_runtime(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch(
                    "loadtest.orchestrate.resolve_minio_client_runtime",
                    return_value={"kind": "binary", "command": "/tmp/mc"},
                ):
                    spec = build_minio_admin_trace_process_spec(
                        resources,
                        name="minio-trace-s3-put",
                        log_filename="minio-trace-s3-put.jsonl",
                        call="s3",
                        method="PUT",
                        response_duration="20ms",
                    )

                self.assertEqual("minio-trace-s3-put", spec.name)
                self.assertEqual(
                    (
                        "/tmp/mc",
                        "admin",
                        "trace",
                        "--json",
                        "--verbose",
                        "--call",
                        "s3",
                        "--response-duration",
                        "20ms",
                        "--method",
                        "PUT",
                        "llogminio",
                    ),
                    spec.argv,
                )
                self.assertEqual(
                    resources.run_dir / "logs" / "minio-trace-s3-put.jsonl",
                    spec.log_path,
                )
                self.assertEqual(
                    {
                        "MC_HOST_llogminio": (
                            f"http://{resources.minio.root_user}:{resources.minio.root_password}"
                            f"@{resources.minio.host}:{resources.minio.api_port}"
                        )
                    },
                    spec.env_overrides,
                )
            finally:
                release_port_reservations(reservations)

    def test_precreate_stack_runs_repo_python_cli_and_writes_log(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                manifest_path = resources.run_dir / PARTITION_MANIFEST_FILENAME
                manifest_path.write_text("{}\n", encoding="utf-8")

                completed = mock.Mock(returncode=0, stdout="ok", stderr="")
                with mock.patch("loadtest.orchestrate.subprocess.run", return_value=completed) as run_mock:
                    returned_path = precreate_stack(resources.run_dir)

                self.assertEqual(manifest_path, returned_path)
                argv = run_mock.call_args.args[0]
                self.assertEqual(str(resources.repo_python), argv[0])
                self.assertEqual(["-m", "loadtest.precreate"], argv[1:3])
                self.assertTrue((resources.run_dir / "logs" / "precreate.log").exists())
            finally:
                release_port_reservations(reservations)

    def test_build_metrics_collector_process_spec_uses_run_duration(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                warmup_seconds=5,
                duration_seconds=60,
                cooldown_seconds=7,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                spec = build_metrics_collector_process_spec(resources, scenario)
                self.assertEqual("metrics-collector", spec.name)
                self.assertEqual(str(resources.repo_python), spec.argv[0])
                self.assertIn("--duration-seconds", spec.argv)
                self.assertEqual(
                    "87.0",
                    spec.argv[spec.argv.index("--duration-seconds") + 1],
                )
            finally:
                release_port_reservations(reservations)

    def test_build_hammer_process_spec_uses_env_override(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            resources, reservations = prepare_stack_resources(
                scenario,
                results_dir=tmpdir,
                run_id="20260411T123045Z-orchestrate-dev",
            )
            try:
                with mock.patch.dict(
                    "os.environ",
                    {"LLOG_LOADTEST_HAMMER_BIN": "/tmp/http-hammer"},
                    clear=False,
                ):
                    spec = build_hammer_process_spec(resources, scenario)

                self.assertEqual("http-hammer", spec.name)
                self.assertEqual("/tmp/http-hammer", spec.argv[0])
                self.assertEqual("--run-dir", spec.argv[1])
                self.assertEqual(str(resources.run_dir), spec.argv[2])
            finally:
                release_port_reservations(reservations)

    def test_start_stack_runs_prometheus_sync_after_broker_start(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                compactor_enabled=True,
                compactor_count=2,
                compactor_workers=2,
                consumer_enabled=True,
                consumer_count=1,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "20260411T123045Z-orchestrate-dev"
            run_dir.mkdir(parents=True, exist_ok=True)
            fake_resources = SimpleNamespace(
                run_dir=run_dir,
                repo_root=Path(tmpdir),
                repo_python=Path("/tmp/repo-python"),
                minio=SimpleNamespace(
                    live_url=lambda: "http://127.0.0.1:19000/minio/health/live"
                ),
                compactors=[
                    CompactorConfig(0, "127.0.0.1", 19060, "compactor-000", 2),
                    CompactorConfig(1, "127.0.0.1", 19061, "compactor-001", 2),
                ],
                brokers=[
                    BrokerConfig("broker-000", "127.0.0.1", 19080),
                    BrokerConfig("broker-001", "127.0.0.1", 19081),
                ],
                consumers=[
                    ConsumerConfig(0, "127.0.0.1", 19070, "consumer-000"),
                ],
            )
            minio_process = SimpleNamespace(name="minio")
            oxia_processes = [SimpleNamespace(name="oxia-coordinator")]
            compactor_process = SimpleNamespace(name="compactor-000")
            compactor_process_2 = SimpleNamespace(name="compactor-001")
            broker_processes = [
                SimpleNamespace(name="broker-000"),
                SimpleNamespace(name="broker-001"),
            ]
            consumer_process = SimpleNamespace(name="consumer-000")

            with mock.patch(
                "loadtest.orchestrate.prepare_stack_resources",
                return_value=(fake_resources, []),
            ), mock.patch(
                "loadtest.orchestrate.ensure_repo_python_runtime",
            ) as ensure_runtime_mock, mock.patch(
                "loadtest.orchestrate.release_port_reservations",
            ), mock.patch(
                "loadtest.orchestrate._write_processes_snapshot",
            ), mock.patch(
                "loadtest.orchestrate.build_minio_process_spec",
                return_value=SimpleNamespace(name="minio"),
            ), mock.patch(
                "loadtest.orchestrate.start_managed_process",
                side_effect=[minio_process, compactor_process, compactor_process_2, consumer_process],
            ), mock.patch(
                "loadtest.orchestrate.wait_for_http_ok",
            ) as http_ok_mock, mock.patch(
                "loadtest.orchestrate.ensure_minio_bucket",
            ), mock.patch(
                "loadtest.orchestrate.start_oxia_processes",
                return_value=oxia_processes,
            ), mock.patch(
                "loadtest.orchestrate.wait_for_oxia_ready",
            ), mock.patch(
                "loadtest.orchestrate.wait_for_oxia_balancer_converge",
            ), mock.patch(
                "loadtest.orchestrate.run_precreate",
            ), mock.patch(
                "loadtest.orchestrate.build_compactor_process_spec",
                side_effect=[
                    SimpleNamespace(name="compactor-000"),
                    SimpleNamespace(name="compactor-001"),
                ],
            ), mock.patch(
                "loadtest.orchestrate.start_broker_processes",
                return_value=broker_processes,
            ), mock.patch(
                "loadtest.orchestrate.build_consumer_process_spec",
                return_value=SimpleNamespace(name="consumer-000"),
            ), mock.patch(
                "loadtest.orchestrate.sync_loopback_prometheus_targets",
            ) as sync_mock, mock.patch.dict(
                "os.environ",
                {},
                clear=True,
            ):
                resources, processes = start_stack(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )

            self.assertIs(fake_resources, resources)
            self.assertEqual(
                [
                    minio_process,
                    *oxia_processes,
                    compactor_process,
                    compactor_process_2,
                    *broker_processes,
                    consumer_process,
                ],
                processes,
            )
            ensure_runtime_mock.assert_called_once_with(fake_resources.repo_python)
            sync_mock.assert_called_once_with(
                run_dir,
                reason="after-broker-start",
                python_bin=fake_resources.repo_python,
            )
            http_ok_mock.assert_has_calls(
                [
                    mock.call("http://127.0.0.1:19000/minio/health/live"),
                    mock.call("http://127.0.0.1:19060/health"),
                    mock.call("http://127.0.0.1:19061/health"),
                    mock.call("http://127.0.0.1:19080/health"),
                    mock.call("http://127.0.0.1:19081/health"),
                    mock.call("http://127.0.0.1:19070/health"),
                ]
            )

    def test_start_stack_skips_minio_when_external_s3_is_enabled(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "20260411T123045Z-orchestrate-dev"
            run_dir.mkdir(parents=True, exist_ok=True)
            fake_resources = SimpleNamespace(
                run_dir=run_dir,
                repo_python=Path("/tmp/repo-python"),
                repo_root=Path(tmpdir),
                minio=SimpleNamespace(
                    live_url=lambda: "http://127.0.0.1:19000/minio/health/live"
                ),
                compactors=[],
                brokers=[
                    BrokerConfig("broker-000", "127.0.0.1", 19080),
                    BrokerConfig("broker-001", "127.0.0.1", 19081),
                ],
                consumers=[],
            )
            oxia_processes = [SimpleNamespace(name="oxia-coordinator")]
            broker_processes = [
                SimpleNamespace(name="broker-000"),
                SimpleNamespace(name="broker-001"),
            ]

            with mock.patch.dict(
                "os.environ",
                {
                    "LLOG_LOADTEST_EXTERNAL_S3": "1",
                    "LLOG_S3_BUCKET": "public-demo-bucket",
                },
                clear=False,
            ), mock.patch(
                "loadtest.orchestrate.prepare_stack_resources",
                return_value=(fake_resources, []),
            ), mock.patch(
                "loadtest.orchestrate.ensure_repo_python_runtime",
            ) as ensure_runtime_mock, mock.patch(
                "loadtest.orchestrate.ensure_external_s3_bucket_accessible",
            ) as ensure_external_s3_mock, mock.patch(
                "loadtest.orchestrate.release_port_reservations",
            ), mock.patch(
                "loadtest.orchestrate._write_processes_snapshot",
            ), mock.patch(
                "loadtest.orchestrate.wait_for_http_ok",
            ) as http_ok_mock, mock.patch(
                "loadtest.orchestrate.ensure_minio_bucket",
            ) as ensure_minio_bucket_mock, mock.patch(
                "loadtest.orchestrate.start_oxia_processes",
                return_value=oxia_processes,
            ), mock.patch(
                "loadtest.orchestrate.wait_for_oxia_ready",
            ), mock.patch(
                "loadtest.orchestrate.wait_for_oxia_balancer_converge",
            ), mock.patch(
                "loadtest.orchestrate.run_precreate",
            ), mock.patch(
                "loadtest.orchestrate.start_broker_processes",
                return_value=broker_processes,
            ), mock.patch(
                "loadtest.orchestrate.sync_loopback_prometheus_targets",
            ) as sync_mock:
                resources, processes = start_stack(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )

            self.assertIs(fake_resources, resources)
            self.assertEqual([*oxia_processes, *broker_processes], processes)
            ensure_runtime_mock.assert_called_once_with(fake_resources.repo_python)
            ensure_external_s3_mock.assert_called_once_with(
                fake_resources.repo_python,
                fake_resources.repo_root,
            )
            ensure_minio_bucket_mock.assert_not_called()
            http_ok_mock.assert_has_calls(
                [
                    mock.call("http://127.0.0.1:19080/health"),
                    mock.call("http://127.0.0.1:19081/health"),
                ]
            )
            self.assertNotIn(
                mock.call("http://127.0.0.1:19000/minio/health/live"),
                http_ok_mock.mock_calls,
            )
            sync_mock.assert_called_once_with(
                run_dir,
                reason="after-broker-start",
                python_bin=fake_resources.repo_python,
            )

    def test_run_stack_starts_collector_and_hammer_then_collects_final_metrics(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "20260411T123045Z-orchestrate-dev"
            run_dir.mkdir(parents=True, exist_ok=True)

            fake_resources = SimpleNamespace(
                run_dir=run_dir,
                repo_python=Path("/tmp/repo-python"),
                repo_root=Path(tmpdir),
            )

            class _FakeManagedProcess:
                def __init__(self, name: str, *, wait_returncode: int = 0) -> None:
                    self.spec = SimpleNamespace(name=name)
                    self._running = True
                    self._wait_returncode = wait_returncode

                def wait(self, timeout_seconds: float | None = None) -> int:
                    self._running = False
                    return self._wait_returncode

                def is_running(self) -> bool:
                    return self._running

                def terminate(self, timeout_seconds: float = 10.0) -> int:
                    self._running = False
                    return 0

                def to_dict(self) -> dict[str, object]:
                    return {
                        "name": self.spec.name,
                        "pid": 123,
                        "argv": [],
                        "cwd": str(run_dir),
                        "log_path": str(run_dir / "logs" / f"{self.spec.name}.log"),
                        "started_at_ms": 0,
                        "running": self._running,
                        "returncode": None if self._running else self._wait_returncode,
                    }

            collector_process = _FakeManagedProcess("metrics-collector")
            kernel_sampler_process = _FakeManagedProcess("kernel-sampler")
            hammer_process = _FakeManagedProcess("http-hammer")
            exporter_process = _FakeManagedProcess("hammer-metrics-exporter")

            with mock.patch("loadtest.orchestrate.resolve_hammer_command_prefix"), mock.patch(
                "loadtest.orchestrate.start_stack",
                return_value=(fake_resources, []),
            ), mock.patch(
                "loadtest.orchestrate.build_hammer_metrics_exporter_process_spec",
                return_value=SimpleNamespace(name="hammer-metrics-exporter"),
            ), mock.patch(
                "loadtest.orchestrate.build_metrics_collector_process_spec",
                return_value=SimpleNamespace(name="metrics-collector"),
            ), mock.patch(
                "loadtest.orchestrate.build_kernel_sampler_process_spec",
                return_value=SimpleNamespace(name="kernel-sampler"),
            ), mock.patch(
                "loadtest.orchestrate.build_hammer_process_spec",
                return_value=SimpleNamespace(name="http-hammer"),
            ), mock.patch(
                "loadtest.orchestrate.start_managed_process",
                side_effect=[
                    exporter_process,
                    collector_process,
                    kernel_sampler_process,
                    hammer_process,
                ],
            ), mock.patch(
                "loadtest.orchestrate.collect_final_metrics_snapshot",
            ) as collect_mock, mock.patch(
                "loadtest.orchestrate.shutdown_processes",
            ) as shutdown_mock, mock.patch(
                "loadtest.orchestrate.sync_loopback_prometheus_targets",
            ) as sync_mock, mock.patch(
                "loadtest.orchestrate._write_processes_snapshot",
            ):
                returned_run_dir = run_stack(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )

            self.assertEqual(run_dir, returned_run_dir)
            collect_mock.assert_called_once_with(run_dir)
            shutdown_mock.assert_called_once()
            sync_mock.assert_called_once_with(
                run_dir,
                reason="after-shutdown",
                python_bin=fake_resources.repo_python,
            )

    def test_run_stack_starts_consume_hammer_when_configured(self) -> None:
        scenario = LoadTestScenario.from_dict(
            _scenario_config(
                consumer_enabled=True,
                consumer_count=1,
                consume_target_mib_per_sec_per_broker=8,
                consume_http_clients_per_broker=4,
            )
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "20260411T123045Z-orchestrate-dev"
            run_dir.mkdir(parents=True, exist_ok=True)

            fake_resources = SimpleNamespace(
                run_dir=run_dir,
                repo_python=Path("/tmp/repo-python"),
                repo_root=Path(tmpdir),
            )

            class _FakeManagedProcess:
                def __init__(self, name: str, *, wait_returncode: int = 0) -> None:
                    self.spec = SimpleNamespace(name=name)
                    self._running = True
                    self._wait_returncode = wait_returncode

                def wait(self, timeout_seconds: float | None = None) -> int:
                    self._running = False
                    return self._wait_returncode

                def is_running(self) -> bool:
                    return self._running

                def terminate(self, timeout_seconds: float = 10.0) -> int:
                    self._running = False
                    return 0

                def to_dict(self) -> dict[str, object]:
                    return {
                        "name": self.spec.name,
                        "pid": 123,
                        "argv": [],
                        "cwd": str(run_dir),
                        "log_path": str(run_dir / "logs" / f"{self.spec.name}.log"),
                        "started_at_ms": 0,
                        "running": self._running,
                        "returncode": None if self._running else self._wait_returncode,
                    }

            collector_process = _FakeManagedProcess("metrics-collector")
            kernel_sampler_process = _FakeManagedProcess("kernel-sampler")
            hammer_process = _FakeManagedProcess("http-hammer")
            consume_hammer_process = _FakeManagedProcess("consume-hammer")
            exporter_process = _FakeManagedProcess("hammer-metrics-exporter")

            with mock.patch("loadtest.orchestrate.resolve_hammer_command_prefix"), mock.patch(
                "loadtest.orchestrate.resolve_consume_hammer_command_prefix",
            ), mock.patch(
                "loadtest.orchestrate.start_stack",
                return_value=(fake_resources, []),
            ), mock.patch(
                "loadtest.orchestrate.build_hammer_metrics_exporter_process_spec",
                return_value=SimpleNamespace(name="hammer-metrics-exporter"),
            ), mock.patch(
                "loadtest.orchestrate.build_metrics_collector_process_spec",
                return_value=SimpleNamespace(name="metrics-collector"),
            ), mock.patch(
                "loadtest.orchestrate.build_kernel_sampler_process_spec",
                return_value=SimpleNamespace(name="kernel-sampler"),
            ), mock.patch(
                "loadtest.orchestrate.build_hammer_process_spec",
                return_value=SimpleNamespace(name="http-hammer"),
            ), mock.patch(
                "loadtest.orchestrate.build_consume_hammer_process_spec",
                return_value=SimpleNamespace(name="consume-hammer"),
            ) as consume_spec_mock, mock.patch(
                "loadtest.orchestrate.start_managed_process",
                side_effect=[
                    exporter_process,
                    collector_process,
                    kernel_sampler_process,
                    hammer_process,
                    consume_hammer_process,
                ],
            ), mock.patch(
                "loadtest.orchestrate.collect_final_metrics_snapshot",
            ) as collect_mock, mock.patch(
                "loadtest.orchestrate.shutdown_processes",
            ) as shutdown_mock, mock.patch(
                "loadtest.orchestrate.sync_loopback_prometheus_targets",
            ) as sync_mock, mock.patch(
                "loadtest.orchestrate._write_processes_snapshot",
            ):
                returned_run_dir = run_stack(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                )

            self.assertEqual(run_dir, returned_run_dir)
            consume_spec_mock.assert_called_once_with(fake_resources, scenario)
            collect_mock.assert_called_once_with(run_dir)
            shutdown_mock.assert_called_once()
            sync_mock.assert_called_once_with(
                run_dir,
                reason="after-shutdown",
                python_bin=fake_resources.repo_python,
            )

    def test_run_stack_invokes_before_traffic_hook_before_starting_processes(self) -> None:
        scenario = LoadTestScenario.from_dict(_scenario_config())

        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir) / "20260411T123045Z-orchestrate-dev"
            run_dir.mkdir(parents=True, exist_ok=True)

            fake_resources = SimpleNamespace(
                run_dir=run_dir,
                repo_python=Path("/tmp/repo-python"),
                repo_root=Path(tmpdir),
            )

            class _FakeManagedProcess:
                def __init__(self, name: str, *, wait_returncode: int = 0) -> None:
                    self.spec = SimpleNamespace(name=name)
                    self._running = True
                    self._wait_returncode = wait_returncode

                def wait(self, timeout_seconds: float | None = None) -> int:
                    self._running = False
                    return self._wait_returncode

                def is_running(self) -> bool:
                    return self._running

                def terminate(self, timeout_seconds: float = 10.0) -> int:
                    self._running = False
                    return 0

                def to_dict(self) -> dict[str, object]:
                    return {
                        "name": self.spec.name,
                        "pid": 123,
                        "argv": [],
                        "cwd": str(run_dir),
                        "log_path": str(run_dir / "logs" / f"{self.spec.name}.log"),
                        "started_at_ms": 0,
                        "running": self._running,
                        "returncode": None if self._running else self._wait_returncode,
                    }

            collector_process = _FakeManagedProcess("metrics-collector")
            kernel_sampler_process = _FakeManagedProcess("kernel-sampler")
            hammer_process = _FakeManagedProcess("http-hammer")
            exporter_process = _FakeManagedProcess("hammer-metrics-exporter")
            call_order: list[str] = []

            def _before_traffic(resources: object) -> None:
                self.assertIs(resources, fake_resources)
                call_order.append("before_traffic")

            def _start_process(spec: object) -> _FakeManagedProcess:
                call_order.append(spec.name)
                if spec.name == "metrics-collector":
                    return collector_process
                if spec.name == "kernel-sampler":
                    return kernel_sampler_process
                if spec.name == "http-hammer":
                    return hammer_process
                if spec.name == "hammer-metrics-exporter":
                    return exporter_process
                raise AssertionError(f"unexpected process spec {spec.name}")

            with mock.patch("loadtest.orchestrate.resolve_hammer_command_prefix"), mock.patch(
                "loadtest.orchestrate.start_stack",
                return_value=(fake_resources, []),
            ), mock.patch(
                "loadtest.orchestrate.build_hammer_metrics_exporter_process_spec",
                return_value=SimpleNamespace(name="hammer-metrics-exporter"),
            ), mock.patch(
                "loadtest.orchestrate.build_metrics_collector_process_spec",
                return_value=SimpleNamespace(name="metrics-collector"),
            ), mock.patch(
                "loadtest.orchestrate.build_kernel_sampler_process_spec",
                return_value=SimpleNamespace(name="kernel-sampler"),
            ), mock.patch(
                "loadtest.orchestrate.build_hammer_process_spec",
                return_value=SimpleNamespace(name="http-hammer"),
            ), mock.patch(
                "loadtest.orchestrate.start_managed_process",
                side_effect=_start_process,
            ), mock.patch(
                "loadtest.orchestrate.collect_final_metrics_snapshot",
            ), mock.patch(
                "loadtest.orchestrate.shutdown_processes",
            ), mock.patch(
                "loadtest.orchestrate.sync_loopback_prometheus_targets",
            ), mock.patch(
                "loadtest.orchestrate._write_processes_snapshot",
            ):
                returned_run_dir = run_stack(
                    scenario,
                    results_dir=tmpdir,
                    run_id="20260411T123045Z-orchestrate-dev",
                    before_traffic=_before_traffic,
                )

            self.assertEqual(run_dir, returned_run_dir)
            self.assertEqual(
                [
                    "before_traffic",
                    "hammer-metrics-exporter",
                    "metrics-collector",
                    "kernel-sampler",
                    "http-hammer",
                ],
                call_order,
            )

    def test_down_stack_runs_prometheus_sync_after_shutdown(self) -> None:
        run_dir = Path("/tmp/loadtest-run")
        process_payload = [
            {"pid": 101, "name": "broker-000"},
            {"pid": 202, "name": "broker-001"},
        ]
        updated_payload = [
            {"pid": 101, "name": "broker-000", "running": False},
            {"pid": 202, "name": "broker-001", "running": False},
        ]

        with mock.patch(
            "loadtest.orchestrate._read_process_metadata",
            return_value=process_payload,
        ), mock.patch(
            "loadtest.orchestrate.terminate_process_group_pid",
        ) as terminate_mock, mock.patch(
            "loadtest.orchestrate._snapshot_process_metadata",
            return_value=updated_payload,
        ), mock.patch(
            "loadtest.orchestrate._write_json",
        ), mock.patch(
            "pathlib.Path.exists",
            return_value=False,
        ), mock.patch(
            "loadtest.orchestrate.sync_loopback_prometheus_targets",
        ) as sync_mock:
            returned = down_stack(run_dir)

        self.assertEqual(updated_payload, returned)
        terminate_mock.assert_has_calls(
            [
                mock.call(202, timeout_seconds=10.0),
                mock.call(101, timeout_seconds=10.0),
            ]
        )
        sync_mock.assert_called_once_with(
            run_dir,
            reason="after-shutdown",
            python_bin=None,
        )


if __name__ == "__main__":
    unittest.main()
