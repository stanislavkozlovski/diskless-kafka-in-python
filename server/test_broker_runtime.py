from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from unittest import mock

SERVER = Path(__file__).resolve().parent
ROOT = SERVER.parent

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.broker_runtime import configure_loadtest_metrics_from_env
from server.leaderless_log_metrics import LeaderlessLogMetrics


def _snapshot(metrics: LeaderlessLogMetrics) -> dict[str, object]:
    return json.loads(metrics.render_latest().decode("utf-8"))


class BrokerRuntimeTest(unittest.TestCase):
    def test_configure_loadtest_metrics_from_env_populates_metrics(self) -> None:
        metrics = LeaderlessLogMetrics()

        with mock.patch.dict(
            "os.environ",
            {
                "LLOG_LOADTEST_RUN_ID": "20260412T101500Z-sanity-clustered",
                "LLOG_LOADTEST_SCENARIO_NAME": "sanity-clustered",
                "LLOG_LOADTEST_DURATION_SECONDS": "60",
                "LLOG_LOADTEST_WARMUP_SECONDS": "10",
                "LLOG_LOADTEST_COOLDOWN_SECONDS": "5",
                "LLOG_LOADTEST_BROKER_COUNT": "4",
                "LLOG_LOADTEST_HTTP_CLIENTS_PER_BROKER": "3",
                "LLOG_LOADTEST_TARGET_MIB_PER_SEC_PER_BROKER": "8.5",
                "LLOG_LOADTEST_REQUEST_TIMEOUT_MS": "30000",
                "LLOG_LOADTEST_RECORD_SIZE_BYTES": "512",
                "LLOG_LOADTEST_TOPIC_PARTITIONS_PER_REQUEST": "2",
                "LLOG_LOADTEST_RECORDS_PER_TOPIC_PARTITION_PER_REQUEST": "6",
                "LLOG_LOADTEST_TOPIC_COUNT": "3",
                "LLOG_LOADTEST_PARTITIONS_PER_TOPIC": "4",
                "LLOG_LOADTEST_TOTAL_PARTITION_COUNT": "12",
                "LLOG_LOADTEST_REQUEST_DISTRIBUTION": "zipf_skew",
                "LLOG_LOADTEST_OWNER_SET_SIZE": "2",
                "LLOG_LOADTEST_ROUTING_POLICY": "least_inflight",
                "LLOG_LOADTEST_REQUEST_GROUPING_POLICY": "owner_set_intersection",
                "LLOG_LOADTEST_LOAD_SHAPE_SEED": "17",
                "LLOG_LOADTEST_OXIA_MODE": "clustered",
                "LLOG_LOADTEST_OXIA_DATASERVER_COUNT": "3",
                "LLOG_LOADTEST_OXIA_REPLICATION_FACTOR": "3",
                "LLOG_LOADTEST_OXIA_INITIAL_SHARD_COUNT": "2",
                "LLOG_LOADTEST_BATCH_MAX_BYTES": "1048576",
                "LLOG_LOADTEST_BATCH_MAX_DELAY_MS": "25",
                "LLOG_LOADTEST_BATCH_MAX_BUFFER_BYTES": "8388608",
                "LLOG_LOADTEST_PRECREATE_PARTITIONS": "true",
                "LLOG_LOADTEST_KEEP_STACK_RUNNING": "false",
            },
            clear=False,
        ):
            configure_loadtest_metrics_from_env(metrics)

        snapshot = _snapshot(metrics)
        self.assertTrue(snapshot["broker"]["loadtest"]["enabled"])
        self.assertEqual("sanity-clustered", snapshot["broker"]["loadtest"]["scenario_name"])
        self.assertEqual(12, snapshot["broker"]["loadtest"]["values"]["total_http_clients"])


if __name__ == "__main__":
    unittest.main()
