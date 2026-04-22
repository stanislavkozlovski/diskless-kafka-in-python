from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
import time
from typing import Any, Protocol

from loadtest.scenario import LoadTestScenario

PARTITION_MANIFEST_FILENAME = "partition-manifest.json"


class PartitionInitializer(Protocol):
    def get_partition_status(self, topic: str, partition: int) -> dict[str, Any]: ...

    def initialize_partition(self, topic: str, partition: int) -> None: ...

    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class PartitionManifestEntry:
    topic: str
    partition: int
    status: str

    def to_dict(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "partition": self.partition,
            "status": self.status,
        }


@dataclass(frozen=True, slots=True)
class PartitionManifest:
    scenario_name: str
    created_at_ms: int
    counts: dict[str, int]
    topic_layout: list[dict[str, object]]
    partitions: list[PartitionManifestEntry]

    def to_dict(self) -> dict[str, object]:
        return {
            "scenario_name": self.scenario_name,
            "created_at_ms": self.created_at_ms,
            "counts": dict(self.counts),
            "topic_layout": list(self.topic_layout),
            "partitions": [entry.to_dict() for entry in self.partitions],
        }

    def write_json(self, path: str | Path) -> None:
        output_path = Path(path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )


def build_topic_layout(scenario: LoadTestScenario) -> list[dict[str, object]]:
    return [
        {
            "topic": scenario.topic_name(topic_index),
            "partition_count": scenario.partition_count_for_topic(topic_index),
        }
        for topic_index in range(scenario.topic_count)
    ]


def precreate_partitions(
    scenario: LoadTestScenario,
    *,
    writer: PartitionInitializer,
    run_dir: str | Path,
) -> PartitionManifest:
    entries: list[PartitionManifestEntry] = []
    created = 0
    already_existing = 0

    for topic, partition in scenario.iter_topic_partition_names():
        if _partition_exists(writer, topic, partition):
            status = "already_existing"
            already_existing += 1
        else:
            writer.initialize_partition(topic, partition)
            status = "created"
            created += 1
        entries.append(
            PartitionManifestEntry(
                topic=topic,
                partition=partition,
                status=status,
            )
        )

    manifest = PartitionManifest(
        scenario_name=scenario.scenario_name,
        created_at_ms=int(time.time() * 1000),
        counts={
            "attempted": len(entries),
            "created": created,
            "already_existing": already_existing,
        },
        topic_layout=build_topic_layout(scenario),
        partitions=entries,
    )
    manifest.write_json(Path(run_dir) / PARTITION_MANIFEST_FILENAME)
    return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pre-create leaderless-log topic-partitions for a load-test scenario.",
    )
    parser.add_argument(
        "--scenario",
        required=True,
        help="Path to the scenario JSON or resolved-config.json file.",
    )
    parser.add_argument(
        "--run-dir",
        required=True,
        help="Run artifact directory that will receive partition-manifest.json.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    from server.leaderless_log_writer import LeaderlessLogWriter

    scenario = LoadTestScenario.from_path(args.scenario)
    writer = LeaderlessLogWriter.from_env()
    try:
        manifest = precreate_partitions(
            scenario,
            writer=writer,
            run_dir=args.run_dir,
        )
    finally:
        writer.close()

    manifest_path = Path(args.run_dir) / PARTITION_MANIFEST_FILENAME
    print(
        " ".join(
            (
                str(manifest_path),
                f"attempted={manifest.counts['attempted']}",
                f"created={manifest.counts['created']}",
                f"already_existing={manifest.counts['already_existing']}",
            )
        )
    )
    return 0


def _partition_exists(writer: PartitionInitializer, topic: str, partition: int) -> bool:
    try:
        writer.get_partition_status(topic, partition)
        return True
    except Exception as exc:
        if type(exc).__name__ == "PartitionNotInitialized":
            return False
        raise


__all__ = [
    "PARTITION_MANIFEST_FILENAME",
    "PartitionManifest",
    "PartitionManifestEntry",
    "build_topic_layout",
    "main",
    "parse_args",
    "precreate_partitions",
]


if __name__ == "__main__":
    raise SystemExit(main())
