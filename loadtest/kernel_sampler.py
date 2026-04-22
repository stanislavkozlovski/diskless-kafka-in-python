from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
import time
from typing import Sequence

NETSTAT_PATH = Path("/proc/net/netstat")
SNMP_PATH = Path("/proc/net/snmp")

_STOP = False


def read_kernel_tcp_counters(
    *,
    netstat_path: Path = NETSTAT_PATH,
    snmp_path: Path = SNMP_PATH,
) -> dict[str, dict[str, int]]:
    counters: dict[str, dict[str, int]] = {}
    for path in (netstat_path, snmp_path):
        if path.exists():
            _merge_counter_file(counters, path)
    return counters


def _merge_counter_file(counters: dict[str, dict[str, int]], path: Path) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()
    index = 0
    while index + 1 < len(lines):
        header = lines[index].split()
        values = lines[index + 1].split()
        index += 2
        if not header or not values or header[0] != values[0]:
            continue
        group = header[0].rstrip(":")
        if group not in {"Tcp", "TcpExt"}:
            continue
        group_counters = counters.setdefault(group, {})
        for name, raw_value in zip(header[1:], values[1:]):
            try:
                group_counters[name] = int(raw_value)
            except ValueError:
                continue


def write_snapshot(output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "sampled_at_ms": int(time.time() * 1000),
        "counters": read_kernel_tcp_counters(),
    }
    with output_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
        handle.flush()


def _handle_stop(_signum: int, _frame: object) -> None:
    global _STOP
    _STOP = True


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--interval-seconds", type=float, default=1.0)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.interval_seconds <= 0:
        raise ValueError("--interval-seconds must be greater than 0")
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    while not _STOP:
        write_snapshot(args.output)
        sleep_until = time.monotonic() + args.interval_seconds
        while not _STOP and time.monotonic() < sleep_until:
            time.sleep(min(0.1, sleep_until - time.monotonic()))
    write_snapshot(args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
