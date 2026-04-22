from __future__ import annotations

import argparse
import json
import os
import signal
import time
from pathlib import Path
from typing import Sequence

_STOP = False
_PROC_IO_KEYS = (
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
)


def read_process_io(pid: int) -> dict[str, int] | None:
    if pid <= 0:
        raise ValueError("pid must be greater than 0")
    path = Path(f"/proc/{pid}/io")
    if not path.exists():
        return None
    payload: dict[str, int] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, _, raw_value = line.partition(":")
        key = key.strip()
        if key not in _PROC_IO_KEYS:
            continue
        try:
            payload[key] = int(raw_value.strip())
        except ValueError:
            continue
    return payload


def build_sample(
    *,
    path: Path,
    pid: int,
    previous_sample: dict[str, object] | None = None,
    sampled_at_ms: int | None = None,
) -> dict[str, object]:
    resolved_sampled_at_ms = sampled_at_ms or int(time.time() * 1000)
    statvfs = os.statvfs(path)
    total_bytes = statvfs.f_blocks * statvfs.f_frsize
    available_bytes = statvfs.f_bavail * statvfs.f_frsize
    used_bytes = total_bytes - (statvfs.f_bfree * statvfs.f_frsize)
    process_io = read_process_io(pid)
    payload: dict[str, object] = {
        "sampled_at_ms": resolved_sampled_at_ms,
        "path": str(path),
        "path_total_bytes": total_bytes,
        "path_available_bytes": available_bytes,
        "path_used_bytes": used_bytes,
        "path_available_percent": 0.0 if total_bytes <= 0 else available_bytes / total_bytes * 100.0,
        "pid": pid,
        "pid_running": process_io is not None,
        "process_io": process_io,
    }

    if previous_sample is None:
        return payload

    previous_sampled_at_ms = previous_sample.get("sampled_at_ms")
    if not isinstance(previous_sampled_at_ms, int):
        return payload
    interval_seconds = (resolved_sampled_at_ms - previous_sampled_at_ms) / 1000.0
    if interval_seconds <= 0:
        return payload
    payload["interval_seconds"] = interval_seconds

    previous_process_io = previous_sample.get("process_io")
    if isinstance(previous_process_io, dict) and isinstance(process_io, dict):
        for key in ("read_bytes", "write_bytes", "cancelled_write_bytes"):
            previous_value = previous_process_io.get(key)
            current_value = process_io.get(key)
            if isinstance(previous_value, int) and isinstance(current_value, int):
                payload[f"process_{key}_per_sec"] = (
                    current_value - previous_value
                ) / interval_seconds
    return payload


def write_sample(
    output_path: Path,
    *,
    path: Path,
    pid: int,
    previous_sample: dict[str, object] | None = None,
) -> dict[str, object]:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = build_sample(path=path, pid=pid, previous_sample=previous_sample)
    with output_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
        handle.flush()
    return payload


def _handle_stop(_signum: int, _frame: object) -> None:
    global _STOP
    _STOP = True


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--path", type=Path, required=True)
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--interval-seconds", type=float, default=1.0)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.interval_seconds <= 0:
        raise ValueError("--interval-seconds must be greater than 0")
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    previous_sample = None
    while not _STOP:
        previous_sample = write_sample(
            args.output,
            path=args.path,
            pid=args.pid,
            previous_sample=previous_sample,
        )
        sleep_until = time.monotonic() + args.interval_seconds
        while not _STOP and time.monotonic() < sleep_until:
            time.sleep(min(0.1, sleep_until - time.monotonic()))
    write_sample(
        args.output,
        path=args.path,
        pid=args.pid,
        previous_sample=previous_sample,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
