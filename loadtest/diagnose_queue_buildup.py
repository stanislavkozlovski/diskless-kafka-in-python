from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys

from loadtest.orchestrate import (
    DEFAULT_RESULTS_DIR,
    DEFAULT_RUN_GRACE_SECONDS,
    _write_processes_snapshot,
    build_iostat_process_spec,
    build_minio_admin_trace_process_spec,
    build_minio_io_sampler_process_spec,
    build_pidstat_process_spec,
    build_consume_hammer_process_spec,
    build_hammer_process_spec,
    build_kernel_sampler_process_spec,
    build_metrics_collector_process_spec,
    collect_final_metrics_snapshot,
    resolve_minio_observed_pid,
    shutdown_processes,
    start_managed_process,
    start_stack,
    sync_loopback_prometheus_targets,
)
from loadtest.queue_watchdog import WatchdogConfig, watch_run
from loadtest.scenario import LoadTestScenario


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run one load-test scenario with a 1s queue-buildup watchdog and "
            "stop early once the failure mode is captured."
        ),
    )
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))
    parser.add_argument("--run-id")
    parser.add_argument("--poll-interval-seconds", type=float, default=1.0)
    parser.add_argument("--queue-threshold-mib", type=float, default=64.0)
    parser.add_argument("--min-queue-growth-mib", type=float, default=8.0)
    parser.add_argument("--oldest-pending-threshold-seconds", type=float, default=2.0)
    parser.add_argument("--min-service-gap-mib-per-sec", type=float, default=8.0)
    parser.add_argument("--min-consecutive-breaches", type=int, default=3)
    parser.add_argument("--post-trigger-seconds", type=float, default=12.0)
    parser.add_argument("--max-runtime-seconds", type=float)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    scenario = LoadTestScenario.from_path(args.scenario)
    watchdog_config = WatchdogConfig(
        poll_interval_seconds=args.poll_interval_seconds,
        queue_threshold_bytes=int(args.queue_threshold_mib * 1024 * 1024),
        min_queue_growth_bytes=int(args.min_queue_growth_mib * 1024 * 1024),
        oldest_pending_threshold_seconds=args.oldest_pending_threshold_seconds,
        min_service_gap_mib_per_sec=args.min_service_gap_mib_per_sec,
        min_consecutive_breaches=args.min_consecutive_breaches,
        post_trigger_seconds=args.post_trigger_seconds,
        max_runtime_seconds=(
            args.max_runtime_seconds
            if args.max_runtime_seconds is not None
            else (
                scenario.warmup_seconds
                + scenario.duration_seconds
                + scenario.cooldown_seconds
                + DEFAULT_RUN_GRACE_SECONDS
            )
        ),
    )
    run_dir = run_diagnostic_scenario(
        scenario_path=args.scenario,
        watchdog_config=watchdog_config,
        results_dir=args.results_dir,
        run_id=args.run_id,
    )
    print(str(run_dir))
    return 0


def run_diagnostic_scenario(
    *,
    scenario_path: str | Path,
    watchdog_config: WatchdogConfig,
    results_dir: str | Path = DEFAULT_RESULTS_DIR,
    run_id: str | None = None,
) -> Path:
    scenario = LoadTestScenario.from_path(scenario_path)
    resources, processes = start_stack(
        scenario,
        results_dir=results_dir,
        run_id=run_id,
    )
    collector_process = None
    kernel_sampler_process = None
    hammer_process = None
    consume_hammer_process = None
    minio_trace_processes = []
    host_io_processes = []
    final_metrics_collected = False

    def emit(message: str) -> None:
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        print(f"[diagnose-queue] {timestamp} {message}", flush=True)

    try:
        minio_process = next(
            (process for process in processes if process.spec.name == "minio"),
            None,
        )
        if minio_process is None:
            raise RuntimeError("managed MinIO process was not found after stack startup")
        minio_observed_pid = resolve_minio_observed_pid(
            resources,
            fallback_pid=minio_process.pid,
        )

        for spec in (
            build_minio_admin_trace_process_spec(
                resources,
                name="minio-trace-s3-put",
                log_filename="minio-trace-s3-put.jsonl",
                call="s3",
                method="PUT",
                response_duration="20ms",
            ),
            build_minio_admin_trace_process_spec(
                resources,
                name="minio-trace-storage",
                log_filename="minio-trace-storage.jsonl",
                call="storage",
                response_duration="5ms",
            ),
        ):
            process = start_managed_process(spec)
            minio_trace_processes.append(process)
            processes.append(process)
            _write_processes_snapshot(resources.run_dir, processes)
        emit("started MinIO S3/storage traces")

        for spec in (
            build_iostat_process_spec(resources),
            build_pidstat_process_spec(resources, pid=minio_observed_pid),
            build_minio_io_sampler_process_spec(
                resources,
                scenario,
                pid=minio_observed_pid,
            ),
        ):
            process = start_managed_process(spec)
            host_io_processes.append(process)
            processes.append(process)
            _write_processes_snapshot(resources.run_dir, processes)
        emit(
            f"started host I/O samplers for MinIO pid={minio_observed_pid} path={resources.minio.data_dir}"
        )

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

        target_processes = [
            process
            for process in (hammer_process, consume_hammer_process)
            if process is not None
        ]

        def should_stop() -> bool:
            return all(not process.is_running() for process in target_processes)

        def terminate_targets() -> None:
            for process in target_processes:
                if process.is_running():
                    process.terminate(timeout_seconds=5.0)
            _write_processes_snapshot(resources.run_dir, processes)

        summary = watch_run(
            resources.run_dir,
            watchdog_config,
            should_stop=should_stop,
            terminate_callback=terminate_targets,
            emit=emit,
        )

        if not summary.get("triggered"):
            if hammer_process.wait(
                timeout_seconds=watchdog_config.max_runtime_seconds
            ) != 0:
                raise RuntimeError("http hammer exited unsuccessfully before watchdog trigger")
            if consume_hammer_process is not None:
                if consume_hammer_process.wait(
                    timeout_seconds=watchdog_config.max_runtime_seconds
                ) != 0:
                    raise RuntimeError(
                        "consume hammer exited unsuccessfully before watchdog trigger"
                    )
        else:
            emit("watchdog trigger captured; preserving artifacts and shutting down")

        for process in host_io_processes:
            if process.is_running():
                process.terminate(timeout_seconds=5.0)
        for process in minio_trace_processes:
            if process.is_running():
                process.terminate(timeout_seconds=5.0)
        if kernel_sampler_process is not None and kernel_sampler_process.is_running():
            kernel_sampler_process.terminate(timeout_seconds=5.0)
        if collector_process is not None and collector_process.is_running():
            collector_process.terminate(timeout_seconds=5.0)
        _write_processes_snapshot(resources.run_dir, processes)
        collect_final_metrics_snapshot(resources.run_dir)
        final_metrics_collected = True
        return resources.run_dir
    finally:
        try:
            for process in host_io_processes:
                if process.is_running():
                    process.terminate(timeout_seconds=5.0)
            for process in minio_trace_processes:
                if process.is_running():
                    process.terminate(timeout_seconds=5.0)
            if kernel_sampler_process is not None and kernel_sampler_process.is_running():
                kernel_sampler_process.terminate(timeout_seconds=5.0)
            if collector_process is not None and collector_process.is_running():
                collector_process.terminate(timeout_seconds=5.0)
            if consume_hammer_process is not None and consume_hammer_process.is_running():
                consume_hammer_process.terminate(timeout_seconds=5.0)
            if hammer_process is not None and hammer_process.is_running():
                hammer_process.terminate(timeout_seconds=5.0)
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


if __name__ == "__main__":
    raise SystemExit(main())
