from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import signal
import subprocess
import time
from typing import IO, Mapping, Sequence


@dataclass(frozen=True, slots=True)
class ManagedProcessSpec:
    name: str
    argv: tuple[str, ...]
    cwd: str | Path
    log_path: str | Path
    env_overrides: Mapping[str, str] | None = None

    @classmethod
    def from_args(
        cls,
        *,
        name: str,
        argv: Sequence[str],
        cwd: str | Path,
        log_path: str | Path,
        env_overrides: Mapping[str, str] | None = None,
    ) -> "ManagedProcessSpec":
        if not argv:
            raise ValueError("argv must not be empty")
        return cls(
            name=name,
            argv=tuple(str(arg) for arg in argv),
            cwd=cwd,
            log_path=log_path,
            env_overrides=env_overrides,
        )


@dataclass(slots=True)
class ManagedProcess:
    spec: ManagedProcessSpec
    popen: subprocess.Popen[str]
    started_at_ms: int
    _log_handle: IO[str] = field(repr=False)

    @property
    def pid(self) -> int:
        return int(self.popen.pid)

    @property
    def log_path(self) -> Path:
        return Path(self.spec.log_path)

    def poll(self) -> int | None:
        return self.popen.poll()

    def is_running(self) -> bool:
        return self.poll() is None

    def wait(self, timeout_seconds: float | None = None) -> int:
        try:
            return self.popen.wait(timeout_seconds)
        finally:
            if self.poll() is not None:
                self._close_log_handle()

    def terminate(self, timeout_seconds: float = 10.0) -> int:
        if not self.is_running():
            self._close_log_handle()
            return int(self.popen.returncode or 0)

        self._signal_process_group(signal.SIGTERM)
        try:
            return self.wait(timeout_seconds=timeout_seconds)
        except subprocess.TimeoutExpired:
            self._signal_process_group(signal.SIGKILL)
            return self.wait(timeout_seconds=timeout_seconds)

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.spec.name,
            "pid": self.pid,
            "argv": list(self.spec.argv),
            "cwd": str(Path(self.spec.cwd)),
            "log_path": str(self.log_path),
            "started_at_ms": self.started_at_ms,
            "running": self.is_running(),
            "returncode": self.poll(),
        }

    def _signal_process_group(self, signum: int) -> None:
        try:
            os.killpg(self.pid, signum)
        except ProcessLookupError:
            return

    def _close_log_handle(self) -> None:
        if self._log_handle.closed:
            return
        self._log_handle.close()


def start_managed_process(
    spec: ManagedProcessSpec,
    *,
    extra_env: Mapping[str, str] | None = None,
) -> ManagedProcess:
    log_path = Path(spec.log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_handle = log_path.open("a", encoding="utf-8", buffering=1)

    env = dict(os.environ)
    if spec.env_overrides:
        env.update(spec.env_overrides)
    if extra_env:
        env.update(extra_env)

    try:
        popen = subprocess.Popen(
            spec.argv,
            cwd=str(Path(spec.cwd)),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
    except Exception:
        log_handle.close()
        raise

    return ManagedProcess(
        spec=spec,
        popen=popen,
        started_at_ms=int(time.time() * 1000),
        _log_handle=log_handle,
    )


def shutdown_processes(
    processes: Sequence[ManagedProcess],
    *,
    timeout_seconds: float = 10.0,
) -> dict[str, int]:
    returncodes: dict[str, int] = {}
    for process in reversed(tuple(processes)):
        returncodes[process.spec.name] = process.terminate(timeout_seconds=timeout_seconds)
    return returncodes


def is_pid_running(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def terminate_process_group_pid(pid: int, *, timeout_seconds: float = 10.0) -> int | None:
    if not is_pid_running(pid):
        return None

    _signal_process_group_pid(pid, signal.SIGTERM)
    if _wait_for_pid_exit(pid, timeout_seconds=timeout_seconds):
        return None

    _signal_process_group_pid(pid, signal.SIGKILL)
    _wait_for_pid_exit(pid, timeout_seconds=timeout_seconds)
    return None


def _signal_process_group_pid(pid: int, signum: int) -> None:
    try:
        os.killpg(pid, signum)
    except ProcessLookupError:
        return


def _wait_for_pid_exit(pid: int, *, timeout_seconds: float) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if not is_pid_running(pid):
            return True
        time.sleep(0.05)
    return not is_pid_running(pid)


__all__ = [
    "ManagedProcess",
    "ManagedProcessSpec",
    "is_pid_running",
    "shutdown_processes",
    "start_managed_process",
    "terminate_process_group_pid",
]
