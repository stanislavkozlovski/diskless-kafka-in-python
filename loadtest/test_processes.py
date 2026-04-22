from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import time
import unittest

from loadtest.processes import (
    ManagedProcessSpec,
    shutdown_processes,
    start_managed_process,
)


class ManagedProcessTest(unittest.TestCase):
    def test_start_managed_process_writes_log_and_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "echo.log"
            spec = ManagedProcessSpec.from_args(
                name="echo",
                argv=(
                    sys.executable,
                    "-c",
                    'import os; print("ready", flush=True); print(os.environ["TEST_FLAG"], flush=True)',
                ),
                cwd=tmpdir,
                log_path=log_path,
                env_overrides={"TEST_FLAG": "present"},
            )

            process = start_managed_process(spec)
            returncode = process.wait(timeout_seconds=5.0)

            self.assertEqual(0, returncode)
            self.assertFalse(process.is_running())
            payload = log_path.read_text(encoding="utf-8")
            self.assertIn("ready", payload)
            self.assertIn("present", payload)

            metadata = process.to_dict()
            self.assertEqual("echo", metadata["name"])
            self.assertEqual(str(log_path), metadata["log_path"])
            self.assertEqual(0, metadata["returncode"])

    def test_shutdown_processes_terminates_long_running_process(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = Path(tmpdir) / "sleep.log"
            spec = ManagedProcessSpec.from_args(
                name="sleeper",
                argv=(
                    sys.executable,
                    "-c",
                    'import time; print("started", flush=True); time.sleep(60)',
                ),
                cwd=tmpdir,
                log_path=log_path,
            )

            process = start_managed_process(spec)
            self._wait_for_log(log_path, "started")

            returncodes = shutdown_processes([process], timeout_seconds=1.0)

            self.assertIn("sleeper", returncodes)
            self.assertFalse(process.is_running())
            self.assertIsNotNone(process.poll())

    def _wait_for_log(self, path: Path, needle: str, timeout_seconds: float = 5.0) -> None:
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            if path.exists() and needle in path.read_text(encoding="utf-8"):
                return
            time.sleep(0.05)
        self.fail(f"timed out waiting for {needle!r} in {path}")


if __name__ == "__main__":
    unittest.main()
