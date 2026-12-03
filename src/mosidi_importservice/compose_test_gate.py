"""Wait for the host's test-only readiness marker, then enter the guarded CLI.

The marker is only a start signal. The combined CLI's existing guard-config,
fresh lease, and exact target checks remain the only authorization for DB work.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import stat
import sys
import time
from typing import Mapping

from . import combined_cli

READY_MARKER_ENV = "MOSIDI_TEST_READY_MARKER"
READY_TIMEOUT_ENV = "MOSIDI_TEST_READY_TIMEOUT_SECONDS"
GUARD_CONFIG_ENV = "MOSIDI_TEST_GUARD_CONFIG"
READY_MARKER = "/signal/ready"
READY_CONTENT = b"ready\n"
MIN_WAIT_SECONDS = 1
MAX_WAIT_SECONDS = 120
POLL_INTERVAL_SECONDS = 0.1


class ComposeTestGateError(RuntimeError):
    """Safe gate error; never includes paths, file contents, or credentials."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _launch_inputs(env: Mapping[str, str]) -> tuple[Path, Path, int]:
    config_value = env.get(GUARD_CONFIG_ENV)
    marker_value = env.get(READY_MARKER_ENV)
    timeout_value = env.get(READY_TIMEOUT_ENV)
    if not isinstance(config_value, str) or not config_value:
        raise ComposeTestGateError("guard_config_path_missing")
    config = Path(config_value)
    if not config.is_absolute():
        raise ComposeTestGateError("guard_config_path_invalid")
    if marker_value != READY_MARKER:
        raise ComposeTestGateError("ready_marker_path_invalid")
    if not isinstance(timeout_value, str) or re.fullmatch(r"[0-9]{1,3}", timeout_value) is None:
        raise ComposeTestGateError("ready_timeout_invalid")
    timeout = int(timeout_value)
    if not MIN_WAIT_SECONDS <= timeout <= MAX_WAIT_SECONDS:
        raise ComposeTestGateError("ready_timeout_invalid")
    try:
        info = config.lstat()
    except (OSError, ValueError):
        raise ComposeTestGateError("guard_config_unavailable") from None
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise ComposeTestGateError("guard_config_file_invalid")
    return config, Path(marker_value), timeout


def wait_for_ready_marker(
    path: Path,
    timeout_seconds: float,
    *,
    poll_interval: float = POLL_INTERVAL_SECONDS,
) -> None:
    """Wait for one exact regular marker; its presence grants no DB authority."""
    if (not isinstance(path, Path) or not path.is_absolute()
            or isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
            or not MIN_WAIT_SECONDS <= timeout_seconds <= MAX_WAIT_SECONDS
            or isinstance(poll_interval, bool) or not isinstance(poll_interval, (int, float))
            or not 0 < poll_interval <= 1):
        raise ComposeTestGateError("ready_gate_inputs_invalid")
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            parent_info = path.parent.lstat()
            if stat.S_ISLNK(parent_info.st_mode) or not stat.S_ISDIR(parent_info.st_mode):
                raise ComposeTestGateError("ready_marker_parent_invalid")
            try:
                info = path.lstat()
            except FileNotFoundError:
                info = None
            if info is not None:
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                    raise ComposeTestGateError("ready_marker_file_invalid")
                nofollow = getattr(os, "O_NOFOLLOW", None)
                if nofollow is None:
                    raise ComposeTestGateError("ready_marker_nofollow_unavailable")
                fd = os.open(path, os.O_RDONLY | nofollow | getattr(os, "O_NONBLOCK", 0))
                try:
                    opened = os.fstat(fd)
                    if stat.S_ISLNK(opened.st_mode) or not stat.S_ISREG(opened.st_mode):
                        raise ComposeTestGateError("ready_marker_file_invalid")
                    content = os.read(fd, len(READY_CONTENT) + 1)
                finally:
                    os.close(fd)
                if content != READY_CONTENT:
                    raise ComposeTestGateError("ready_marker_content_invalid")
                return
        except ComposeTestGateError:
            raise
        except FileNotFoundError:
            pass
        except (OSError, ValueError):
            raise ComposeTestGateError("ready_marker_unreadable") from None

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ComposeTestGateError("ready_marker_timeout")
        time.sleep(min(poll_interval, remaining))


def main(argv: list[str] | None = None) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    try:
        _config_path, marker_path, timeout = _launch_inputs(os.environ)
        wait_for_ready_marker(marker_path, timeout)
    except ComposeTestGateError as exc:
        print(json.dumps({"status": "blocked", "error": exc.code}, sort_keys=True), flush=True)
        return 2
    # Do not parse or weaken the pinned config here. The unchanged CLI validates
    # it and requires a fresh host lease before any DB connection.
    return combined_cli.main(["apply-staged-test", *arguments])


if __name__ == "__main__":
    raise SystemExit(main())
