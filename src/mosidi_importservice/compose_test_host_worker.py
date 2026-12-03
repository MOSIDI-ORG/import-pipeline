"""One-shot hostservice worker for the test-only importer start gate.

The trusted hostservice request handler owns ``release_requested`` and sets it
only after its private setup is complete. This worker never reads request files,
starts Docker, connects to a database, or treats the marker as authorization.
"""
from __future__ import annotations

import threading
import time

from .compose_test_release import TestReleaseResult, publish_test_release
from .docker_test_guard_controller import DockerTestGuardController


class ComposeTestHostWorkerError(RuntimeError):
    """Safe worker state error code; never contains request or secret data."""


class ComposeTestHostWorker:
    """Wait for one trusted request, then publish only under a live ACK lease."""

    MAX_TIMEOUT_SECONDS = 60.0
    MAX_POLL_SECONDS = 0.1

    def __init__(self, *, controller: DockerTestGuardController,
                 release_requested: threading.Event, signal_directory: str,
                 timeout_seconds: float = 30.0) -> None:
        if (type(controller) is not DockerTestGuardController
                or not isinstance(release_requested, threading.Event)
                or not isinstance(signal_directory, str) or not signal_directory.startswith("/")
                or isinstance(timeout_seconds, bool)
                or not isinstance(timeout_seconds, (int, float))
                or not 0 < timeout_seconds <= self.MAX_TIMEOUT_SECONDS):
            raise ComposeTestHostWorkerError("worker_configuration_invalid")
        self.controller = controller
        self.release_requested = release_requested
        self.signal_directory = signal_directory
        self.timeout_seconds = float(timeout_seconds)
        self._cancel = threading.Event()
        self._done = threading.Event()
        self._lock = threading.Lock()
        self._started = False
        self._thread: threading.Thread | None = None
        self._sequence: int | None = None
        self._failure_code: str | None = None
        self._controller_closed = False

    @property
    def done(self) -> bool:
        return self._done.is_set()

    @property
    def lease_sequence(self) -> int | None:
        with self._lock:
            return self._sequence

    @property
    def failure_code(self) -> str | None:
        with self._lock:
            return self._failure_code

    def start(self) -> None:
        with self._lock:
            if self._started:
                raise ComposeTestHostWorkerError("worker_already_started")
            self._started = True
            self._thread = threading.Thread(target=self._run,
                                           name="mosidi-compose-test-release-worker",
                                           daemon=True)
            self._thread.start()

    def cancel(self) -> None:
        """Abort release and fail closed immediately, even during publication."""
        with self._lock:
            started = self._started
            if started:
                self._cancel.set()
        if not started:
            raise ComposeTestHostWorkerError("worker_not_started")
        self._fail_closed("release_cancelled")

    def join(self, timeout: float | None = None) -> bool:
        with self._lock:
            thread = self._thread
        if thread is None:
            return self._done.is_set()
        thread.join(timeout)
        return not thread.is_alive()

    def _run(self) -> None:
        deadline = time.monotonic() + self.timeout_seconds
        try:
            while not self.release_requested.is_set():
                self._check_cancelled()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._fail_closed("release_request_timeout")
                    return
                self._cancel.wait(min(self.MAX_POLL_SECONDS, remaining))

            # Give the already-started hostservice loop only the remainder of
            # this same deadline to produce a real successful heartbeat.
            while not self.controller.renewal_loop_active():
                self._check_cancelled()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._fail_closed("renewal_loop_unavailable")
                    return
                self._cancel.wait(min(self.MAX_POLL_SECONDS, remaining))

            self._check_cancelled()
            outcome = publish_test_release(self.controller, signal_directory=self.signal_directory)
            self._check_cancelled()
            sequence = getattr(outcome, "lease_sequence", None)
            if (not isinstance(outcome, TestReleaseResult)
                    or isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1
                    or outcome.temporary_file_removed is not True
                    or outcome.retained_temporary_name is not None):
                self._fail_closed("release_result_invalid")
                return
            if not self.controller.renewal_loop_active():
                self._fail_closed("renewal_loop_lost_after_release")
                return
            proof = self.controller.lease_status()
            current_sequence = proof.get("sequence") if isinstance(proof, dict) else None
            if (isinstance(current_sequence, bool) or not isinstance(current_sequence, int)
                    or current_sequence < sequence):
                self._fail_closed("lease_lost_after_release")
                return
            with self._lock:
                if self._cancel.is_set():
                    raise ComposeTestHostWorkerError("release_cancelled")
                self._sequence = sequence
        except ComposeTestHostWorkerError as exc:
            self._fail_closed(exc.args[0] if exc.args else "release_worker_failed")
        except Exception:
            self._fail_closed("release_publisher_failed")
        finally:
            self._done.set()

    def _check_cancelled(self) -> None:
        if self._cancel.is_set():
            raise ComposeTestHostWorkerError("release_cancelled")

    def _fail_closed(self, code: str) -> None:
        with self._lock:
            if self._failure_code is None:
                self._failure_code = code
            self._sequence = None
            if self._controller_closed:
                return
            self._controller_closed = True
        try:
            self.controller.close()
        except Exception:
            with self._lock:
                self._failure_code = "release_fail_closed_unconfirmed"
