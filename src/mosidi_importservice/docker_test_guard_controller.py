"""Test-only host controller binding socket, monitor, and independent lease.

The socket server, resource monitor, and lease-worker parent must live in this
same host process. There is deliberately no production/CLI enablement here.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable

from .database_guard_transport import (
    GuardTransportError, HostProbeBackend, IndependentResourceMonitor,
    MAX_LEASE_PROOF_AGE_SECONDS, UnixSocketProbeServer,
)
from .host_guard_lease import ContainerPin, HostLeaseWatchdog, LeaseError


class TestGuardControllerError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class DockerTestGuardController:
    """Keep resource monitoring and ACK lease renewal in one host controller."""

    def __init__(self, *, backend: HostProbeBackend,
                 monitor: IndependentResourceMonitor,
                 server: UnixSocketProbeServer,
                 lease_watchdog: HostLeaseWatchdog,
                 verify_target: Callable[[ContainerPin], bool],
                 stop_verified_target: Callable[[ContainerPin, str], bool],
                 abort_apply: Callable[[str, str, str], Any],
                 renewal_interval_seconds: float = 2.0) -> None:
        if (type(backend) is not HostProbeBackend
                or type(monitor) is not IndependentResourceMonitor
                or type(server) is not UnixSocketProbeServer
                or type(lease_watchdog) is not HostLeaseWatchdog
                or not callable(verify_target) or not callable(stop_verified_target)
                or not callable(abort_apply)
                or isinstance(renewal_interval_seconds, bool)
                or not isinstance(renewal_interval_seconds, (int, float))
                or not 1 <= renewal_interval_seconds <= 3):
            raise TestGuardControllerError("controller_configuration_invalid")
        self.backend, self.monitor, self.server = backend, monitor, server
        self.watchdog = lease_watchdog
        self.verify_target, self.stop_verified_target = verify_target, stop_verified_target
        self.abort_apply = abort_apply
        self.interval = float(renewal_interval_seconds)
        self.project = lease_watchdog.project
        self.importer, self.database = lease_watchdog.importer, lease_watchdog.database
        probe = backend.probe
        if (monitor.backend is not backend or server.backend is not backend
                or probe.project != self.project or probe.container_id != self.database.container_id
                or probe.image_id != self.database.image_id or probe.service != self.database.service
                or monitor.project != self.project or monitor.import_container_id != self.importer.container_id
                or server.project != self.project or server.import_container_id != self.importer.container_id
                or server.lease_status is not None or server.allow_test_compatibility):
            raise TestGuardControllerError("controller_pin_mismatch")
        self.server.lease_status = self.lease_status
        self._stop = threading.Event()
        self._started = False
        self._lease_lock = threading.Lock()
        self._lease_ack_ns: int | None = None
        self._lease_sequence = 0
        self._failure: str | None = None
        self._loop_lock = threading.Lock()
        self._loop_thread: threading.Thread | None = None
        self._loop_heartbeat_ns: int | None = None

    def _verify_both(self) -> bool:
        results = []
        for pin in (self.database, self.importer):
            try:
                results.append(self.verify_target(pin) is True)
            except Exception:
                results.append(False)
        return all(results)

    def start(self) -> None:
        if self._started:
            raise TestGuardControllerError("controller_already_started")
        if not self._verify_both():
            raise TestGuardControllerError("controller_target_unverified")
        try:
            self.monitor.start()
            self.watchdog.start()
            self._renew_once()
            self.server.start()
            self._started = True
        except Exception:
            self._fail_closed("controller_start_failed")
            raise TestGuardControllerError("controller_start_failed") from None

    def _renew_once(self) -> None:
        if (not self.monitor.running or self.backend.monitor_failure
                or not self._verify_both()):
            raise TestGuardControllerError("controller_monitor_or_target_failed")
        try:
            snapshot = self.watchdog.renew_after_success(self.backend, lambda pin: self.verify_target(pin))
        except (LeaseError, GuardTransportError):
            raise TestGuardControllerError("controller_lease_renewal_failed") from None
        ident = snapshot.identity
        if (ident.container_id != self.database.container_id or ident.image_id != self.database.image_id
                or ident.compose_project != self.project or ident.compose_service != self.database.service):
            raise TestGuardControllerError("controller_lease_target_mismatch")
        sequence = self.watchdog._sequence
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1:
            raise TestGuardControllerError("controller_lease_ack_missing")
        with self._lease_lock:
            self._lease_sequence = sequence
            self._lease_ack_ns = time.monotonic_ns()

    def lease_status(self) -> dict[str, Any] | None:
        with self._lease_lock:
            ack_ns, sequence = self._lease_ack_ns, self._lease_sequence
        if (not self._started or ack_ns is None or self._failure is not None
                or not self.monitor.running or self.backend.monitor_failure
                or not self._verify_both()):
            return None
        age_ns = time.monotonic_ns() - ack_ns
        max_age_ns = min(int(MAX_LEASE_PROOF_AGE_SECONDS * 1_000_000_000),
                         (self.watchdog.lease_seconds - 1) * 1_000_000_000)
        if age_ns < 0 or age_ns > max_age_ns:
            return None
        proc = self.watchdog._process
        if proc is None or proc.poll() is not None:
            return None
        # Recheck after Docker identity attestation and immediately before the
        # proof leaves the host process.
        if (not self.monitor.running or self.backend.monitor_failure
                or not self._verify_both() or proc.poll() is not None):
            return None
        final_age = time.monotonic_ns() - ack_ns
        if final_age < 0 or final_age > max_age_ns:
            return None
        return {
            "sequence": sequence,
            "acknowledged_monotonic_ns": ack_ns,
            "project": self.project,
            "importer_container_id": self.importer.container_id,
            "database_container_id": self.database.container_id,
            "database_image_id": self.database.image_id,
            "database_service": self.database.service,
        }

    def run_forever(self) -> None:
        if not self._started:
            self.start()
        with self._loop_lock:
            if self._loop_thread is not None:
                raise TestGuardControllerError("controller_loop_already_running")
            self._loop_thread = threading.current_thread()
            self._loop_heartbeat_ns = None
        try:
            while not self._stop.wait(self.interval):
                if (not self.monitor.running or self.backend.monitor_failure
                        or not self.server.running):
                    raise TestGuardControllerError("controller_component_failed")
                self._renew_once()
                with self._loop_lock:
                    self._loop_heartbeat_ns = time.monotonic_ns()
        except Exception:
            self._fail_closed("controller_runtime_failed")
            raise TestGuardControllerError("controller_runtime_failed") from None
        finally:
            with self._loop_lock:
                self._loop_thread = None
                self._loop_heartbeat_ns = None

    def renewal_loop_active(self) -> bool:
        """Whether the real renewal loop is alive and has a recent successful cycle."""
        with self._loop_lock:
            thread, heartbeat = self._loop_thread, self._loop_heartbeat_ns
        if (not self._started or self._failure is not None or self._stop.is_set()
                or thread is None or not thread.is_alive() or heartbeat is None):
            return False
        age_ns = time.monotonic_ns() - heartbeat
        max_age_ns = min(int(MAX_LEASE_PROOF_AGE_SECONDS * 1_000_000_000),
                         (self.watchdog.lease_seconds - 1) * 1_000_000_000)
        return 0 <= age_ns <= max_age_ns

    def _fail_closed(self, reason: str) -> None:
        self._failure = reason
        try:
            self.server.close()
        except Exception:
            pass
        try:
            self.monitor.close()
        except Exception:
            pass
        # Attest and stop each exact pin independently, DB first. A bad pin
        # never blocks stopping the other test container.
        stop_ok = {}
        for pin in (self.database, self.importer):
            try:
                if self.verify_target(pin) is True:
                    stop_ok[pin.container_id] = self.stop_verified_target(pin, reason) is True
                else:
                    stop_ok[pin.container_id] = False
            except Exception:
                stop_ok[pin.container_id] = False
        if all(stop_ok.values()):
            try:
                self.abort_apply(self.importer.container_id, self.database.container_id, reason)
            except Exception:
                pass
        # Whether or not the paired callback succeeded, close the lease pipe:
        # its worker independently re-verifies/stops every still-running pin.
        try:
            self.watchdog.close_cleanly()
        except Exception:
            pass

    def close(self) -> None:
        self._stop.set()
        self._fail_closed("controller_closed")
        # The lease worker accepts clean shutdown only after both pins have
        # independently stopped; otherwise it remains the crash/failure guard.
        try:
            self.watchdog.close_cleanly()
        except Exception:
            pass
        self._started = False
