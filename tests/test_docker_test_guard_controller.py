from __future__ import annotations

import unittest
import threading
import time
from types import SimpleNamespace

from mosidi_importservice import database_guard_transport as tr
from mosidi_importservice import host_guard_lease as lease
from mosidi_importservice.docker_test_guard_controller import (
    DockerTestGuardController, TestGuardControllerError,
)
from test_database_guard_transport import CONTAINER, DATABASE_CONTAINER, IMAGE, backend


PROJECT = "mosidi-test-transport"
IMPORTER = lease.ContainerPin(CONTAINER, "sha256:" + "1" * 64, PROJECT, "importer")
DATABASE = lease.ContainerPin(DATABASE_CONTAINER, IMAGE, PROJECT, "postgis")


class _Alive:
    def is_alive(self):
        return True


class _Worker:
    def poll(self):
        return None


class ControllerTests(unittest.TestCase):
    def setup_controller(self, *, importer_id=CONTAINER, renew_ok=True, verified=None):
        host = backend()
        monitor = object.__new__(tr.IndependentResourceMonitor)
        monitor.backend, monitor.project, monitor.import_container_id = host, PROJECT, importer_id
        monitor._thread = None
        monitor.start = lambda: (
            setattr(host, "monitor_ready", True),
            setattr(host, "monitor_binding", (PROJECT, importer_id)),
            setattr(monitor, "_thread", _Alive()),
        )
        monitor.close = lambda: setattr(host, "monitor_ready", False)

        server = object.__new__(tr.UnixSocketProbeServer)
        server.backend, server.project, server.import_container_id = host, PROJECT, importer_id
        server.lease_status = None
        server.allow_test_compatibility = False
        server.listener, server._thread, server._stop = None, None, SimpleNamespace(is_set=lambda: False)
        server.start = lambda: (setattr(server, "listener", object()), setattr(server, "_thread", _Alive()))
        server.close = lambda: setattr(server, "listener", None)

        watchdog = object.__new__(lease.HostLeaseWatchdog)
        watchdog.project, watchdog.importer, watchdog.database = PROJECT, IMPORTER, DATABASE
        watchdog.lease_seconds, watchdog._sequence, watchdog._process = 8, 0, _Worker()
        watchdog.start = lambda: None
        def renew(backend_arg, verify_target):
            if not renew_ok:
                raise lease.LeaseError("watchdog_ack_timeout")
            watchdog._sequence += 1
            return SimpleNamespace(identity=SimpleNamespace(
                container_id=DATABASE.container_id, image_id=DATABASE.image_id,
                compose_project=PROJECT, compose_service=DATABASE.service))
        watchdog.renew_after_success = renew
        watchdog.close_cleanly = lambda: None
        verified = set((IMPORTER.container_id, DATABASE.container_id) if verified is None else verified)
        stops, aborts = [], []
        controller = DockerTestGuardController(
            backend=host, monitor=monitor, server=server, lease_watchdog=watchdog,
            verify_target=lambda pin: pin.container_id in verified,
            stop_verified_target=lambda pin, reason: stops.append(pin.container_id) or True,
            abort_apply=lambda importer_id, database_id, reason: aborts.append((importer_id, database_id)) or True,
        )
        return controller, host, watchdog, stops, aborts

    def test_controller_starts_bound_components_then_exposes_ack_lease(self):
        controller, host, watchdog, _, _ = self.setup_controller()
        controller.start()
        proof = controller.lease_status()
        self.assertEqual(proof["sequence"], 1)
        self.assertEqual(proof["importer_container_id"], CONTAINER)
        self.assertEqual(proof["database_container_id"], DATABASE_CONTAINER)
        self.assertTrue(controller.server.running)
        self.assertTrue(controller.monitor.running)
        controller.close()

    def test_controller_withholds_proof_after_ack_failure_and_stops_verified_pins(self):
        controller, host, watchdog, stops, aborts = self.setup_controller(renew_ok=False)
        with self.assertRaises(TestGuardControllerError):
            controller.start()
        self.assertIsNone(controller.lease_status())
        self.assertEqual(stops, [DATABASE_CONTAINER, CONTAINER])
        self.assertEqual(aborts, [(CONTAINER, DATABASE_CONTAINER)])
        self.assertFalse(host.monitor_ready)

    def test_one_missing_or_foreign_pin_does_not_block_independent_safe_stop(self):
        for unavailable, expected_stop in ((DATABASE_CONTAINER, CONTAINER), (CONTAINER, DATABASE_CONTAINER)):
            with self.subTest(unavailable=unavailable):
                controller, _, _, stops, aborts = self.setup_controller(verified={
                    CONTAINER, DATABASE_CONTAINER} - {unavailable})
                controller._started = True
                controller._fail_closed("unit_failure")
                self.assertEqual(stops, [expected_stop])
                self.assertEqual(aborts, [])

    def test_stale_ack_does_not_produce_lease_proof(self):
        controller, _, _, _, _ = self.setup_controller()
        controller.start()
        controller._lease_ack_ns -= 8_000_000_000
        self.assertIsNone(controller.lease_status())

    def test_controller_rejects_mismatched_import_pin(self):
        with self.assertRaises(TestGuardControllerError) as caught:
            self.setup_controller(importer_id="e" * 64)
        self.assertEqual(caught.exception.code, "controller_pin_mismatch")

    def test_loop_liveness_requires_a_real_successful_renewal_and_stops_cleanly(self):
        controller, _, _, _, _ = self.setup_controller()
        controller.start()
        self.assertFalse(controller.renewal_loop_active())
        controller.interval = 0.01
        thread = threading.Thread(target=controller.run_forever)
        thread.start()
        try:
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and not controller.renewal_loop_active():
                time.sleep(0.01)
            self.assertTrue(controller.renewal_loop_active())
        finally:
            controller._stop.set()
            thread.join(timeout=2)
        self.assertFalse(thread.is_alive())
        self.assertFalse(controller.renewal_loop_active())

    def test_loop_heartbeat_expires_even_if_thread_appears_alive(self):
        controller, _, _, _, _ = self.setup_controller()
        controller.start()
        controller._loop_thread = _Alive()
        controller._loop_heartbeat_ns = time.monotonic_ns() - 10_000_000_000
        self.assertFalse(controller.renewal_loop_active())


if __name__ == "__main__":
    unittest.main()
