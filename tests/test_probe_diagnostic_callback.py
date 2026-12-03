"""Tests for safe cause capture before HostProbeBackend normalization."""
import threading
import time
import unittest
from queue import Queue

from mosidi_importservice import database_resource_guard as rg
from mosidi_importservice import database_guard_transport as tr

CONNECTION = rg.DatabaseConnectionIdentity("172.28.0.2", 5432, "mosidi_test", "mosidi_test_runner", "172.28.0.2")


def make_backend(*, provider, callback=None, memory_reader=lambda: 100):
    probe = object.__new__(rg.HostDockerComposeProbe)
    probe.project, probe.service = "mosidi-test-candidate", "postgis"
    probe.container_id, probe.image_id, probe.network_id = "a" * 64, "sha256:" + "b" * 64, "c" * 64
    probe.sample = provider
    return tr.HostProbeBackend(
        probe=probe, expected_connection=CONNECTION,
        limits=rg.ResourceLimits(1, 1, 1, 1, 1, 30),
        minimum_host_memory_available_bytes=1, host_memory_reader=memory_reader,
        diagnostic_callback=callback,
    )


class ProbeDiagnosticCallbackTests(unittest.TestCase):
    def test_exact_guard_code_is_observed_before_existing_generic_raise(self):
        seen = Queue()
        backend = make_backend(
            provider=lambda _expected: (_ for _ in ()).throw(
                tr.GuardTransportError("database_storage_below_reserve")),
            callback=seen.put_nowait,
        )
        with self.assertRaises(tr.GuardTransportError) as caught:
            backend.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")
        self.assertEqual(seen.get(timeout=1), "database_storage_below_reserve")

    def test_database_resource_guard_code_is_observed_before_normalization(self):
        seen = Queue()
        backend = make_backend(
            provider=lambda _expected: (_ for _ in ()).throw(
                rg.DatabaseResourceGuardError("database_storage_below_reserve", "private detail")),
            callback=seen.put_nowait,
        )
        with self.assertRaises(tr.GuardTransportError) as caught:
            backend.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")
        self.assertEqual(seen.get(timeout=1), "database_storage_below_reserve")

    def test_database_docker_error_code_is_observed(self):
        seen = Queue()
        backend = make_backend(
            provider=lambda _expected: (_ for _ in ()).throw(
                rg.DatabaseResourceGuardError("database_docker_unavailable", "private detail")),
            callback=seen.put_nowait,
        )
        with self.assertRaises(tr.GuardTransportError) as caught:
            backend.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")
        self.assertEqual(seen.get(timeout=1), "database_docker_unavailable")

    def test_non_string_or_unknown_codes_become_generic(self):
        class OddString(str):
            def __hash__(self):
                raise RuntimeError("unexpected string subclass hash")
        for exc in (tr.GuardTransportError(["secret"]),
                    tr.GuardTransportError(OddString("database_storage_below_reserve")),
                    rg.DatabaseResourceGuardError("secret=dsn", "private detail")):
            seen = Queue()
            backend = make_backend(provider=lambda _expected, err=exc: (_ for _ in ()).throw(err),
                                  callback=seen.put_nowait)
            with self.assertRaises(tr.GuardTransportError) as caught:
                backend.sample()
            self.assertEqual(caught.exception.code, "host_probe_failed")
            self.assertEqual(seen.get(timeout=1), "host_probe_failed")

    def test_callback_failure_does_not_change_guard_error(self):
        def broken(_code):
            raise RuntimeError("private error detail must not escape")
        backend = make_backend(
            provider=lambda _expected: (_ for _ in ()).throw(
                tr.GuardTransportError("host_memory_probe_unavailable")),
            callback=broken,
        )
        with self.assertRaises(tr.GuardTransportError) as caught:
            backend.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")
        self.assertNotIn("private", str(caught.exception))

    def test_hung_callback_wait_is_bounded(self):
        entered, release = threading.Event(), threading.Event()
        def blocked(_code):
            entered.set()
            release.wait(2)
        backend = make_backend(
            provider=lambda _expected: (_ for _ in ()).throw(
                tr.GuardTransportError("database_storage_below_reserve")),
            callback=blocked,
        )
        try:
            before = time.monotonic()
            with self.assertRaises(tr.GuardTransportError):
                backend.sample()
            elapsed = time.monotonic() - before
            self.assertTrue(entered.wait(1))
            self.assertLess(elapsed, 0.5)
        finally:
            release.set()

    def test_callback_defaults_to_none(self):
        backend = make_backend(provider=lambda _expected: (_ for _ in ()).throw(ValueError()))
        self.assertIsNone(backend.diagnostic_callback)
        with self.assertRaises(tr.GuardTransportError) as caught:
            backend.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")


if __name__ == "__main__":
    unittest.main()
