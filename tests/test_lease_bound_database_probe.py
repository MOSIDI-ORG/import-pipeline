from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from mosidi_importservice.database_resource_guard import (
    DatabaseConnectionIdentity,
    DatabaseResourceGuardError,
    approved_live_probe_types,
)
from mosidi_importservice.database_guard_transport import LeaseBinding
from mosidi_importservice.lease_bound_database_probe import LeaseBoundUnixSocketDatabaseProbe


CONNECTION = DatabaseConnectionIdentity(
    host="172.20.0.2", hostaddr="172.20.0.2", port=5432,
    database="mosidi", role="postgres",
)
BINDING = LeaseBinding(
    project="mosidi-test-20261201",
    importer_container_id="a" * 64,
    database_container_id="b" * 64,
    database_image_id="sha256:" + "c" * 64,
    database_service="postgis",
)


class ProbeConstructorTests(unittest.TestCase):
    def test_lazy_allowlist_resolves_only_this_exact_lease_probe_and_cli_fails_closed(self) -> None:
        self.assertEqual(approved_live_probe_types(), (LeaseBoundUnixSocketDatabaseProbe,))
        from mosidi_importservice.wfs_municipality_cli import (
            MunicipalityCLIError,
            _require_live_docker_guard,
            _verified_host_probe_available,
        )
        self.assertTrue(_verified_host_probe_available())
        with self.assertRaises(MunicipalityCLIError):
            _require_live_docker_guard(object())

    def test_adapter_always_requires_exact_lease_binding_and_pins_snapshot(self) -> None:
        class FakeSocketProbe:
            init_args = None
            snapshot = None

            def __init__(self, **kwargs):
                type(self).init_args = kwargs
                self.require_lease = kwargs["require_lease"]
                self.expected_lease_binding = kwargs["expected_lease_binding"]

            def sample(self, expected_connection):
                if expected_connection != CONNECTION:
                    raise RuntimeError("mismatch")
                return type(self).snapshot

        FakeSocketProbe.snapshot = SimpleNamespace(identity=SimpleNamespace(
            compose_project=BINDING.project,
            compose_service=BINDING.database_service,
            container_id=BINDING.database_container_id,
            image_id=BINDING.database_image_id,
            connection=CONNECTION,
        ))
        with patch("mosidi_importservice.lease_bound_database_probe.UnixSocketDatabaseProbe", FakeSocketProbe):
            probe = LeaseBoundUnixSocketDatabaseProbe(
                socket_path=Path("/run/mosidi/guard.sock"), test_secret=b"k" * 32,
                expected_connection=CONNECTION, lease_binding=BINDING,
            )
            self.assertTrue(probe.require_lease)
            self.assertEqual(FakeSocketProbe.init_args["expected_lease_binding"], BINDING)
            self.assertTrue(FakeSocketProbe.init_args["require_lease"])
            self.assertIs(probe.preflight(), FakeSocketProbe.snapshot)
            self.assertTrue(probe.preflight_completed)
            self.assertIs(probe.sample(CONNECTION), FakeSocketProbe.snapshot)
            with self.assertRaises(DatabaseResourceGuardError):
                probe.sample(DatabaseConnectionIdentity(
                    host="other", hostaddr="172.20.0.3", port=5432,
                    database="mosidi", role="postgres",
                ))

    def test_unpinned_binding_or_test_project_is_rejected(self) -> None:
        with self.assertRaises(DatabaseResourceGuardError):
            LeaseBoundUnixSocketDatabaseProbe(
                socket_path="/run/mosidi/guard.sock", test_secret=b"k" * 32,
                expected_connection=CONNECTION,
                lease_binding=LeaseBinding(
                    project="production", importer_container_id=BINDING.importer_container_id,
                    database_container_id=BINDING.database_container_id,
                    database_image_id=BINDING.database_image_id,
                    database_service=BINDING.database_service,
                ),
            )


if __name__ == "__main__":
    unittest.main()
