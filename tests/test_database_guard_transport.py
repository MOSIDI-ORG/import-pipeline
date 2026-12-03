from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from queue import Queue, Empty
import socket
import threading
import time
import unittest

from mosidi_importservice import database_resource_guard as rg
from mosidi_importservice import database_guard_transport as tr


CONTAINER = "a" * 64
DATABASE_CONTAINER = "d" * 64
IMAGE = "sha256:" + "b" * 64
NETWORK = "c" * 64
KEY = b"only-a-disposable-test-secret-0123456789"
CONNECTION = rg.DatabaseConnectionIdentity("172.28.0.2", 5432, "mosidi_test", "mosidi_importer", "172.28.0.2")


def snapshot(observed=None):
    ident = rg.DatabaseServerIdentity(
        connection=CONNECTION, system_identifier="7429110056812255012", server_address="172.28.0.2",
        server_port=5432, compose_project="mosidi-test-transport", compose_service="postgis",
        container_id=DATABASE_CONTAINER, image_id=IMAGE, data_directory="/var/lib/postgresql/data",
        wal_directory="/var/lib/postgresql/data/pg_wal",
        temp_tablespaces=("pg_default", "pg_global"),
        temp_tablespace_paths={"pg_default": "/var/lib/postgresql/data/base",
                               "pg_global": "/var/lib/postgresql/data/global"},
        registered_tablespaces=("pg_default", "pg_global"),
        permanent_tablespace_paths={"pg_default": "/var/lib/postgresql/data/base",
                                    "pg_global": "/var/lib/postgresql/data/global"},
    )
    fs = rg.ServerFilesystemSample(
        mount_id="/var/lib/postgresql/data", device_id="0:44", filesystem_type="ext4",
        total_bytes=100000, used_bytes=10000, available_bytes=90000,
        area_paths={"data": ident.data_directory, "wal": ident.wal_directory,
                    "temp:pg_default": ident.temp_tablespace_paths["pg_default"],
                    "temp:pg_global": ident.temp_tablespace_paths["pg_global"],
                    "tablespace:pg_default": ident.permanent_tablespace_paths["pg_default"],
                    "tablespace:pg_global": ident.permanent_tablespace_paths["pg_global"]},
    )
    return rg.DatabaseServerSnapshot(ident, observed or datetime.now(timezone.utc), (fs,), "docker-host-live-mounts")


def backend(provider=None):
    probe = object.__new__(rg.HostDockerComposeProbe)
    probe.project, probe.service = "mosidi-test-transport", "postgis"
    probe.container_id, probe.image_id, probe.network_id = DATABASE_CONTAINER, IMAGE, NETWORK
    probe.sample = provider or (lambda expected: snapshot())
    return tr.HostProbeBackend(probe=probe, expected_connection=CONNECTION,
                               limits=rg.ResourceLimits(1, 1, 1, 1, 1, 30),
                               minimum_host_memory_available_bytes=1,
                               host_memory_reader=lambda: 100_000_000)


class _MemorySocket:
    def __init__(self, incoming: Queue, outgoing: Queue):
        self.incoming, self.outgoing = incoming, outgoing
        self.buffer = bytearray()
        self.closed = False
    def sendall(self, value):
        self.outgoing.put(bytes(value))
    def recv(self, size):
        while not self.buffer:
            try:
                value = self.incoming.get(timeout=2)
            except Empty:
                raise TimeoutError("mock socket timeout")
            if value is None:
                return b""
            self.buffer.extend(value)
        value = bytes(self.buffer[:size])
        del self.buffer[:size]
        return value
    def settimeout(self, value):
        pass
    def connect(self, value):
        pass
    def close(self):
        if not self.closed:
            self.closed = True
            self.outgoing.put(None)
    def __enter__(self):
        return self
    def __exit__(self, *exc):
        self.close()


def _memory_socket_pair():
    left, right = Queue(), Queue()
    return _MemorySocket(left, right), _MemorySocket(right, left)


def _serve_memory(server, conn):
    with conn:
        try:
            server._handle(conn)
        except tr.GuardTransportError:
            pass


class TransportTests(unittest.TestCase):
    def _roundtrip(self, *, key=KEY, server_key=KEY, peer_ok=True, ready=True,
                   monitor_alive=True, provider=None, require_lease=False, lease_status=None):
        host = backend(provider)
        host.monitor_ready = ready
        host.monitor_binding = ("mosidi-test-transport", CONTAINER) if ready else None
        host.monitor_alive_check = lambda: ready and monitor_alive
        server = tr.UnixSocketProbeServer(
            backend=host, socket_path=Path("/unused/test-only.sock"), test_secret=server_key,
            project="mosidi-test-transport", import_container_id=CONTAINER,
            verify_peer=lambda peer, project, cid: peer.pid == 321 and peer.uid == 1000 and peer.gid == 1000 and peer_ok,
            lease_status=lease_status,
            allow_test_compatibility=not require_lease,
        )
        client_side, server_side = _memory_socket_pair()
        server._peer_credentials = lambda sock: tr.PeerCredentials(321, 1000, 1000)
        thread = threading.Thread(target=lambda: _serve_memory(server, server_side), daemon=True)
        thread.start()
        binding = tr.LeaseBinding("mosidi-test-transport", CONTAINER, DATABASE_CONTAINER, IMAGE, "postgis")
        client = tr.UnixSocketDatabaseProbe(socket_path=Path("/unused/test-only.sock"), test_secret=key,
                                            require_lease=require_lease,
                                            expected_lease_binding=binding if require_lease else None,
                                            test_only_compatibility=not require_lease)
        client._new_socket = lambda: client_side
        try:
            result = client.sample(CONNECTION)
            return result, host
        finally:
            thread.join(timeout=2)

    def test_authenticated_local_roundtrip_returns_typed_snapshot(self):
        result, _ = self._roundtrip()
        self.assertEqual(result.identity.container_id, DATABASE_CONTAINER)
        self.assertEqual(result.identity.compose_project, "mosidi-test-transport")

    def test_wrong_test_key_fails_mutual_authentication(self):
        with self.assertRaises(tr.GuardTransportError) as caught:
            self._roundtrip(key=b"different-test-key-012345678901234567", server_key=KEY)
        self.assertEqual(caught.exception.code, "protocol_server_auth_failed")

    def test_unverified_peer_is_rejected(self):
        with self.assertRaises(tr.GuardTransportError) as caught:
            self._roundtrip(peer_ok=False)
        self.assertEqual(caught.exception.code, "protocol_eof")

    def test_transport_refuses_apply_snapshot_without_independent_monitor(self):
        with self.assertRaises(tr.GuardTransportError) as caught:
            self._roundtrip(ready=False)
        self.assertEqual(caught.exception.code, "independent_monitor_unavailable")

    def test_dead_monitor_thread_is_not_accepted_as_ready(self):
        with self.assertRaises(tr.GuardTransportError) as caught:
            self._roundtrip(ready=True, monitor_alive=False)
        self.assertEqual(caught.exception.code, "independent_monitor_unavailable")

    def test_explicit_lease_request_gets_authenticated_fresh_pinned_proof(self):
        status = {"sequence": 3, "acknowledged_monotonic_ns": time.monotonic_ns(),
                  "project": "mosidi-test-transport", "importer_container_id": CONTAINER,
                  "database_container_id": DATABASE_CONTAINER, "database_image_id": IMAGE,
                  "database_service": "postgis"}
        result, _ = self._roundtrip(require_lease=True, lease_status=lambda: status)
        self.assertEqual(result.identity.container_id, DATABASE_CONTAINER)

    def test_explicit_lease_request_fails_without_fresh_same_pin_proof(self):
        old = {"sequence": 3, "acknowledged_monotonic_ns": time.monotonic_ns() - 10_000_000_000,
               "project": "mosidi-test-transport", "importer_container_id": CONTAINER,
               "database_container_id": DATABASE_CONTAINER, "database_image_id": IMAGE,
               "database_service": "postgis"}
        with self.assertRaises(tr.GuardTransportError) as caught:
            self._roundtrip(require_lease=True, lease_status=lambda: old)
        self.assertEqual(caught.exception.code, "independent_lease_unavailable")

    def test_required_lease_client_rejects_missing_or_mismatched_proof(self):
        client = tr.UnixSocketDatabaseProbe(
            socket_path=Path("/unused/test-only.sock"), test_secret=KEY,
            require_lease=True,
            expected_lease_binding=tr.LeaseBinding("mosidi-test-transport", CONTAINER,
                                                   DATABASE_CONTAINER, IMAGE, "postgis"))
        self.assertTrue(client.require_lease)
        with self.assertRaises(tr.GuardTransportError) as caught:
            tr.UnixSocketDatabaseProbe(socket_path=Path("/unused/test-only.sock"),
                                       test_secret=KEY, require_lease=True)
        self.assertEqual(caught.exception.code, "lease_requirement_invalid")
        with self.assertRaises(tr.GuardTransportError) as caught:
            tr.UnixSocketDatabaseProbe(socket_path=Path("/unused/test-only.sock"), test_secret=KEY)
        self.assertEqual(caught.exception.code, "lease_requirement_invalid")
        wrong = {"sequence": 1, "acknowledged_monotonic_ns": time.monotonic_ns(),
                 "project": "mosidi-test-transport", "importer_container_id": "e" * 64,
                 "database_container_id": DATABASE_CONTAINER, "database_image_id": IMAGE,
                 "database_service": "postgis"}
        self.assertFalse(tr._valid_lease_status(wrong, "mosidi-test-transport", CONTAINER,
                                                DATABASE_CONTAINER, IMAGE, "postgis"))

    def test_cached_required_lease_is_revalidated_and_refreshed_after_expiry(self):
        client = tr.UnixSocketDatabaseProbe(
            socket_path=Path("/unused/test-only.sock"), test_secret=KEY, require_lease=True,
            expected_lease_binding=tr.LeaseBinding("mosidi-test-transport", CONTAINER,
                                                   DATABASE_CONTAINER, IMAGE, "postgis"))
        now = {"value": 100.0}
        client._clock = lambda: now["value"]
        calls = []
        def fake_probe(expected):
            calls.append(expected)
            client._cache_lease_status = {
                "sequence": len(calls), "acknowledged_monotonic_ns": time.monotonic_ns(),
                "project": "mosidi-test-transport", "importer_container_id": CONTAINER,
                "database_container_id": DATABASE_CONTAINER, "database_image_id": IMAGE,
                "database_service": "postgis"}
            return snapshot()
        client._sample_uncached = fake_probe
        client.sample(CONNECTION)
        self.assertEqual(len(calls), 1)
        client._cache_lease_status["acknowledged_monotonic_ns"] = time.monotonic_ns() - 9_000_000_000
        now["value"] += 0.1
        client.sample(CONNECTION)
        self.assertEqual(len(calls), 2)

    def test_required_lease_sequence_cannot_roll_back(self):
        client = tr.UnixSocketDatabaseProbe(
            socket_path=Path("/unused/test-only.sock"), test_secret=KEY, require_lease=True,
            expected_lease_binding=tr.LeaseBinding("mosidi-test-transport", CONTAINER,
                                                   DATABASE_CONTAINER, IMAGE, "postgis"))
        def set_lease(sequence):
            client._sample_uncached = lambda expected: (
                setattr(client, "_cache_lease_status", {
                    "sequence": sequence, "acknowledged_monotonic_ns": time.monotonic_ns(),
                    "project": "mosidi-test-transport", "importer_container_id": CONTAINER,
                    "database_container_id": DATABASE_CONTAINER, "database_image_id": IMAGE,
                    "database_service": "postgis"}) or snapshot())
        set_lease(5)
        client.sample(CONNECTION)
        client._cache_at -= 2
        set_lease(4)
        with self.assertRaises(tr.GuardTransportError) as caught:
            client.sample(CONNECTION)
        self.assertEqual(caught.exception.code, "protocol_lease_sequence_rollback")

    def test_monitor_requires_target_verifier_and_abort_callback(self):
        with self.assertRaises(tr.GuardTransportError) as caught:
            tr.IndependentResourceMonitor(backend=backend(), project="mosidi-test-transport",
                                          import_container_id=CONTAINER, verify_target=None,
                                          abort_apply=None)
        self.assertEqual(caught.exception.code, "monitor_configuration_invalid")

    def test_monitor_aborts_only_after_reverified_resource_failure(self):
        failing = {"enabled": False}
        aborts = []
        stops = []
        def fake_sample(expected):
            if failing["enabled"]:
                raise RuntimeError("synthetic reserve failure")
            return snapshot()
        host = backend(fake_sample)
        monitor = tr.IndependentResourceMonitor(
            backend=host, project="mosidi-test-transport", import_container_id=CONTAINER,
            verify_target=lambda cid, project: cid in (CONTAINER, DATABASE_CONTAINER) and project == "mosidi-test-transport",
            abort_apply=lambda importer_id, database_id, code: aborts.append((importer_id, database_id, code)) or True,
            stop_verified_target=lambda cid, project, code: stops.append(cid) or True,
            interval_seconds=1.0,
        )
        monitor.start()
        failing["enabled"] = True
        deadline = time.monotonic() + 3
        while not aborts and time.monotonic() < deadline:
            time.sleep(.02)
        monitor.close()
        self.assertEqual(aborts, [(CONTAINER, DATABASE_CONTAINER, "monitor_resource_check_failed")])
        self.assertEqual(stops, [DATABASE_CONTAINER, CONTAINER])
        self.assertEqual(host.monitor_failure, "monitor_resource_check_failed")

    def test_monitor_stops_verified_pin_even_if_its_peer_pin_is_foreign_or_missing(self):
        for unavailable in (DATABASE_CONTAINER, CONTAINER):
            with self.subTest(unavailable=unavailable):
                verified = {CONTAINER, DATABASE_CONTAINER} - {unavailable}
                stops = []
                host = backend(lambda expected: (_ for _ in ()).throw(RuntimeError("probe failed")))
                monitor = tr.IndependentResourceMonitor(
                    backend=host, project="mosidi-test-transport", import_container_id=CONTAINER,
                    verify_target=lambda cid, project: cid in verified,
                    abort_apply=lambda *args: self.fail("paired abort must not run for a failed pin"),
                    stop_verified_target=lambda cid, project, code: stops.append(cid) or True,
                    interval_seconds=1.0,
                )
                class OneCycle:
                    def wait(self, interval):
                        return False
                monitor._stop = OneCycle()
                monitor._run()
                self.assertEqual(stops, [next(iter(verified))])
                self.assertEqual(host.monitor_failure, "monitor_abort_unconfirmed")

    def test_stale_host_snapshot_is_refused_by_backend(self):
        host = backend(lambda expected: snapshot(datetime.now(timezone.utc) - timedelta(seconds=31)))
        with self.assertRaises(tr.GuardTransportError) as caught:
            host.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")

    def test_snapshot_for_a_different_database_is_refused(self):
        wrong = snapshot()
        bad_identity = replace(wrong.identity,
                               connection=replace(CONNECTION, database="other_database"))
        host = backend(lambda expected: replace(wrong, identity=bad_identity))
        with self.assertRaises(tr.GuardTransportError) as caught:
            host.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")

    def test_host_ram_reserve_is_checked_by_host_backend(self):
        host = backend()
        host.host_memory_reader = lambda: 0
        with self.assertRaises(tr.GuardTransportError) as caught:
            host.sample()
        self.assertEqual(caught.exception.code, "host_probe_failed")

    def test_short_cache_is_bound_to_the_complete_connection_identity(self):
        client = tr.UnixSocketDatabaseProbe(socket_path=Path('/unused/test-only.sock'), test_secret=KEY,
                                            test_only_compatibility=True)
        seen = []
        def fake_probe(expected):
            seen.append(expected)
            sample = snapshot()
            return replace(sample, identity=replace(sample.identity, connection=expected))
        client._sample_uncached = fake_probe
        client.sample(CONNECTION)
        client.sample(CONNECTION)
        self.assertEqual(seen, [CONNECTION])
        other = replace(CONNECTION, database='another_disposable_database')
        client.sample(other)
        self.assertEqual(seen, [CONNECTION, other])

    def test_expired_cache_never_hides_a_failed_live_probe(self):
        client = tr.UnixSocketDatabaseProbe(socket_path=Path('/unused/test-only.sock'), test_secret=KEY,
                                            test_only_compatibility=True)
        client._sample_uncached = lambda expected: snapshot()
        client.sample(CONNECTION)
        client._cache_at -= 2
        def unavailable(expected):
            raise tr.GuardTransportError('host_guard_unavailable')
        client._sample_uncached = unavailable
        with self.assertRaises(tr.GuardTransportError):
            client.sample(CONNECTION)
        self.assertIsNone(client._cache_snapshot)
        self.assertIsNone(client._cache_identity)

    def test_cache_interval_is_bounded(self):
        for value in (True, -1, 1.01, float('nan')):
            with self.subTest(value=value), self.assertRaises(tr.GuardTransportError):
                tr.UnixSocketDatabaseProbe(socket_path=Path('/unused/test-only.sock'), test_secret=KEY,
                                           cache_seconds=value, test_only_compatibility=True)

    def test_many_copy_checks_reuse_one_fresh_attestation(self):
        client = tr.UnixSocketDatabaseProbe(socket_path=Path('/unused/test-only.sock'), test_secret=KEY,
                                            test_only_compatibility=True)
        client._clock = lambda: 100.0
        calls = []
        sample = snapshot()
        def fake_probe(expected):
            calls.append(expected)
            return sample
        client._sample_uncached = fake_probe
        for _ in range(67_100):
            client.sample(CONNECTION)
        self.assertEqual(calls, [CONNECTION])


if __name__ == "__main__":
    unittest.main()
