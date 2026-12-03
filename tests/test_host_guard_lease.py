from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import patch
import os

from mosidi_importservice.host_guard_lease import (
    ContainerPin, ContainerState, LocalDockerControl, ProcessIdentity, WatchdogCore,
)
import mosidi_importservice.host_guard_lease as lease_module


PROJECT = "mosidi-test-lease"
IMPORTER = ContainerPin("a" * 64, "sha256:" + "b" * 64, PROJECT, "importer")
DATABASE = ContainerPin("c" * 64, "sha256:" + "d" * 64, PROJECT, "postgis")
PARENT = ProcessIdentity(1234, 887766, "00000000-0000-0000-0000-000000000001")


class FakeDocker:
    def __init__(self):
        self.states = {
            IMPORTER.container_id: ContainerState(IMPORTER.container_id, IMPORTER.image_id,
                                                   PROJECT, IMPORTER.service, True),
            DATABASE.container_id: ContainerState(DATABASE.container_id, DATABASE.image_id,
                                                   PROJECT, DATABASE.service, True),
        }
        self.stops = []
        self.local = True

    def context_is_local(self):
        return self.local

    def inspect(self, pin):
        return self.states.get(pin.container_id)

    def stop(self, pin):
        self.stops.append(pin.container_id)
        state = self.states.get(pin.container_id)
        if state is None:
            return False
        self.states[pin.container_id] = ContainerState(
            state.container_id, state.image_id, state.project, state.service, False)
        return True


class WatchdogLeaseTests(unittest.TestCase):
    def make_core(self, *, reader=None, docker=None, now=None, lease=8):
        docker = docker or FakeDocker()
        current = now or [1_000_000_000]
        reader = reader or (lambda pid: PARENT if pid == PARENT.pid else None)
        core = WatchdogCore(project=PROJECT, importer=IMPORTER, database=DATABASE,
                            parent=PARENT, docker=docker, process_reader=reader,
                            lease_seconds=lease, now_ns=lambda: current[0])
        return core, docker, current

    def renewal(self, sequence=1, cycle=1_000_000_000):
        return {"kind": "renew", "parent": {"pid": PARENT.pid, "start_ticks": PARENT.start_ticks,
                "boot_id": PARENT.boot_id}, "sequence": sequence, "cycle_ns": cycle,
                "successful": True, "database_container_id": DATABASE.container_id,
                "database_image_id": DATABASE.image_id, "project": PROJECT,
                "service": DATABASE.service}

    def test_sudden_parent_exit_stops_both_exact_pins(self):
        gone = lambda pid: None
        core, docker, _ = self.make_core(reader=gone)
        self.assertEqual(core.tick(now_ns=1_100_000_000), "stopped")
        self.assertEqual(set(docker.stops), {IMPORTER.container_id, DATABASE.container_id})
        self.assertEqual(core.stop_report.refused, ())
        self.assertEqual(core.stop_report.failed, ())

    def test_lease_expiry_stops_both_pinned_containers(self):
        core, docker, now = self.make_core()
        self.assertTrue(core.accept_message(self.renewal(), received_ns=now[0]))
        self.assertEqual(core.tick(now_ns=now[0] + 8_000_000_000), "stopped")
        self.assertEqual(set(docker.stops), {IMPORTER.container_id, DATABASE.container_id})
        self.assertEqual(core.trigger, "lease_expired")

    def test_clean_shutdown_does_not_stop_resources(self):
        core, docker, now = self.make_core()
        for key, state in tuple(docker.states.items()):
            docker.states[key] = ContainerState(state.container_id, state.image_id,
                                                state.project, state.service, False)
        self.assertTrue(core.accept_message(self.renewal(), received_ns=now[0]))
        shutdown = {"kind": "shutdown", "parent": {"pid": PARENT.pid,
                    "start_ticks": PARENT.start_ticks, "boot_id": PARENT.boot_id}, "sequence": 1}
        self.assertTrue(core.accept_message(shutdown, received_ns=now[0] + 1))
        self.assertEqual(core.tick(now_ns=now[0] + 2), "clean")
        self.assertEqual(docker.stops, [])

    def test_running_container_prevents_clean_shutdown_and_pipe_close_stops_it(self):
        core, docker, now = self.make_core()
        self.assertTrue(core.accept_message(self.renewal(), received_ns=now[0]))
        shutdown = {"kind": "shutdown", "parent": {"pid": PARENT.pid,
                    "start_ticks": PARENT.start_ticks, "boot_id": PARENT.boot_id}, "sequence": 1}
        self.assertFalse(core.accept_message(shutdown, received_ns=now[0] + 1))
        self.assertFalse(core.finished)
        core.pipe_closed()
        self.assertEqual(set(docker.stops), {IMPORTER.container_id, DATABASE.container_id})

    def test_context_switch_to_remote_endpoint_is_rejected(self):
        client = LocalDockerControl("mosidi-test", "unix:///var/run/docker.sock")
        with patch.dict(os.environ, {"DOCKER_HOST": "tcp://foreign", "DOCKER_CONTEXT": "foreign"}):
            with patch("mosidi_importservice.host_guard_lease.subprocess.run",
                       return_value=SimpleNamespace(stdout="ssh://host.example\n")) as run:
                self.assertFalse(client.context_is_local())
        self.assertNotIn("DOCKER_HOST", run.call_args.kwargs["env"])
        self.assertNotIn("DOCKER_CONTEXT", run.call_args.kwargs["env"])

    def test_exact_pinned_local_context_endpoint_is_accepted(self):
        client = LocalDockerControl("mosidi-test", "unix:///var/run/docker.sock")
        with patch("mosidi_importservice.host_guard_lease.subprocess.run",
                   return_value=SimpleNamespace(stdout="unix:///var/run/docker.sock\n")):
            self.assertTrue(client.context_is_local())

    def test_inspect_and_stop_use_fixed_unix_endpoint_without_env_overrides(self):
        client = LocalDockerControl("mosidi-test", "unix:///var/run/docker.sock")
        pin = IMPORTER
        def fake_run(args, **kwargs):
            if "inspect" in args:
                return SimpleNamespace(stdout=f"{pin.container_id}|{pin.image_id}|true|{PROJECT}|{pin.service}\n")
            return SimpleNamespace(stdout="")
        with patch.dict(os.environ, {"DOCKER_HOST": "tcp://foreign", "DOCKER_CONTEXT": "foreign"}):
            with patch("mosidi_importservice.host_guard_lease.subprocess.run", side_effect=fake_run) as run:
                state = client.inspect(pin)
                self.assertTrue(client.stop(pin))
        self.assertEqual(state.container_id, pin.container_id)
        for call in run.call_args_list:
            args = call.args[0]
            self.assertEqual(args[:3], ["docker", "--host", "unix:///var/run/docker.sock"])
            self.assertNotIn("DOCKER_HOST", call.kwargs["env"])
            self.assertNotIn("DOCKER_CONTEXT", call.kwargs["env"])

    def test_snapshot_is_revalidated_after_both_target_checks_before_renewal(self):
        writes = []
        class FakeBuffer:
            def write(self, payload):
                writes.append(payload)
            def flush(self):
                pass
        class FakeStdin:
            buffer = FakeBuffer()
            def flush(self):
                pass
        class FakeProcess:
            stdin = FakeStdin()
            def poll(self):
                return None
        class FakeBackend:
            expected_connection = object()
            def sample(self):
                return SimpleNamespace(identity=SimpleNamespace(
                    container_id=DATABASE.container_id, image_id=DATABASE.image_id,
                    compose_project=PROJECT, compose_service=DATABASE.service))
        watchdog = object.__new__(lease_module.HostLeaseWatchdog)
        watchdog.project, watchdog.importer, watchdog.database = PROJECT, IMPORTER, DATABASE
        watchdog.parent = PARENT
        watchdog.process_reader = lambda pid: PARENT
        watchdog._process, watchdog._sequence = FakeProcess(), 0
        checked = []
        with patch.object(lease_module, "HostProbeBackend", FakeBackend), \
             patch.object(lease_module, "validate_server_snapshot",
                          side_effect=[None, lease_module.LeaseError("snapshot_expired_after_attestation")]):
            with self.assertRaises(lease_module.LeaseError) as caught:
                watchdog.renew_after_success(FakeBackend(), lambda pin: checked.append(pin.container_id) or True)
        self.assertEqual(caught.exception.code, "snapshot_expired_after_attestation")
        self.assertEqual(checked, [IMPORTER.container_id, DATABASE.container_id])
        self.assertEqual(writes, [])

    def test_worker_ack_must_match_sequence_and_be_accepted(self):
        class FakeOutput:
            def fileno(self):
                return 41
        class FakeProcess:
            stdout = FakeOutput()
            def poll(self):
                return None
        proc = FakeProcess()
        with patch.object(lease_module.select, "select", return_value=([proc.stdout], [], [])) as selected, \
             patch.object(lease_module.os, "read", return_value=b'{"kind":"ack","sequence":4,"accepted":true}\n') as read:
            lease_module.HostLeaseWatchdog._await_renewal_ack(proc, 4)
        self.assertEqual(selected.call_args.args[0], [proc.stdout])
        read.assert_called_once_with(41, lease_module.MAX_ACK_LINE_BYTES + 1)

    def test_worker_ack_failures_are_closed(self):
        class FakeOutput:
            def fileno(self):
                return 42
        class FakeProcess:
            def __init__(self, line, polls=(None, None)):
                self.stdout = FakeOutput()
                self.polls = iter(polls)
            def poll(self):
                return next(self.polls, None)
        cases = (
            ("timeout", '{"kind":"ack","sequence":4,"accepted":true}\n', [], "watchdog_ack_timeout"),
            ("eof", "", [object()], "watchdog_ack_eof"),
            ("wrong sequence", '{"kind":"ack","sequence":3,"accepted":true}\n', [object()],
             "watchdog_ack_sequence_mismatch"),
            ("malformed", "not-json\n", [object()], "watchdog_ack_invalid"),
            ("rejected", '{"kind":"ack","sequence":4,"accepted":false}\n', [object()],
             "watchdog_renewal_rejected"),
            ("oversized", "x" * (lease_module.MAX_ACK_LINE_BYTES + 1), [object()], "watchdog_ack_invalid"),
        )
        for label, line, ready, code in cases:
            with self.subTest(label=label):
                proc = FakeProcess(line)
                raw = line.encode("ascii") if line else b""
                with patch.object(lease_module.select, "select", return_value=(ready, [], [])), \
                     patch.object(lease_module.os, "read", return_value=raw):
                    with self.assertRaises(lease_module.LeaseError) as caught:
                        lease_module.HostLeaseWatchdog._await_renewal_ack(proc, 4)
                self.assertEqual(caught.exception.code, code)
        proc = FakeProcess('{"kind":"ack","sequence":4,"accepted":true}\n', polls=(None, None, 2))
        with patch.object(lease_module.select, "select", return_value=([proc.stdout], [], [])), \
             patch.object(lease_module.os, "read", return_value=b'{"kind":"ack","sequence":4,"accepted":true}\n'):
            with self.assertRaises(lease_module.LeaseError) as caught:
                lease_module.HostLeaseWatchdog._await_renewal_ack(proc, 4)
        self.assertEqual(caught.exception.code, "watchdog_not_running")

    def test_renewal_returns_only_after_worker_ack(self):
        class FakeBuffer:
            def __init__(self):
                self.payload = None
            def write(self, payload):
                self.payload = payload
            def flush(self):
                pass
        class FakeStdin:
            def __init__(self):
                self.buffer = FakeBuffer()
            def flush(self):
                pass
        class FakeOutput:
            def fileno(self):
                return 43
        class FakeProcess:
            def __init__(self):
                self.stdin, self.stdout = FakeStdin(), FakeOutput()
            def poll(self):
                return None
        class FakeBackend:
            expected_connection = object()
            def sample(self):
                return SimpleNamespace(identity=SimpleNamespace(
                    container_id=DATABASE.container_id, image_id=DATABASE.image_id,
                    compose_project=PROJECT, compose_service=DATABASE.service))
        watchdog = object.__new__(lease_module.HostLeaseWatchdog)
        watchdog.project, watchdog.importer, watchdog.database = PROJECT, IMPORTER, DATABASE
        watchdog.parent = PARENT
        watchdog.process_reader = lambda pid: PARENT
        watchdog._process, watchdog._sequence = FakeProcess(), 0
        with patch.object(lease_module, "HostProbeBackend", FakeBackend), \
             patch.object(lease_module, "validate_server_snapshot"), \
             patch.object(lease_module.select, "select", side_effect=lambda *args: ([args[0][0]], [], [])), \
             patch.object(lease_module.os, "read", return_value=b'{"kind":"ack","sequence":1,"accepted":true}\n'):
            snapshot = watchdog.renew_after_success(FakeBackend(), lambda pin: True)
        payload = json.loads(watchdog._process.stdin.buffer.payload)
        self.assertEqual(payload["sequence"], 1)
        self.assertEqual(watchdog._sequence, 1)
        self.assertEqual(snapshot.identity.container_id, DATABASE.container_id)

    def test_sample_freshness_boundary_remains_strict(self):
        from test_database_guard_transport import CONNECTION, snapshot
        from mosidi_importservice.database_resource_guard import (
            DatabaseResourceGuardError, validate_server_snapshot,
        )
        now = datetime(2026, 12, 1, tzinfo=timezone.utc)
        within = replace(snapshot(), observed_at=now - timedelta(milliseconds=3999))
        outside = replace(snapshot(), observed_at=now - timedelta(milliseconds=4001))
        validate_server_snapshot(within, CONNECTION, now=now,
                                 maximum_age_seconds=lease_module.MAX_LEASE_SAMPLE_AGE_SECONDS)
        with self.assertRaises(DatabaseResourceGuardError):
            validate_server_snapshot(outside, CONNECTION, now=now,
                                     maximum_age_seconds=lease_module.MAX_LEASE_SAMPLE_AGE_SECONDS)

    def test_lease_retains_time_after_the_maximum_sample_age(self):
        self.assertGreaterEqual(lease_module.MIN_LEASE_SECONDS,
                                lease_module.MAX_LEASE_SAMPLE_AGE_SECONDS + 3)
        with self.assertRaises(lease_module.LeaseError):
            self.make_core(lease=lease_module.MIN_LEASE_SECONDS - 1)

    def test_dead_worker_is_rejected_after_target_checks_before_pipe_write(self):
        writes = []
        class FakeBuffer:
            def write(self, payload):
                writes.append(payload)
        class FakeStdin:
            buffer = FakeBuffer()
            def flush(self):
                pass
        class FakeProcess:
            stdin = FakeStdin()
            def __init__(self):
                self.results = iter((None, 2))
            def poll(self):
                return next(self.results)
        class FakeBackend:
            expected_connection = object()
            def sample(self):
                return SimpleNamespace(identity=SimpleNamespace(
                    container_id=DATABASE.container_id, image_id=DATABASE.image_id,
                    compose_project=PROJECT, compose_service=DATABASE.service))
        watchdog = object.__new__(lease_module.HostLeaseWatchdog)
        watchdog.project, watchdog.importer, watchdog.database = PROJECT, IMPORTER, DATABASE
        watchdog.parent = PARENT
        watchdog.process_reader = lambda pid: PARENT
        watchdog._process, watchdog._sequence = FakeProcess(), 0
        with patch.object(lease_module, 'HostProbeBackend', FakeBackend), \
             patch.object(lease_module, 'validate_server_snapshot'):
            with self.assertRaises(lease_module.LeaseError) as caught:
                watchdog.renew_after_success(FakeBackend(), lambda pin: True)
        self.assertEqual(caught.exception.code, 'watchdog_not_running')
        self.assertEqual(writes, [])

    def test_foreign_db_pin_is_refused_but_verified_importer_is_stopped(self):
        for pin in (IMPORTER, DATABASE):
            for field, value in (("container_id", "f" * 64), ("image_id", "sha256:" + "e" * 64),
                                 ("project", "foreign-project"), ("service", "foreign-service")):
                with self.subTest(target=pin.service, field=field):
                    docker = FakeDocker()
                    state = docker.states[pin.container_id]
                    wrong = ContainerState(
                        value if field == "container_id" else state.container_id,
                        value if field == "image_id" else state.image_id,
                        value if field == "project" else state.project,
                        value if field == "service" else state.service,
                        state.running,
                    )
                    docker.states[pin.container_id] = wrong
                    core, docker, _ = self.make_core(docker=docker, reader=lambda pid: None)
                    self.assertEqual(core.tick(now_ns=1_100_000_000), "stopped")
                    other_id = DATABASE.container_id if pin == IMPORTER else IMPORTER.container_id
                    self.assertEqual(docker.stops, [other_id])
                    self.assertEqual(core.stop_report.refused, (pin.container_id,))

    def test_pid_reuse_with_different_start_ticks_stops_pins(self):
        reused = ProcessIdentity(PARENT.pid, PARENT.start_ticks + 1, PARENT.boot_id)
        core, docker, _ = self.make_core(reader=lambda pid: reused)
        self.assertEqual(core.tick(now_ns=1_100_000_000), "stopped")
        self.assertEqual(set(docker.stops), {IMPORTER.container_id, DATABASE.container_id})

    def test_unsuccessful_or_stale_cycle_does_not_renew_lease(self):
        core, docker, now = self.make_core()
        invalid = self.renewal()
        invalid["successful"] = False
        self.assertFalse(core.accept_message(invalid, received_ns=now[0]))
        self.assertEqual(core.tick(now_ns=now[0] + 8_000_000_000), "stopped")
        self.assertEqual(set(docker.stops), {IMPORTER.container_id, DATABASE.container_id})

    def test_old_success_cycle_is_not_accepted(self):
        core, docker, now = self.make_core()
        stale = self.renewal(cycle=now[0] - 1_000_000_001)
        self.assertFalse(core.accept_message(stale, received_ns=now[0]))
        self.assertEqual(core.tick(now_ns=now[0] + 8_000_000_000), "stopped")
        self.assertEqual(set(docker.stops), {IMPORTER.container_id, DATABASE.container_id})

    def test_reordered_or_repeated_success_sequence_is_not_accepted(self):
        core, _, now = self.make_core()
        self.assertTrue(core.accept_message(self.renewal(sequence=1), received_ns=now[0]))
        self.assertFalse(core.accept_message(self.renewal(sequence=1, cycle=now[0] + 1),
                                             received_ns=now[0] + 1))

    def test_nonlocal_docker_context_refuses_to_stop_any_container(self):
        docker = FakeDocker()
        docker.local = False
        core, docker, _ = self.make_core(docker=docker, reader=lambda pid: None)
        self.assertEqual(core.tick(now_ns=1_100_000_000), "stopped")
        self.assertEqual(docker.stops, [])
        self.assertEqual(set(core.stop_report.refused), {IMPORTER.container_id, DATABASE.container_id})


if __name__ == "__main__":
    unittest.main()
