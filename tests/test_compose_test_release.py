from __future__ import annotations

import os
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from mosidi_importservice import compose_test_release as release
from mosidi_importservice import compose_test_gate as gate
from mosidi_importservice.docker_test_guard_controller import DockerTestGuardController
from mosidi_importservice.docker_peer_attestation import ContainerIdentity
from mosidi_importservice.host_guard_lease import ContainerPin


PROJECT = "mosidi-test-release"
IMPORTER = ContainerPin("a" * 64, "sha256:" + "1" * 64, PROJECT, "importer")
DATABASE = ContainerPin("b" * 64, "sha256:" + "2" * 64, PROJECT, "postgis")


def proof(sequence: int) -> dict:
    return {"sequence": sequence, "acknowledged_monotonic_ns": 10,
            "project": PROJECT, "importer_container_id": IMPORTER.container_id,
            "database_container_id": DATABASE.container_id, "database_image_id": DATABASE.image_id,
            "database_service": DATABASE.service}


def controller(*proofs):
    value = object.__new__(DockerTestGuardController)
    value.project, value.importer, value.database = PROJECT, IMPORTER, DATABASE
    value.server = SimpleNamespace(running=True)
    value.watchdog = SimpleNamespace(context="default", endpoint="unix:///var/run/docker.sock")
    value.renewal_loop_active = Mock(return_value=True)
    value.lease_status = Mock(side_effect=list(proofs))
    return value


class TestReleaseChecks(unittest.TestCase):
    def test_release_requires_renewal_and_fresh_proof_at_publication(self):
        guard = controller(proof(1), proof(2), proof(2))
        def publisher(path, verify):
            self.assertEqual(path, "/protected/signal")
            return release.TestReleaseResult(verify(42), True)
        with patch.object(release, "_verify_signal_mount"), patch.object(release, "_publish_marker", side_effect=publisher):
            result = release.publish_test_release(guard, signal_directory="/protected/signal")
        self.assertEqual(result.lease_sequence, 2)
        self.assertEqual(guard.lease_status.call_count, 3)

    def test_wrong_database_binding_never_publishes(self):
        bad = proof(1)
        bad["database_container_id"] = "c" * 64
        guard = controller(bad)
        with patch.object(release, "_publish_marker") as publish:
            with self.assertRaisesRegex(release.TestReleaseError, "test_lease_binding_invalid"):
                release.publish_test_release(guard, signal_directory="/protected/signal")
        publish.assert_not_called()

    def test_disappearing_lease_prevents_publication(self):
        guard = controller(proof(1), proof(2), None)
        written = []
        def publisher(path, verify):
            verify(42)
            written.append(path)
        with patch.object(release, "_verify_signal_mount"), patch.object(release, "_publish_marker", side_effect=publisher):
            with self.assertRaisesRegex(release.TestReleaseError, "fresh_test_lease_required"):
                release.publish_test_release(guard, signal_directory="/protected/signal")
        self.assertEqual(written, [])

    def test_no_renewal_times_out_without_publication(self):
        guard = controller(proof(1), proof(1))
        with patch.object(release.time, "monotonic", side_effect=[0, 0, 9]), \
             patch.object(release.time, "sleep"), patch.object(release, "_publish_marker") as publish:
            with self.assertRaisesRegex(release.TestReleaseError, "test_lease_not_renewed"):
                release.publish_test_release(guard, signal_directory="/protected/signal")
        publish.assert_not_called()

    def test_closed_socket_and_non_controller_are_rejected(self):
        guard = controller(proof(1))
        guard.server.running = False
        with self.assertRaisesRegex(release.TestReleaseError, "test_controller_pins_or_socket_invalid"):
            release.publish_test_release(guard, signal_directory="/protected/signal")
        with self.assertRaisesRegex(release.TestReleaseError, "test_controller_required"):
            release.publish_test_release(object(), signal_directory="/protected/signal")
        guard.lease_status.assert_not_called()

    def test_dead_renewal_loop_is_rejected_even_with_fresh_ack(self):
        guard = controller(proof(2))
        guard.renewal_loop_active.return_value = False
        with patch.object(release, "_publish_marker") as publish:
            with self.assertRaisesRegex(release.TestReleaseError, "test_controller_pins_or_socket_invalid"):
                release.publish_test_release(guard, signal_directory="/protected/signal")
        guard.lease_status.assert_not_called()
        publish.assert_not_called()

    def test_unverified_mount_never_publishes(self):
        guard = controller(proof(1), proof(2))
        written = []
        def publisher(path, verify):
            verify(42)
            written.append(path)
        with patch.object(release, "_verify_signal_mount", side_effect=release.TestReleaseError("test_signal_mount_unverified")), \
             patch.object(release, "_publish_marker", side_effect=publisher):
            with self.assertRaisesRegex(release.TestReleaseError, "test_signal_mount_unverified"):
                release.publish_test_release(guard, signal_directory="/protected/signal")
        self.assertEqual(written, [])

    def test_signal_mount_must_be_the_only_readonly_exact_bind(self):
        exact = {"Type": "bind", "Source": "/protected/signal", "Destination": "/signal", "RW": False}
        work = {"Type": "bind", "Source": "/protected/work", "Destination": "/data/work", "RW": True}
        self.assertTrue(release._mounts_match([exact, work], {"/tmp": "rw"}, "/protected/signal"))
        for mounts, tmpfs in (([{**exact, "RW": True}], None),
                              ([{**exact, "Source": "/other/signal"}], None),
                              ([exact, exact], None),
                              ([exact, {**work, "Destination": "/signal/ready"}], None),
                              ([exact], {"/signal/child": "rw"}),
                              ([{**exact, "Destination": "/signal/../signal"}], None)):
            with self.subTest(mounts=mounts, tmpfs=tmpfs):
                self.assertFalse(release._mounts_match(mounts, tmpfs, "/protected/signal"))

    def test_mount_attestation_checks_real_pin_before_and_after_selected_docker_inspection(self):
        guard = controller(proof(1))
        context = SimpleNamespace(name="default", endpoint="unix:///var/run/docker.sock")
        identity = ContainerIdentity(IMPORTER.container_id, IMPORTER.image_id, True, 1234,
                                     PROJECT, "importer", context.endpoint)
        inspector = SimpleNamespace(open_context=Mock(return_value=context),
                                    inspect=Mock(return_value=identity),
                                    context_still_pinned=Mock(return_value=True))
        mount = {"Type": "bind", "Source": "/protected/signal", "Destination": "/signal", "RW": False}
        result = SimpleNamespace(stdout=json.dumps([mount]) + " null")
        inode = SimpleNamespace(st_dev=123, st_ino=456)
        with patch.object(release, "DockerCliInspector", return_value=inspector), \
             patch.object(release.os, "fstat", return_value=inode), \
             patch.object(release.subprocess, "run", side_effect=[result, SimpleNamespace(stdout="123:456\n")]) as inspect_command:
            release._verify_signal_mount(guard, "/protected/signal", 42)
        self.assertEqual(inspector.inspect.call_count, 2)
        self.assertIn(IMPORTER.container_id, inspect_command.call_args.args[0])
        inspector.inspect.return_value = ContainerIdentity(IMPORTER.container_id, "sha256:" + "3" * 64,
                                                          True, 1234, PROJECT, "importer", context.endpoint)
        with patch.object(release, "DockerCliInspector", return_value=inspector), \
             patch.object(release.subprocess, "run") as inspect_command:
            with self.assertRaisesRegex(release.TestReleaseError, "test_signal_mount_unverified"):
                release._verify_signal_mount(guard, "/protected/signal", 42)
        inspect_command.assert_not_called()

    def test_mount_inode_and_container_identity_cannot_change(self):
        guard = controller(proof(1))
        context = SimpleNamespace(name="default", endpoint="unix:///var/run/docker.sock")
        identity = ContainerIdentity(IMPORTER.container_id, IMPORTER.image_id, True, 1234,
                                     PROJECT, "importer", context.endpoint)
        inspector = SimpleNamespace(open_context=Mock(return_value=context),
                                    inspect=Mock(return_value=identity),
                                    context_still_pinned=Mock(return_value=True))
        mount = {"Type": "bind", "Source": "/protected/signal", "Destination": "/signal", "RW": False}
        metadata = SimpleNamespace(stdout=json.dumps([mount]) + " null")
        with patch.object(release, "DockerCliInspector", return_value=inspector), \
             patch.object(release.os, "fstat", return_value=SimpleNamespace(st_dev=123, st_ino=456)), \
             patch.object(release.subprocess, "run", side_effect=[metadata, SimpleNamespace(stdout="123:999\n")]):
            with self.assertRaisesRegex(release.TestReleaseError, "test_signal_mount_unverified"):
                release._verify_signal_mount(guard, "/protected/signal", 42)
        changed_identities = [
            ContainerIdentity(IMPORTER.container_id, IMPORTER.image_id, True, 9876, PROJECT, "importer", context.endpoint),
            ContainerIdentity("c" * 64, IMPORTER.image_id, True, 1234, PROJECT, "importer", context.endpoint),
            ContainerIdentity(IMPORTER.container_id, IMPORTER.image_id, True, 1234, "mosidi-test-other", "importer", context.endpoint),
        ]
        for changed in changed_identities:
            with self.subTest(changed=changed):
                inspector.inspect.side_effect = [identity, changed]
                with patch.object(release, "DockerCliInspector", return_value=inspector), \
                     patch.object(release.os, "fstat", return_value=SimpleNamespace(st_dev=123, st_ino=456)), \
                     patch.object(release.subprocess, "run", side_effect=[metadata, SimpleNamespace(stdout="123:456\n")]):
                    with self.assertRaisesRegex(release.TestReleaseError, "test_signal_mount_unverified"):
                        release._verify_signal_mount(guard, "/protected/signal", 42)


@unittest.skipUnless(os.name == "posix", "secure directory and hard-link checks require POSIX")
class TestReleaseFilesystem(unittest.TestCase):
    def test_atomic_marker_and_existing_marker_are_preserved(self):
        with tempfile.TemporaryDirectory(prefix="mosidi-release-test-", dir=Path.home()) as root:
            signal = Path(root) / "signal"
            signal.mkdir(mode=0o700)
            outcome = release._publish_marker(str(signal), lambda _fd: 7)
            self.assertEqual((signal / "ready").read_bytes(), b"ready\n")
            self.assertEqual(outcome.lease_sequence, 7)
            self.assertTrue(outcome.temporary_file_removed)
            self.assertEqual(sorted(p.name for p in signal.iterdir()), ["ready"])
            with patch.object(gate, "_launch_inputs", return_value=(Path("/ignored"), signal / "ready", 1)), \
                 patch.object(gate.combined_cli, "main", return_value=9) as cli:
                self.assertEqual(gate.main(["--fixture"]), 9)
            cli.assert_called_once_with(["apply-staged-test", "--fixture"])
            with self.assertRaisesRegex(release.TestReleaseError, "signal_already_exists"):
                release._publish_marker(str(signal), lambda _fd: 8)
            self.assertEqual((signal / "ready").read_bytes(), b"ready\n")
            self.assertEqual(sorted(p.name for p in signal.iterdir()), ["ready"])

    def test_symlink_directory_and_failed_final_proof_leave_no_marker(self):
        with tempfile.TemporaryDirectory(prefix="mosidi-release-test-", dir=Path.home()) as root:
            actual = Path(root) / "actual"
            actual.mkdir(mode=0o700)
            signal = Path(root) / "signal"
            signal.symlink_to(actual, target_is_directory=True)
            with self.assertRaises(OSError):
                release._publish_marker(str(signal), lambda _fd: 1)
            signal.unlink()
            actual.rename(signal)
            def expired(_fd):
                raise release.TestReleaseError("expired")
            with self.assertRaisesRegex(release.TestReleaseError, "expired"):
                release._publish_marker(str(signal), expired)
            self.assertEqual(list(signal.iterdir()), [])

    def test_writable_or_symlink_parent_is_rejected(self):
        with tempfile.TemporaryDirectory(prefix="mosidi-release-test-", dir=Path.home()) as root:
            parent = Path(root) / "parent"
            parent.mkdir(mode=0o700)
            signal = parent / "signal"
            signal.mkdir(mode=0o700)
            parent.chmod(0o777)
            try:
                with self.assertRaisesRegex(release.TestReleaseError, "signal_directory_untrusted"):
                    release._publish_marker(str(signal), lambda _fd: 1)
            finally:
                parent.chmod(0o700)
            link = Path(root) / "link"
            link.symlink_to(parent, target_is_directory=True)
            with self.assertRaises(OSError):
                release._publish_marker(str(link / "signal"), lambda _fd: 1)
            self.assertEqual(list(signal.iterdir()), [])

    def test_foreign_signal_directory_owner_is_rejected(self):
        with tempfile.TemporaryDirectory(prefix="mosidi-release-test-", dir=Path.home()) as root:
            signal = Path(root) / "signal"
            signal.mkdir(mode=0o700)
            signal_inode = signal.stat().st_ino
            original_fstat = os.fstat
            def foreign_owner(fd):
                info = original_fstat(fd)
                if info.st_ino == signal_inode:
                    return SimpleNamespace(st_mode=info.st_mode, st_uid=os.geteuid() + 10001)
                return info
            with patch.object(release.os, "fstat", side_effect=foreign_owner):
                with self.assertRaisesRegex(release.TestReleaseError, "signal_directory_untrusted"):
                    release._publish_marker(str(signal), lambda _fd: 1)
            self.assertEqual(list(signal.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
