from __future__ import annotations

import unittest
import json

from mosidi_importservice.docker_peer_attestation import (
    ContainerIdentity,
    DockerCliInspector,
    DockerContextPin,
    DockerPeerAttestor,
    PeerCredentials,
)
from mosidi_importservice import database_guard_transport


CONTAINER_ID = "a" * 64
IMAGE_ID = "sha256:" + "b" * 64
PROJECT = "mosidi-test-peercheck"
SERVICE = "importer"
PID = 4201
INIT_PID = 4100


class FakeDocker:
    def __init__(self, identity: ContainerIdentity, after: ContainerIdentity | None = None) -> None:
        self.identity = identity
        self.after = after or identity
        self.calls: list[str] = []
        self._inspection_number = 0

    def open_context(self) -> DockerContextPin:
        return DockerContextPin("default", "unix:///var/run/docker.sock")

    def inspect(self, container_id: str, context: DockerContextPin) -> ContainerIdentity:
        self.calls.append(container_id)
        self._inspection_number += 1
        return self.identity if self._inspection_number == 1 else self.after

    def context_still_pinned(self, context: DockerContextPin) -> bool:
        return context == DockerContextPin("default", "unix:///var/run/docker.sock")


class FakeProc:
    def __init__(self, *, peer_cgroup: str | None = None, init_cgroup: str | None = None,
                 peer_uid: int = 1000, missing: set[tuple[int, str]] | None = None,
                 on_first_read=None) -> None:
        self.peer_cgroup = peer_cgroup or f"0::/system.slice/docker-{CONTAINER_ID}.scope\n"
        self.init_cgroup = init_cgroup or f"0::/system.slice/docker-{CONTAINER_ID}.scope\n"
        self.peer_uid = peer_uid
        self.missing = missing or set()
        self.on_first_read = on_first_read
        self._read_count = 0

    def read(self, pid: int, name: str) -> str:
        self._read_count += 1
        if self._read_count == 1 and self.on_first_read is not None:
            self.on_first_read()
        if (pid, name) in self.missing:
            raise FileNotFoundError("proc entry unavailable")
        if name == "stat":
            # Fields following the final ')' begin with field 3. Field 22 is
            # therefore item 19 in that tail.
            return f"{pid} (peer process) " + " ".join(["S"] + ["0"] * 18 + ["100000"] + ["0"] * 5)
        if name == "status":
            return f"Name:\tprocess\nUid:\t{self.peer_uid}\t{self.peer_uid}\t{self.peer_uid}\t{self.peer_uid}\n"
        if name == "cgroup":
            return self.peer_cgroup if pid == PID else self.init_cgroup
        raise AssertionError(name)


def identity(**changes: object) -> ContainerIdentity:
    values: dict[str, object] = {
        "container_id": CONTAINER_ID,
        "image_id": IMAGE_ID,
        "running": True,
        "init_pid": INIT_PID,
        "project": PROJECT,
        "service": SERVICE,
        "context_endpoint": "unix:///var/run/docker.sock",
    }
    values.update(changes)
    return ContainerIdentity(**values)  # type: ignore[arg-type]


class DockerPeerAttestationTests(unittest.TestCase):
    def make_attestor(self, docker: FakeDocker | None = None, proc: FakeProc | None = None) -> tuple[DockerPeerAttestor, FakeDocker, FakeProc]:
        docker = docker or FakeDocker(identity())
        proc = proc or FakeProc()
        return (DockerPeerAttestor(
            expected_project=PROJECT,
            expected_container_id=CONTAINER_ID,
            expected_image_id=IMAGE_ID,
            expected_service=SERVICE,
            expected_uid=1000,
            docker=docker,
            proc=proc,
        ), docker, proc)

    def test_accepts_exact_live_local_peer_and_rechecks_container(self) -> None:
        attestor, docker, _ = self.make_attestor()

        self.assertIs(PeerCredentials, database_guard_transport.PeerCredentials)
        self.assertTrue(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))
        self.assertEqual(docker.calls, [CONTAINER_ID, CONTAINER_ID])

    def test_rejects_foreign_pid_cgroup(self) -> None:
        proc = FakeProc(peer_cgroup=f"0::/system.slice/docker-{'c' * 64}.scope\n")
        attestor, _, _ = self.make_attestor(proc=proc)

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_uid_mismatch_in_credentials_or_proc(self) -> None:
        attestor, _, _ = self.make_attestor()
        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1001, 1000), PROJECT, CONTAINER_ID))

        attestor, _, _ = self.make_attestor(proc=FakeProc(peer_uid=1001))
        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_nonmatching_container_id_pin(self) -> None:
        attestor, docker, _ = self.make_attestor()

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, "c" * 64))
        self.assertEqual(docker.calls, [])

    def test_rejects_container_identity_change_including_init_pid(self) -> None:
        attestor, _, _ = self.make_attestor(FakeDocker(identity(), identity(init_pid=INIT_PID + 1)))

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_identity_change_during_procfs_read(self) -> None:
        docker = FakeDocker(identity())
        proc = FakeProc(on_first_read=lambda: setattr(docker, "after", identity(running=False)))
        attestor, _, _ = self.make_attestor(docker, proc)

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))
        self.assertEqual(docker.calls, [CONTAINER_ID, CONTAINER_ID])

    def test_rejects_wrong_container_image_and_compose_labels(self) -> None:
        for altered in (
            identity(container_id="c" * 64),
            identity(image_id="sha256:" + "d" * 64),
            identity(project="mosidi-test-other"),
            identity(service="database"),
        ):
            with self.subTest(altered=altered):
                attestor, _, _ = self.make_attestor(FakeDocker(altered))
                self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_nonlocal_docker_context(self) -> None:
        attestor, _, _ = self.make_attestor(FakeDocker(identity(context_endpoint="ssh://remote-host")))

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_stopped_container(self) -> None:
        attestor, _, _ = self.make_attestor(FakeDocker(identity(running=False)))

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_missing_proc_cgroup(self) -> None:
        proc = FakeProc(missing={(PID, "cgroup")})
        attestor, _, _ = self.make_attestor(proc=proc)

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_namespace_cgroup_without_full_id(self) -> None:
        proc = FakeProc(peer_cgroup="0::/\n", init_cgroup="0::/\n")
        attestor, _, _ = self.make_attestor(proc=proc)

        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), PROJECT, CONTAINER_ID))

    def test_rejects_malformed_credentials_and_unpinned_project(self) -> None:
        attestor, _, _ = self.make_attestor()
        self.assertFalse(attestor.verify_peer(PeerCredentials(0, 1000, 1000), PROJECT, CONTAINER_ID))
        self.assertFalse(attestor.verify_peer(PeerCredentials(PID, 1000, 1000), "other-project", CONTAINER_ID))

    def test_docker_cli_inspection_uses_local_context_and_selected_fields_only(self) -> None:
        calls: list[tuple[str, ...]] = []

        def runner(argv: tuple[str, ...] | list[str]) -> str:
            calls.append(tuple(argv))
            if argv[-1:] == ("show",):
                return "default"
            if "context" in argv and "inspect" in argv:
                return "unix:///var/run/docker.sock"
            if "inspect" in argv and "--type" in argv:
                template = argv[argv.index("--format") + 1]
                self.assertNotIn(".Config.Env", template)
                self.assertNotIn("{{json .}}", template)
                return " ".join(json.dumps(value) for value in (
                    CONTAINER_ID, IMAGE_ID, True, INIT_PID, PROJECT, SERVICE,
                ))
            self.fail(f"Unexpected Docker argument shape: {argv}")

        inspector = DockerCliInspector(runner=runner)
        context = inspector.open_context()
        before = inspector.inspect(CONTAINER_ID, context)
        after = inspector.inspect(CONTAINER_ID, context)
        self.assertEqual(before, after)
        self.assertTrue(inspector.context_still_pinned(context))
        self.assertEqual(len([argv for argv in calls if "--type" in argv]), 2)
        self.assertTrue(all(argv[argv.index("--host") + 1] == context.endpoint
                            for argv in calls if "--type" in argv))


if __name__ == "__main__":
    unittest.main()
