"""Publish the one-shot start signal for an already guarded test importer.

This is one part of a host-side *test* runner, not a production runner.  It
does not create containers or a guard.  The caller must start the controller's
renewal loop independently and must bind the signal directory read-only into
the pinned importer at ``/signal``.  The importer still performs its own fresh
configuration, target and signed-lease checks after receiving the signal.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import PurePosixPath
import re
import secrets
import stat
import subprocess
import time
from typing import Any, Callable

from .docker_test_guard_controller import DockerTestGuardController
from .docker_peer_attestation import DockerCliInspector
from .host_guard_lease import ContainerPin, LocalDockerControl


class TestReleaseError(RuntimeError):
    """A safe error code; never contains configuration or credential data."""


@dataclass(frozen=True)
class TestReleaseResult:
    lease_sequence: int
    temporary_file_removed: bool
    retained_temporary_name: str | None = None


def _proof(controller: DockerTestGuardController, minimum_sequence: int = 1) -> int:
    if type(controller) is not DockerTestGuardController:
        raise TestReleaseError("test_controller_required")
    importer, database = controller.importer, controller.database
    if (type(importer) is not ContainerPin or type(database) is not ContainerPin
            or importer.project != controller.project or database.project != controller.project
            or importer.container_id == database.container_id
            or importer.service != "importer" or database.service != "postgis"
            or not controller.server.running or not controller.renewal_loop_active()):
        raise TestReleaseError("test_controller_pins_or_socket_invalid")
    proof: Any = controller.lease_status()
    if not isinstance(proof, dict):
        raise TestReleaseError("fresh_test_lease_required")
    sequence = proof.get("sequence")
    acknowledged = proof.get("acknowledged_monotonic_ns")
    if (isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < minimum_sequence
            or isinstance(acknowledged, bool) or not isinstance(acknowledged, int) or acknowledged <= 0
            or proof.get("project") != controller.project
            or proof.get("importer_container_id") != importer.container_id
            or proof.get("database_container_id") != database.container_id
            or proof.get("database_image_id") != database.image_id
            or proof.get("database_service") != database.service):
        raise TestReleaseError("test_lease_binding_invalid")
    return sequence


def _wait_for_renewal(controller: DockerTestGuardController, sequence: int) -> int:
    # An initial ACK alone does not demonstrate that the renewal loop runs.
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        current = _proof(controller)
        if current > sequence:
            return current
        time.sleep(0.1)
    raise TestReleaseError("test_lease_not_renewed")


def _mounts_match(mounts: Any, tmpfs: Any, signal_directory: str) -> bool:
    if not isinstance(mounts, list) or not (tmpfs is None or isinstance(tmpfs, dict)):
        return False
    target = PurePosixPath("/signal")
    matched = 0

    def overlaps(value: Any) -> bool:
        if (not isinstance(value, str) or not value.startswith("/") or value.startswith("//")
                or str(PurePosixPath(value)) != value or ".." in PurePosixPath(value).parts):
            raise ValueError("bad mount destination")
        path = PurePosixPath(value)
        return path == target or path in target.parents or target in path.parents

    try:
        for mount in mounts:
            if not isinstance(mount, dict):
                return False
            destination = mount.get("Destination")
            if overlaps(destination):
                if (destination != "/signal" or mount.get("Type") != "bind"
                        or mount.get("Source") != signal_directory or mount.get("RW") is not False):
                    return False
                matched += 1
        if any(overlaps(destination) for destination in (tmpfs or {})):
            return False
    except ValueError:
        return False
    return matched == 1


def _verify_signal_mount(controller: DockerTestGuardController, signal_directory: str, directory_fd: int) -> None:
    """Read and pin exactly the importer's Docker identity and signal mount."""
    try:
        inspector = DockerCliInspector()
        context = inspector.open_context()
        if (context.name != controller.watchdog.context or context.endpoint != controller.watchdog.endpoint):
            raise ValueError("context changed")
        pin = controller.importer
        before = inspector.inspect(pin.container_id, context)
        if (before.container_id != pin.container_id or before.image_id != pin.image_id
                or before.project != pin.project or before.service != pin.service or not before.running
                or isinstance(before.init_pid, bool) or before.init_pid <= 1):
            raise ValueError("container pin changed")
        args = ["docker", "--host", context.endpoint, "inspect", "--type", "container", "--format",
                "{{json .Mounts}} {{json .HostConfig.Tmpfs}}", pin.container_id]
        result = subprocess.run(args, check=True, capture_output=True, text=True, timeout=5,
                                shell=False, env=LocalDockerControl._environment())
        decoder = json.JSONDecoder()
        raw = result.stdout.lstrip()
        mounts, offset = decoder.raw_decode(raw)
        remainder = raw[offset:].lstrip()
        tmpfs, offset = decoder.raw_decode(remainder)
        if remainder[offset:].strip() or not _mounts_match(mounts, tmpfs, signal_directory):
            raise ValueError("mount or container changed")
        # Inspect returns the source path, which could have been replaced after
        # bind-mount creation. Compare the already-open host directory's device
        # and inode with what this exact running importer sees at /signal.
        host_directory = os.fstat(directory_fd)
        stat_result = subprocess.run(
            ["docker", "--host", context.endpoint, "exec", "--user", "10001:10001",
             pin.container_id, "/usr/bin/stat", "-Lc", "%d:%i", "/signal"],
            check=True, capture_output=True, text=True, timeout=5, shell=False,
            env=LocalDockerControl._environment())
        reported = stat_result.stdout.strip()
        if (not re.fullmatch(r"[0-9]+:[0-9]+", reported)
                or reported != f"{host_directory.st_dev}:{host_directory.st_ino}"
                or inspector.inspect(pin.container_id, context) != before
                or not inspector.context_still_pinned(context)):
            raise ValueError("mount inode or container changed")
    except Exception:
        raise TestReleaseError("test_signal_mount_unverified") from None


def _open_signal_directory(path: str) -> tuple[int, list[int]]:
    if os.name != "posix" or not all(hasattr(os, x) for x in ("O_DIRECTORY", "O_NOFOLLOW", "geteuid")):
        raise TestReleaseError("secure_posix_directory_access_required")
    pure = PurePosixPath(path)
    if (not path.startswith("/") or path.startswith("//") or str(pure) != path or pure.name != "signal"
            or any(part in (".", "..") for part in pure.parts)):
        raise TestReleaseError("signal_directory_invalid")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
    opened: list[int] = []
    try:
        fd = os.open("/", flags)
        opened.append(fd)
        root = os.fstat(fd)
        if (not stat.S_ISDIR(root.st_mode) or root.st_uid != 0
                or stat.S_IMODE(root.st_mode) & 0o022):
            raise TestReleaseError("signal_root_untrusted")
        for component in pure.parts[1:]:
            fd = os.open(component, flags, dir_fd=fd)
            opened.append(fd)
            info = os.fstat(fd)
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid())
                    or stat.S_IMODE(info.st_mode) & 0o022):
                raise TestReleaseError("signal_directory_untrusted")
        if os.fstat(fd).st_uid != os.geteuid():
            raise TestReleaseError("signal_directory_not_owned")
        return fd, opened
    except Exception:
        for item in reversed(opened):
            os.close(item)
        raise


def _publish_marker(path: str, final_proof: Callable[[int], int]) -> TestReleaseResult:
    directory_fd, opened = _open_signal_directory(path)
    temporary = ".ready-" + secrets.token_hex(16)
    temp_created = False
    published = False
    removed = False
    sequence = 0
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(temporary, flags, 0o400, dir_fd=directory_fd)
        temp_created = True
        try:
            if os.write(fd, b"ready\n") != 6:
                raise TestReleaseError("signal_write_incomplete")
            os.fchmod(fd, 0o444)
            os.fsync(fd)
        finally:
            os.close(fd)
        sequence = final_proof(directory_fd)
        try:
            # A hard link makes the complete file visible in one operation and
            # refuses to overwrite an existing marker, including a symlink.
            os.link(temporary, "ready", src_dir_fd=directory_fd, dst_dir_fd=directory_fd,
                    follow_symlinks=False)
        except FileExistsError:
            raise TestReleaseError("signal_already_exists") from None
        published = True
    finally:
        if temp_created:
            try:
                os.unlink(temporary, dir_fd=directory_fd)
                removed = True
            except OSError:
                # If linked, the importer may already have seen the marker;
                # don't turn a cleanup issue into a false 'not released' claim.
                if not published:
                    raise
        for fd in reversed(opened):
            os.close(fd)
    return TestReleaseResult(lease_sequence=sequence, temporary_file_removed=removed,
                             retained_temporary_name=None if removed else temporary)


def publish_test_release(controller: DockerTestGuardController, *, signal_directory: str) -> TestReleaseResult:
    """Release one disposable importer only after a renewed, bound test lease."""
    if not isinstance(signal_directory, str):
        raise TestReleaseError("signal_directory_invalid")
    initial = _proof(controller)
    renewed = _wait_for_renewal(controller, initial)
    def final_proof(directory_fd: int) -> int:
        _verify_signal_mount(controller, signal_directory, directory_fd)
        return _proof(controller, minimum_sequence=renewed)
    return _publish_marker(signal_directory, final_proof)
