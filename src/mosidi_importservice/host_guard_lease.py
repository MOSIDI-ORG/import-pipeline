"""Independent, test-only host watchdog for controller leases.

No Docker socket is exposed to the importer. The watchdog is a separate host
process; its anonymous pipe carries only bounded lease/control JSON, never a
DSN or secret. It cannot provide crash-safe Apply without an external process
supervisor if the watchdog itself is killed.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys
import time
from typing import Any, Callable, Protocol

from .database_resource_guard import DatabaseServerSnapshot, HostDockerComposeProbe, validate_server_snapshot
from .database_guard_transport import HostProbeBackend, MAX_SAMPLE_AGE_SECONDS

MAX_LEASE_SECONDS = 30
MIN_LEASE_SECONDS = 7
MAX_LINE_BYTES = 4096
MAX_ACK_LINE_BYTES = 512
MAX_RENEW_ACK_SECONDS = 3.0
MAX_DOCKER_TIMEOUT_SECONDS = 5
MAX_CYCLE_AGE_NS = 1_000_000_000
# Allow time for probing and container attestation while retaining the
# original observation start when measuring sample age.
MAX_LEASE_SAMPLE_AGE_SECONDS = 4
MAX_STOP_ATTEMPTS = 3


class LeaseError(RuntimeError):
    """Safe lease error without command output or environment values."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _project(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"mosidi-test-[a-z0-9][a-z0-9_-]*", value):
        raise LeaseError("test_project_invalid")
    return value


def _full_id(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise LeaseError("container_id_invalid")
    return value


@dataclass(frozen=True)
class ContainerPin:
    container_id: str
    image_id: str
    project: str
    service: str

    def __post_init__(self) -> None:
        _full_id(self.container_id)
        if not isinstance(self.image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", self.image_id):
            raise LeaseError("image_id_invalid")
        _project(self.project)
        if not isinstance(self.service, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", self.service):
            raise LeaseError("compose_service_invalid")


@dataclass(frozen=True)
class ProcessIdentity:
    pid: int
    start_ticks: int
    boot_id: str


def read_process_identity(pid: int) -> ProcessIdentity | None:
    """Read PID start-time and boot ID, preventing PID-reuse acceptance."""
    if os.name != "posix" or isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    try:
        stat_line = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
        close = stat_line.rfind(")")
        fields = stat_line[close + 2:].split()  # starts at proc field 3
        ticks = int(fields[19])  # proc field 22: process starttime
        boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        if ticks <= 0 or not re.fullmatch(r"[0-9a-fA-F-]{36}", boot):
            return None
        return ProcessIdentity(pid, ticks, boot)
    except Exception:
        return None


class DockerControl(Protocol):
    def context_is_local(self) -> bool: ...
    def inspect(self, pin: ContainerPin) -> "ContainerState | None": ...
    def stop(self, pin: ContainerPin) -> bool: ...


@dataclass(frozen=True)
class ContainerState:
    container_id: str
    image_id: str
    project: str
    service: str
    running: bool


class LocalDockerControl:
    """Narrow local Docker CLI wrapper; no shell and no output logging."""

    def __init__(self, context: str, endpoint: str) -> None:
        if not isinstance(context, str) or not context or context.startswith("-"):
            raise LeaseError("docker_context_invalid")
        if not isinstance(endpoint, str) or not re.fullmatch(r"unix:///[^\s?]+", endpoint):
            raise LeaseError("docker_endpoint_not_local")
        self.context, self.endpoint = context, endpoint

    @staticmethod
    def _environment() -> dict[str, str]:
        # Deliberately omit DOCKER_HOST and DOCKER_CONTEXT overrides.
        return {key: os.environ[key] for key in ("PATH", "HOME", "DOCKER_CONFIG") if key in os.environ}

    def _run(self, *args: str) -> str:
        try:
            result = subprocess.run(["docker", "--host", self.endpoint, *args],
                                    capture_output=True, text=True, check=True,
                                    timeout=MAX_DOCKER_TIMEOUT_SECONDS, shell=False,
                                    env=self._environment())
            return result.stdout.strip()
        except Exception:
            raise LeaseError("docker_command_failed") from None

    def context_is_local(self) -> bool:
        try:
            result = subprocess.run(["docker", "context", "inspect", self.context,
                                     "--format", "{{.Endpoints.docker.Host}}"],
                                    capture_output=True, text=True, check=True,
                                    timeout=MAX_DOCKER_TIMEOUT_SECONDS, shell=False,
                                    env=self._environment())
            return result.stdout.strip() == self.endpoint
        except Exception:
            return False

    def inspect(self, pin: ContainerPin) -> ContainerState | None:
        template = ('{{.Id}}|{{.Image}}|{{.State.Running}}|'
                    '{{index .Config.Labels "com.docker.compose.project"}}|'
                    '{{index .Config.Labels "com.docker.compose.service"}}')
        try:
            fields = self._run("inspect", "--type", "container", "--format", template, pin.container_id).split("|")
            if len(fields) != 5 or fields[2] not in ("true", "false"):
                return None
            return ContainerState(fields[0], fields[1], fields[3], fields[4], fields[2] == "true")
        except Exception:
            return None

    def stop(self, pin: ContainerPin) -> bool:
        try:
            self._run("stop", "--time", "2", pin.container_id)
            return True
        except Exception:
            return False


@dataclass(frozen=True)
class StopReport:
    stopped: tuple[str, ...]
    already_stopped: tuple[str, ...]
    refused: tuple[str, ...]
    failed: tuple[str, ...]


class WatchdogCore:
    """Lease state machine, independently testable with fake process/Docker readers."""

    def __init__(self, *, project: str, importer: ContainerPin, database: ContainerPin,
                 parent: ProcessIdentity, docker: DockerControl,
                 process_reader: Callable[[int], ProcessIdentity | None] = read_process_identity,
                 lease_seconds: int = 10, now_ns: Callable[[], int] = time.monotonic_ns) -> None:
        self.project = _project(project)
        if (importer.project != self.project or database.project != self.project
                or importer.container_id == database.container_id):
            raise LeaseError("container_pins_invalid")
        if (not isinstance(parent, ProcessIdentity) or parent.pid <= 0 or parent.start_ticks <= 0
                or not re.fullmatch(r"[0-9a-fA-F-]{36}", parent.boot_id)
                or not callable(process_reader) or not callable(now_ns)
                or isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int)
                or not MIN_LEASE_SECONDS <= lease_seconds <= MAX_LEASE_SECONDS):
            raise LeaseError("lease_configuration_invalid")
        self.importer, self.database = importer, database
        self.parent, self.docker, self.process_reader = parent, docker, process_reader
        self.lease_ns, self.now_ns = lease_seconds * 1_000_000_000, now_ns
        self.started_ns = now_ns()
        self.last_renewal_ns: int | None = None
        self.last_cycle_ns: int | None = None
        self.last_sequence = 0
        self.finished = False
        self.clean = False
        self.trigger: str | None = None
        self.stop_report: StopReport | None = None
        self.stop_attempts = 0

    def _parent_is_same(self) -> bool:
        try:
            return self.process_reader(self.parent.pid) == self.parent
        except Exception:
            return False

    def accept_message(self, message: Any, *, received_ns: int | None = None) -> bool:
        now = received_ns if received_ns is not None else self.now_ns()
        if not isinstance(message, dict) or message.get("parent") != {
                "pid": self.parent.pid, "start_ticks": self.parent.start_ticks, "boot_id": self.parent.boot_id}:
            return False
        if not self._parent_is_same():
            return False
        kind = message.get("kind")
        if kind == "renew":
            expected = {"kind", "parent", "sequence", "cycle_ns", "successful",
                        "database_container_id", "database_image_id", "project", "service"}
            if set(message) != expected:
                return False
            seq, cycle = message["sequence"], message["cycle_ns"]
            if (message["successful"] is not True or isinstance(seq, bool) or not isinstance(seq, int)
                    or seq != self.last_sequence + 1 or isinstance(cycle, bool) or not isinstance(cycle, int)
                    or message["database_container_id"] != self.database.container_id
                    or message["database_image_id"] != self.database.image_id
                    or message["project"] != self.project or message["service"] != self.database.service
                    or cycle > now or now - cycle > MAX_CYCLE_AGE_NS
                    or (self.last_cycle_ns is not None and cycle <= self.last_cycle_ns)):
                return False
            self.last_sequence, self.last_cycle_ns, self.last_renewal_ns = seq, cycle, now
            return True
        if kind == "shutdown":
            if (set(message) != {"kind", "parent", "sequence"}
                    or message["sequence"] != self.last_sequence
                    or self.last_renewal_ns is None or now - self.last_renewal_ns > self.lease_ns):
                return False
            if not self._both_exactly_stopped():
                return False
            self.clean = self.finished = True
            return True
        return False

    def pipe_closed(self) -> None:
        if not self.finished:
            self._stop_exact("parent_pipe_closed")

    def tick(self, *, now_ns: int | None = None) -> str:
        if self.finished:
            return "clean" if self.clean else "stopped"
        now = now_ns if now_ns is not None else self.now_ns()
        if not self._parent_is_same():
            self._stop_exact("parent_identity_lost")
        elif self.last_renewal_ns is None:
            if now - self.started_ns >= self.lease_ns:
                self._stop_exact("initial_lease_expired")
        elif now - self.last_renewal_ns >= self.lease_ns:
            self._stop_exact("lease_expired")
        return "clean" if self.clean else "stopped" if self.finished else "active"

    def _stop_exact(self, reason: str) -> None:
        self.stop_attempts += 1
        stopped: list[str] = []
        already: list[str] = []
        refused: list[str] = []
        failed: list[str] = []
        if not self.docker.context_is_local():
            refused.extend((self.importer.container_id, self.database.container_id))
        else:
            # Stop PostgreSQL first to terminate a long-running SQL statement,
            # then stop the importer. Each pin is independently verified.
            for pin in (self.database, self.importer):
                state = self.docker.inspect(pin)
                if (state is None or state.container_id != pin.container_id or state.image_id != pin.image_id
                        or state.project != pin.project or state.service != pin.service):
                    refused.append(pin.container_id)
                elif not state.running:
                    already.append(pin.container_id)
                else:
                    if self.docker.stop(pin):
                        verified = self.docker.inspect(pin)
                        if (verified is not None and verified.container_id == pin.container_id
                                and verified.image_id == pin.image_id and verified.project == pin.project
                                and verified.service == pin.service and not verified.running):
                            stopped.append(pin.container_id)
                        else:
                            failed.append(pin.container_id)
                    else:
                        failed.append(pin.container_id)
        self.trigger = reason
        self.stop_report = StopReport(tuple(stopped), tuple(already), tuple(refused), tuple(failed))
        self.finished = not failed or self.stop_attempts >= MAX_STOP_ATTEMPTS

    def _both_exactly_stopped(self) -> bool:
        if not self.docker.context_is_local():
            return False
        for pin in (self.importer, self.database):
            state = self.docker.inspect(pin)
            if (state is None or state.container_id != pin.container_id or state.image_id != pin.image_id
                    or state.project != pin.project or state.service != pin.service or state.running):
                return False
        return True


class HostLeaseWatchdog:
    """Controller-side launcher/lease-renewer for a separate watchdog process."""

    def __init__(self, *, project: str, importer: ContainerPin, database: ContainerPin,
                 docker_context: str, docker_endpoint: str, lease_seconds: int = 10,
                 process_reader: Callable[[int], ProcessIdentity | None] = read_process_identity) -> None:
        self.project = _project(project)
        if importer.project != self.project or database.project != self.project:
            raise LeaseError("container_pins_invalid")
        if not isinstance(docker_context, str) or not docker_context or docker_context.startswith("-"):
            raise LeaseError("docker_context_invalid")
        if not isinstance(docker_endpoint, str) or not re.fullmatch(r"unix:///[^\s?]+", docker_endpoint):
            raise LeaseError("docker_endpoint_not_local")
        if not MIN_LEASE_SECONDS <= lease_seconds <= MAX_LEASE_SECONDS:
            raise LeaseError("lease_configuration_invalid")
        self.importer, self.database, self.context, self.endpoint = importer, database, docker_context, docker_endpoint
        self.lease_seconds = lease_seconds
        self.process_reader = process_reader
        self.parent = process_reader(os.getpid())
        if self.parent is None or self.parent.pid != os.getpid():
            raise LeaseError("parent_process_identity_unavailable")
        self._process: subprocess.Popen | None = None
        self._sequence = 0

    def start(self) -> None:
        if os.name != "posix":
            raise LeaseError("independent_watchdog_requires_linux")
        if self._process is not None:
            raise LeaseError("watchdog_already_started")
        args = [sys.executable, "-m", "mosidi_importservice.host_guard_lease", "--worker",
                "--project", self.project, "--context", self.context, "--docker-endpoint", self.endpoint,
                "--import-id", self.importer.container_id, "--import-image", self.importer.image_id,
                "--import-service", self.importer.service,
                "--db-id", self.database.container_id, "--db-image", self.database.image_id,
                "--db-service", self.database.service, "--lease-seconds", str(self.lease_seconds),
                "--parent-pid", str(self.parent.pid), "--parent-start", str(self.parent.start_ticks),
                "--boot-id", self.parent.boot_id]
        safe_env = {key: os.environ[key] for key in ("PATH", "HOME", "PYTHONPATH", "DOCKER_CONFIG")
                    if key in os.environ}
        try:
            proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.DEVNULL, text=True, bufsize=1,
                                    close_fds=True, start_new_session=True, shell=False, env=safe_env)
            if proc.poll() is not None or proc.stdin is None:
                raise LeaseError("watchdog_start_failed")
            if proc.stdout is None:
                proc.terminate()
                raise LeaseError("watchdog_start_failed")
            ready, _, _ = select.select([proc.stdout], [], [], MAX_DOCKER_TIMEOUT_SECONDS)
            if not ready or proc.stdout.readline() != "READY\n":
                proc.terminate()
                proc.wait(timeout=MAX_DOCKER_TIMEOUT_SECONDS)
                raise LeaseError("watchdog_start_failed")
            self._process = proc
        except Exception:
            if "proc" in locals() and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=MAX_DOCKER_TIMEOUT_SECONDS)
                except Exception:
                    pass
            raise LeaseError("watchdog_start_failed") from None

    def renew_after_success(self, backend: HostProbeBackend,
                            verify_target: Callable[[ContainerPin], bool]) -> DatabaseServerSnapshot:
        if type(backend) is not HostProbeBackend or not callable(verify_target):
            raise LeaseError("successful_cycle_verifier_required")
        proc = self._process
        if proc is None or proc.poll() is not None or proc.stdin is None:
            raise LeaseError("watchdog_not_running")
        if self.process_reader(self.parent.pid) != self.parent:
            raise LeaseError("parent_process_identity_changed")
        try:
            snapshot = backend.sample()
            validate_server_snapshot(snapshot, backend.expected_connection,
                                     maximum_age_seconds=MAX_LEASE_SAMPLE_AGE_SECONDS)
            ident = snapshot.identity
            if (ident.container_id != self.database.container_id or ident.image_id != self.database.image_id
                    or ident.compose_project != self.project or ident.compose_service != self.database.service):
                raise LeaseError("successful_cycle_target_mismatch")
            for pin in (self.importer, self.database):
                if verify_target(pin) is not True:
                    raise LeaseError("successful_cycle_target_mismatch")
            # Target attestation can take time; do not renew from an aged sample.
            validate_server_snapshot(snapshot, backend.expected_connection,
                                     maximum_age_seconds=MAX_LEASE_SAMPLE_AGE_SECONDS)
            if (snapshot.identity.container_id != self.database.container_id
                    or snapshot.identity.image_id != self.database.image_id
                    or snapshot.identity.compose_project != self.project
                    or snapshot.identity.compose_service != self.database.service):
                raise LeaseError("successful_cycle_target_mismatch")
            if proc.poll() is not None:
                raise LeaseError("watchdog_not_running")
            self._sequence += 1
            message = {"kind": "renew", "parent": {"pid": self.parent.pid,
                       "start_ticks": self.parent.start_ticks, "boot_id": self.parent.boot_id},
                       "sequence": self._sequence, "cycle_ns": time.monotonic_ns(), "successful": True,
                       "database_container_id": ident.container_id, "database_image_id": ident.image_id,
                       "project": ident.compose_project, "service": ident.compose_service}
            payload = json.dumps(message, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"
            if len(payload) > MAX_LINE_BYTES:
                raise LeaseError("lease_message_invalid")
            proc.stdin.buffer.write(payload)
            proc.stdin.flush()
            self._await_renewal_ack(proc, self._sequence)
            return snapshot
        except LeaseError:
            raise
        except Exception:
            raise LeaseError("lease_renewal_failed") from None

    @staticmethod
    def _await_renewal_ack(proc: subprocess.Popen, sequence: int) -> None:
        """Require a bounded, exact acknowledgement from the independent worker."""
        if proc.stdout is None or proc.poll() is not None:
            raise LeaseError("watchdog_not_running")
        try:
            ready, _, _ = select.select([proc.stdout], [], [], MAX_RENEW_ACK_SECONDS)
        except Exception:
            raise LeaseError("watchdog_ack_invalid") from None
        if not ready:
            raise LeaseError("watchdog_ack_timeout")
        if proc.poll() is not None:
            raise LeaseError("watchdog_not_running")
        try:
            # Read directly from the selected pipe descriptor: readline() on the
            # text wrapper could block past the timeout after a partial response.
            line = os.read(proc.stdout.fileno(), MAX_ACK_LINE_BYTES + 1)
        except Exception:
            raise LeaseError("watchdog_ack_invalid") from None
        if not line:
            raise LeaseError("watchdog_ack_eof")
        if len(line) > MAX_ACK_LINE_BYTES or not line.endswith(b"\n"):
            raise LeaseError("watchdog_ack_invalid")
        try:
            ack = json.loads(line.decode("ascii"))
        except Exception:
            raise LeaseError("watchdog_ack_invalid") from None
        if not isinstance(ack, dict) or set(ack) != {"kind", "sequence", "accepted"}:
            raise LeaseError("watchdog_ack_invalid")
        if ack["kind"] != "ack" or isinstance(ack["sequence"], bool) or not isinstance(ack["sequence"], int):
            raise LeaseError("watchdog_ack_invalid")
        if ack["sequence"] != sequence:
            raise LeaseError("watchdog_ack_sequence_mismatch")
        if ack["accepted"] is not True:
            raise LeaseError("watchdog_renewal_rejected")
        if proc.poll() is not None:
            raise LeaseError("watchdog_not_running")

    def close_cleanly(self) -> None:
        proc = self._process
        if proc is None:
            return
        try:
            if proc.poll() is not None or proc.stdin is None:
                raise LeaseError("watchdog_clean_shutdown_unconfirmed")
            message = {"kind": "shutdown", "parent": {"pid": self.parent.pid,
                       "start_ticks": self.parent.start_ticks, "boot_id": self.parent.boot_id},
                       "sequence": self._sequence}
            proc.stdin.write(json.dumps(message, separators=(",", ":")) + "\n")
            proc.stdin.flush()
            proc.stdin.close()
            result = proc.wait(timeout=MAX_DOCKER_TIMEOUT_SECONDS + 1)
            if result != 0:
                raise LeaseError("watchdog_clean_shutdown_unconfirmed")
        except Exception:
            raise LeaseError("watchdog_clean_shutdown_unconfirmed") from None
        self._process = None


def _worker_loop(core: WatchdogCore, input_fd: int = 0, output=None) -> int:
    """Bounded pipe loop. EOF is an abrupt parent death and triggers pin checks."""
    if output is not None:
        output.write("READY\n")
        output.flush()
    buffer = bytearray()
    while True:
        status = core.tick()
        if status != "active":
            return 0 if status == "clean" else 2
        try:
            ready, _, _ = select.select([input_fd], [], [], 0.25)
            if ready:
                chunk = os.read(input_fd, 1024)
                if not chunk:
                    core.pipe_closed()
                    while not core.finished:
                        time.sleep(0.25)
                        core.tick()
                    return 2
                buffer.extend(chunk)
                if len(buffer) > MAX_LINE_BYTES:
                    buffer.clear()  # malformed data cannot renew; lease still expires
                    continue
                while b"\n" in buffer:
                    line, _, rest = buffer.partition(b"\n")
                    buffer = bytearray(rest)
                    if not line or len(line) > MAX_LINE_BYTES:
                        continue
                    try:
                        message = json.loads(line.decode("ascii"))
                    except Exception:
                        continue
                    accepted = core.accept_message(message)
                    if (isinstance(message, dict) and message.get("kind") == "renew"
                            and output is not None):
                        ack = {"kind": "ack", "sequence": message.get("sequence"),
                               "accepted": accepted}
                        response = json.dumps(ack, separators=(",", ":"), ensure_ascii=True) + "\n"
                        if len(response.encode("ascii")) <= MAX_ACK_LINE_BYTES:
                            output.write(response)
                            output.flush()
        except Exception:
            # Keep ticking on transient reads; no invalid input renews a lease.
            pass


def _parse_args(argv: list[str] | None = None):
    import argparse
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--worker", action="store_true")
    for name in ("project", "context", "docker-endpoint", "import-id", "import-image", "import-service",
                 "db-id", "db-image", "db-service", "boot-id"):
        parser.add_argument("--" + name, required=True)
    for name in ("lease-seconds", "parent-pid", "parent-start"):
        parser.add_argument("--" + name, required=True, type=int)
    return parser.parse_args(argv)


def _main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if not args.worker:
        return 2
    parent = ProcessIdentity(args.parent_pid, args.parent_start, args.boot_id)
    docker = LocalDockerControl(args.context, args.docker_endpoint)
    core = WatchdogCore(
        project=args.project,
        importer=ContainerPin(args.import_id, args.import_image, args.project, args.import_service),
        database=ContainerPin(args.db_id, args.db_image, args.project, args.db_service),
        parent=parent, docker=docker, lease_seconds=args.lease_seconds,
    )
    if not docker.context_is_local() or not core._parent_is_same():
        return 3
    return _worker_loop(core, output=sys.stdout)


if __name__ == "__main__":
    raise SystemExit(_main())
