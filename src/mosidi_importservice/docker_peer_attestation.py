"""Fail-closed host-side verification of a Unix-socket peer's Docker identity.

Configure :class:`DockerPeerAttestor` with immutable pins and pass its bound
``verify_peer`` method to the guard socket as
``verify_peer(PeerCredentials, project, import_container_id) -> bool``. The
default adapter uses only read-only Docker context/inspect commands and never
asks Docker for container environment values. Any uncertainty returns False.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import time
from typing import Callable, Protocol, Sequence

from .database_guard_transport import PeerCredentials


@dataclass(frozen=True)
class ContainerIdentity:
    container_id: str
    image_id: str
    running: bool
    init_pid: int
    project: str
    service: str
    context_endpoint: str


@dataclass(frozen=True)
class DockerContextPin:
    name: str
    endpoint: str


class DockerInspector(Protocol):
    def open_context(self) -> DockerContextPin: ...
    def inspect(self, container_id: str, context: DockerContextPin) -> ContainerIdentity: ...
    def context_still_pinned(self, context: DockerContextPin) -> bool: ...


class ProcReader(Protocol):
    def read(self, pid: int, name: str) -> str: ...


class LinuxProcReader:
    """Read only the three identity files needed from the host procfs."""

    _ALLOWED = frozenset({"cgroup", "status", "stat"})

    def __init__(self, proc_root: Path = Path("/proc")) -> None:
        self._root = proc_root

    def read(self, pid: int, name: str) -> str:
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0 or name not in self._ALLOWED:
            raise ValueError("Invalid proc identity request")
        return (self._root / str(pid) / name).read_text(encoding="ascii")


class DockerCliInspector:
    """Read selected Docker metadata through a local CLI context, without a shell."""

    def __init__(self, *, runner: Callable[[Sequence[str]], str] | None = None) -> None:
        self._runner = runner or self._run

    @staticmethod
    def _run(argv: Sequence[str]) -> str:
        # Docker context selection is explicit below. Remove host overrides so
        # inspect cannot silently target an endpoint different from that context.
        env = os.environ.copy()
        for key in ("DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH",
                    "DOCKER_API_VERSION"):
            env.pop(key, None)
        result = subprocess.run(
            list(argv), check=True, capture_output=True, text=True, timeout=0.55,
            shell=False, env=env,
        )
        return result.stdout.strip()

    def open_context(self) -> DockerContextPin:
        name = self._runner(("docker", "context", "show")).strip()
        if not name or not re.fullmatch(r"[A-Za-z0-9_.-]+", name) or name.startswith("-"):
            raise ValueError("Docker context name is invalid")
        return DockerContextPin(name, self._endpoint(name))

    def _endpoint(self, name: str) -> str:
        endpoint = self._runner(("docker", "--context", name, "context", "inspect", name,
                                 "--format", "{{.Endpoints.docker.Host}}"))
        endpoint = endpoint.strip().strip('"')
        # The attester runs on the Linux host. Named pipes, TCP, SSH, abstract
        # sockets and relative paths are deliberately not accepted.
        if not endpoint.startswith("unix:///") or "\x00" in endpoint or "/../" in endpoint:
            raise ValueError("Docker context is not a local Unix socket")
        return endpoint

    @staticmethod
    def _decode_identity(output: str, endpoint: str) -> ContainerIdentity:
        decoder = json.JSONDecoder()
        values: list[object] = []
        offset = 0
        for _ in range(6):
            while offset < len(output) and output[offset].isspace():
                offset += 1
            value, offset = decoder.raw_decode(output, offset)
            values.append(value)
        if output[offset:].strip():
            raise ValueError("Unexpected Docker inspect output")
        container_id, image_id, running, init_pid, project, service = values
        if (not isinstance(container_id, str) or not isinstance(image_id, str)
                or not isinstance(running, bool) or isinstance(init_pid, bool) or not isinstance(init_pid, int)
                or not isinstance(project, str) or not isinstance(service, str)):
            raise ValueError("Docker inspect identity fields are malformed")
        return ContainerIdentity(container_id, image_id, running, init_pid, project, service, endpoint)

    def inspect(self, container_id: str, context: DockerContextPin) -> ContainerIdentity:
        if not re.fullmatch(r"[0-9a-f]{64}", container_id or ""):
            raise ValueError("Container ID pin is not full length")
        if (not isinstance(context, DockerContextPin)
                or not re.fullmatch(r"[A-Za-z0-9_.-]+", context.name)
                or not context.endpoint.startswith("unix:///")):
            raise ValueError("Docker context pin is invalid")
        selected = ('{{json .Id}} {{json .Image}} {{json .State.Running}} {{json .State.Pid}} '
                    '{{json (index .Config.Labels "com.docker.compose.project")}} '
                    '{{json (index .Config.Labels "com.docker.compose.service")}}')
        # Use the exact local endpoint captured from the active context. This
        # keeps both inspections bound to one endpoint even if context selection
        # changes while procfs is being read.
        output = self._runner(("docker", "--host", context.endpoint, "inspect", "--type", "container",
                               "--format", selected, container_id))
        return self._decode_identity(output, context.endpoint)

    def context_still_pinned(self, context: DockerContextPin) -> bool:
        try:
            return self._endpoint(context.name) == context.endpoint
        except Exception:
            return False


@dataclass(frozen=True, init=False)
class DockerPeerAttestor:
    """Callable peer verifier bound to one exact disposable importer container."""

    _project: str
    _container_id: str
    _image_id: str
    _service: str
    _uid: int
    _docker: DockerInspector
    _proc: ProcReader
    _maximum_check_seconds: float

    def __init__(self, *, expected_project: str, expected_container_id: str,
                 expected_image_id: str, expected_service: str, expected_uid: int,
                 docker: DockerInspector | None = None, proc: ProcReader | None = None,
                 maximum_check_seconds: float = 3.0) -> None:
        if (not isinstance(expected_project, str)
                or not re.fullmatch(r"mosidi-test-[a-z0-9][a-z0-9_-]*", expected_project)
                or not isinstance(expected_container_id, str)
                or not re.fullmatch(r"[0-9a-f]{64}", expected_container_id)
                or not isinstance(expected_image_id, str)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", expected_image_id)
                or not isinstance(expected_service, str)
                or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", expected_service)
                or isinstance(expected_uid, bool) or not isinstance(expected_uid, int) or expected_uid < 0
                or isinstance(maximum_check_seconds, bool)
                or not isinstance(maximum_check_seconds, (int, float)) or maximum_check_seconds <= 0):
            raise ValueError("Explicit valid Docker and UID pins are required")
        object.__setattr__(self, "_project", expected_project)
        object.__setattr__(self, "_container_id", expected_container_id)
        object.__setattr__(self, "_image_id", expected_image_id)
        object.__setattr__(self, "_service", expected_service)
        object.__setattr__(self, "_uid", expected_uid)
        object.__setattr__(self, "_docker", docker or DockerCliInspector())
        object.__setattr__(self, "_proc", proc or LinuxProcReader())
        object.__setattr__(self, "_maximum_check_seconds", float(maximum_check_seconds))

    def __call__(self, credentials: PeerCredentials, project: str, import_container_id: str) -> bool:
        return self.verify_peer(credentials, project, import_container_id)

    def verify_peer(self, credentials: PeerCredentials, project: str, import_container_id: str) -> bool:
        """Return True only for the pinned live container's expected-UID peer."""
        started = time.monotonic()
        try:
            if (not isinstance(credentials, PeerCredentials)
                    or isinstance(credentials.pid, bool) or not isinstance(credentials.pid, int)
                    or credentials.pid <= 0
                    or isinstance(credentials.uid, bool) or not isinstance(credentials.uid, int)
                    or credentials.uid != self._uid
                    or isinstance(credentials.gid, bool) or not isinstance(credentials.gid, int)
                    or credentials.gid < 0
                    or project != self._project or import_container_id != self._container_id):
                return False

            context = self._docker.open_context()
            if not isinstance(context, DockerContextPin) or not context.endpoint.startswith("unix:///"):
                return False
            identity_before = self._docker.inspect(self._container_id, context)
            if not self._matches_container(identity_before):
                return False

            peer_start = self._process_start(credentials.pid)
            init_start = self._process_start(identity_before.init_pid)
            if not self._uid_status_matches(credentials.pid):
                return False
            peer_cgroup = self._normalize_cgroups(self._proc.read(credentials.pid, "cgroup"))
            init_cgroup = self._normalize_cgroups(self._proc.read(identity_before.init_pid, "cgroup"))
            if (not peer_cgroup or peer_cgroup != init_cgroup
                    or self._container_ids("\n".join(peer_cgroup)) != {self._container_id}):
                return False

            # Detect PID reuse while procfs evidence was being collected.
            if (self._process_start(credentials.pid) != peer_start
                    or self._process_start(identity_before.init_pid) != init_start):
                return False
            identity_after = self._docker.inspect(self._container_id, context)
            if not self._docker.context_still_pinned(context):
                return False
            if not self._matches_container(identity_after) or identity_after != identity_before:
                return False
            return time.monotonic() - started <= self._maximum_check_seconds
        except Exception:
            return False

    def _matches_container(self, value: ContainerIdentity) -> bool:
        return (isinstance(value, ContainerIdentity)
                and value.container_id == self._container_id
                and value.image_id == self._image_id
                and value.running is True
                and isinstance(value.init_pid, int) and not isinstance(value.init_pid, bool)
                and value.init_pid > 0
                and value.project == self._project
                and value.service == self._service
                and value.context_endpoint.startswith("unix:///"))

    def _process_start(self, pid: int) -> str:
        # /proc/PID/stat's field 2 is parenthesized and may contain spaces.
        stat = self._proc.read(pid, "stat")
        close = stat.rfind(")")
        if close < 0:
            raise ValueError("Malformed proc stat")
        fields = stat[close + 1:].split()
        # fields[0] is field 3 (state), so index 19 is field 22 (starttime).
        if len(fields) <= 19 or not fields[19].isdigit():
            raise ValueError("Malformed proc start time")
        return fields[19]

    def _uid_status_matches(self, pid: int) -> bool:
        for line in self._proc.read(pid, "status").splitlines():
            if line.startswith("Uid:"):
                values = line.split()[1:]
                return len(values) == 4 and all(value.isdigit() and int(value) == self._uid for value in values)
        return False

    @staticmethod
    def _normalize_cgroups(cgroup_text: str) -> tuple[str, ...]:
        if not isinstance(cgroup_text, str) or not cgroup_text.strip():
            return ()
        lines: list[str] = []
        for line in cgroup_text.splitlines():
            parts = line.split(":", 2)
            if len(parts) != 3 or not parts[0].isdigit() or not parts[2].startswith("/"):
                return ()
            lines.append(line)
        return tuple(sorted(lines))

    @staticmethod
    def _container_ids(cgroup_text: str) -> set[str]:
        if not isinstance(cgroup_text, str) or not cgroup_text.strip():
            return set()
        ids: set[str] = set()
        for line in cgroup_text.splitlines():
            parts = line.split(":", 2)
            if len(parts) != 3 or not parts[2].startswith("/"):
                return set()
            ids.update(re.findall(r"(?<![0-9a-f])([0-9a-f]{64})(?![0-9a-f])", parts[2]))
        return ids


def verify_peer(credentials: PeerCredentials, project: str, import_container_id: str,
                *, attestor: DockerPeerAttestor) -> bool:
    """Adapter for transports that accept a three-argument callback object."""
    try:
        return bool(attestor.verify_peer(credentials, project, import_container_id))
    except Exception:
        return False
