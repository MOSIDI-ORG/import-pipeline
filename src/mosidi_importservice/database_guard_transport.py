"""Test-only host/importer transport for PostgreSQL resource evidence.

This module does not mount or access the Docker socket. Host and importer must
be given the same protected test key out of band and a deliberately mounted
private Unix socket. A separate exact, lease-bound adapter is allowlisted for
explicitly pinned test targets; this transport is not enabled for production.

The monitor runs in the host service process. A process-level crash can leave
an already-running SQL statement alive; production use therefore requires an
external supervisor/lease that stops the exact test importer and DB container
if this service dies. This module alone cannot guarantee crash-safe Apply.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import stat
import struct
import threading
import time
from typing import Any, Callable

from .database_resource_guard import (
    DatabaseConnectionIdentity, DatabaseResourceGuardError, DatabaseServerProbe,
    DatabaseServerSnapshot, HostDockerComposeProbe, ResourceLimits,
    ServerFilesystemSample, DatabaseServerIdentity, validate_server_snapshot,
)

PROTOCOL_VERSION = 1
MAX_FRAME_BYTES = 64 * 1024
MAX_TIMEOUT_SECONDS = 3.0
MAX_SAMPLE_AGE_SECONDS = 30
_MAX_CHALLENGE_AGE = 5.0
DIAGNOSTIC_CAUSE_CODES = frozenset({
    "independent_monitor_failed", "host_memory_below_reserve",
    "host_memory_probe_unavailable", "database_target_pin_mismatch",
    "database_storage_below_reserve", "database_client_address_unverified",
    "database_docker_context_unverified", "database_docker_identity_invalid",
    "database_docker_identity_mismatch", "database_docker_network_invalid",
    "database_docker_unavailable", "database_docker_volume_invalid",
    "database_filesystem_sample_invalid", "database_mount_evidence_missing",
    "database_path_coverage_incomplete", "database_path_unverified",
    "database_permanent_tablespace_unverified", "database_probe_configuration_invalid",
    "database_server_identity_invalid", "database_server_identity_mismatch",
    "database_server_probe_invalid", "database_server_probe_unavailable",
    "database_server_sample_stale", "database_sql_probe_failed",
    "database_system_identifier_invalid", "database_system_identifier_mismatch",
    "database_temp_tablespace_unverified", "connection_identity_unavailable",
    "import_connection_changed", "local_storage_below_reserve",
    "local_storage_unavailable", "resource_limits_invalid", "stage_paths_missing",
    "host_probe_failed", "protocol_snapshot_invalid",
})


class GuardTransportError(RuntimeError):
    """Safe transport error; messages never contain secrets or DSNs."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class PeerCredentials:
    pid: int
    uid: int
    gid: int


@dataclass(frozen=True)
class LeaseBinding:
    project: str
    importer_container_id: str
    database_container_id: str
    database_image_id: str
    database_service: str


MAX_LEASE_PROOF_AGE_SECONDS = 7.0


def _key(value: bytes) -> bytes:
    if not isinstance(value, bytes) or len(value) < 32:
        raise GuardTransportError("test_secret_invalid")
    return value


def _project(value: str) -> str:
    import re
    if not isinstance(value, str) or not re.fullmatch(r"mosidi-test-[a-z0-9][a-z0-9_-]*", value):
        raise GuardTransportError("test_project_invalid")
    return value


def _container_id(value: str) -> str:
    import re
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise GuardTransportError("test_container_pin_invalid")
    return value


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                          allow_nan=False).encode("ascii")
    except Exception:
        raise GuardTransportError("protocol_data_invalid") from None


def _send_frame(sock: socket.socket, value: Any) -> None:
    payload = _canonical(value)
    if not payload or len(payload) > MAX_FRAME_BYTES:
        raise GuardTransportError("protocol_frame_invalid")
    sock.sendall(struct.pack("!I", len(payload)) + payload)


def _read_exact(sock: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        part = sock.recv(size - len(chunks))
        if not part:
            raise GuardTransportError("protocol_eof")
        chunks.extend(part)
    return bytes(chunks)


def _read_frame(sock: socket.socket) -> dict[str, Any]:
    size = struct.unpack("!I", _read_exact(sock, 4))[0]
    if size < 2 or size > MAX_FRAME_BYTES:
        raise GuardTransportError("protocol_frame_invalid")
    try:
        value = json.loads(_read_exact(sock, size))
    except Exception:
        raise GuardTransportError("protocol_json_invalid") from None
    if not isinstance(value, dict):
        raise GuardTransportError("protocol_json_invalid")
    return value


def _identity_dict(value: DatabaseConnectionIdentity) -> dict[str, Any]:
    return {"host": value.host, "port": value.port, "database": value.database,
            "role": value.role, "hostaddr": value.hostaddr}


def _snapshot_dict(value: DatabaseServerSnapshot) -> dict[str, Any]:
    ident = value.identity
    return {
        "observed_at": value.observed_at.isoformat(), "measurement_source": value.measurement_source,
        "identity": {
            "connection": _identity_dict(ident.connection), "system_identifier": ident.system_identifier,
            "server_address": ident.server_address, "server_port": ident.server_port,
            "compose_project": ident.compose_project, "compose_service": ident.compose_service,
            "container_id": ident.container_id, "image_id": ident.image_id,
            "data_directory": ident.data_directory, "wal_directory": ident.wal_directory,
            "temp_tablespaces": list(ident.temp_tablespaces),
            "temp_tablespace_paths": dict(ident.temp_tablespace_paths),
            "registered_tablespaces": list(ident.registered_tablespaces),
            "permanent_tablespace_paths": dict(ident.permanent_tablespace_paths),
        },
        "filesystems": [{
            "mount_id": x.mount_id, "device_id": x.device_id, "filesystem_type": x.filesystem_type,
            "total_bytes": x.total_bytes, "used_bytes": x.used_bytes,
            "available_bytes": x.available_bytes, "area_paths": dict(x.area_paths),
        } for x in value.filesystems],
    }


def _snapshot_from_dict(value: Any) -> DatabaseServerSnapshot:
    try:
        if set(value) != {"observed_at", "measurement_source", "identity", "filesystems"}:
            raise ValueError
        i = value["identity"]
        if set(i) != {"connection", "system_identifier", "server_address", "server_port", "compose_project",
                      "compose_service", "container_id", "image_id", "data_directory", "wal_directory",
                      "temp_tablespaces", "temp_tablespace_paths", "registered_tablespaces",
                      "permanent_tablespace_paths"}:
            raise ValueError
        c = i["connection"]
        conn = DatabaseConnectionIdentity(c["host"], c["port"], c["database"], c["role"], c["hostaddr"])
        ident = DatabaseServerIdentity(
            connection=conn, system_identifier=i["system_identifier"], server_address=i["server_address"],
            server_port=i["server_port"], compose_project=i["compose_project"], compose_service=i["compose_service"],
            container_id=i["container_id"], image_id=i["image_id"], data_directory=i["data_directory"],
            wal_directory=i["wal_directory"], temp_tablespaces=tuple(i["temp_tablespaces"]),
            temp_tablespace_paths=i["temp_tablespace_paths"],
            registered_tablespaces=tuple(i["registered_tablespaces"]),
            permanent_tablespace_paths=i["permanent_tablespace_paths"],
        )
        filesystems = tuple(ServerFilesystemSample(
            mount_id=x["mount_id"], device_id=x["device_id"], filesystem_type=x["filesystem_type"],
            total_bytes=x["total_bytes"], used_bytes=x["used_bytes"], available_bytes=x["available_bytes"],
            area_paths=x["area_paths"],
        ) for x in value["filesystems"])
        observed = datetime.fromisoformat(value["observed_at"])
        return DatabaseServerSnapshot(ident, observed, filesystems, value["measurement_source"])
    except Exception:
        raise GuardTransportError("protocol_snapshot_invalid") from None


class HostProbeBackend:
    """Serializes access to the exact host probe and exposes only validated snapshots."""

    def __init__(self, *, probe: HostDockerComposeProbe, expected_connection: DatabaseConnectionIdentity,
                 limits: ResourceLimits, minimum_host_memory_available_bytes: int,
                 host_memory_reader: Callable[[], int] | None = None,
                 diagnostic_callback: Callable[[str], None] | None = None,
                 maximum_age_seconds: int = MAX_SAMPLE_AGE_SECONDS) -> None:
        if type(probe) is not HostDockerComposeProbe:
            raise GuardTransportError("host_probe_type_invalid")
        if (not isinstance(limits, ResourceLimits)
                or isinstance(minimum_host_memory_available_bytes, bool)
                or not isinstance(minimum_host_memory_available_bytes, int)
                or minimum_host_memory_available_bytes <= 0
                or isinstance(maximum_age_seconds, bool) or not isinstance(maximum_age_seconds, int)
                or not 1 <= maximum_age_seconds <= MAX_SAMPLE_AGE_SECONDS):
            raise GuardTransportError("resource_limits_invalid")
        if host_memory_reader is not None and not callable(host_memory_reader):
            raise GuardTransportError("host_memory_probe_invalid")
        if diagnostic_callback is not None and not callable(diagnostic_callback):
            raise GuardTransportError("host_memory_probe_invalid")
        self.probe, self.expected_connection, self.limits = probe, expected_connection, limits
        self.maximum_age_seconds = min(maximum_age_seconds, MAX_SAMPLE_AGE_SECONDS)
        self.minimum_host_memory_available_bytes = minimum_host_memory_available_bytes
        self.host_memory_reader = host_memory_reader or read_host_mem_available_bytes
        self.diagnostic_callback = diagnostic_callback
        self.lock = threading.Lock()
        self.monitor_failure: str | None = None
        self.monitor_ready = False
        self.monitor_binding: tuple[str, str] | None = None
        self.monitor_alive_check: Callable[[], bool] | None = None

    def _emit_diagnostic(self, code: object) -> None:
        callback = self.diagnostic_callback
        if callback is None:
            return
        safe_code = code if type(code) is str and code in DIAGNOSTIC_CAUSE_CODES else "host_probe_failed"

        def invoke() -> None:
            try:
                callback(safe_code)
            except Exception:
                pass

        try:
            threading.Thread(target=invoke, name="mosidi-guard-cause-callback", daemon=True).start()
        except Exception:
            pass

    def sample(self) -> DatabaseServerSnapshot:
        with self.lock:
            if self.monitor_failure:
                self._emit_diagnostic("independent_monitor_failed")
                raise GuardTransportError("independent_monitor_failed")
            try:
                if self.host_memory_reader() < self.minimum_host_memory_available_bytes:
                    raise GuardTransportError("host_memory_below_reserve")
                result = self.probe.sample(self.expected_connection)
                validate_server_snapshot(result, self.expected_connection,
                                         maximum_age_seconds=self.maximum_age_seconds)
                ident = result.identity
                if (ident.compose_project != self.probe.project
                        or ident.compose_service != self.probe.service
                        or ident.container_id != self.probe.container_id
                        or ident.image_id != self.probe.image_id):
                    raise GuardTransportError("database_target_pin_mismatch")
                _check_reserves(result, self.limits)
                if self.host_memory_reader() < self.minimum_host_memory_available_bytes:
                    raise GuardTransportError("host_memory_below_reserve")
                return result
            except (GuardTransportError, DatabaseResourceGuardError) as exc:
                self._emit_diagnostic(exc.code)
                raise GuardTransportError("host_probe_failed") from None
            except Exception:
                self._emit_diagnostic("host_probe_failed")
                raise GuardTransportError("host_probe_failed") from None


def read_host_mem_available_bytes() -> int:
    """Read Linux host MemAvailable directly; never use container-local memory."""
    if os.name != "posix":
        raise GuardTransportError("host_memory_probe_unavailable")
    try:
        for line in Path("/proc/meminfo").read_text(encoding="ascii").splitlines():
            fields = line.split()
            if len(fields) == 3 and fields[0] == "MemAvailable:" and fields[2] == "kB":
                value = int(fields[1]) * 1024
                if value > 0:
                    return value
                break
    except Exception:
        pass
    raise GuardTransportError("host_memory_probe_unavailable")


def _check_reserves(snapshot: DatabaseServerSnapshot, limits: ResourceLimits) -> None:
    for fs in snapshot.filesystems:
        for area in fs.area_paths:
            if area == "data":
                needed = limits.minimum_database_free_bytes
            elif area == "wal":
                needed = limits.minimum_wal_free_bytes
            elif area.startswith("tablespace:"):
                needed = limits.minimum_database_free_bytes
            else:
                needed = limits.minimum_temp_free_bytes
            if fs.available_bytes < needed:
                raise GuardTransportError("database_storage_below_reserve")


class UnixSocketProbeServer:
    """Host-side test listener. The caller must mount only its private socket into the test importer."""

    def __init__(self, *, backend: HostProbeBackend, socket_path: Path, test_secret: bytes,
                 project: str, import_container_id: str,
                 verify_peer: Callable[[PeerCredentials, str, str], bool],
                 lease_status: Callable[[], dict[str, Any] | None] | None = None,
                 allow_test_compatibility: bool = False) -> None:
        self.backend = backend
        self.path = Path(socket_path)
        self.key = _key(test_secret)
        self.project, self.import_container_id = _project(project), _container_id(import_container_id)
        if (backend.probe.project != self.project or not callable(verify_peer)):
            raise GuardTransportError("transport_pin_mismatch")
        self.verify_peer = verify_peer
        self.lease_status = lease_status
        if not isinstance(allow_test_compatibility, bool):
            raise GuardTransportError("compatibility_mode_invalid")
        self.allow_test_compatibility = allow_test_compatibility
        self.listener: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def running(self) -> bool:
        return (self.listener is not None and self._thread is not None
                and self._thread.is_alive() and not self._stop.is_set())

    def start(self) -> None:
        if self.listener is not None:
            raise GuardTransportError("socket_already_started")
        if not hasattr(socket, "SO_PEERCRED") or not hasattr(socket, "AF_UNIX"):
            raise GuardTransportError("unix_peer_credentials_unavailable")
        parent = self.path.parent
        if (not self.path.is_absolute() or not parent.is_dir() or parent.is_symlink()
                or parent.resolve(strict=True) != parent or self.path.exists() or self.path.is_symlink()):
            raise GuardTransportError("socket_path_unsafe")
        parent_stat = parent.stat()
        if (parent_stat.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
                or parent_stat.st_uid not in (os.geteuid(), 0)):
            raise GuardTransportError("socket_directory_unsafe")
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(MAX_TIMEOUT_SECONDS)
        try:
            sock.bind(str(self.path))
            os.chmod(self.path, 0o600)
            sock.listen(8)
        except Exception:
            sock.close()
            raise GuardTransportError("socket_listen_failed") from None
        self.listener = sock
        self._thread = threading.Thread(target=self.serve_forever, name="mosidi-test-resource-socket", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self.listener is not None:
            self.listener.close()
            self.listener = None
        if self._thread is not None:
            self._thread.join(timeout=MAX_TIMEOUT_SECONDS + 1)
        try:
            if self.path.is_socket():
                self.path.unlink()
        except OSError:
            pass

    def serve_forever(self) -> None:
        while not self._stop.is_set() and self.listener is not None:
            try:
                conn, _ = self.listener.accept()
            except (OSError, TimeoutError):
                continue
            with conn:
                conn.settimeout(MAX_TIMEOUT_SECONDS)
                try:
                    self._handle(conn)
                except Exception:
                    # Do not log request data, key material, DSNs, or exception text.
                    continue

    def _peer_credentials(self, conn: socket.socket) -> PeerCredentials:
        raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        pid, uid, gid = struct.unpack("3i", raw)
        if pid <= 0 or uid < 0 or gid < 0:
            raise GuardTransportError("peer_credentials_invalid")
        return PeerCredentials(pid, uid, gid)

    def _handle(self, conn: socket.socket) -> None:
        peer = self._peer_credentials(conn)
        try:
            verified = self.verify_peer(peer, self.project, self.import_container_id)
        except Exception:
            verified = False
        if verified is not True:
            raise GuardTransportError("peer_identity_rejected")
        challenge = secrets.token_hex(32)
        challenge_started = time.monotonic()
        server_proof = hmac.new(self.key, b"server-challenge-v1:" + challenge.encode("ascii"), hashlib.sha256).hexdigest()
        _send_frame(conn, {"v": PROTOCOL_VERSION, "challenge": challenge, "proof": server_proof})
        request = _read_frame(conn)
        if set(request) != {"v", "operation", "challenge", "client_nonce", "proof", "require_lease"} or request.get("v") != PROTOCOL_VERSION:
            raise GuardTransportError("protocol_request_invalid")
        nonce = request["client_nonce"]
        if not isinstance(nonce, str) or len(nonce) != 64 or request["challenge"] != challenge:
            raise GuardTransportError("protocol_challenge_invalid")
        if request["operation"] != "sample":
            raise GuardTransportError("protocol_operation_invalid")
        if not isinstance(request["require_lease"], bool):
            raise GuardTransportError("protocol_request_invalid")
        if not request["require_lease"] and not self.allow_test_compatibility:
            raise GuardTransportError("lease_required")
        if time.monotonic() - challenge_started > _MAX_CHALLENGE_AGE:
            raise GuardTransportError("protocol_challenge_expired")
        proof = hmac.new(self.key, b"client-v1:" + challenge.encode("ascii") + b":" + nonce.encode("ascii")
                         + b":require_lease=" + (b"1" if request["require_lease"] else b"0"),
                         hashlib.sha256).hexdigest()
        if not isinstance(request["proof"], str) or not hmac.compare_digest(request["proof"], proof):
            raise GuardTransportError("protocol_auth_failed")
        try:
            monitor_alive = (self.backend.monitor_alive_check is not None
                             and self.backend.monitor_alive_check() is True)
        except Exception:
            monitor_alive = False
        if (not self.backend.monitor_ready or not monitor_alive or self.backend.monitor_failure
                or self.backend.monitor_binding != (self.project, self.import_container_id)):
            body = {"ok": False, "error": "independent_monitor_unavailable"}
        else:
            try:
                sample = self.backend.sample()
                body = {"ok": True, "snapshot": _snapshot_dict(sample)}
                if request["require_lease"]:
                    status = self.lease_status() if self.lease_status is not None else None
                    if not _valid_lease_status(status, self.project, self.import_container_id,
                                               sample.identity.container_id, sample.identity.image_id,
                                               sample.identity.compose_service):
                        body = {"ok": False, "error": "independent_lease_unavailable"}
                    else:
                        body["lease"] = status
            except GuardTransportError as exc:
                body = {"ok": False, "error": exc.code}
        response_proof = hmac.new(self.key, b"server-response-v1:" + challenge.encode("ascii") + b":" +
                                  nonce.encode("ascii") + b":" + _canonical(body), hashlib.sha256).hexdigest()
        _send_frame(conn, {"v": PROTOCOL_VERSION, "body": body, "proof": response_proof})


class UnixSocketDatabaseProbe(DatabaseServerProbe):
    """Importer-side client. It has no Docker API or Docker socket access."""

    def __init__(self, *, socket_path: Path, test_secret: bytes,
                 timeout_seconds: float = MAX_TIMEOUT_SECONDS, cache_seconds: float = 0.5,
                 require_lease: bool = False, expected_lease_binding: LeaseBinding | None = None,
                 test_only_compatibility: bool = False) -> None:
        if not isinstance(timeout_seconds, (int, float)) or not 0 < timeout_seconds <= MAX_TIMEOUT_SECONDS:
            raise GuardTransportError("transport_timeout_invalid")
        if (isinstance(cache_seconds, bool) or not isinstance(cache_seconds, (int, float))
                or not 0 <= cache_seconds <= 1):
            raise GuardTransportError("transport_cache_invalid")
        if (not isinstance(require_lease, bool) or not isinstance(test_only_compatibility, bool)
                or require_lease == test_only_compatibility
                or (require_lease and not isinstance(expected_lease_binding, LeaseBinding))):
            raise GuardTransportError("lease_requirement_invalid")
        if expected_lease_binding is not None:
            try:
                _project(expected_lease_binding.project)
                _container_id(expected_lease_binding.importer_container_id)
                _container_id(expected_lease_binding.database_container_id)
                if (not isinstance(expected_lease_binding.database_image_id, str)
                        or not expected_lease_binding.database_image_id.startswith("sha256:")
                        or not expected_lease_binding.database_service):
                    raise ValueError
            except Exception:
                raise GuardTransportError("lease_binding_invalid") from None
        self.path, self.key, self.timeout = Path(socket_path), _key(test_secret), float(timeout_seconds)
        self.require_lease, self.expected_lease_binding = require_lease, expected_lease_binding
        self.test_only_compatibility = test_only_compatibility
        # COPY checks the guard every 500 rows. Avoid tens of thousands of
        # expensive Docker peer attestations while the independent host monitor
        # continues sampling and can stop both pinned test containers.
        self._cache_seconds = float(cache_seconds)
        self._cache_lock = threading.Lock()
        self._cache_identity: DatabaseConnectionIdentity | None = None
        self._cache_snapshot: DatabaseServerSnapshot | None = None
        self._cache_lease_status: dict[str, Any] | None = None
        self._last_lease_sequence = 0
        self._cache_at = 0.0
        self._clock = time.monotonic

    def _new_socket(self) -> socket.socket:
        return socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)

    def sample(self, expected_connection: DatabaseConnectionIdentity) -> DatabaseServerSnapshot:
        with self._cache_lock:
            age = self._clock() - self._cache_at
            if (self._cache_snapshot is not None and self._cache_identity == expected_connection
                    and 0 <= age < self._cache_seconds):
                try:
                    validate_server_snapshot(self._cache_snapshot, expected_connection,
                                             maximum_age_seconds=MAX_SAMPLE_AGE_SECONDS)
                    if self.require_lease:
                        binding = self.expected_lease_binding
                        if not _valid_lease_status(self._cache_lease_status,
                                                   binding.project, binding.importer_container_id,
                                                   binding.database_container_id, binding.database_image_id,
                                                   binding.database_service):
                            raise GuardTransportError("protocol_lease_untrusted")
                except Exception:
                    self._cache_snapshot = None
                    self._cache_identity = None
                    self._cache_lease_status = None
                else:
                    return self._cache_snapshot
            # Never retain a prior identity or successful response after a
            # failed re-attestation; a changed target always gets a live probe.
            self._cache_snapshot = None
            self._cache_identity = None
            self._cache_lease_status = None
            snapshot = self._sample_uncached(expected_connection)
            if self.require_lease:
                binding = self.expected_lease_binding
                if not _valid_lease_status(self._cache_lease_status,
                                           binding.project, binding.importer_container_id,
                                           binding.database_container_id, binding.database_image_id,
                                           binding.database_service):
                    raise GuardTransportError("protocol_lease_untrusted")
                if self._cache_lease_status["sequence"] < self._last_lease_sequence:
                    self._cache_lease_status = None
                    raise GuardTransportError("protocol_lease_sequence_rollback")
                self._last_lease_sequence = self._cache_lease_status["sequence"]
            self._cache_identity = expected_connection
            self._cache_snapshot = snapshot
            self._cache_at = self._clock()
            return snapshot

    def _sample_uncached(self, expected_connection: DatabaseConnectionIdentity) -> DatabaseServerSnapshot:
        sock = None
        try:
            sock = self._new_socket()
            sock.settimeout(self.timeout)
            sock.connect(str(self.path))
        except Exception:
            if sock is not None:
                sock.close()
            raise GuardTransportError("host_guard_unavailable") from None
        with sock:
            challenge = _read_frame(sock)
            if set(challenge) != {"v", "challenge", "proof"} or challenge.get("v") != PROTOCOL_VERSION:
                raise GuardTransportError("protocol_challenge_invalid")
            challenge_received = time.monotonic()
            nonce = secrets.token_hex(32)
            expected_proof = hmac.new(self.key, b"server-challenge-v1:" + str(challenge.get("challenge", "")).encode("ascii"), hashlib.sha256).hexdigest()
            if not hmac.compare_digest(str(challenge.get("proof", "")), expected_proof):
                raise GuardTransportError("protocol_server_auth_failed")
            response = {"v": PROTOCOL_VERSION, "operation": "sample", "challenge": challenge["challenge"],
                        "client_nonce": nonce,
                        "require_lease": self.require_lease,
                        "proof": hmac.new(self.key, b"client-v1:" + challenge["challenge"].encode("ascii")
                                          + b":" + nonce.encode("ascii") + b":require_lease="
                                          + (b"1" if self.require_lease else b"0"), hashlib.sha256).hexdigest()}
            _send_frame(sock, response)
            if time.monotonic() - challenge_received > _MAX_CHALLENGE_AGE:
                raise GuardTransportError("protocol_challenge_expired")
            reply = _read_frame(sock)
        if set(reply) != {"v", "body", "proof"} or reply.get("v") != PROTOCOL_VERSION or not isinstance(reply["body"], dict):
            raise GuardTransportError("protocol_response_invalid")
        signed = hmac.new(self.key, b"server-response-v1:" + challenge["challenge"].encode("ascii") + b":" +
                          nonce.encode("ascii") + b":" + _canonical(reply["body"]), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(str(reply["proof"]), signed):
            raise GuardTransportError("protocol_response_auth_failed")
        if reply["body"].get("ok") is not True:
            error = reply["body"].get("error")
            raise GuardTransportError(error if isinstance(error, str) else "host_guard_failed")
        if self.require_lease:
            if set(reply["body"]) != {"ok", "snapshot", "lease"}:
                raise GuardTransportError("protocol_lease_missing")
            lease = reply["body"].get("lease")
            binding = self.expected_lease_binding
            if (not _valid_lease_status(lease, binding.project, binding.importer_container_id,
                                        binding.database_container_id, binding.database_image_id,
                                        binding.database_service)):
                raise GuardTransportError("protocol_lease_untrusted")
            if lease["sequence"] < self._last_lease_sequence:
                raise GuardTransportError("protocol_lease_sequence_rollback")
            self._cache_lease_status = lease
        elif set(reply["body"]) != {"ok", "snapshot"}:
            raise GuardTransportError("protocol_response_invalid")
        snapshot = _snapshot_from_dict(reply["body"].get("snapshot"))
        try:
            validate_server_snapshot(snapshot, expected_connection, maximum_age_seconds=MAX_SAMPLE_AGE_SECONDS)
        except Exception:
            raise GuardTransportError("protocol_snapshot_untrusted") from None
        return snapshot


def _valid_lease_status(value: Any, project: str, importer_id: str, database_id: str,
                        database_image_id: str, database_service: str) -> bool:
    if not isinstance(value, dict) or set(value) != {
            "sequence", "acknowledged_monotonic_ns", "project", "importer_container_id",
            "database_container_id", "database_image_id", "database_service"}:
        return False
    seq, ack_ns = value["sequence"], value["acknowledged_monotonic_ns"]
    if (isinstance(seq, bool) or not isinstance(seq, int) or seq < 1
            or isinstance(ack_ns, bool) or not isinstance(ack_ns, int) or ack_ns <= 0):
        return False
    age = time.monotonic_ns() - ack_ns
    return (0 <= age <= int(MAX_LEASE_PROOF_AGE_SECONDS * 1_000_000_000)
            and value["project"] == project and value["importer_container_id"] == importer_id
            and value["database_container_id"] == database_id
            and value["database_image_id"] == database_image_id
            and value["database_service"] == database_service)


class IndependentResourceMonitor:
    """Host watcher independent of importer requests.

    The callback receives exact importer and DB container IDs and must return
    ``True`` only after it has verified termination of the running apply (by
    stopping both pinned containers or conclusively cancelling its DB session).
    """

    def __init__(self, *, backend: HostProbeBackend, project: str, import_container_id: str,
                 verify_target: Callable[[str, str], bool], abort_apply: Callable[[str, str, str], Any],
                 stop_verified_target: Callable[[str, str, str], bool] | None = None,
                 interval_seconds: float = 1.0) -> None:
        self.backend = backend
        self.project, self.import_container_id = _project(project), _container_id(import_container_id)
        if (not callable(verify_target) or not callable(abort_apply)
                or not callable(stop_verified_target)
                or not isinstance(interval_seconds, (int, float)) or not 1.0 <= interval_seconds <= 10):
            raise GuardTransportError("monitor_configuration_invalid")
        self.verify_target, self.abort_apply = verify_target, abort_apply
        self.stop_verified_target = stop_verified_target
        self.interval = float(interval_seconds)
        self._stop, self._thread = threading.Event(), None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive() and self.backend.monitor_ready

    def start(self) -> None:
        if self.running:
            raise GuardTransportError("monitor_already_running")
        try:
            for container_id in (self.import_container_id, self.backend.probe.container_id):
                if self.verify_target(container_id, self.project) is not True:
                    raise GuardTransportError("monitor_target_unverified")
            self.backend.sample()
        except Exception:
            self.backend.monitor_failure = "monitor_initial_sample_failed"
            raise GuardTransportError("monitor_initial_sample_failed") from None
        self.backend.monitor_ready = True
        self.backend.monitor_binding = (self.project, self.import_container_id)
        self._thread = threading.Thread(target=self._run, name="mosidi-test-resource-monitor", daemon=True)
        self._thread.start()
        self.backend.monitor_alive_check = lambda: self.running

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(MAX_TIMEOUT_SECONDS + 1, self.interval + 1))
        self.backend.monitor_ready = False
        self.backend.monitor_binding = None
        self.backend.monitor_alive_check = None

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self.backend.sample()
            except Exception:
                self.backend.monitor_failure = "monitor_resource_check_failed"
                # Attest and stop independently, DB first. A missing or foreign
                # pin never prevents stopping the other exact owned test pin.
                failed = False
                stopped_all = True
                for container_id in (self.backend.probe.container_id, self.import_container_id):
                    try:
                        if self.verify_target(container_id, self.project) is True:
                            stopped = self.stop_verified_target(
                                container_id, self.project, "monitor_resource_check_failed")
                            failed = failed or stopped is not True
                            stopped_all = stopped_all and stopped is True
                        else:
                            failed = True
                            stopped_all = False
                    except Exception:
                        failed = True
                        stopped_all = False
                if stopped_all:
                    try:
                        if self.abort_apply(self.import_container_id, self.backend.probe.container_id,
                                            "monitor_resource_check_failed") is not True:
                            failed = True
                    except Exception:
                        failed = True
                if failed:
                    self.backend.monitor_failure = "monitor_abort_unconfirmed"
                return
