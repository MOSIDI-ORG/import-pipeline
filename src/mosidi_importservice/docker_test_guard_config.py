"""Explicit, fail-closed configuration for an isolated MOSIDI test guard.

This module admits only an explicitly pinned ``mosidi-test-*`` target. It does
not provide a production database path or a general host-probe provider. A
caller must name a local JSON config explicitly and present the lease-bound
host socket probe on every guard check.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import time
from typing import Any, Protocol, Sequence
from pathlib import PurePosixPath

from .database_resource_guard import (
    DatabaseConnectionIdentity,
    DatabaseResourceGuard,
    DatabaseResourceGuardError,
    DatabaseServerSnapshot,
    ResourceLimits,
)
from .database_guard_transport import LeaseBinding
from .lease_bound_database_probe import LeaseBoundUnixSocketDatabaseProbe


class TestGuardConfigError(ValueError):
    """Safe config error; messages never include file contents or key bytes."""


class _FileAccess(Protocol):
    def lstat(self, path: str) -> Any: ...
    def read_bytes(self, path: str, expected: Any, maximum: int) -> bytes: ...
    def effective_uid(self) -> int: ...


class _LocalFileAccess:
    def lstat(self, path: str) -> os.stat_result:
        return os.lstat(path)

    def read_bytes(self, path: str, expected: Any, maximum: int) -> bytes:
        nofollow = getattr(os, "O_NOFOLLOW", None)
        directory_flag = getattr(os, "O_DIRECTORY", None)
        if nofollow is None or directory_flag is None or os.open not in os.supports_dir_fd:
            raise OSError("no-follow file opening is unavailable")
        common = os.O_RDONLY | nofollow | getattr(os, "O_CLOEXEC", 0)
        dir_flags = common | directory_flag
        parts = PurePosixPath(path).parts
        if len(parts) < 2 or parts[0] != "/":
            raise OSError("absolute POSIX path required")
        parent_fd = os.open("/", dir_flags)
        owned_fds = [parent_fd]
        try:
            owner = getattr(os, "geteuid", lambda: -1)()
            for component in parts[1:-1]:
                child_fd = os.open(component, dir_flags, dir_fd=parent_fd)
                child_stat = os.fstat(child_fd)
                writable = stat.S_IMODE(child_stat.st_mode) & 0o222
                if (not stat.S_ISDIR(child_stat.st_mode)
                        or (writable and child_stat.st_uid not in (0, owner))
                        or stat.S_IMODE(child_stat.st_mode) & 0o022):
                    os.close(child_fd)
                    raise OSError("unsafe path component")
                owned_fds.append(child_fd)
                parent_fd = child_fd
            fd = os.open(parts[-1], common | getattr(os, "O_NONBLOCK", 0), dir_fd=parent_fd)
            owned_fds.append(fd)
            opened = os.fstat(fd)
            named = os.stat(parts[-1], dir_fd=parent_fd, follow_symlinks=False)
            if (not self._same_file(opened, expected) or not self._same_file(named, expected)
                    or stat.S_ISLNK(opened.st_mode)):
                raise OSError("file changed during secure open")
            with os.fdopen(fd, "rb", closefd=False) as stream:
                data = stream.read(maximum + 1)
            if len(data) > maximum:
                raise OSError("file exceeds configured limit")
            return data
        finally:
            for current_fd in reversed(owned_fds):
                os.close(current_fd)

    @staticmethod
    def _same_file(left: Any, right: Any) -> bool:
        return all(getattr(left, key, None) == getattr(right, key, object())
                   for key in ("st_dev", "st_ino", "st_mode", "st_uid"))

    def effective_uid(self) -> int:
        getter = getattr(os, "geteuid", None)
        if not callable(getter):
            raise OSError("effective UID unavailable")
        return getter()


@dataclass(frozen=True)
class TestGuardConfig:
    project: str
    database_service: str
    database_container_id: str
    database_image_id: str
    importer_container_id: str
    expected_connection: DatabaseConnectionIdentity
    socket_path: str
    secret_path: str
    limits: ResourceLimits
    _secret: bytes = field(repr=False, compare=False)


def _absolute_posix(value: Any, label: str) -> str:
    if (not isinstance(value, str) or not value.startswith("/") or "\x00" in value
            or any(part in ("", ".", "..") for part in value.split("/")[1:])
            or str(PurePosixPath(value)) != value):
        raise TestGuardConfigError(f"{label} must be a canonical absolute POSIX path")
    return value


def _components(path: str) -> tuple[str, ...]:
    pure = PurePosixPath(path)
    values = ["/"]
    current = ""
    for part in pure.parts[1:]:
        current += "/" + part
        values.append(current)
    return tuple(values)


def _checked_stat(path: str, *, fs: _FileAccess, uid: int) -> os.stat_result | Any:
    try:
        for component in _components(path):
            info = fs.lstat(component)
            if stat.S_ISLNK(info.st_mode):
                raise TestGuardConfigError("Symlink paths are not allowed")
            writable = stat.S_IMODE(info.st_mode) & 0o222
            if writable and info.st_uid not in (0, uid):
                raise TestGuardConfigError("Writable path component has an untrusted owner")
            if component != "/" and stat.S_ISDIR(info.st_mode):
                if stat.S_IMODE(info.st_mode) & 0o022:
                    raise TestGuardConfigError("Writable shared path components are not allowed")
        return fs.lstat(path)
    except TestGuardConfigError:
        raise
    except Exception:
        raise TestGuardConfigError("A required local path is unavailable") from None


def load_test_guard_config(config_path: str | os.PathLike[str], *,
                           file_access: _FileAccess | None = None) -> TestGuardConfig:
    """Read an explicitly named JSON config and protected key, with no defaults."""
    fs = file_access or _LocalFileAccess()
    try:
        config_name = os.fspath(config_path)
        config_name = _absolute_posix(config_name, "config path")
        uid = fs.effective_uid()
    except TestGuardConfigError:
        raise
    except Exception:
        raise TestGuardConfigError("An explicit absolute config path and local UID are required") from None

    info = _checked_stat(config_name, fs=fs, uid=uid)
    mode = stat.S_IMODE(info.st_mode)
    if (not stat.S_ISREG(info.st_mode) or info.st_uid not in (uid, 0)
            or mode & 0o022):
        raise TestGuardConfigError("Config must be a protected regular local file")
    try:
        raw = fs.read_bytes(config_name, info, 16_384)
        if not isinstance(raw, bytes) or len(raw) > 16_384:
            raise ValueError
        data = json.loads(raw.decode("utf-8"), parse_constant=lambda _x: (_ for _ in ()).throw(ValueError()))
    except Exception:
        raise TestGuardConfigError("Config JSON is unreadable or malformed") from None

    required = {"project", "database_service", "database_container_id", "database_image_id",
                "importer_container_id", "database_host", "database_hostaddr", "database_port",
                "database_name", "database_role", "socket_path", "secret_path", "limits"}
    if not isinstance(data, dict) or set(data) != required:
        raise TestGuardConfigError("Config fields are incomplete or unsupported")
    project = data["project"]
    service = data["database_service"]
    container_id = data["database_container_id"]
    image_id = data["database_image_id"]
    importer_id = data["importer_container_id"]
    host = data["database_host"]
    hostaddr = data["database_hostaddr"]
    port = data["database_port"]
    database_name = data["database_name"]
    role = data["database_role"]
    if (not isinstance(project, str) or not re.fullmatch(r"mosidi-test-[a-z0-9][a-z0-9_-]*", project)
            or not isinstance(service, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", service)
            or not isinstance(container_id, str) or not re.fullmatch(r"[0-9a-f]{64}", container_id)
            or not isinstance(image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id)
            or not isinstance(importer_id, str) or not re.fullmatch(r"[0-9a-f]{64}", importer_id)
            or not isinstance(host, str) or not host.strip()
            or not isinstance(hostaddr, str) or not hostaddr
            or isinstance(port, bool) or not isinstance(port, int) or port != 5432
            or not isinstance(database_name, str) or not database_name
            or not isinstance(role, str) or not role):
        raise TestGuardConfigError("Only fully pinned mosidi-test targets are accepted")
    try:
        parsed_hostaddr = str(ipaddress.ip_address(hostaddr))
    except ValueError:
        raise TestGuardConfigError("A canonical database host address is required") from None
    if parsed_hostaddr != hostaddr:
        raise TestGuardConfigError("A canonical database host address is required")
    expected_connection = DatabaseConnectionIdentity(
        host=host.strip(), port=port, database=database_name, role=role, hostaddr=parsed_hostaddr,
    )

    socket_path = _absolute_posix(data["socket_path"], "socket path")
    secret_path = _absolute_posix(data["secret_path"], "secret path")
    socket_info = _checked_stat(socket_path, fs=fs, uid=uid)
    if (not stat.S_ISSOCK(socket_info.st_mode) or socket_info.st_uid not in (uid, 0)
            or stat.S_IMODE(socket_info.st_mode) & 0o077):
        raise TestGuardConfigError("Guard endpoint must be a protected local Unix socket")

    secret_info = _checked_stat(secret_path, fs=fs, uid=uid)
    secret_mode = stat.S_IMODE(secret_info.st_mode)
    if (not stat.S_ISREG(secret_info.st_mode) or secret_info.st_uid != uid
            or secret_mode not in (0o400, 0o600)):
        raise TestGuardConfigError("Guard key must be a private regular file owned by this user")
    try:
        secret = fs.read_bytes(secret_path, secret_info, 4_096)
    except Exception:
        raise TestGuardConfigError("Guard key is unreadable") from None
    if not isinstance(secret, bytes) or not 32 <= len(secret) <= 4096:
        raise TestGuardConfigError("Guard key length is invalid")

    limits_raw = data["limits"]
    limit_names = {"minimum_system_free_bytes", "minimum_stage_free_bytes",
                   "minimum_database_free_bytes", "minimum_wal_free_bytes",
                   "minimum_temp_free_bytes", "maximum_server_sample_age_seconds"}
    if not isinstance(limits_raw, dict) or set(limits_raw) != limit_names:
        raise TestGuardConfigError("All resource reserves must be explicitly configured")
    if any(isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in limits_raw.values()):
        raise TestGuardConfigError("Resource reserves must be positive integers")
    try:
        limits = ResourceLimits(**limits_raw)
    except Exception:
        raise TestGuardConfigError("Resource reserve configuration is invalid") from None

    return TestGuardConfig(project, service, container_id, image_id, importer_id,
                           expected_connection, socket_path, secret_path, limits, secret)


def validate_database_dsn(dsn: str | None, config: TestGuardConfig, *, parser=None) -> None:
    """Require explicit libpq target fields to match the pinned test cluster."""
    if not isinstance(dsn, str) or not dsn.strip():
        raise TestGuardConfigError("The explicit database target is unavailable")
    if os.environ.get("PGSERVICE") or os.environ.get("PGSERVICEFILE"):
        raise TestGuardConfigError("Database service-file aliases are not allowed")
    try:
        if parser is None:
            from psycopg.conninfo import conninfo_to_dict
            parser = conninfo_to_dict
        values = parser(dsn)
    except Exception:
        raise TestGuardConfigError("Database target parsing failed") from None
    expected = config.expected_connection
    if (not isinstance(values, dict)
            or values.get("service") not in (None, "")
            or values.get("servicefile") not in (None, "")
            or not isinstance(values.get("host"), str)
            or not isinstance(values.get("hostaddr"), str)
            or not isinstance(values.get("port"), str)
            or not isinstance(values.get("dbname"), str)
            or not isinstance(values.get("user"), str)
            or values.get("host") != expected.host
            or values.get("hostaddr") != expected.hostaddr
            or values.get("port") != str(expected.port)
            or values.get("dbname") != expected.database
            or values.get("user") != expected.role):
        raise TestGuardConfigError("Database target does not match the explicit test pins")


def _validated_stage_paths(stage_paths: Sequence[Path], *, fs: _FileAccess, uid: int) -> tuple[str, ...]:
    if not isinstance(stage_paths, (tuple, list)) or len(stage_paths) != 3:
        raise TestGuardConfigError("Exactly stage, completion marker, and report directory are required")
    stage, marker, report_parent = stage_paths
    names = tuple(_absolute_posix(os.fspath(x), "stage path") for x in stage_paths)
    stage_name, marker_name, report_name = names
    if (PurePosixPath(marker_name) != PurePosixPath(stage_name + ".complete.json")
            or PurePosixPath(stage_name).parent != PurePosixPath(marker_name).parent):
        raise TestGuardConfigError("Stage and completion marker paths do not match")
    stage_info = _checked_stat(stage_name, fs=fs, uid=uid)
    marker_info = _checked_stat(marker_name, fs=fs, uid=uid)
    report_info = _checked_stat(report_name, fs=fs, uid=uid)
    if (not stat.S_ISREG(stage_info.st_mode) or not stat.S_ISREG(marker_info.st_mode)
            or not stat.S_ISDIR(report_info.st_mode)):
        raise TestGuardConfigError("Stage, marker, or report parent has an unsafe file type")
    # Keep POSIX spellings intact in this config component; the real guard
    # converts them to Path objects in its Linux importer runtime.
    return names


class _PinnedTestGuard:
    """Only wrapper admitted by the municipality CLI's exact-type gate."""

    def __init__(self, guard: DatabaseResourceGuard, probe: LeaseBoundUnixSocketDatabaseProbe,
                 config: TestGuardConfig, factory: ConfiguredTestGuardFactory) -> None:
        if (type(guard) is not DatabaseResourceGuard
                or type(probe) is not LeaseBoundUnixSocketDatabaseProbe
                or guard._probe is not probe
                or type(factory) is not ConfiguredTestGuardFactory
                or factory._probe is not probe):
            raise TestGuardConfigError("Pinned test guard construction failed")
        self._guard = guard
        self._probe = probe
        self._config = config
        self._factory = factory

    def check(self, connection: Any) -> DatabaseServerSnapshot:
        # The factory enforces a fresh lease immediately before the first DB
        # connection and again when binding this guard. During a long import,
        # each call below must instead use the probe's fresh/cache-bound lease
        # status; an old startup preflight must not expire a healthy run.
        if (type(self._probe) is not LeaseBoundUnixSocketDatabaseProbe
                or self._probe.require_lease is not True
                or self._probe.lease_binding != self._factory.lease_binding):
            raise DatabaseResourceGuardError("database_lease_binding_invalid",
                                             "The running guard lost its exact lease binding")
        snapshot = self._guard.check(connection)
        identity = getattr(snapshot, "identity", None)
        if (getattr(identity, "compose_project", None) != self._config.project
                or getattr(identity, "compose_service", None) != self._config.database_service
                or getattr(identity, "container_id", None) != self._config.database_container_id
                or getattr(identity, "image_id", None) != self._config.database_image_id
                or getattr(identity, "connection", None) != self._config.expected_connection
                or self._probe.lease_binding != LeaseBinding(
                    project=self._config.project,
                    importer_container_id=self._config.importer_container_id,
                    database_container_id=self._config.database_container_id,
                    database_image_id=self._config.database_image_id,
                    database_service=self._config.database_service,
                )):
            raise DatabaseResourceGuardError("database_target_pin_mismatch",
                                             "Snapshot does not match the explicit test target")
        return snapshot


class ConfiguredTestGuardFactory:
    """Build guards only from an already parsed explicit test configuration."""

    def __init__(self, config: TestGuardConfig, *, file_access: _FileAccess | None = None) -> None:
        self._config = config
        self._file_access = file_access or _LocalFileAccess()
        binding = LeaseBinding(
            project=config.project,
            importer_container_id=config.importer_container_id,
            database_container_id=config.database_container_id,
            database_image_id=config.database_image_id,
            database_service=config.database_service,
        )
        self._probe = LeaseBoundUnixSocketDatabaseProbe(
            socket_path=config.socket_path,
            test_secret=config._secret,
            expected_connection=config.expected_connection,
            lease_binding=binding,
            cache_seconds=0.5,
        )
        self._preflight_completed_at: float | None = None

    @property
    def expected_connection(self) -> DatabaseConnectionIdentity:
        return self._config.expected_connection

    def validate_dsn(self, dsn: str | None) -> None:
        validate_database_dsn(dsn, self._config)

    @property
    def expected_project(self) -> str:
        return self._config.project

    @property
    def lease_binding(self) -> LeaseBinding:
        return self._probe.lease_binding

    @property
    def preflight_completed(self) -> bool:
        if self._preflight_completed_at is None or not self._probe.preflight_completed:
            return False
        age = time.monotonic() - self._preflight_completed_at
        return 0 <= age < 7.0

    def preflight(self) -> DatabaseServerSnapshot:
        snapshot = self._probe.preflight()
        self._preflight_completed_at = time.monotonic()
        return snapshot

    def __call__(self, connection: Any, *, stage_paths: Sequence[Path]) -> _PinnedTestGuard:
        if not self.preflight_completed:
            raise TestGuardConfigError("A fresh signed lease preflight is required")
        uid = self._file_access.effective_uid()
        paths = _validated_stage_paths(stage_paths, fs=self._file_access, uid=uid)
        info = getattr(connection, "info", None)
        actual = (getattr(info, "host", None), getattr(info, "hostaddr", None),
                  getattr(info, "port", None), getattr(info, "dbname", None), getattr(info, "user", None))
        expected = self._config.expected_connection
        if actual != (expected.host, expected.hostaddr, expected.port, expected.database, expected.role):
            raise TestGuardConfigError("The live database connection differs from the explicit target")
        guard = DatabaseResourceGuard(stage_paths=paths, limits=self._config.limits, probe=self._probe)
        return _PinnedTestGuard(guard, self._probe, self._config, self)


def build_test_guard_factory(config_path: str | os.PathLike[str], *,
                             file_access: _FileAccess | None = None) -> ConfiguredTestGuardFactory:
    """Load/validate config before a caller creates its database connection."""
    return ConfiguredTestGuardFactory(load_test_guard_config(config_path, file_access=file_access),
                                      file_access=file_access)
