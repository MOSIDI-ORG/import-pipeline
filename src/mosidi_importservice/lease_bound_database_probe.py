"""Exact test-only PostgreSQL probe that cannot omit its controller lease."""
from __future__ import annotations

from dataclasses import dataclass
import ipaddress
import re
import time
from pathlib import Path

from .database_resource_guard import (
    DatabaseConnectionIdentity,
    DatabaseResourceGuardError,
    DatabaseServerProbe,
    DatabaseServerSnapshot,
)
from .database_guard_transport import LeaseBinding, UnixSocketDatabaseProbe


@dataclass(frozen=True)
class LeaseBoundUnixSocketDatabaseProbe(DatabaseServerProbe):
    """A socket probe with immutable DB identity and mandatory fresh lease."""

    socket_path: Path
    expected_connection: DatabaseConnectionIdentity
    lease_binding: LeaseBinding
    _probe: UnixSocketDatabaseProbe
    _preflight_at: float | None = None

    def __init__(self, *, socket_path: str | Path, test_secret: bytes,
                 expected_connection: DatabaseConnectionIdentity,
                 lease_binding: LeaseBinding, cache_seconds: float = 0.5) -> None:
        if type(expected_connection) is not DatabaseConnectionIdentity:
            raise DatabaseResourceGuardError("database_server_identity_invalid",
                                             "Explicit database identity pins are required")
        if type(lease_binding) is not LeaseBinding:
            raise DatabaseResourceGuardError("database_lease_binding_invalid",
                                             "Explicit lease target pins are required")
        self._validate_pins(expected_connection, lease_binding)
        try:
            probe = UnixSocketDatabaseProbe(
                socket_path=Path(socket_path),
                test_secret=test_secret,
                cache_seconds=cache_seconds,
                require_lease=True,
                expected_lease_binding=lease_binding,
            )
        except Exception:
            raise DatabaseResourceGuardError("database_lease_probe_invalid",
                                             "A lease-required host socket probe could not be configured") from None
        object.__setattr__(self, "socket_path", Path(socket_path))
        object.__setattr__(self, "expected_connection", expected_connection)
        object.__setattr__(self, "lease_binding", lease_binding)
        object.__setattr__(self, "_probe", probe)
        object.__setattr__(self, "_preflight_at", None)

    @staticmethod
    def _validate_pins(connection: DatabaseConnectionIdentity, binding: LeaseBinding) -> None:
        try:
            address = ipaddress.ip_address(connection.hostaddr or "")
        except ValueError:
            raise DatabaseResourceGuardError("database_lease_binding_invalid",
                                             "A pinned database address is required") from None
        if (not re.fullmatch(r"mosidi-test-[a-z0-9][a-z0-9_-]*", binding.project)
                or not re.fullmatch(r"[0-9a-f]{64}", binding.importer_container_id)
                or not re.fullmatch(r"[0-9a-f]{64}", binding.database_container_id)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", binding.database_image_id)
                or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", binding.database_service)
                or not isinstance(connection.host, str) or not connection.host
                or connection.port != 5432
                or not isinstance(connection.database, str) or not connection.database
                or not isinstance(connection.role, str) or not connection.role
                or str(address) != connection.hostaddr):
            raise DatabaseResourceGuardError("database_lease_binding_invalid",
                                             "The lease and database pins are incomplete")

    @property
    def require_lease(self) -> bool:
        return self._probe.require_lease is True

    @property
    def expected_lease_binding(self) -> LeaseBinding:
        return self._probe.expected_lease_binding

    @property
    def preflight_completed(self) -> bool:
        if self._preflight_at is None:
            return False
        age = time.monotonic() - self._preflight_at
        return 0 <= age < 7.0

    def preflight(self) -> DatabaseServerSnapshot:
        """Require a live signed lease response before the caller opens PostgreSQL."""
        snapshot = self.sample(self.expected_connection)
        object.__setattr__(self, "_preflight_at", time.monotonic())
        return snapshot

    def sample(self, expected_connection: DatabaseConnectionIdentity) -> DatabaseServerSnapshot:
        if type(expected_connection) is not DatabaseConnectionIdentity or expected_connection != self.expected_connection:
            raise DatabaseResourceGuardError("database_server_identity_mismatch",
                                             "The active connection differs from the explicit test target")
        if (self._probe.require_lease is not True
                or type(self._probe.expected_lease_binding) is not LeaseBinding
                or self._probe.expected_lease_binding != self.lease_binding):
            raise DatabaseResourceGuardError("database_lease_binding_invalid",
                                             "The socket probe is not bound to the required lease")
        try:
            snapshot = self._probe.sample(self.expected_connection)
        except Exception:
            raise DatabaseResourceGuardError("database_lease_probe_failed",
                                             "The live host lease probe failed") from None
        identity = snapshot.identity
        if (identity.compose_project != self.lease_binding.project
                or identity.compose_service != self.lease_binding.database_service
                or identity.container_id != self.lease_binding.database_container_id
                or identity.image_id != self.lease_binding.database_image_id
                or identity.connection != self.expected_connection):
            raise DatabaseResourceGuardError("database_target_pin_mismatch",
                                             "The host snapshot differs from the explicit test pins")
        return snapshot
