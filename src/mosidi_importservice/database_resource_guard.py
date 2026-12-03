"""Fail-closed resource checks for PostgreSQL and local import stages.

This module deliberately has no generic PostgreSQL capacity probe: SQL cannot
establish free bytes on the server filesystem. A caller must supply a trusted,
host-side probe that independently binds the live container/mounts to the
database identity. The importer has no Docker socket. For explicitly pinned
``mosidi-test-*`` targets a lease-bound Unix-socket adapter can supply evidence
from an independently monitored host probe. Without that exact adapter, ``check``
fails closed after checking local stage volumes. This is not a production path.

The probe API receives only connection metadata, never the caller's connection.
It therefore cannot begin, commit, or roll back the import transaction. The
typed snapshot is a contract, not proof by itself; tests using synthetic snapshots
do not authorize a production import.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import ipaddress
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import time
from typing import Mapping, Sequence


class DatabaseResourceGuardError(RuntimeError):
    """A required local or PostgreSQL-server resource gate could not pass."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class DatabaseConnectionIdentity:
    host: str
    port: int
    database: str
    role: str
    # Driver-reported address actually selected for the TCP connection. A
    # host alias alone is insufficient to bind a connection to a container.
    hostaddr: str | None = None


@dataclass(frozen=True)
class DatabaseServerIdentity:
    """Identity read from SQL and independently cross-checked on the host."""

    connection: DatabaseConnectionIdentity
    system_identifier: str
    server_address: str
    server_port: int
    compose_project: str
    compose_service: str
    container_id: str
    image_id: str
    data_directory: str
    wal_directory: str
    temp_tablespaces: tuple[str, ...]
    temp_tablespace_paths: Mapping[str, str]
    # Complete pg_tablespace inventory, including pg_default/pg_global and
    # every custom permanent tablespace, whether currently used or not.
    registered_tablespaces: tuple[str, ...]
    permanent_tablespace_paths: Mapping[str, str]


@dataclass(frozen=True)
class ServerFilesystemSample:
    """Fresh server-side df/statvfs result for one distinct filesystem."""

    mount_id: str
    device_id: str
    filesystem_type: str
    total_bytes: int
    used_bytes: int
    available_bytes: int
    # Areas include data, WAL, every temp tablespace, and every registered
    # permanent tablespace (including pg_default and pg_global).
    area_paths: Mapping[str, str]


@dataclass(frozen=True)
class DatabaseServerSnapshot:
    identity: DatabaseServerIdentity
    observed_at: datetime
    filesystems: tuple[ServerFilesystemSample, ...]
    # Identifies the concrete host-side measurement mechanism. No value alone
    # proves truth; production callers must only use the approved live probe.
    measurement_source: str


@dataclass(frozen=True)
class LocalVolumeSample:
    device_id: int
    paths: tuple[str, ...]
    total_bytes: int
    used_bytes: int
    free_bytes: int


@dataclass(frozen=True)
class ResourceLimits:
    minimum_system_free_bytes: int
    minimum_stage_free_bytes: int
    minimum_database_free_bytes: int
    minimum_wal_free_bytes: int
    minimum_temp_free_bytes: int
    maximum_server_sample_age_seconds: int = 30


class DatabaseServerProbe(ABC):
    """Provider contract for a separately verified host-side live probe.

    Implementations must read fresh SQL identity on a separate read-only
    connection, compare the system identifier with the actual container's
    ``pg_controldata``, inspect the live container and its mounts, resolve every
    data/WAL path, every registered permanent tablespace, and every effective
    temporary-tablespace path, and measure each distinct filesystem. The
    permanent-tablespace inventory must equal the full ``pg_tablespace``
    catalog result, including default/global and unused custom tablespaces. A
    generic callable, dict, cached report, or boolean attestation is not a
    compliant provider.
    """

    @abstractmethod
    def sample(self, expected_connection: DatabaseConnectionIdentity) -> DatabaseServerSnapshot:
        """Return a fresh fully covered snapshot or raise; never use caller SQL."""


class DockerCliRunner:
    """Narrow read-only Docker CLI adapter. It never invokes a shell."""

    def __init__(self, *, expected_context_name: str | None = None,
                 expected_endpoint: str | None = None) -> None:
        if (expected_context_name is None) != (expected_endpoint is None):
            raise DatabaseResourceGuardError("database_docker_context_unverified",
                                            "Both expected Docker context pins are required")
        self._expected_context_name = expected_context_name
        self._expected_endpoint = expected_endpoint
        self._context_name: str | None = None
        self._endpoint: str | None = None

    def _run(self, *args: str) -> str:
        try:
            command = ["docker", *args]
            if self._endpoint is not None and args and args[0] != "context":
                # Bind all DB inspections to the exact local endpoint which
                # was checked, even if a named context changes concurrently.
                command = ["docker", "--host", self._endpoint, *args]
            elif self._context_name is not None:
                command = ["docker", "--context", self._context_name, *args]
            env = os.environ.copy()
            for key in ("DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS_VERIFY",
                        "DOCKER_CERT_PATH", "DOCKER_API_VERSION"):
                env.pop(key, None)
            result = subprocess.run(
                command, check=True, capture_output=True, text=True,
                timeout=10, shell=False, env=env,
            )
        except Exception:
            raise DatabaseResourceGuardError("database_docker_unavailable",
                                            "Pinned local Docker inspection failed") from None
        return result.stdout.strip()

    def inspect_context(self) -> str:
        self._context_name = None
        self._endpoint = None
        name = self._run("context", "show")
        if not name or name.startswith("-") or not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
            raise DatabaseResourceGuardError("database_docker_context_unverified",
                                            "Docker context name is invalid")
        self._context_name = name
        endpoint = self._run("context", "inspect", name, "--format", "{{.Endpoints.docker.Host}}")
        try:
            endpoint = endpoint.strip('"')
        except Exception:
            raise DatabaseResourceGuardError("database_docker_context_unverified",
                                            "Docker context endpoint is malformed") from None
        if (not isinstance(endpoint, str) or "\x00" in endpoint or "/../" in endpoint
                or not endpoint.startswith(("npipe:////./pipe/", "unix:///"))):
            raise DatabaseResourceGuardError("database_docker_context_unverified",
                                            "Only a local named-pipe or Unix Docker endpoint is allowed")
        if (self._expected_context_name is not None
                and (name != self._expected_context_name or endpoint != self._expected_endpoint)):
            raise DatabaseResourceGuardError("database_docker_context_unverified",
                                            "Docker context differs from the controller pins")
        self._endpoint = endpoint
        return endpoint

    def inspect_container(self, container_id: str) -> dict[str, object]:
        try:
            safe = lambda template: self._run("inspect", "--type", "container", "--format", template, container_id)
            value = {
                "id": safe("{{.Id}}"), "image": safe("{{.Image}}"),
                "running": safe("{{.State.Running}}") == "true",
                "labels": {"project": safe('{{index .Config.Labels "com.docker.compose.project"}}'),
                           "service": safe('{{index .Config.Labels "com.docker.compose.service"}}')},
                "privileged": safe("{{.HostConfig.Privileged}}") == "true",
                "publish_all_ports": safe("{{.HostConfig.PublishAllPorts}}") == "true",
                "port_bindings": json.loads(safe("{{json .HostConfig.PortBindings}}")),
                "networks": json.loads(safe("{{json .NetworkSettings.Networks}}")),
                "mounts": json.loads(safe("{{json .Mounts}}")),
            }
        except DatabaseResourceGuardError:
            raise
        except Exception:
            raise DatabaseResourceGuardError("database_docker_identity_invalid",
                                            "Container inspection result is malformed") from None
        if not isinstance(value, dict):
            raise DatabaseResourceGuardError("database_docker_identity_invalid", "Container inspection is malformed")
        return value

    def inspect_network(self, network_id: str) -> dict[str, object]:
        try:
            value = json.loads(self._run("network", "inspect", "--format", "{{json .}}", network_id))
        except DatabaseResourceGuardError:
            raise
        except Exception:
            raise DatabaseResourceGuardError("database_docker_network_invalid",
                                            "Network inspection result is malformed") from None
        if not isinstance(value, dict):
            raise DatabaseResourceGuardError("database_docker_network_invalid", "Network inspection is malformed")
        return value

    def inspect_volume(self, volume_name: str) -> dict[str, object]:
        if not isinstance(volume_name, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", volume_name):
            raise DatabaseResourceGuardError("database_docker_volume_invalid", "Volume name is malformed")
        try:
            value = json.loads(self._run("volume", "inspect", "--format", "{{json .}}", volume_name))
        except DatabaseResourceGuardError:
            raise
        except Exception:
            raise DatabaseResourceGuardError("database_docker_volume_invalid", "Volume inspection result is malformed") from None
        if not isinstance(value, dict):
            raise DatabaseResourceGuardError("database_docker_volume_invalid", "Volume inspection is malformed")
        return value

    def volume_container_ids(self, volume_name: str) -> tuple[str, ...]:
        if not isinstance(volume_name, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", volume_name):
            raise DatabaseResourceGuardError("database_docker_volume_invalid", "Volume name is malformed")
        try:
            output = self._run("ps", "-aq", "--no-trunc", "--filter", "volume=" + volume_name)
        except DatabaseResourceGuardError:
            raise
        except Exception:
            raise DatabaseResourceGuardError("database_docker_volume_invalid", "Volume users could not be inspected") from None
        values = tuple(line for line in output.splitlines() if line)
        if any(not re.fullmatch(r"[0-9a-f]{64}", value) for value in values) or len(values) != len(set(values)):
            raise DatabaseResourceGuardError("database_docker_volume_invalid", "Volume user list is malformed")
        return values

    def exec(self, container_id: str, *argv: str) -> str:
        return self._run("exec", container_id, *argv)


class HostDockerComposeProbe(DatabaseServerProbe):
    """Read-only provider for one explicitly pinned, local disposable Compose DB.

    It is host-side only and is not an approved importer probe. The caller must
    pass a separate connection factory; the apply connection is never exposed
    to this provider. Every call obtains fresh SQL, Docker, filesystem, and
    timestamp evidence. No recursive size scan is performed.
    """

    def __init__(self, *, project: str, service: str, container_id: str,
                 image_id: str, network_id: str, connection_factory,
                 docker_runner: DockerCliRunner | None = None,
                 maximum_sample_age_seconds: int = 30) -> None:
        if (not isinstance(project, str) or not re.fullmatch(r"mosidi-test-[a-z0-9][a-z0-9_-]*", project)
                or not isinstance(service, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", service)
                or not re.fullmatch(r"[0-9a-f]{64}", container_id or "")
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id or "")
                or not re.fullmatch(r"[0-9a-f]{64}", network_id or "")
                or not callable(connection_factory)
                or isinstance(maximum_sample_age_seconds, bool)
                or not isinstance(maximum_sample_age_seconds, int)
                or maximum_sample_age_seconds <= 0):
            raise DatabaseResourceGuardError("database_probe_configuration_invalid",
                                            "Explicit disposable Compose pins are required")
        self.project, self.service = project, service
        self.container_id, self.image_id, self.network_id = container_id, image_id, network_id
        self.connection_factory = connection_factory
        self.docker = docker_runner or DockerCliRunner()
        self.maximum_sample_age_seconds = maximum_sample_age_seconds
        self._cache_ttl_seconds = 1.0
        self._cache_key: tuple[object, ...] | None = None
        self._cache_snapshot: DatabaseServerSnapshot | None = None
        self._cache_completed_at: float | None = None

    def _identity_cache_key(self, expected: DatabaseConnectionIdentity) -> tuple[object, ...]:
        return (self.project, self.service, self.container_id, self.image_id, self.network_id,
                expected.host, expected.port, expected.database, expected.role, expected.hostaddr)

    def sample(self, expected_connection: DatabaseConnectionIdentity) -> DatabaseServerSnapshot:
        """Use a one-second pinned snapshot cache; changed identity forces a live re-probe."""
        now = time.monotonic()
        key = self._identity_cache_key(expected_connection)
        if (self._cache_snapshot is not None and self._cache_key == key
                and self._cache_completed_at is not None
                and 0 <= now - self._cache_completed_at < self._cache_ttl_seconds):
            return self._cache_snapshot
        snapshot = self._sample_uncached(expected_connection)
        self._cache_key = key
        self._cache_snapshot = snapshot
        self._cache_completed_at = time.monotonic()
        return snapshot

    @staticmethod
    def _fail(code: str, message: str):
        raise DatabaseResourceGuardError(code, message)

    @staticmethod
    def _query(connection, sql: str):
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            return cursor.fetchall()
        finally:
            cursor.close()

    @staticmethod
    def _canonical(path: str) -> str:
        if not isinstance(path, str) or not path.startswith("/") or "\x00" in path:
            HostDockerComposeProbe._fail("database_path_unverified", "PostgreSQL path is not absolute")
        # realpath runs in the exact pinned container. Symlinks are accepted
        # only when the resolved target is subsequently proven on an inspected mount.
        return path

    def _sample_uncached(self, expected_connection: DatabaseConnectionIdentity) -> DatabaseServerSnapshot:
        started = time.monotonic()
        observed_at = datetime.now(timezone.utc)
        if not isinstance(expected_connection, DatabaseConnectionIdentity):
            self._fail("database_server_identity_invalid", "Connection identity is unavailable")
        try:
            client_address = ipaddress.ip_address(expected_connection.hostaddr or "")
        except ValueError:
            self._fail("database_client_address_unverified", "Driver hostaddr is missing or invalid")
        endpoint = self.docker.inspect_context()
        if not isinstance(endpoint, str) or not endpoint.startswith(("npipe:////./pipe/", "unix:///")):
            self._fail("database_docker_context_unverified", "Docker daemon is not local")
        inspected = self.docker.inspect_container(self.container_id)
        labels = inspected.get("labels")
        networks = inspected.get("networks")
        mounts = inspected.get("mounts")
        if (inspected.get("id") != self.container_id or inspected.get("image") != self.image_id
                or inspected.get("running") is not True or not isinstance(labels, Mapping)
                or labels.get("project") != self.project or labels.get("service") != self.service
                or inspected.get("privileged") is not False or inspected.get("publish_all_ports") is not False
                or inspected.get("port_bindings") not in (None, {})
                or not isinstance(networks, Mapping) or len(networks) != 1 or not isinstance(mounts, list)):
            self._fail("database_docker_identity_mismatch", "Live container differs from the explicit pins")
        net_name, net_value = next(iter(networks.items()))
        if not isinstance(net_value, Mapping) or net_value.get("NetworkID") != self.network_id:
            self._fail("database_docker_network_invalid", "Container is not on the pinned network")
        ip_text = net_value.get("IPAddress")
        aliases = net_value.get("Aliases")
        try:
            container_address = ipaddress.ip_address(ip_text)
        except ValueError:
            self._fail("database_docker_network_invalid", "Container network address is unavailable")
        if client_address != container_address or expected_connection.port != 5432:
            self._fail("database_server_identity_mismatch", "Connection endpoint does not resolve to the pinned container")
        network = self.docker.inspect_network(self.network_id)
        if (network.get("Id") != self.network_id or network.get("Name") != net_name
                or network.get("Internal") is not True
                or not isinstance(network.get("Containers"), Mapping)
                or self.container_id not in network["Containers"]):
            self._fail("database_docker_network_invalid", "Pinned network attachment is not independently verified")
        network_container = network["Containers"][self.container_id]
        if (not isinstance(network_container, Mapping)
                or network_container.get("IPv4Address", "").split("/")[0] != str(container_address)):
            self._fail("database_docker_network_invalid", "Network and container IP evidence disagree")

        probe = self.connection_factory()
        try:
            probe_info = getattr(probe, "info", None)
            if (probe_info is None or getattr(probe_info, "hostaddr", None) != str(client_address)
                    or getattr(probe_info, "port", None) != expected_connection.port
                    or getattr(probe_info, "dbname", None) != expected_connection.database
                    or getattr(probe_info, "user", None) != expected_connection.role):
                self._fail("database_server_identity_mismatch", "Separate SQL probe endpoint differs from the import endpoint")
            if not hasattr(probe, "autocommit"):
                self._fail("database_sql_probe_failed", "SQL probe driver cannot guarantee an idle read-only transaction")
            probe.autocommit = True
            # Explicitly read-only transaction on the separate probe connection.
            cursor = probe.cursor()
            try:
                cursor.execute("BEGIN READ ONLY")
                cursor.execute("SELECT system_identifier::text, host(inet_server_addr()), inet_server_port(), current_database(), current_user, current_setting('data_directory'), current_setting('temp_tablespaces'), (SELECT spcname FROM pg_tablespace WHERE oid=(SELECT dattablespace FROM pg_database WHERE datname=current_database())) FROM pg_control_system()")
                row = cursor.fetchone()
                cursor.execute("SELECT spcname, pg_tablespace_location(oid) FROM pg_tablespace ORDER BY spcname")
                tablespace_rows = cursor.fetchall()
                cursor.execute("ROLLBACK")
            finally:
                cursor.close()
        except DatabaseResourceGuardError:
            raise
        except Exception:
            self._fail("database_sql_probe_failed", "Read-only SQL identity probe failed")
        finally:
            try:
                probe.close()
            except Exception:
                pass
        if not isinstance(row, (tuple, list)) or len(row) != 8:
            self._fail("database_sql_probe_failed", "SQL identity result is incomplete")
        system_id, server_addr, server_port, dbname, role, data_dir, temp_setting, _db_tablespace = row
        try:
            if (not isinstance(server_addr, str) or ipaddress.ip_address(server_addr) != container_address
                    or server_port != expected_connection.port or dbname != expected_connection.database
                    or role != expected_connection.role):
                self._fail("database_server_identity_mismatch", "SQL identity differs from the pinned endpoint")
        except ValueError:
            self._fail("database_server_identity_mismatch", "SQL server address is invalid")
        if not isinstance(system_id, str) or not re.fullmatch(r"[0-9]{1,30}", system_id):
            self._fail("database_system_identifier_invalid", "SQL system identifier is invalid")
        data_dir = self._canonical(data_dir)
        control = self.docker.exec(self.container_id, "pg_controldata", "--pgdata", data_dir)
        match = re.search(r"(?im)^Database system identifier:\s*([0-9]+)\s*$", control)
        if not match or match.group(1) != system_id:
            self._fail("database_system_identifier_mismatch", "SQL and pinned-container system identifiers differ")

        tablespaces: dict[str, str] = {}
        for item in tablespace_rows:
            if not isinstance(item, (tuple, list)) or len(item) != 2 or not isinstance(item[0], str):
                self._fail("database_permanent_tablespace_unverified", "pg_tablespace inventory is malformed")
            name, location = item
            if name in tablespaces:
                self._fail("database_permanent_tablespace_unverified", "pg_tablespace inventory contains duplicates")
            if name in ("pg_default", "pg_global"):
                if location not in ("", None):
                    self._fail("database_permanent_tablespace_unverified", "Built-in tablespace location is unexpected")
                tablespaces[name] = str(PurePosixPath(data_dir) / ("base" if name == "pg_default" else "global"))
            else:
                if not isinstance(location, str) or not location.startswith("/"):
                    self._fail("database_permanent_tablespace_unverified", "Custom tablespace location is missing")
                tablespaces[name] = location
        if not {"pg_default", "pg_global"}.issubset(tablespaces):
            self._fail("database_permanent_tablespace_unverified", "Complete pg_tablespace inventory is required")
        # A separate probe session cannot attest a session-specific SET
        # temp_tablespaces made on the import connection. Treat every
        # registered tablespace as a possible temp target instead; the guard
        # consequently applies the temp reserve to the full catalog inventory.
        temp_names = tuple(sorted(tablespaces))
        wal_dir = str(PurePosixPath(data_dir) / "pg_wal")
        areas: dict[str, str] = {"data": data_dir, "wal": wal_dir}
        areas.update({f"tablespace:{name}": path for name, path in tablespaces.items()})
        areas.update({f"temp:{name}": tablespaces[name] for name in temp_names})
        # Resolve all paths inside the container, then bind each to an inspected
        # Docker mount and a fresh mountinfo/statfs/df sample. No du scan.
        resolved: dict[str, str] = {}
        realpaths: dict[str, str] = {}
        for area, path in areas.items():
            real = realpaths.get(path)
            if real is None:
                real = self.docker.exec(self.container_id, "realpath", "-e", path).strip()
                realpaths[path] = real
            if not _canonical_container_path(real):
                self._fail("database_path_unverified", "Resolved PostgreSQL path is not canonical")
            resolved[area] = real
        mountinfo = self.docker.exec(self.container_id, "cat", "/proc/self/mountinfo")
        mount_records = _parse_mountinfo(mountinfo)
        fs_by_id: dict[str, dict[str, object]] = {}
        path_measurements: dict[str, dict[str, object]] = {}
        for area, path in resolved.items():
            matching_mounts = [(dest, m) for dest, m in mount_records.items()
                               if path == dest or path.startswith(dest.rstrip("/") + "/")]
            if not matching_mounts:
                self._fail("database_mount_evidence_missing", "PostgreSQL path has no container mount evidence")
            mountpoint, record = max(matching_mounts, key=lambda pair: len(pair[0]))
            if not any(isinstance(m, Mapping) and m.get("Destination") == mountpoint for m in mounts):
                self._fail("database_mount_evidence_missing", "PostgreSQL filesystem is not a Docker-inspected mount")
            measurement = path_measurements.get(path)
            if measurement is None:
                stat_result = self.docker.exec(self.container_id, "stat", "-c", "%d %Hd:%Ld", path).strip()
                df_result = self.docker.exec(self.container_id, "df", "-B1", "--output=size,used,avail", path)
                try:
                    stat_fields = stat_result.split()
                    if len(stat_fields) != 2 or not stat_fields[0].isdecimal() or stat_fields[1] != record["device"]:
                        raise ValueError
                    device_id = str(record["device"])
                    nums = [int(x) for x in df_result.splitlines()[-1].split()]
                    if len(nums) != 3 or nums[0] <= 0 or min(nums) < 0:
                        raise ValueError
                except Exception:
                    self._fail("database_filesystem_sample_invalid", "Fresh container filesystem counters are invalid")
                measurement = {
                    "mount_id": str(record["mount_id"]), "mountpoint": mountpoint,
                    "device_id": device_id, "filesystem_type": record["fstype"],
                    "total": nums[0], "used": nums[1], "available": nums[2],
                }
                path_measurements[path] = measurement
            elif (measurement["mount_id"] != str(record["mount_id"])
                  or measurement["mountpoint"] != mountpoint
                  or measurement["device_id"] != record["device"]
                  or measurement["filesystem_type"] != record["fstype"]):
                self._fail("database_filesystem_sample_invalid", "Resolved path has inconsistent mount evidence")
            device_id = str(measurement["device_id"])
            nums = (measurement["total"], measurement["used"], measurement["available"])
            mid = str(record["mount_id"])
            fs = fs_by_id.get(mid)
            if fs is None:
                fs = {"mount_id": mountpoint, "device_id": device_id,
                      "filesystem_type": record["fstype"], "total": int(nums[0]),
                      "used": int(nums[1]), "available": int(nums[2]), "areas": {}}
                fs_by_id[mid] = fs
            else:
                if (fs["mount_id"] != mountpoint or fs["device_id"] != device_id
                        or fs["filesystem_type"] != record["fstype"]
                        or fs["total"] != int(nums[0])):
                    self._fail("database_filesystem_sample_invalid", "Mount identity or total capacity changed during measurement")
                fs["used"] = max(int(fs["used"]), int(nums[1]))
                fs["available"] = min(int(fs["available"]), int(nums[2]))
            fs["areas"][area] = path
        filesystems = tuple(ServerFilesystemSample(
            mount_id=str(value["mount_id"]), device_id=str(value["device_id"]),
            filesystem_type=str(value["filesystem_type"]), total_bytes=int(value["total"]),
            used_bytes=int(value["used"]), available_bytes=int(value["available"]),
            area_paths=value["areas"],
        ) for value in fs_by_id.values())
        if self.docker.inspect_context() != endpoint:
            self._fail("database_docker_context_unverified", "Docker context changed during the live probe")
        if time.monotonic() - started > self.maximum_sample_age_seconds:
            self._fail("database_server_sample_stale", "Live resource measurement exceeded its freshness window")
        connection = DatabaseConnectionIdentity(expected_connection.host, expected_connection.port,
                                                expected_connection.database, expected_connection.role,
                                                str(client_address))
        identity = DatabaseServerIdentity(
            connection=connection, system_identifier=system_id, server_address=str(container_address),
            server_port=int(server_port), compose_project=self.project, compose_service=self.service,
            container_id=self.container_id, image_id=self.image_id, data_directory=resolved["data"],
            wal_directory=resolved["wal"], temp_tablespaces=temp_names,
            temp_tablespace_paths={name: resolved[f"temp:{name}"] for name in temp_names},
            registered_tablespaces=tuple(sorted(tablespaces)),
            permanent_tablespace_paths={name: resolved[f"tablespace:{name}"] for name in tablespaces},
        )
        return DatabaseServerSnapshot(identity, observed_at, filesystems, "docker-host-live-mounts")


def _parse_mountinfo(value: str) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    if not isinstance(value, str):
        raise DatabaseResourceGuardError("database_mount_evidence_missing", "Container mount table is unavailable")
    unescape = lambda part: re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), part)
    for line in value.splitlines():
        try:
            left, right = line.split(" - ", 1)
            a, b = left.split(), right.split()
            mid, device, path = a[0], a[2], unescape(a[4])
            fstype = b[0]
            if not _canonical_container_path(path):
                raise ValueError
            result[path] = {"mount_id": mid, "device": device, "fstype": fstype}
        except Exception:
            raise DatabaseResourceGuardError("database_mount_evidence_missing", "Container mount table is malformed") from None
    if not result:
        raise DatabaseResourceGuardError("database_mount_evidence_missing", "Container mount table is empty")
    return result


def approved_live_probe_types() -> tuple[type[DatabaseServerProbe], ...]:
    """Resolve the single exact lease-bound importer probe without import cycles."""
    try:
        from .lease_bound_database_probe import LeaseBoundUnixSocketDatabaseProbe
    except Exception:
        return ()
    return (LeaseBoundUnixSocketDatabaseProbe,)


@dataclass(frozen=True)
class _ConnectionState:
    identity: DatabaseConnectionIdentity
    transaction_status: object | None


def _connection_state(connection: object) -> _ConnectionState:
    info = getattr(connection, "info", None)
    if info is None:
        raise DatabaseResourceGuardError("connection_identity_unavailable", "PostgreSQL connection identity is unavailable")
    host = getattr(info, "host", None)
    port = getattr(info, "port", None)
    database = getattr(info, "dbname", None)
    role = getattr(info, "user", None)
    if (not isinstance(host, str) or not host.strip()
            or isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535
            or not isinstance(database, str) or not database
            or not isinstance(role, str) or not role):
        raise DatabaseResourceGuardError("connection_identity_unavailable", "PostgreSQL connection identity is incomplete")
    status = getattr(info, "transaction_status", None)
    hostaddr = getattr(info, "hostaddr", None)
    if hostaddr is not None and (not isinstance(hostaddr, str) or not hostaddr.strip()):
        raise DatabaseResourceGuardError("connection_identity_unavailable", "PostgreSQL hostaddr is invalid")
    return _ConnectionState(DatabaseConnectionIdentity(host.strip(), port, database, role,
                                                       hostaddr.strip() if hostaddr else None), status)


def _host_key(value: str) -> str:
    value = value.strip().rstrip(".").lower()
    try:
        return ipaddress.ip_address(value).compressed
    except ValueError:
        return value


def _canonical_container_path(value: str) -> bool:
    if not isinstance(value, str) or not value.startswith("/"):
        return False
    path = PurePosixPath(value)
    return ".." not in path.parts and "." not in path.parts and str(path) == value


def validate_server_snapshot(
    snapshot: DatabaseServerSnapshot,
    expected_connection: DatabaseConnectionIdentity,
    *,
    now: datetime | None = None,
    maximum_age_seconds: int = 30,
) -> None:
    """Validate freshness, identity, and complete area-to-filesystem coverage."""
    if not isinstance(snapshot, DatabaseServerSnapshot):
        raise DatabaseResourceGuardError("database_server_probe_invalid", "A typed live server snapshot is required")
    ident = snapshot.identity
    if not isinstance(ident, DatabaseServerIdentity):
        raise DatabaseResourceGuardError("database_server_identity_invalid", "Database server identity is missing")
    connection = ident.connection
    if (not isinstance(connection, DatabaseConnectionIdentity)
            or _host_key(connection.host) != _host_key(expected_connection.host)
            or connection.port != expected_connection.port
            or connection.database != expected_connection.database
            or connection.role != expected_connection.role
            or (expected_connection.hostaddr is not None
                and connection.hostaddr != expected_connection.hostaddr)):
        raise DatabaseResourceGuardError("database_server_identity_mismatch", "Live server probe does not match the import connection")
    if (not isinstance(ident.system_identifier, str)
            or not re.fullmatch(r"[0-9]{1,30}", ident.system_identifier)
            or int(ident.system_identifier) <= 0):
        raise DatabaseResourceGuardError("database_system_identifier_invalid", "PostgreSQL system identifier is invalid")
    try:
        address = ipaddress.ip_address(ident.server_address)
    except (TypeError, ValueError):
        raise DatabaseResourceGuardError("database_server_identity_invalid", "PostgreSQL server address is invalid") from None
    if (isinstance(ident.server_port, bool) or not isinstance(ident.server_port, int)
            or not 1 <= ident.server_port <= 65535
            or not ident.compose_project or not ident.compose_service
            or not re.fullmatch(r"[0-9a-f]{64}", ident.container_id or "")
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", ident.image_id or "")):
        raise DatabaseResourceGuardError("database_server_identity_invalid", "Live Docker identity is incomplete")
    # The driver reports the endpoint the apply connection actually selected.
    # A probe must establish that it resolves to the same server address/port.
    try:
        expected_host_is_ip = ipaddress.ip_address(expected_connection.host)
    except ValueError:
        expected_host_is_ip = None
    if expected_host_is_ip is not None and expected_host_is_ip != address:
        raise DatabaseResourceGuardError("database_server_identity_mismatch", "Probe address differs from the import connection")
    if ident.server_port != expected_connection.port:
        raise DatabaseResourceGuardError("database_server_identity_mismatch", "Probe port differs from the import connection")

    if (not isinstance(ident.registered_tablespaces, tuple)
            or not {"pg_default", "pg_global"}.issubset(ident.registered_tablespaces)
            or any(not isinstance(name, str) or not name for name in ident.registered_tablespaces)
            or len(set(ident.registered_tablespaces)) != len(ident.registered_tablespaces)
            or not isinstance(ident.permanent_tablespace_paths, Mapping)
            or set(ident.permanent_tablespace_paths) != set(ident.registered_tablespaces)):
        raise DatabaseResourceGuardError("database_permanent_tablespace_unverified", "Complete registered permanent-tablespace inventory and paths are required")
    if (not isinstance(ident.temp_tablespaces, tuple) or not ident.temp_tablespaces
            or any(not isinstance(name, str) or not name for name in ident.temp_tablespaces)
            or len(set(ident.temp_tablespaces)) != len(ident.temp_tablespaces)
            or not isinstance(ident.temp_tablespace_paths, Mapping)
            or set(ident.temp_tablespace_paths) != set(ident.temp_tablespaces)
            or not set(ident.temp_tablespaces).issubset(ident.registered_tablespaces)):
        raise DatabaseResourceGuardError("database_temp_tablespace_unverified", "All effective temporary tablespaces must be identified")
    if not _canonical_container_path(ident.data_directory) or not _canonical_container_path(ident.wal_directory):
        raise DatabaseResourceGuardError("database_path_unverified", "PGDATA and WAL paths must be canonical absolute server paths")
    for path in ident.temp_tablespace_paths.values():
        if not _canonical_container_path(path):
            raise DatabaseResourceGuardError("database_path_unverified", "Every temp-tablespace path must be canonical and absolute")
    for name, path in ident.permanent_tablespace_paths.items():
        expected = (str(PurePosixPath(ident.data_directory) / "base") if name == "pg_default"
                    else str(PurePosixPath(ident.data_directory) / "global") if name == "pg_global"
                    else path)
        if not _canonical_container_path(path) or path != expected:
            raise DatabaseResourceGuardError("database_path_unverified", "Every permanent tablespace must have a canonical server path")

    current = now or datetime.now(timezone.utc)
    if (not isinstance(current, datetime) or not isinstance(snapshot.observed_at, datetime)
            or current.tzinfo is None or snapshot.observed_at.tzinfo is None):
        raise DatabaseResourceGuardError("database_server_sample_stale", "Server sample timestamps must include a timezone")
    age = current.astimezone(timezone.utc) - snapshot.observed_at.astimezone(timezone.utc)
    if (age < timedelta(seconds=-5) or age > timedelta(seconds=maximum_age_seconds)
            or maximum_age_seconds <= 0):
        raise DatabaseResourceGuardError("database_server_sample_stale", "Live server resource sample is stale")
    if snapshot.measurement_source != "docker-host-live-mounts":
        raise DatabaseResourceGuardError("database_mount_evidence_missing", "An independently verified host-side mount measurement is required")

    required_areas = ({"data", "wal"}
                      | {f"temp:{name}" for name in ident.temp_tablespaces}
                      | {f"tablespace:{name}" for name in ident.registered_tablespaces})
    seen_areas: set[str] = set()
    seen_devices: set[str] = set()
    for fs in snapshot.filesystems:
        if not isinstance(fs, ServerFilesystemSample):
            raise DatabaseResourceGuardError("database_filesystem_sample_invalid", "Server filesystem sample is malformed")
        if (not fs.mount_id or not fs.device_id or not fs.filesystem_type
                or isinstance(fs.total_bytes, bool) or not isinstance(fs.total_bytes, int) or fs.total_bytes <= 0
                or isinstance(fs.used_bytes, bool) or not isinstance(fs.used_bytes, int) or fs.used_bytes < 0
                or isinstance(fs.available_bytes, bool) or not isinstance(fs.available_bytes, int) or fs.available_bytes < 0
                or fs.used_bytes > fs.total_bytes or fs.available_bytes > fs.total_bytes
                or not isinstance(fs.area_paths, Mapping) or not fs.area_paths):
            raise DatabaseResourceGuardError("database_filesystem_sample_invalid", "Server filesystem counters or mount identity are invalid")
        if fs.device_id in seen_devices:
            raise DatabaseResourceGuardError("database_filesystem_sample_invalid", "A filesystem must be sampled once and shared areas deduplicated")
        seen_devices.add(fs.device_id)
        for area, path in fs.area_paths.items():
            if area not in required_areas or area in seen_areas or not _canonical_container_path(path):
                raise DatabaseResourceGuardError("database_path_coverage_incomplete", "Database, WAL, or temp filesystem mapping is missing or ambiguous")
            if area == "data":
                expected_path = ident.data_directory
            elif area == "wal":
                expected_path = ident.wal_directory
            elif area.startswith("temp:"):
                expected_path = ident.temp_tablespace_paths[area.removeprefix("temp:")]
            else:
                expected_path = ident.permanent_tablespace_paths[area.removeprefix("tablespace:")]
            if path != expected_path:
                raise DatabaseResourceGuardError("database_path_coverage_incomplete", "Measured mount path does not match the live PostgreSQL path")
            seen_areas.add(area)
    if seen_areas != required_areas:
        raise DatabaseResourceGuardError("database_path_coverage_incomplete", "Every data, WAL, and temp tablespace filesystem must be measured")


def _system_root() -> Path:
    if os.name == "nt":
        drive = os.environ.get("SystemDrive")
        if not isinstance(drive, str) or not drive:
            raise DatabaseResourceGuardError("local_storage_unavailable", "Windows system volume could not be resolved")
        return Path(drive + "\\")
    return Path("/")


def measure_local_volumes(paths: Sequence[Path], *, system_root: Path | None = None) -> tuple[LocalVolumeSample, ...]:
    """Measure execution-host stage/system volumes, never the DB server."""
    if not paths:
        raise DatabaseResourceGuardError("stage_paths_missing", "At least one local stage path is required")
    root = system_root or _system_root()
    candidates = [root, *paths]
    by_device: dict[int, dict[str, object]] = {}
    try:
        for candidate in candidates:
            path = Path(candidate)
            if not path.is_absolute():
                raise ValueError("relative path")
            resolved = path.resolve(strict=True)
            if path.is_symlink() or not (resolved.is_dir() or resolved.is_file()):
                raise ValueError("unsafe stage path")
            st = resolved.stat()
            current = by_device.get(st.st_dev)
            if current is None:
                usage = shutil.disk_usage(resolved)
                by_device[st.st_dev] = {
                    "paths": [str(resolved)], "total": usage.total,
                    "used": usage.used, "free": usage.free,
                }
            else:
                current["paths"].append(str(resolved))  # type: ignore[union-attr]
    except Exception:
        raise DatabaseResourceGuardError("local_storage_unavailable", "Local stage/system storage could not be measured safely") from None
    return tuple(
        LocalVolumeSample(device, tuple(sorted(set(values["paths"]))), values["total"], values["used"], values["free"])
        for device, values in sorted(by_device.items())
    )


class DatabaseResourceGuard:
    """Repeatedly check local stages and an independently measured DB server."""

    def __init__(
        self,
        *,
        stage_paths: Sequence[Path],
        limits: ResourceLimits,
        probe: DatabaseServerProbe | None = None,
        system_root: Path | None = None,
    ) -> None:
        if (not isinstance(limits, ResourceLimits)
                or any(isinstance(v, bool) or not isinstance(v, int) or v <= 0 for v in (
                    limits.minimum_system_free_bytes, limits.minimum_stage_free_bytes,
                    limits.minimum_database_free_bytes, limits.minimum_wal_free_bytes,
                    limits.minimum_temp_free_bytes, limits.maximum_server_sample_age_seconds))):
            raise DatabaseResourceGuardError("resource_limits_invalid", "Explicit positive resource limits are required")
        if probe is not None and not isinstance(probe, DatabaseServerProbe):
            raise DatabaseResourceGuardError("database_server_probe_invalid", "Only a DatabaseServerProbe implementation is accepted")
        self._stage_paths = tuple(Path(p) for p in stage_paths)
        self._limits = limits
        self._probe = probe
        self._system_root = system_root

    def check(self, connection: object) -> DatabaseServerSnapshot:
        """Fail closed; never issue SQL or change transaction state on connection."""
        before = _connection_state(connection)
        local = measure_local_volumes(self._stage_paths, system_root=self._system_root)
        # Root volume and stage volumes are kept distinct even when they share a
        # device; local measurements describe only this process's machine.
        system_path = (self._system_root or _system_root()).resolve(strict=True)
        system_device = system_path.stat().st_dev
        for volume in local:
            required = self._limits.minimum_stage_free_bytes
            if volume.device_id == system_device:
                required = max(required, self._limits.minimum_system_free_bytes)
            if volume.free_bytes < required:
                raise DatabaseResourceGuardError("local_storage_below_reserve", "Local system or stage volume is below its free-space reserve")
        if self._probe is None or type(self._probe) not in approved_live_probe_types():
            raise DatabaseResourceGuardError("database_server_probe_unavailable", "No independently verified PostgreSQL host/mount probe is available")
        snapshot = self._probe.sample(before.identity)
        validate_server_snapshot(
            snapshot, before.identity,
            maximum_age_seconds=self._limits.maximum_server_sample_age_seconds,
        )
        thresholds = {
            "data": self._limits.minimum_database_free_bytes,
            "wal": self._limits.minimum_wal_free_bytes,
        }
        for fs in snapshot.filesystems:
            required = max((thresholds.get(area,
                                           self._limits.minimum_database_free_bytes
                                           if area.startswith("tablespace:")
                                           else self._limits.minimum_temp_free_bytes)
                            for area in fs.area_paths), default=0)
            if fs.available_bytes < required:
                raise DatabaseResourceGuardError("database_storage_below_reserve", "A PostgreSQL data/WAL/temp filesystem is below its free-space reserve")
        after = _connection_state(connection)
        if after != before:
            raise DatabaseResourceGuardError("import_connection_changed", "Resource probe changed the caller-owned import connection")
        return snapshot
