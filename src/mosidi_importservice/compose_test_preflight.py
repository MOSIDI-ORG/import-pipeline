"""Deny-by-default shape check for the disposable Compose test render only.

This checks normalized ``docker compose config --format json`` before one
explicit service create. It is not a runtime authorization or a complete test
controller. The caller must enforce the phase-specific ``create`` target,
private-root ownership/mode, live Docker/network/volume identity, container-ID
pinning, and the unchanged CLI's fresh lease and exact-target checks.
"""
from __future__ import annotations

from dataclasses import dataclass
import ipaddress
import os
from pathlib import Path
import re
import stat
from typing import Mapping


class ComposeTestPreflightError(ValueError):
    """Stable safe error code; never includes config values or secret paths."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class _Mount:
    kind: str
    source: str
    read_only: bool
    source_kind: str = "file"


_TAG = re.compile(r"[0-9a-f]{12}\Z")
_IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}\Z")
_TEST_LABEL = "com.mosidi.test-run"
_TOP_KEYS = {"name", "networks", "services", "volumes"}
_DATABASE_KEYS = {
    "profiles", "cpus", "command", "container_name", "entrypoint", "environment",
    "healthcheck", "image", "labels", "logging", "mem_limit", "memswap_limit",
    "networks", "pids_limit", "read_only", "security_opt", "tmpfs", "volumes",
}
_BASE_IMPORTER_KEYS = {
    "build", "command", "entrypoint", "environment", "init", "networks", "read_only",
    "tmpfs", "volumes",
}
_FULL_IMPORTER_KEYS = {
    "build", "cap_drop", "cpus", "command", "container_name", "entrypoint", "environment",
    "image", "init", "labels", "logging", "mem_limit", "memswap_limit", "networks",
    "pids_limit", "read_only", "security_opt", "tmpfs", "user", "volumes",
}
_HEALTHCHECK = {
    "test": ["CMD-SHELL", 'pg_isready -U "$${POSTGRES_USER:-postgres}" -d "$${POSTGRES_DB:-postgres}"'],
    "timeout": "5s", "interval": "10s", "retries": 12,
}
_DB_TMPFS = {
    "/tmp": frozenset({"size=67108864", "nosuid", "nodev", "noexec"}),
    "/var/run/postgresql": frozenset({"size=67108864", "nosuid", "nodev", "noexec"}),
}
_IMPORTER_TMPFS = {"/tmp": frozenset({"size=268435456", "nosuid", "nodev", "noexec"})}


def _fail(code: str) -> None:
    raise ComposeTestPreflightError(code)


def _mapping(value: object, code: str) -> Mapping[str, object]:
    if not isinstance(value, Mapping):
        _fail(code)
    return value


def _keys(value: Mapping[str, object], expected: set[str], code: str) -> None:
    if set(value) != expected:
        _fail(code)


def _path_key(value: str) -> str:
    return os.path.normcase(os.path.normpath(os.path.abspath(value)))


def _size_bytes(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value >= 0:
        return value
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"([0-9]+)([kKmMgG]?)", value)
    if match is None:
        return None
    factor = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3}[match.group(2).lower()]
    return int(match.group(1)) * factor


def _cpu_one(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and value == 1


def _check_root(root: Path, tag: str) -> None:
    if not root.is_absolute() or root.name != ".mosidi-guard-e2e-" + tag:
        _fail("test_root_invalid")
    try:
        info = root.lstat()
    except OSError:
        _fail("test_root_missing")
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        _fail("test_root_type_invalid")
    try:
        resolved = root.resolve(strict=True)
    except OSError:
        _fail("test_root_missing")
    if resolved != root:
        _fail("test_root_symlink")
    if os.name == "posix" and stat.S_IMODE(info.st_mode) != 0o700:
        _fail("test_root_mode_invalid")


def _check_empty_env_file(path: Path) -> None:
    nofollow = getattr(os, "O_NOFOLLOW", None)
    if nofollow is None:
        _fail("env_file_nofollow_unavailable")
    try:
        before = path.lstat()
    except OSError:
        _fail("env_file_missing")
    if stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        _fail("env_file_type_invalid")
    try:
        fd = os.open(path, os.O_RDONLY | nofollow | getattr(os, "O_NONBLOCK", 0))
    except OSError:
        _fail("env_file_unreadable")
    try:
        opened = os.fstat(fd)
        if (not stat.S_ISREG(opened.st_mode)
                or (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)):
            _fail("env_file_identity_mismatch")
        if opened.st_size != 0:
            _fail("env_file_not_empty")
    except OSError:
        _fail("env_file_unreadable")
    finally:
        try:
            os.close(fd)
        except OSError:
            _fail("env_file_unreadable")


def _check_no_dotenv(root: Path) -> None:
    try:
        root.joinpath(".env").lstat()
    except FileNotFoundError:
        return
    except OSError:
        _fail("dotenv_unreadable")
    _fail("dotenv_unexpected")


def _check_bind_source(root: Path, source: str, expected_kind: str) -> None:
    path = Path(source)
    if not path.is_absolute():
        _fail("mount_source_not_absolute")
    if path == root:
        if expected_kind != "directory":
            _fail("mount_source_type_invalid")
        return
    try:
        relative = path.relative_to(root)
    except ValueError:
        _fail("mount_source_outside_test_root")
    if not relative.parts or any(part in ("", ".", "..") for part in relative.parts):
        _fail("mount_source_outside_test_root")
    current = root
    for index, part in enumerate(relative.parts):
        current = current / part
        try:
            info = current.lstat()
        except OSError:
            _fail("mount_source_missing")
        if stat.S_ISLNK(info.st_mode):
            _fail("mount_source_symlink")
        last = index == len(relative.parts) - 1
        if not last and not stat.S_ISDIR(info.st_mode):
            _fail("mount_source_parent_type_invalid")
        if last and expected_kind == "directory" and not stat.S_ISDIR(info.st_mode):
            _fail("mount_source_type_invalid")
        if last and expected_kind == "file" and not stat.S_ISREG(info.st_mode):
            _fail("mount_source_type_invalid")


def _mounts(service: Mapping[str, object], expected: Mapping[str, _Mount], root: Path) -> None:
    raw = service.get("volumes")
    if not isinstance(raw, list):
        _fail("mounts_missing")
    targets = [item.get("target") for item in raw if isinstance(item, Mapping)]
    if len(targets) != len(raw) or any(not isinstance(target, str) for target in targets):
        _fail("mount_invalid")
    if len(targets) != len(set(targets)):
        _fail("mount_target_duplicate")
    if set(targets) != set(expected):
        _fail("mount_target_mismatch")
    for raw_item in raw:
        item = _mapping(raw_item, "mount_invalid")
        target = item["target"]
        wanted = expected[target]
        source = item.get("source")
        if not isinstance(source, str) or item.get("type") != wanted.kind:
            _fail("mount_identity_mismatch")
        if wanted.kind == "volume":
            _keys(item, {"type", "source", "target"}, "mount_options_unexpected")
            if source != wanted.source:
                _fail("mount_source_mismatch")
            continue
        expected_keys = {"type", "source", "target", "bind"}
        if wanted.read_only:
            expected_keys.add("read_only")
        _keys(item, expected_keys, "mount_options_unexpected")
        if wanted.read_only and item.get("read_only") is not True:
            _fail("mount_readonly_mismatch")
        bind = _mapping(item.get("bind"), "bind_options_invalid")
        _keys(bind, {"create_host_path"}, "bind_options_unexpected")
        if bind.get("create_host_path") is not False:
            _fail("bind_options_unexpected")
        if _path_key(source) != _path_key(wanted.source):
            _fail("mount_source_mismatch")
        _check_bind_source(root, source, wanted.source_kind)


def _tmpfs(service: Mapping[str, object], expected: Mapping[str, frozenset[str]]) -> None:
    raw = service.get("tmpfs")
    if not isinstance(raw, list):
        _fail("tmpfs_missing")
    actual: dict[str, frozenset[str]] = {}
    for entry in raw:
        if not isinstance(entry, str) or ":" not in entry:
            _fail("tmpfs_invalid")
        target, options = entry.split(":", 1)
        flags = set(options.split(","))
        flags.discard("rw")
        normalized: set[str] = set()
        for flag in flags:
            if flag.startswith("size="):
                size = _size_bytes(flag[5:])
                if size is None:
                    _fail("tmpfs_invalid")
                normalized.add("size=" + str(size))
            else:
                normalized.add(flag)
        if target in actual:
            _fail("tmpfs_target_duplicate")
        actual[target] = frozenset(normalized)
    if actual != expected:
        _fail("tmpfs_mismatch")


def _build(service: Mapping[str, object], root: Path) -> None:
    build = _mapping(service.get("build"), "build_invalid")
    _keys(build, {"context", "dockerfile"}, "build_options_unexpected")
    context = build.get("context")
    if not isinstance(context, str) or _path_key(context) != _path_key(str(root)):
        _fail("build_context_mismatch")
    _check_bind_source(root, context, "directory")
    if build.get("dockerfile") != "Dockerfile":
        _fail("build_dockerfile_mismatch")


def _service_networks(service: Mapping[str, object], *, database: bool) -> None:
    networks = _mapping(service.get("networks"), "service_networks_invalid")
    _keys(networks, {"isolated"}, "service_network_mismatch")
    isolated = _mapping(networks["isolated"], "service_network_invalid")
    if database:
        _keys(isolated, {"aliases"}, "service_network_options_unexpected")
        if isolated.get("aliases") != ["postgis"]:
            _fail("service_network_alias_mismatch")
    elif isolated:
        _fail("service_network_options_unexpected")


def _database_service(service: Mapping[str, object], *, root: Path, tag: str,
                      image_id: str) -> None:
    _keys(service, _DATABASE_KEYS, "database_fields_unexpected")
    project = "mosidi-test-" + tag
    if (service.get("image") != image_id or service.get("container_name") != project + "-postgres"
            or service.get("profiles") != ["local-db"] or service.get("command") is not None
            or service.get("entrypoint") is not None or service.get("read_only") is not True
            or service.get("security_opt") != ["no-new-privileges:true"]):
        _fail("database_identity_or_runtime_mismatch")
    if not _IMAGE_ID.fullmatch(image_id):
        _fail("image_pin_invalid")
    labels = _mapping(service.get("labels"), "database_labels_invalid")
    _keys(labels, {_TEST_LABEL}, "database_labels_unexpected")
    if labels.get(_TEST_LABEL) != tag:
        _fail("service_test_label_mismatch")
    if service.get("logging") != {"driver": "none"}:
        _fail("database_logging_mismatch")
    if service.get("healthcheck") != _HEALTHCHECK:
        _fail("database_healthcheck_mismatch")
    if (_size_bytes(service.get("mem_limit")) != 1024**3
            or _size_bytes(service.get("memswap_limit")) != 1024**3
            or service.get("pids_limit") != 128 or not _cpu_one(service.get("cpus"))):
        _fail("database_resource_limits_mismatch")
    env = _mapping(service.get("environment"), "database_environment_invalid")
    _keys(env, {"PGDATA", "POSTGRES_DB", "POSTGRES_HOST_AUTH_METHOD", "POSTGRES_INITDB_ARGS",
                "POSTGRES_PASSWORD_FILE", "POSTGRES_USER"}, "database_environment_unexpected")
    if env != {
        "PGDATA": "/var/lib/postgresql/data", "POSTGRES_DB": "mosidi_e2e_" + tag,
        "POSTGRES_HOST_AUTH_METHOD": "scram-sha-256",
        "POSTGRES_INITDB_ARGS": "--auth-host=scram-sha-256",
        "POSTGRES_PASSWORD_FILE": "/run/secrets/test-password", "POSTGRES_USER": "postgres",
    }:
        _fail("database_environment_mismatch")
    _service_networks(service, database=True)
    _tmpfs(service, _DB_TMPFS)
    _mounts(service, {
        "/var/lib/postgresql": _Mount("volume", "mosidi_postgis_data", False),
        "/run/secrets/test-password": _Mount("bind", str(root / "host-db-password"), True),
    }, root)


def _base_importer(service: Mapping[str, object], *, root: Path) -> None:
    _keys(service, _BASE_IMPORTER_KEYS, "base_importer_fields_unexpected")
    _build(service, root)
    if (service.get("command") is not None or service.get("entrypoint") is not None
            or service.get("init") is not True or service.get("read_only") is not True):
        _fail("base_importer_runtime_mismatch")
    env = _mapping(service.get("environment"), "base_importer_environment_invalid")
    if env != {"POSTGRES_PASSWORD": ""}:
        _fail("base_importer_environment_mismatch")
    _service_networks(service, database=False)
    _tmpfs(service, _IMPORTER_TMPFS)
    client = root / "client"
    _mounts(service, {
        "/data/config": _Mount("bind", str(client / "base-config"), True, "directory"),
        "/data/input": _Mount("bind", str(client / "base-input"), True, "directory"),
        "/data/work": _Mount("bind", str(client / "work"), False, "directory"),
    }, root)


def _full_importer(service: Mapping[str, object], *, root: Path, tag: str,
                   image_id: str, database_address: str) -> None:
    _keys(service, _FULL_IMPORTER_KEYS, "importer_fields_unexpected")
    project = "mosidi-test-" + tag
    if (not _IMAGE_ID.fullmatch(image_id) or service.get("image") != image_id
            or service.get("container_name") != project + "-importer"
            or service.get("init") is not True or service.get("read_only") is not True
            or service.get("user") != "10001:10001"
            or service.get("cap_drop") != ["ALL"]
            or service.get("security_opt") != ["no-new-privileges:true"]
            or service.get("entrypoint") != ["/opt/mosidi-venv/bin/python"]
            or service.get("command") != ["-B", "/runner.py"]):
        _fail("importer_identity_or_runtime_mismatch")
    labels = _mapping(service.get("labels"), "importer_labels_invalid")
    _keys(labels, {_TEST_LABEL}, "importer_labels_unexpected")
    if labels.get(_TEST_LABEL) != tag:
        _fail("service_test_label_mismatch")
    if service.get("logging") != {"driver": "local"}:
        _fail("importer_logging_mismatch")
    if (_size_bytes(service.get("mem_limit")) != 512 * 1024**2
            or _size_bytes(service.get("memswap_limit")) != 512 * 1024**2
            or service.get("pids_limit") != 64 or not _cpu_one(service.get("cpus"))):
        _fail("importer_resource_limits_mismatch")
    database_name = "mosidi_e2e_" + tag
    expected_dsn = (f"host={database_address} hostaddr={database_address} port=5432 "
                    f"dbname={database_name} user=postgres")
    env = _mapping(service.get("environment"), "importer_environment_invalid")
    _keys(env, {"MOSIDI_DATABASE_DSN", "MOSIDI_TEST_DB_HOST", "MOSIDI_TEST_DB_NAME",
                "MOSIDI_TEST_GUARD_CONFIG", "PGPASSFILE", "POSTGRES_PASSWORD",
                "PYTHONDONTWRITEBYTECODE", "PYTHONPATH"}, "importer_environment_unexpected")
    if env != {
        "MOSIDI_DATABASE_DSN": expected_dsn, "MOSIDI_TEST_DB_HOST": database_address,
        "MOSIDI_TEST_DB_NAME": database_name, "MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
        "PGPASSFILE": "/run/secrets/pgpass", "POSTGRES_PASSWORD": "",
        "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": "/source.zip",
    }:
        _fail("importer_environment_mismatch")
    _service_networks(service, database=False)
    _tmpfs(service, _IMPORTER_TMPFS)
    client = root / "client"
    _mounts(service, {
        "/data/config": _Mount("bind", str(client / "base-config"), True, "directory"),
        "/data/input": _Mount("bind", str(client / "base-input"), True, "directory"),
        "/data/work": _Mount("bind", str(client / "work"), False, "directory"),
        "/guard": _Mount("bind", str(client / "guard"), True, "directory"),
        "/signal": _Mount("bind", str(client / "signal"), True, "directory"),
        "/source.zip": _Mount("bind", str(root / "source.zip"), True),
        "/runner.py": _Mount("bind", str(root / "runner.py"), True),
        "/run/secrets/db-password": _Mount("bind", str(client / "db-password"), True),
        "/run/secrets/guard-key": _Mount("bind", str(client / "guard-key"), True),
        "/run/secrets/pgpass": _Mount("bind", str(client / "pgpass"), True),
        "/run/mosidi/config.json": _Mount("bind", str(client / "config.json"), True),
    }, root)


def validate_compose_test_config(
    config: Mapping[str, object],
    *,
    test_root: Path,
    tag: str,
    database_image_id: str,
    importer_image_id: str,
    compose_variables: Mapping[str, str],
    database_address: str | None = None,
) -> None:
    """Check the exact normalized test-only base/overlay merge for one phase.

    With no address, both normalized services must exist and importer must still
    equal its unmodified base definition; caller may create only ``postgis``.
    With an address, importer must equal the pinned overlay; caller may then
    create only ``importer``. This function never authorizes either action.
    """
    if not isinstance(test_root, Path) or not test_root.is_absolute():
        _fail("test_root_invalid")
    if not isinstance(tag, str) or _TAG.fullmatch(tag) is None:
        _fail("test_tag_invalid")
    if (not isinstance(database_image_id, str) or _IMAGE_ID.fullmatch(database_image_id) is None
            or not isinstance(importer_image_id, str) or _IMAGE_ID.fullmatch(importer_image_id) is None):
        _fail("image_pin_invalid")
    root = Path(os.path.abspath(test_root))
    _check_root(root, tag)
    _check_empty_env_file(root / "mosidi-test.env")
    _check_no_dotenv(root)
    variables = _mapping(compose_variables, "compose_variables_invalid")
    _keys(variables, {"MOSIDI_ENV_FILE", "MOSIDI_CONFIG_DIR", "MOSIDI_INPUT_DIR", "MOSIDI_WORK_DIR"},
          "compose_variables_unexpected")
    expected_variables = {
        "MOSIDI_ENV_FILE": root / "mosidi-test.env",
        "MOSIDI_CONFIG_DIR": root / "client" / "base-config",
        "MOSIDI_INPUT_DIR": root / "client" / "base-input",
        "MOSIDI_WORK_DIR": root / "client" / "work",
    }
    for key, path in expected_variables.items():
        value = variables.get(key)
        if not isinstance(value, str) or _path_key(value) != _path_key(str(path)):
            _fail("compose_variable_path_mismatch")

    project = "mosidi-test-" + tag
    project_config = _mapping(config, "config_invalid")
    _keys(project_config, _TOP_KEYS, "top_level_fields_unexpected")
    if project_config.get("name") != project:
        _fail("project_name_mismatch")
    services = _mapping(project_config.get("services"), "services_invalid")
    _keys(services, {"postgis", "importer"}, "service_set_mismatch")
    networks = _mapping(project_config.get("networks"), "networks_invalid")
    _keys(networks, {"isolated"}, "network_set_mismatch")
    network = _mapping(networks["isolated"], "network_invalid")
    _keys(network, {"name", "ipam", "external"}, "network_fields_unexpected")
    if (network.get("name") != project + "-net" or network.get("external") is not True
            or network.get("ipam") != {}):
        _fail("network_identity_mismatch")
    volumes = _mapping(project_config.get("volumes"), "volumes_invalid")
    _keys(volumes, {"mosidi_postgis_data"}, "volume_set_mismatch")
    volume = _mapping(volumes["mosidi_postgis_data"], "volume_invalid")
    _keys(volume, {"name", "external"}, "volume_fields_unexpected")
    if volume.get("name") != project + "-pgdata" or volume.get("external") is not True:
        _fail("volume_identity_mismatch")

    database = _mapping(services["postgis"], "database_invalid")
    importer = _mapping(services["importer"], "importer_invalid")
    _database_service(database, root=root, tag=tag, image_id=database_image_id)
    if database_address is None:
        _base_importer(importer, root=root)
        return
    try:
        address = ipaddress.ip_address(database_address)
    except (TypeError, ValueError):
        _fail("database_address_invalid")
    if not isinstance(address, ipaddress.IPv4Address) or address not in ipaddress.ip_network("172.16.0.0/12"):
        _fail("database_address_invalid")
    _full_importer(importer, root=root, tag=tag, image_id=importer_image_id,
                   database_address=str(address))
