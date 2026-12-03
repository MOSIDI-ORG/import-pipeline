from __future__ import annotations

import json
import os
import stat
import unittest
from types import SimpleNamespace
from pathlib import Path, PurePosixPath
from unittest.mock import Mock, patch

from mosidi_importservice.database_resource_guard import DatabaseResourceGuard, DatabaseResourceGuardError
from mosidi_importservice.docker_test_guard_config import (
    TestGuardConfigError,
    build_test_guard_factory,
    load_test_guard_config,
    validate_database_dsn,
)


UID = 1000
PROJECT = "mosidi-test-config-unit"
CONTAINER_ID = "a" * 64
IMAGE_ID = "sha256:" + "b" * 64
SOCKET = "/run/mosidi-test/guard.sock"
SECRET = "/run/mosidi-test/guard.key"
CONFIG_PATH = "/etc/mosidi/test-guard.json"
KEY_BYTES = b"k" * 48
LIMITS = {
    "minimum_system_free_bytes": 1_000,
    "minimum_stage_free_bytes": 2_000,
    "minimum_database_free_bytes": 3_000,
    "minimum_wal_free_bytes": 4_000,
    "minimum_temp_free_bytes": 5_000,
    "maximum_server_sample_age_seconds": 20,
}


def config_data(**changes: object) -> dict[str, object]:
    result: dict[str, object] = {
        "project": PROJECT,
        "database_service": "postgis",
        "database_container_id": CONTAINER_ID,
        "database_image_id": IMAGE_ID,
        "importer_container_id": "c" * 64,
        "database_host": "172.20.0.2",
        "database_hostaddr": "172.20.0.2",
        "database_port": 5432,
        "database_name": "mosidi",
        "database_role": "postgres",
        "socket_path": SOCKET,
        "secret_path": SECRET,
        "limits": dict(LIMITS),
    }
    result.update(changes)
    return result


def db_connection():
    return SimpleNamespace(info=SimpleNamespace(
        host="172.20.0.2", hostaddr="172.20.0.2", port=5432,
        dbname="mosidi", user="postgres",
    ))


class FakeFiles:
    def __init__(self, data: dict[str, object] | None = None) -> None:
        self.payload = json.dumps(data if data is not None else config_data()).encode("utf-8")
        self.nodes: dict[str, SimpleNamespace] = {}
        self._inode = 1
        for directory in ("/", "/etc", "/etc/mosidi", "/run", "/run/mosidi-test",
                          "/work", "/reports"):
            self.nodes[directory] = self.info(stat.S_IFDIR | 0o755, UID)
        for path, mode in ((CONFIG_PATH, stat.S_IFREG | 0o600), (SOCKET, stat.S_IFSOCK | 0o600),
                           (SECRET, stat.S_IFREG | 0o400),
                           ("/work/stage.jsonl.gz", stat.S_IFREG | 0o600),
                           ("/work/stage.jsonl.gz.complete.json", stat.S_IFREG | 0o600)):
            self.nodes[path] = self.info(mode, UID, path)
        self.fail_read: str | None = None
        self.replace_before_read: str | None = None
        self.replace_parent_before_read: str | None = None

    def info(self, mode: int, owner: int, path: str = "") -> SimpleNamespace:
        inode = self._inode
        self._inode += 1
        return SimpleNamespace(st_mode=mode, st_uid=owner, st_dev=1, st_ino=inode)

    def lstat(self, path: str) -> SimpleNamespace:
        if path not in self.nodes:
            raise FileNotFoundError("missing path")
        return self.nodes[path]

    def read_bytes(self, path: str, expected, maximum: int) -> bytes:
        if path == self.replace_before_read:
            self.nodes[path] = self.info(stat.S_IFLNK | 0o777, UID, path)
        if path == self.replace_parent_before_read:
            parent = "/etc/mosidi" if path == CONFIG_PATH else "/run/mosidi-test"
            self.nodes[parent] = self.info(stat.S_IFLNK | 0o777, UID, parent)
        for component in ("/etc/mosidi", "/run/mosidi-test"):
            if component in self.nodes and stat.S_ISLNK(self.nodes[component].st_mode):
                raise OSError("no-follow directory open rejected symlink")
        current = self.lstat(path)
        if any(getattr(current, field) != getattr(expected, field)
               for field in ("st_dev", "st_ino", "st_mode", "st_uid")):
            raise OSError("file changed during no-follow open")
        if path == self.fail_read:
            raise PermissionError(f"secret={KEY_BYTES!r}; DSN=postgres://private")
        if path == CONFIG_PATH:
            return self.payload[:maximum + 1]
        if path == SECRET:
            return KEY_BYTES[:maximum + 1]
        raise FileNotFoundError("missing file")

    def effective_uid(self) -> int:
        return UID

    def stage_paths(self) -> tuple[str, str, str]:
        return ("/work/stage.jsonl.gz", "/work/stage.jsonl.gz.complete.json", "/reports")


class FakeProbe:
    def __init__(self, *, socket_path, test_secret, expected_lease_binding,
                 require_lease, cache_seconds) -> None:
        self.socket_path = socket_path
        self.test_secret = test_secret
        self.lease_binding = expected_lease_binding
        self.expected_lease_binding = expected_lease_binding
        self.require_lease = require_lease
        self.preflight_completed = False

    def preflight(self):
        self.preflight_completed = True
        return FakeDatabaseGuard.snapshot

    def sample(self, expected_connection):
        if self.require_lease is not True or self.expected_lease_binding is None:
            raise RuntimeError("current signed lease required")
        return FakeDatabaseGuard.snapshot


class FakeDatabaseGuard:
    snapshot = None
    init_args = None

    def __init__(self, *, stage_paths, limits, probe) -> None:
        type(self).init_args = (tuple(str(p).replace("\\", "/") for p in stage_paths), limits, probe)
        self._probe = probe

    def check(self, connection):
        identity = type(self).snapshot.identity
        return self._probe.sample(identity.connection)


class DockerTestGuardConfigTests(unittest.TestCase):
    def test_explicit_config_loads_pins_limits_and_secret_without_repr_leak(self) -> None:
        fs = FakeFiles()
        config = load_test_guard_config(CONFIG_PATH, file_access=fs)

        self.assertEqual(config.project, PROJECT)
        self.assertEqual(config.database_container_id, CONTAINER_ID)
        self.assertEqual(config.database_image_id, IMAGE_ID)
        self.assertEqual(config.importer_container_id, "c" * 64)
        self.assertEqual(config.expected_connection.hostaddr, "172.20.0.2")
        self.assertEqual(config.limits.minimum_wal_free_bytes, 4_000)
        self.assertNotIn(KEY_BYTES.decode("ascii"), repr(config))

    def test_missing_or_incomplete_config_fails_before_any_connection_factory_is_called(self) -> None:
        connect = Mock()
        fs = FakeFiles()
        del fs.nodes[CONFIG_PATH]
        with self.assertRaises(TestGuardConfigError):
            build_test_guard_factory(CONFIG_PATH, file_access=fs)
        connect.assert_not_called()

        fs = FakeFiles(config_data(limits={"minimum_stage_free_bytes": 1}))
        with self.assertRaises(TestGuardConfigError):
            build_test_guard_factory(CONFIG_PATH, file_access=fs)
        connect.assert_not_called()

    def test_rejects_production_project_and_unpinned_database_identity(self) -> None:
        for updates in (
            {"project": "production"},
            {"database_container_id": "a" * 12},
            {"database_image_id": "postgis:latest"},
            {"database_service": ""},
            {"importer_container_id": "c" * 12},
            {"database_hostaddr": "not-an-address"},
            {"database_port": 0},
            {"database_name": ""},
            {"database_role": ""},
        ):
            with self.subTest(updates=updates), self.assertRaises(TestGuardConfigError):
                load_test_guard_config(CONFIG_PATH, file_access=FakeFiles(config_data(**updates)))

    def test_rejects_unknown_fields_including_dsn(self) -> None:
        fs = FakeFiles(config_data(DSN="postgres://private"))
        with self.assertRaises(TestGuardConfigError) as caught:
            load_test_guard_config(CONFIG_PATH, file_access=fs)
        self.assertNotIn("postgres://private", str(caught.exception))

    def test_rejects_relative_noncanonical_and_symlink_paths(self) -> None:
        for field, value in (("socket_path", "relative.sock"), ("secret_path", "/run/../secret"),
                             ("socket_path", "/run/mosidi-test/alias.sock")):
            fs = FakeFiles(config_data(**{field: value}))
            if value.endswith("alias.sock"):
                fs.nodes[value] = fs.info(stat.S_IFLNK | 0o777, UID)
            with self.subTest(field=field, value=value), self.assertRaises(TestGuardConfigError):
                load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_rejects_wrong_config_socket_and_secret_file_types(self) -> None:
        cases = (
            (CONFIG_PATH, stat.S_IFDIR | 0o700),
            (SOCKET, stat.S_IFREG | 0o600),
            (SECRET, stat.S_IFSOCK | 0o600),
        )
        for path, mode in cases:
            with self.subTest(path=path):
                fs = FakeFiles()
                fs.nodes[path] = fs.info(mode, UID, path)
                with self.assertRaises(TestGuardConfigError):
                    load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_rejects_insecure_secret_owner_mode_and_short_key(self) -> None:
        for mode, owner, key in ((0o444, UID, KEY_BYTES), (0o400, UID + 1, KEY_BYTES),
                                 (0o400, UID, b"short")):
            with self.subTest(mode=mode, owner=owner, key_len=len(key)):
                fs = FakeFiles()
                fs.nodes[SECRET] = fs.info(stat.S_IFREG | mode, owner, SECRET)
                fs.read_bytes = lambda path, expected, maximum, key=key: key if path == SECRET else fs.payload
                with self.assertRaises(TestGuardConfigError):
                    load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_read_exceptions_never_echo_key_or_dsn(self) -> None:
        fs = FakeFiles()
        fs.fail_read = SECRET
        with self.assertRaises(TestGuardConfigError) as caught:
            load_test_guard_config(CONFIG_PATH, file_access=fs)
        self.assertNotIn("postgres://private", str(caught.exception))
        self.assertNotIn(KEY_BYTES.decode("ascii"), str(caught.exception))

    def test_rejects_world_accessible_guard_socket(self) -> None:
        fs = FakeFiles()
        fs.nodes[SOCKET] = fs.info(stat.S_IFSOCK | 0o666, UID, SOCKET)
        with self.assertRaises(TestGuardConfigError):
            load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_config_and_secret_symlink_swaps_between_lstat_and_open_are_rejected(self) -> None:
        for race_path in (CONFIG_PATH, SECRET):
            with self.subTest(path=race_path):
                fs = FakeFiles()
                fs.replace_before_read = race_path
                with self.assertRaises(TestGuardConfigError):
                    load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_parent_directory_symlink_swap_during_read_is_rejected(self) -> None:
        for target in (CONFIG_PATH, SECRET):
            with self.subTest(path=target):
                fs = FakeFiles()
                fs.replace_parent_before_read = target
                with self.assertRaises(TestGuardConfigError):
                    load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_writable_path_component_must_be_owned_by_root_or_effective_user(self) -> None:
        fs = FakeFiles()
        fs.nodes["/etc/mosidi"] = fs.info(stat.S_IFDIR | 0o700, UID + 1, "/etc/mosidi")
        with self.assertRaises(TestGuardConfigError):
            load_test_guard_config(CONFIG_PATH, file_access=fs)

    def test_factory_uses_real_transport_type_and_binds_exact_stage_paths(self) -> None:
        fs = FakeFiles()
        config = load_test_guard_config(CONFIG_PATH, file_access=fs)
        FakeDatabaseGuard.snapshot = SimpleNamespace(identity=SimpleNamespace(
            compose_project=PROJECT, compose_service="postgis",
            container_id=CONTAINER_ID, image_id=IMAGE_ID,
            connection=load_test_guard_config(CONFIG_PATH, file_access=fs).expected_connection,
        ))
        with patch("mosidi_importservice.lease_bound_database_probe.UnixSocketDatabaseProbe", FakeProbe), \
             patch("mosidi_importservice.docker_test_guard_config.DatabaseResourceGuard", FakeDatabaseGuard):
            factory = build_test_guard_factory(CONFIG_PATH, file_access=fs)
            factory.preflight()
            guard = factory(db_connection(), stage_paths=fs.stage_paths())
            result = guard.check(object())

        self.assertIs(result, FakeDatabaseGuard.snapshot)
        bound_paths, limits, probe = FakeDatabaseGuard.init_args
        self.assertEqual(bound_paths, fs.stage_paths())
        self.assertEqual(limits, config.limits)
        self.assertEqual(probe._probe.test_secret, KEY_BYTES)
        self.assertEqual(probe.socket_path.as_posix(), SOCKET)
        self.assertTrue(probe.require_lease)
        self.assertEqual(probe.lease_binding.project, PROJECT)
        self.assertEqual(probe.lease_binding.importer_container_id, "c" * 64)
        self.assertNotIsInstance(guard, DatabaseResourceGuard)

    def test_factory_rejects_bad_stage_marker_or_report_parent(self) -> None:
        fs = FakeFiles()
        factory = build_test_guard_factory(CONFIG_PATH, file_access=fs)
        bad_paths = (
            ("relative", "/work/stage.jsonl.gz.complete.json", "/reports"),
            ("/work/stage.jsonl.gz", "/work/other.complete.json", "/reports"),
            ("/work/stage.jsonl.gz", "/work/stage.jsonl.gz.complete.json", "/work/stage.jsonl.gz"),
        )
        for paths in bad_paths:
            with self.subTest(paths=paths), self.assertRaises(TestGuardConfigError):
                factory(object(), stage_paths=paths)

    def test_factory_accepts_path_objects_from_the_linux_cli(self) -> None:
        fs = FakeFiles()
        path_objects = tuple(PurePosixPath(value) for value in fs.stage_paths())
        FakeDatabaseGuard.snapshot = SimpleNamespace(identity=SimpleNamespace(
            compose_project=PROJECT, compose_service="postgis",
            container_id=CONTAINER_ID, image_id=IMAGE_ID,
            connection=load_test_guard_config(CONFIG_PATH, file_access=fs).expected_connection,
        ))
        with patch("mosidi_importservice.lease_bound_database_probe.UnixSocketDatabaseProbe", FakeProbe), \
             patch("mosidi_importservice.docker_test_guard_config.DatabaseResourceGuard", FakeDatabaseGuard):
            factory = build_test_guard_factory(CONFIG_PATH, file_access=fs)
            factory.preflight()
            guard = factory(db_connection(), stage_paths=path_objects)
            self.assertIs(guard.check(object()), FakeDatabaseGuard.snapshot)

    def test_guard_rejects_snapshot_project_container_or_image_mismatch(self) -> None:
        for mismatch in (
            {"compose_project": "mosidi-test-other"},
            {"container_id": "c" * 64},
            {"image_id": "sha256:" + "d" * 64},
        ):
            with self.subTest(mismatch=mismatch):
                fs = FakeFiles()
                FakeDatabaseGuard.snapshot = SimpleNamespace(identity=SimpleNamespace(
                    compose_project=PROJECT, compose_service="postgis",
                    container_id=CONTAINER_ID, image_id=IMAGE_ID,
                    connection=load_test_guard_config(CONFIG_PATH, file_access=fs).expected_connection,
                ))
                with patch("mosidi_importservice.lease_bound_database_probe.UnixSocketDatabaseProbe", FakeProbe), \
                     patch("mosidi_importservice.docker_test_guard_config.DatabaseResourceGuard", FakeDatabaseGuard):
                    factory = build_test_guard_factory(CONFIG_PATH, file_access=fs)
                    factory.preflight()
                    guard = factory(db_connection(), stage_paths=fs.stage_paths())
                    FakeDatabaseGuard.snapshot = SimpleNamespace(identity=SimpleNamespace(
                        compose_project=mismatch.get("compose_project", PROJECT),
                        compose_service="postgis",
                        container_id=mismatch.get("container_id", CONTAINER_ID),
                        image_id=mismatch.get("image_id", IMAGE_ID),
                        connection=load_test_guard_config(CONFIG_PATH, file_access=fs).expected_connection,
                    ))
                    with self.assertRaises(DatabaseResourceGuardError):
                        guard.check(object())

    def test_expired_startup_preflight_does_not_cancel_fresh_repeated_lease_checks(self) -> None:
        fs = FakeFiles()
        FakeDatabaseGuard.snapshot = SimpleNamespace(identity=SimpleNamespace(
            compose_project=PROJECT, compose_service="postgis",
            container_id=CONTAINER_ID, image_id=IMAGE_ID,
            connection=load_test_guard_config(CONFIG_PATH, file_access=fs).expected_connection,
        ))
        with patch("mosidi_importservice.lease_bound_database_probe.UnixSocketDatabaseProbe", FakeProbe), \
             patch("mosidi_importservice.docker_test_guard_config.DatabaseResourceGuard", FakeDatabaseGuard):
            factory = build_test_guard_factory(CONFIG_PATH, file_access=fs)
            factory.preflight()
            guard = factory(db_connection(), stage_paths=fs.stage_paths())
            factory._preflight_completed_at -= 8.0
            self.assertFalse(factory.preflight_completed)
            self.assertIs(guard.check(object()), FakeDatabaseGuard.snapshot)

    def test_dsn_parser_requires_all_explicit_target_fields_and_rejects_service_aliases(self) -> None:
        config = load_test_guard_config(CONFIG_PATH, file_access=FakeFiles())
        parsed = {"host": "172.20.0.2", "hostaddr": "172.20.0.2", "port": "5432",
                  "dbname": "mosidi", "user": "postgres", "password": "do-not-print",
                  "service": None, "servicefile": None}
        validate_database_dsn("opaque-secret-dsn", config, parser=lambda _dsn: parsed)
        for updates in (
            {"host": None},
            {"hostaddr": "172.20.0.3"},
            {"port": None},
            {"dbname": "other"},
            {"user": "other"},
            {"service": "named-target"},
            {"servicefile": "/private/service.conf"},
        ):
            with self.subTest(updates=updates), self.assertRaises(TestGuardConfigError):
                validate_database_dsn(
                    "opaque-secret-dsn", config,
                    parser=lambda _dsn, updates=updates: {**parsed, **updates},
                )
        self.assertNotIn("do-not-print", str(config))


if __name__ == "__main__":
    unittest.main()
