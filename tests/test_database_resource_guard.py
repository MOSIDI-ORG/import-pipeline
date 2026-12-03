from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from mosidi_importservice import database_resource_guard as guard


def identity() -> guard.DatabaseServerIdentity:
    connection = guard.DatabaseConnectionIdentity("10.0.0.2", 5432, "mosidi_test", "mosidi_importer")
    return guard.DatabaseServerIdentity(
        connection=connection,
        system_identifier="7429110056812255012",
        server_address="10.0.0.2",
        server_port=5432,
        compose_project="mosidi-test-run",
        compose_service="postgis",
        container_id="a" * 64,
        image_id="sha256:" + "b" * 64,
        data_directory="/var/lib/postgresql/data",
        wal_directory="/var/lib/postgresql/data/pg_wal",
        temp_tablespaces=("pg_default",),
        temp_tablespace_paths={"pg_default": "/var/lib/postgresql/data/base"},
        registered_tablespaces=("pg_default", "pg_global"),
        permanent_tablespace_paths={
            "pg_default": "/var/lib/postgresql/data/base",
            "pg_global": "/var/lib/postgresql/data/global",
        },
    )


def snapshot() -> guard.DatabaseServerSnapshot:
    return guard.DatabaseServerSnapshot(
        identity=identity(),
        observed_at=datetime.now(timezone.utc),
        filesystems=(guard.ServerFilesystemSample(
            mount_id="/var/lib/postgresql",
            device_id="253:1",
            filesystem_type="ext4",
            total_bytes=1000,
            used_bytes=400,
            available_bytes=600,
            area_paths={
                "data": "/var/lib/postgresql/data",
                "wal": "/var/lib/postgresql/data/pg_wal",
                "temp:pg_default": "/var/lib/postgresql/data/base",
                "tablespace:pg_default": "/var/lib/postgresql/data/base",
                "tablespace:pg_global": "/var/lib/postgresql/data/global",
            },
        ),),
        measurement_source="docker-host-live-mounts",
    )


def limits() -> guard.ResourceLimits:
    return guard.ResourceLimits(1, 1, 1, 1, 1, 30)


class DatabaseResourceGuardTests(unittest.TestCase):
    def test_complete_typed_snapshot_passes_structural_validation_only(self):
        # This validates shape and coverage only; it is not a live resource proof.
        guard.validate_server_snapshot(snapshot(), identity().connection)

    def test_missing_temp_tablespace_is_rejected(self):
        value = snapshot()
        broken_identity = replace(value.identity, temp_tablespace_paths={})
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(replace(value, identity=broken_identity), identity().connection)
        self.assertEqual(caught.exception.code, "database_temp_tablespace_unverified")

    def test_registered_permanent_tablespace_without_measured_filesystem_is_rejected(self):
        value = snapshot()
        broken_identity = replace(
            value.identity,
            registered_tablespaces=("pg_default", "pg_global", "archive_store"),
            permanent_tablespace_paths={
                **value.identity.permanent_tablespace_paths,
                "archive_store": "/srv/postgresql/archive_store",
            },
        )
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(replace(value, identity=broken_identity), identity().connection)
        self.assertEqual(caught.exception.code, "database_path_coverage_incomplete")

    def test_permanent_tablespace_inventory_without_all_paths_is_rejected(self):
        value = snapshot()
        broken_identity = replace(value.identity, registered_tablespaces=("pg_default", "pg_global", "archive_store"))
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(replace(value, identity=broken_identity), identity().connection)
        self.assertEqual(caught.exception.code, "database_permanent_tablespace_unverified")

    def test_noncanonical_path_is_rejected(self):
        value = snapshot()
        fs = replace(value.filesystems[0], area_paths={
            "data": "/var/lib/postgresql/data/../data",
            "wal": "/var/lib/postgresql/data/pg_wal",
            "temp:pg_default": "/var/lib/postgresql/data/base",
        })
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(replace(value, filesystems=(fs,)), identity().connection)
        self.assertEqual(caught.exception.code, "database_path_coverage_incomplete")

    def test_duplicate_device_is_rejected(self):
        value = snapshot()
        first = replace(value.filesystems[0], area_paths={"data": "/var/lib/postgresql/data"})
        second = replace(value.filesystems[0], area_paths={
            "wal": "/var/lib/postgresql/data/pg_wal",
            "temp:pg_default": "/var/lib/postgresql/data/base",
        })
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(replace(value, filesystems=(first, second)), identity().connection)
        self.assertEqual(caught.exception.code, "database_filesystem_sample_invalid")

    def test_stale_snapshot_is_rejected(self):
        value = replace(snapshot(), observed_at=datetime.now(timezone.utc) - timedelta(seconds=31))
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(value, identity().connection, maximum_age_seconds=30)
        self.assertEqual(caught.exception.code, "database_server_sample_stale")

    def test_connection_mismatch_is_rejected(self):
        wrong = guard.DatabaseConnectionIdentity("10.0.0.9", 5432, "mosidi_test", "mosidi_importer")
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            guard.validate_server_snapshot(snapshot(), wrong)
        self.assertEqual(caught.exception.code, "database_server_identity_mismatch")

    def test_missing_or_unregistered_probe_fails_closed_without_sql_on_apply_connection(self):
        class FakeProbe(guard.DatabaseServerProbe):
            def sample(self, expected_connection):
                return snapshot()

        info = SimpleNamespace(host="10.0.0.2", port=5432, dbname="mosidi_test",
                               user="mosidi_importer", transaction_status=0)
        class Connection:
            def __init__(self):
                self.info = info
                self.cursor_calls = 0
            def cursor(self):
                self.cursor_calls += 1
                raise AssertionError("resource guard must not issue SQL on the apply connection")

        connection = Connection()
        local = (guard.LocalVolumeSample(1, ("/", "/tmp"), 1000, 100, 900),)
        with patch.object(guard, "measure_local_volumes", return_value=local):
            for probe in (None, FakeProbe()):
                resource_guard = guard.DatabaseResourceGuard(
                    stage_paths=(Path("/tmp/stage"),), limits=limits(), probe=probe,
                    system_root=Path("/"),
                )
                with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
                    resource_guard.check(connection)
                self.assertEqual(caught.exception.code, "database_server_probe_unavailable")
        self.assertEqual(connection.cursor_calls, 0)
        self.assertEqual(connection.info.transaction_status, 0)

    def test_local_storage_shortfall_blocks_before_any_server_probe(self):
        info = SimpleNamespace(host="10.0.0.2", port=5432, dbname="mosidi_test",
                               user="mosidi_importer", transaction_status=0)
        connection = SimpleNamespace(info=info)
        local = (guard.LocalVolumeSample(1, ("/tmp/stage",), 1000, 1000, 0),)
        resource_guard = guard.DatabaseResourceGuard(
            stage_paths=(Path("/tmp/stage"),), limits=limits(), system_root=Path("/"),
        )
        with patch.object(guard, "measure_local_volumes", return_value=local):
            with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
                resource_guard.check(connection)
        self.assertEqual(caught.exception.code, "local_storage_below_reserve")


def _pinned_provider(*, runner=None, factory=None, maximum_age=30):
    return guard.HostDockerComposeProbe(
        project="mosidi-test-unit", service="postgis", container_id="a" * 64,
        image_id="sha256:" + "b" * 64, network_id="c" * 64,
        connection_factory=factory or (lambda: _FakeSqlConnection()),
        docker_runner=runner or _FakeDockerRunner(), maximum_sample_age_seconds=maximum_age,
    )


def _probe_identity(hostaddr="172.28.0.2"):
    return guard.DatabaseConnectionIdentity("postgis", 5432, "mosidi_test", "mosidi_importer", hostaddr)


class _FakeSqlCursor:
    def __init__(self):
        self.query = ""
    def execute(self, query):
        self.query = query
    def fetchone(self):
        # PostgreSQL renders inet::text with a /32 suffix; host(inet) omits it.
        address = "172.28.0.2/32" if "inet_server_addr()::text" in self.query else "172.28.0.2"
        return ("7429110056812255012", address, 5432, "mosidi_test", "mosidi_importer",
                "/var/lib/postgresql/data", "session_specific_only", "pg_default")
    def fetchall(self):
        if "pg_tablespace" in self.query:
            return [("pg_default", ""), ("pg_global", "")]
        return []
    def close(self):
        pass


class _FakeSqlConnection:
    info = SimpleNamespace(hostaddr="172.28.0.2", port=5432, dbname="mosidi_test", user="mosidi_importer")
    autocommit = False
    def cursor(self):
        return _FakeSqlCursor()
    def close(self):
        pass


class _FakeDockerRunner:
    def __init__(self, *, container_id="a" * 64, system_id="7429110056812255012", tablespaces=None,
                 realpath_map=None):
        self.container_id, self.system_id = container_id, system_id
        self.tablespaces = tablespaces
        self.realpath_map = realpath_map or {}
        self.container_inspects = 0
        self.exec_calls = []
    def inspect_context(self):
        return "npipe:////./pipe/docker_engine"
    def inspect_container(self, container_id):
        self.container_inspects += 1
        return {"id": self.container_id, "image": "sha256:" + "b" * 64, "running": True,
                "labels": {"project": "mosidi-test-unit", "service": "postgis"},
                "privileged": False, "publish_all_ports": False, "port_bindings": None,
                "networks": {"mosidi-test-unit_default": {"NetworkID": "c" * 64,
                    "IPAddress": "172.28.0.2", "Aliases": ["postgis"]}},
                "mounts": [{"Destination": "/var/lib/postgresql/data", "Type": "volume"}]}
    def inspect_network(self, network_id):
        return {"Id": "c" * 64, "Name": "mosidi-test-unit_default", "Internal": True,
                "Containers": {"a" * 64: {"IPv4Address": "172.28.0.2/16"}}}
    def exec(self, container_id, *argv):
        self.exec_calls.append(argv)
        if argv[0] == "pg_controldata":
            return f"Database system identifier: {self.system_id}\n"
        if argv[0] == "realpath":
            return self.realpath_map.get(argv[-1], argv[-1])
        if argv[0] == "cat":
            return "44 23 0:44 / /var/lib/postgresql/data rw - ext4 /dev/vda rw\n"
        if argv[0] == "stat":
            return "44 0:44"
        if argv[0] == "df":
            return "Size Used Avail\n100000 20000 80000\n"
        raise AssertionError(argv)


class HostDockerComposeProbeTests(unittest.TestCase):
    def test_docker_cli_pins_local_endpoint_and_ignores_host_overrides(self):
        outputs = iter(['default', 'unix:///var/run/docker.sock', 'container-result'])
        calls = []
        def fake_run(command, **kwargs):
            calls.append((command, kwargs))
            return SimpleNamespace(stdout=next(outputs))
        with patch.object(guard.subprocess, 'run', side_effect=fake_run), \
             patch.dict(guard.os.environ, {'DOCKER_HOST': 'tcp://unrelated.invalid:2375',
                                          'DOCKER_CONTEXT': 'other-context'}):
            cli = guard.DockerCliRunner()
            self.assertEqual(cli.inspect_context(), 'unix:///var/run/docker.sock')
            self.assertEqual(cli._run('inspect', 'test'), 'container-result')
        self.assertEqual(calls[-1][0][:3], ['docker', '--host', 'unix:///var/run/docker.sock'])
        self.assertNotIn('DOCKER_HOST', calls[-1][1]['env'])
        self.assertNotIn('DOCKER_CONTEXT', calls[-1][1]['env'])
        self.assertFalse(calls[-1][1]['shell'])

    def test_controller_context_and_endpoint_pins_are_enforced(self):
        cli = guard.DockerCliRunner(expected_context_name='expected',
                                    expected_endpoint='unix:///var/run/docker.sock')
        with patch.object(cli, '_run', side_effect=['expected', 'unix:///var/run/docker.sock']):
            self.assertEqual(cli.inspect_context(), 'unix:///var/run/docker.sock')
        with patch.object(cli, '_run', side_effect=['expected', 'unix:///other.sock']):
            with self.assertRaises(guard.DatabaseResourceGuardError):
                cli.inspect_context()
        with patch.object(cli, '_run', side_effect=['other', 'unix:///var/run/docker.sock']):
            with self.assertRaises(guard.DatabaseResourceGuardError):
                cli.inspect_context()
        with self.assertRaises(guard.DatabaseResourceGuardError):
            guard.DockerCliRunner(expected_context_name='expected')

    def test_changed_docker_context_fails_after_sampling(self):
        class ChangingContext(_FakeDockerRunner):
            def __init__(self):
                super().__init__()
                self.calls = 0
            def inspect_context(self):
                self.calls += 1
                return 'unix:///var/run/docker.sock' if self.calls == 1 else 'unix:///other.sock'
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider(runner=ChangingContext()).sample(_probe_identity())
        self.assertEqual(caught.exception.code, 'database_docker_context_unverified')

    def test_pinned_synthetic_provider_returns_complete_live_shape(self):
        runner = _FakeDockerRunner()
        value = _pinned_provider(runner=runner).sample(_probe_identity())
        guard.validate_server_snapshot(value, _probe_identity())
        self.assertEqual(value.measurement_source, "docker-host-live-mounts")
        self.assertEqual(value.identity.registered_tablespaces, ("pg_default", "pg_global"))
        # Probe-session GUC is deliberately unrelated to import-session GUC;
        # both catalog tablespaces are covered as possible temp targets.
        self.assertEqual(value.identity.temp_tablespaces, ("pg_default", "pg_global"))
        areas = {area: path for fs in value.filesystems for area, path in fs.area_paths.items()}
        self.assertEqual(set(areas), {"data", "wal", "tablespace:pg_default", "tablespace:pg_global",
                                     "temp:pg_default", "temp:pg_global"})
        self.assertEqual(value.filesystems[0].available_bytes, 80000)
        self.assertEqual(sum(call[0] == "realpath" for call in runner.exec_calls), 4)
        self.assertEqual(sum(call[0] == "stat" for call in runner.exec_calls), 4)
        self.assertEqual(sum(call[0] == "df" for call in runner.exec_calls), 4)

    def test_symlink_alias_areas_share_one_resolved_path_measurement(self):
        class ArchiveCursor(_FakeSqlCursor):
            def fetchall(self):
                if "pg_tablespace" in self.query:
                    return [("pg_default", ""), ("pg_global", ""),
                            ("archive_store", "/var/lib/postgresql/data/archive-link")]
                return []
        class ArchiveConnection(_FakeSqlConnection):
            def cursor(self):
                return ArchiveCursor()
        runner = _FakeDockerRunner(realpath_map={
            "/var/lib/postgresql/data/archive-link": "/var/lib/postgresql/data/base",
        })
        value = _pinned_provider(
            runner=runner, factory=ArchiveConnection,
        ).sample(_probe_identity())
        guard.validate_server_snapshot(value, _probe_identity())
        calls = runner.exec_calls
        self.assertEqual(sum(call[0] == "realpath" for call in calls), 5)
        self.assertEqual(sum(call[0] == "stat" for call in calls), 4)
        self.assertEqual(sum(call[0] == "df" for call in calls), 4)
        self.assertEqual(value.identity.permanent_tablespace_paths["archive_store"],
                         "/var/lib/postgresql/data/base")
        area_paths = {area: path for fs in value.filesystems for area, path in fs.area_paths.items()}
        self.assertEqual(area_paths["tablespace:archive_store"], area_paths["tablespace:pg_default"])
        self.assertEqual(area_paths["temp:archive_store"], area_paths["temp:pg_default"])

    def test_combined_stat_still_rejects_mount_device_mismatch(self):
        class WrongStatDevice(_FakeDockerRunner):
            def exec(self, container_id, *argv):
                result = super().exec(container_id, *argv)
                if argv[0] == "stat":
                    return "44 0:45"
                return result
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider(runner=WrongStatDevice()).sample(_probe_identity())
        self.assertEqual(caught.exception.code, "database_filesystem_sample_invalid")

    def test_same_mount_uses_conservative_latest_capacity_counters(self):
        class DecreasingFreeRunner(_FakeDockerRunner):
            def __init__(self):
                super().__init__()
                self.df_results = iter(((100000, 20000, 80000), (100000, 30000, 70000),
                                        (100000, 40000, 60000), (100000, 60000, 40000)))
            def exec(self, container_id, *argv):
                result = super().exec(container_id, *argv)
                if argv[0] == "df":
                    total, used, available = next(self.df_results)
                    return f"Size Used Avail\n{total} {used} {available}\n"
                return result
        runner = DecreasingFreeRunner()
        value = _pinned_provider(runner=runner).sample(_probe_identity())
        guard.validate_server_snapshot(value, _probe_identity())
        self.assertEqual(len(value.filesystems), 1)
        self.assertEqual(value.filesystems[0].used_bytes, 60000)
        self.assertEqual(value.filesystems[0].available_bytes, 40000)

    def test_same_mount_with_conflicting_total_capacity_fails_closed(self):
        class ChangingTotalRunner(_FakeDockerRunner):
            def __init__(self):
                super().__init__()
                self.df_count = 0
            def exec(self, container_id, *argv):
                result = super().exec(container_id, *argv)
                if argv[0] == "df":
                    self.df_count += 1
                    total = 100000 if self.df_count == 1 else 99999
                    return f"Size Used Avail\n{total} 20000 80000\n"
                return result
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider(runner=ChangingTotalRunner()).sample(_probe_identity())
        self.assertEqual(caught.exception.code, "database_filesystem_sample_invalid")

    def test_distinct_mounts_remain_separate_samples(self):
        class SeparateMountsRunner(_FakeDockerRunner):
            def inspect_container(self, container_id):
                value = super().inspect_container(container_id)
                value["mounts"].append({"Destination": "/mnt/archive", "Type": "volume"})
                return value
            def exec(self, container_id, *argv):
                result = super().exec(container_id, *argv)
                if argv[0] == "realpath" and argv[-1] == "/mnt/archive":
                    return "/mnt/archive"
                if argv[0] == "cat":
                    return ("44 23 0:44 / /var/lib/postgresql/data rw - ext4 /dev/vda rw\n"
                            "45 23 0:45 / /mnt/archive rw - ext4 /dev/vdb rw\n")
                if argv[0] == "stat" and argv[-1] == "/mnt/archive":
                    return "45 0:45"
                return result
        class ArchiveCursor(_FakeSqlCursor):
            def fetchall(self):
                if "pg_tablespace" in self.query:
                    return [("pg_default", ""), ("pg_global", ""), ("archive_store", "/mnt/archive")]
                return []
        class ArchiveConnection(_FakeSqlConnection):
            def cursor(self):
                return ArchiveCursor()
        value = _pinned_provider(
            runner=SeparateMountsRunner(), factory=ArchiveConnection,
        ).sample(_probe_identity())
        guard.validate_server_snapshot(value, _probe_identity())
        self.assertEqual(len(value.filesystems), 2)
        self.assertEqual({fs.device_id for fs in value.filesystems}, {"0:44", "0:45"})
        self.assertTrue(any("tablespace:archive_store" in fs.area_paths for fs in value.filesystems))

    def test_observed_at_remains_the_sample_start_timestamp(self):
        initial = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
        runner = _FakeDockerRunner()
        with patch.object(guard, "datetime") as fake_datetime:
            fake_datetime.now.return_value = initial
            value = _pinned_provider(runner=runner).sample(_probe_identity())
        self.assertEqual(value.observed_at, initial)

    def test_pinned_snapshot_cache_expires_after_one_second(self):
        runner = _FakeDockerRunner()
        provider = _pinned_provider(runner=runner)
        # Initial lookup/start/end/store, cache hit, then expired lookup/start/end/store.
        with patch.object(guard.time, "monotonic", side_effect=[0, 0, .1, .1, .2, 1.2, 1.2, 1.3, 1.3]):
            first = provider.sample(_probe_identity())
            cached = provider.sample(_probe_identity())
            renewed = provider.sample(_probe_identity())
        self.assertIs(first, cached)
        self.assertIsNot(first, renewed)
        self.assertEqual(runner.container_inspects, 2)

    def test_cache_identity_change_forces_probe_and_blocks_mismatched_endpoint(self):
        runner = _FakeDockerRunner()
        provider = _pinned_provider(runner=runner)
        provider.sample(_probe_identity())
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            provider.sample(_probe_identity(hostaddr="172.28.0.9"))
        self.assertEqual(caught.exception.code, "database_server_identity_mismatch")
        self.assertEqual(runner.container_inspects, 2)

    def test_wrong_live_container_fails_closed(self):
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider(runner=_FakeDockerRunner(container_id="d" * 64)).sample(_probe_identity())
        self.assertEqual(caught.exception.code, "database_docker_identity_mismatch")

    def test_published_port_or_noninternal_network_is_rejected(self):
        class PublishedPort(_FakeDockerRunner):
            def inspect_container(self, container_id):
                value = super().inspect_container(container_id)
                value['port_bindings'] = {'5432/tcp': [{'HostIp': '0.0.0.0'}]}
                return value
        class ExternalNetwork(_FakeDockerRunner):
            def inspect_network(self, network_id):
                value = super().inspect_network(network_id)
                value['Internal'] = False
                return value
        for runner, code in ((PublishedPort(), 'database_docker_identity_mismatch'),
                             (ExternalNetwork(), 'database_docker_network_invalid')):
            with self.subTest(code=code), self.assertRaises(guard.DatabaseResourceGuardError) as caught:
                _pinned_provider(runner=runner).sample(_probe_identity())
            self.assertEqual(caught.exception.code, code)

    def test_missing_driver_hostaddr_fails_closed(self):
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider().sample(_probe_identity(hostaddr=None))
        self.assertEqual(caught.exception.code, "database_client_address_unverified")

    def test_mismatched_sql_and_container_system_identifier_fails(self):
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider(runner=_FakeDockerRunner(system_id="999999999")).sample(_probe_identity())
        self.assertEqual(caught.exception.code, "database_system_identifier_mismatch")

    def test_missing_registered_tablespace_fails_closed(self):
        class MissingTablespaceConnection(_FakeSqlConnection):
            def cursor(self):
                cur = _FakeSqlCursor()
                cur.fetchall = lambda: [("pg_default", "")] if "pg_tablespace" in cur.query else []
                return cur
        with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
            _pinned_provider(factory=MissingTablespaceConnection).sample(_probe_identity())
        self.assertEqual(caught.exception.code, "database_permanent_tablespace_unverified")

    def test_elapsed_measurement_past_freshness_limit_fails(self):
        with patch.object(guard.time, "monotonic", side_effect=[1.0, 1.0, 3.0, 3.0]):
            with self.assertRaises(guard.DatabaseResourceGuardError) as caught:
                _pinned_provider(maximum_age=1).sample(_probe_identity())
        self.assertEqual(caught.exception.code, "database_server_sample_stale")


if __name__ == "__main__":
    unittest.main()
