from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import unittest
from unittest.mock import patch

from mosidi_importservice.compose_test_preflight import (
    ComposeTestPreflightError,
    validate_compose_test_config,
)


class ComposeTestPreflightTests(unittest.TestCase):
    tag = "8ac43d790e62"
    address = "172.30.0.2"
    db_image = "sha256:57e61cca60b05756e56da5979c23f8360c13d3eb18d1cfbd9e44c467c5926c87"
    importer_image = "sha256:1c56b9375fee72e780660cd2a88f128be47638dde585d1468a4df1fecee10c0a"

    def _root(self) -> Path:
        return Path(__file__).resolve().parents[1] / (".mosidi-guard-e2e-" + self.tag)

    def _db_service(self, root: Path) -> dict[str, object]:
        project = "mosidi-test-" + self.tag
        return {
            "profiles": ["local-db"], "cpus": 1, "command": None,
            "container_name": project + "-postgres", "entrypoint": None,
            "environment": {
                "PGDATA": "/var/lib/postgresql/data", "POSTGRES_DB": "mosidi_e2e_" + self.tag,
                "POSTGRES_HOST_AUTH_METHOD": "scram-sha-256",
                "POSTGRES_INITDB_ARGS": "--auth-host=scram-sha-256",
                "POSTGRES_PASSWORD_FILE": "/run/secrets/test-password", "POSTGRES_USER": "postgres",
            },
            "healthcheck": {
                "test": ["CMD-SHELL", 'pg_isready -U "$${POSTGRES_USER:-postgres}" -d "$${POSTGRES_DB:-postgres}"'],
                "timeout": "5s", "interval": "10s", "retries": 12,
            },
            "image": self.db_image,
            "labels": {"com.mosidi.test-run": self.tag},
            "logging": {"driver": "none"}, "mem_limit": "1073741824",
            "memswap_limit": "1073741824",
            "networks": {"isolated": {"aliases": ["postgis"]}}, "pids_limit": 128,
            "read_only": True, "security_opt": ["no-new-privileges:true"],
            "tmpfs": ["/tmp:rw,noexec,nosuid,nodev,size=64m",
                      "/var/run/postgresql:rw,noexec,nosuid,nodev,size=64m"],
            "volumes": [
                {"type": "volume", "source": "mosidi_postgis_data", "target": "/var/lib/postgresql"},
                {"type": "bind", "source": str(root / "host-db-password"),
                 "target": "/run/secrets/test-password", "read_only": True,
                 "bind": {"create_host_path": False}},
            ],
        }

    def _base_importer(self, root: Path) -> dict[str, object]:
        client = root / "client"
        return {
            "build": {"context": str(root), "dockerfile": "Dockerfile"},
            "command": None, "entrypoint": None, "environment": {"POSTGRES_PASSWORD": ""},
            "init": True, "networks": {"isolated": {}}, "read_only": True,
            "tmpfs": ["/tmp:size=268435456,nosuid,nodev,noexec"],
            "volumes": [
                {"type": "bind", "source": str(client / "base-config"), "target": "/data/config",
                 "read_only": True, "bind": {"create_host_path": False}},
                {"type": "bind", "source": str(client / "base-input"), "target": "/data/input",
                 "read_only": True, "bind": {"create_host_path": False}},
                {"type": "bind", "source": str(client / "work"), "target": "/data/work",
                 "bind": {"create_host_path": False}},
            ],
        }

    def _full_importer(self, root: Path) -> dict[str, object]:
        project = "mosidi-test-" + self.tag
        client = root / "client"
        name = "mosidi_e2e_" + self.tag
        dsn = (f"host={self.address} hostaddr={self.address} port=5432 "
               f"dbname={name} user=postgres")
        bind_specs = (
            (client / "base-config", "/data/config", True),
            (client / "base-input", "/data/input", True),
            (client / "work", "/data/work", False),
            (client / "guard", "/guard", True), (client / "signal", "/signal", True),
            (root / "source.zip", "/source.zip", True), (root / "runner.py", "/runner.py", True),
            (client / "db-password", "/run/secrets/db-password", True),
            (client / "guard-key", "/run/secrets/guard-key", True),
            (client / "pgpass", "/run/secrets/pgpass", True),
            (client / "config.json", "/run/mosidi/config.json", True),
        )
        volumes = []
        for source, target, read_only in bind_specs:
            entry = {"type": "bind", "source": str(source), "target": target,
                     "bind": {"create_host_path": False}}
            if read_only:
                entry["read_only"] = True
            volumes.append(entry)
        return {
            "build": {"context": str(root), "dockerfile": "Dockerfile"},
            "cap_drop": ["ALL"], "cpus": 1, "command": ["-B", "/runner.py"],
            "container_name": project + "-importer", "entrypoint": ["/opt/mosidi-venv/bin/python"],
            "environment": {
                "MOSIDI_DATABASE_DSN": dsn, "MOSIDI_TEST_DB_HOST": self.address,
                "MOSIDI_TEST_DB_NAME": name, "MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                "PGPASSFILE": "/run/secrets/pgpass", "POSTGRES_PASSWORD": "",
                "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": "/source.zip",
            },
            "image": self.importer_image, "init": True,
            "labels": {"com.mosidi.test-run": self.tag}, "logging": {"driver": "local"},
            "mem_limit": "536870912", "memswap_limit": "536870912",
            "networks": {"isolated": {}}, "pids_limit": 64, "read_only": True,
            "security_opt": ["no-new-privileges:true"],
            "tmpfs": ["/tmp:size=268435456,nosuid,nodev,noexec"],
            "user": "10001:10001", "volumes": volumes,
        }

    def _config(self, root: Path, *, full: bool) -> dict[str, object]:
        project = "mosidi-test-" + self.tag
        return {
            "name": project,
            "networks": {"isolated": {"name": project + "-net", "ipam": {}, "external": True}},
            "services": {"postgis": self._db_service(root),
                         "importer": self._full_importer(root) if full else self._base_importer(root)},
            "volumes": {"mosidi_postgis_data": {"name": project + "-pgdata", "external": True}},
        }

    def _run(self, root: Path, config: dict[str, object], *, address: str | None = None,
             env_size: int = 0, symlink: Path | None = None,
             wrong_type: Path | None = None, root_symlink: bool = False,
             dotenv: bool = False, variables: dict[str, str] | None = None) -> None:
        directory_parts = {
            "client", "client/base-config", "client/base-input", "client/work",
            "client/guard", "client/signal",
        }
        file_parts = {
            "mosidi-test.env", "host-db-password", "source.zip", "runner.py",
            "client/db-password", "client/guard-key", "client/pgpass", "client/config.json",
        }

        def fake_lstat(path: Path):
            if path == root:
                mode, size = (stat.S_IFLNK | 0o777 if root_symlink else stat.S_IFDIR | 0o700), 0
            else:
                relative = path.relative_to(root).as_posix()
                if path == symlink:
                    mode, size = stat.S_IFLNK | 0o777, 0
                elif relative == ".env" and dotenv:
                    mode, size = stat.S_IFREG | 0o400, 0
                elif path == wrong_type:
                    mode, size = stat.S_IFREG | 0o400, 0
                elif relative in directory_parts:
                    mode, size = stat.S_IFDIR | 0o700, 0
                elif relative in file_parts:
                    mode, size = stat.S_IFREG | 0o400, env_size if relative == "mosidi-test.env" else 0
                else:
                    raise FileNotFoundError
            return type("Stat", (), {"st_mode": mode, "st_size": size, "st_dev": 7,
                                     "st_ino": 11})()

        opened = type("Stat", (), {"st_mode": stat.S_IFREG | 0o400, "st_size": env_size,
                                    "st_dev": 7, "st_ino": 11})()
        with patch.object(Path, "lstat", new=fake_lstat):
            with patch.object(Path, "resolve", autospec=True, side_effect=lambda path, strict=False: path):
                with patch.object(os, "O_NOFOLLOW", 0x200000, create=True):
                    with patch.object(os, "open", return_value=71):
                        with patch.object(os, "fstat", return_value=opened):
                            with patch.object(os, "close"):
                                validate_compose_test_config(
                                    config, test_root=root, tag=self.tag,
                                    database_image_id=self.db_image,
                                    importer_image_id=self.importer_image,
                                    compose_variables=variables or {
                                        "MOSIDI_ENV_FILE": str(root / "mosidi-test.env"),
                                        "MOSIDI_CONFIG_DIR": str(root / "client" / "base-config"),
                                        "MOSIDI_INPUT_DIR": str(root / "client" / "base-input"),
                                        "MOSIDI_WORK_DIR": str(root / "client" / "work"),
                                    },
                                    database_address=address,
                                )

    def test_accepts_expected_database_phase_shape_with_both_services(self) -> None:
        root = self._root()
        normalized = self._config(root, full=False)
        self.assertIsNone(self._run(root, normalized))

    def test_accepts_expected_importer_phase_shape(self) -> None:
        root = self._root()
        normalized = self._config(root, full=True)
        self.assertIsNone(self._run(root, normalized, address=self.address))

    def _captured_compose_render(self, name: str, root: Path) -> dict[str, object]:
        # Captured from Docker Compose using the project file and the synthetic
        # test overlay. Only the private test-root path was replaced in the fixture.
        fixture = Path(__file__).parent / "fixtures" / name
        rendered = json.loads(fixture.read_text(encoding="utf-8"))

        def rebase(value: object) -> object:
            if isinstance(value, str):
                return value.replace("__MOSIDI_TEST_ROOT__", str(root))
            if isinstance(value, list):
                return [rebase(item) for item in value]
            if isinstance(value, dict):
                return {key: rebase(item) for key, item in value.items()}
            return value

        return rebase(rendered)

    def test_accepts_captured_compose_database_render(self) -> None:
        root = self._root()
        self.assertIsNone(self._run(root, self._captured_compose_render(
            "compose-database-render.json", root)))

    def test_accepts_captured_compose_importer_render(self) -> None:
        root = self._root()
        self.assertIsNone(self._run(root, self._captured_compose_render(
            "compose-importer-render.json", root), address=self.address))

    def test_unknown_privileged_field_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["privileged"] = True
        with self.assertRaisesRegex(ComposeTestPreflightError, "importer_fields_unexpected"):
            self._run(root, config, address=self.address)

    def test_capability_addition_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["cap_add"] = ["SYS_ADMIN"]
        with self.assertRaisesRegex(ComposeTestPreflightError, "importer_fields_unexpected"):
            self._run(root, config, address=self.address)

    def test_host_namespace_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["network_mode"] = "host"
        with self.assertRaisesRegex(ComposeTestPreflightError, "importer_fields_unexpected"):
            self._run(root, config, address=self.address)

    def test_extra_environment_key_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["environment"]["EXTRA_TOKEN"] = "synthetic-only"
        with self.assertRaisesRegex(ComposeTestPreflightError, "importer_environment_unexpected"):
            self._run(root, config, address=self.address)

    def test_unexpected_top_level_secret_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["secrets"] = {}
        with self.assertRaisesRegex(ComposeTestPreflightError, "top_level_fields_unexpected"):
            self._run(root, config, address=self.address)

    def test_additional_command_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["command"] = ["-c", "unexpected"]
        with self.assertRaisesRegex(ComposeTestPreflightError, "importer_identity_or_runtime_mismatch"):
            self._run(root, config, address=self.address)

    def test_duplicate_mount_target_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["volumes"].append(
            dict(config["services"]["importer"]["volumes"][0]))
        with self.assertRaisesRegex(ComposeTestPreflightError, "mount_target_duplicate"):
            self._run(root, config, address=self.address)

    def test_writable_config_mount_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["services"]["importer"]["volumes"][0]["read_only"] = False
        with self.assertRaisesRegex(ComposeTestPreflightError, "mount_readonly_mismatch"):
            self._run(root, config, address=self.address)

    def test_symlink_mount_source_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        with self.assertRaisesRegex(ComposeTestPreflightError, "mount_source_symlink"):
            self._run(root, config, address=self.address, symlink=root / "client" / "base-config")

    def test_mount_source_type_mismatch_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        with self.assertRaisesRegex(ComposeTestPreflightError, "mount_source_type_invalid"):
            self._run(root, config, address=self.address,
                      wrong_type=root / "client" / "base-config")

    def test_symlink_root_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=False)
        with self.assertRaisesRegex(ComposeTestPreflightError, "test_root_type_invalid"):
            self._run(root, config, root_symlink=True)

    def test_nonempty_env_file_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=False)
        with self.assertRaisesRegex(ComposeTestPreflightError, "env_file_not_empty"):
            self._run(root, config, env_size=8)

    def test_project_dotenv_file_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=False)
        with self.assertRaisesRegex(ComposeTestPreflightError, "dotenv_unexpected"):
            self._run(root, config, dotenv=True)

    def test_unexpected_interpolation_path_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=False)
        variables = {
            "MOSIDI_ENV_FILE": str(root / "mosidi-test.env"),
            "MOSIDI_CONFIG_DIR": str(root / "client" / "base-config"),
            "MOSIDI_INPUT_DIR": "D:/outside/input",
            "MOSIDI_WORK_DIR": str(root / "client" / "work"),
        }
        with self.assertRaisesRegex(ComposeTestPreflightError, "compose_variable_path_mismatch"):
            self._run(root, config, variables=variables)

    def test_non_test_network_and_volume_are_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        config["networks"]["isolated"]["name"] = "production"
        with self.assertRaisesRegex(ComposeTestPreflightError, "network_identity_mismatch"):
            self._run(root, config, address=self.address)
        config = self._config(root, full=True)
        config["volumes"]["mosidi_postgis_data"]["name"] = "production"
        with self.assertRaisesRegex(ComposeTestPreflightError, "volume_identity_mismatch"):
            self._run(root, config, address=self.address)

    def test_public_database_address_is_rejected(self) -> None:
        root = self._root()
        config = self._config(root, full=True)
        with self.assertRaisesRegex(ComposeTestPreflightError, "database_address_invalid"):
            self._run(root, config, address="203.0.113.5")


if __name__ == "__main__":
    unittest.main()
