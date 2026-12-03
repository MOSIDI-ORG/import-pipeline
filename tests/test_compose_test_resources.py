from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from mosidi_importservice.compose_test_resources import (
    OWNER_LABEL, ResourceAttestationError, _created_at,
    attest_test_resource_metadata,
)
from mosidi_importservice.database_resource_guard import DockerCliRunner


NOW = datetime(2026, 12, 1, 9, 26, tzinfo=timezone.utc)
PROJECT = "mosidi-test-4e73439df276"
NETWORK_ID = "615e3dd24e118bc1bf006a17a0418cf71f74a4621553b1c7625fb6c877c95157"
VOLUME = PROJECT + "-pgdata"
EXPECTED_ENDPOINT = "unix:///var/run/docker.sock"


def live_shaped_objects():
    # Field shape and accepted values copied from the supplied Docker 29.3.1
    # live inspect record; the fixture deliberately omits host-only mount paths.
    network = {
        "Attachable": False, "ConfigFrom": {"Network": ""}, "ConfigOnly": False,
        "Containers": {}, "Created": "2026-12-01T09:25:23.7062163Z",
        "Driver": "bridge", "EnableIPv4": True, "EnableIPv6": False,
        "Id": NETWORK_ID, "Ingress": False, "Internal": True,
        "IPAM": {"Config": [{"Gateway": "172.20.0.1", "Subnet": "172.20.0.0/16"}],
                 "Driver": "default", "Options": {}},
        "Labels": {OWNER_LABEL: "4e73439df276"}, "Name": PROJECT + "-net",
        "Options": {}, "Scope": "local",
    }
    volume = {
        "CreatedAt": "2026-12-01T09:25:23Z", "Driver": "local",
        "Labels": {OWNER_LABEL: "4e73439df276"}, "Mountpoint": "/docker/volume/_data",
        "Name": VOLUME, "Options": None, "Scope": "local",
    }
    return network, volume


class FakeDocker:
    def __init__(self):
        self.network, self.volume = live_shaped_objects()
        self.endpoint = EXPECTED_ENDPOINT
        self.users = ()
    def inspect_context(self): return self.endpoint
    def inspect_network(self, network_id):
        assert network_id == NETWORK_ID
        return deepcopy(self.network)
    def inspect_volume(self, name):
        assert name == VOLUME
        return deepcopy(self.volume)
    def volume_container_ids(self, name):
        assert name == VOLUME
        return self.users


class ComposeTestResourceAttestationTests(unittest.TestCase):
    def test_docker_rfc3339_timestamps_keep_zone_and_truncate_fraction(self):
        seven = _created_at("2026-12-01T09:25:23.1234567Z")
        nine = _created_at("2026-12-01T09:25:23.987654321+05:30")
        self.assertEqual(seven.microsecond, 123456)
        self.assertEqual(seven.utcoffset(), timezone.utc.utcoffset(seven))
        self.assertEqual(nine.microsecond, 987654)
        self.assertEqual(nine.utcoffset().total_seconds(), 5.5 * 3600)
        whole = _created_at("2026-12-01T09:25:23Z")
        self.assertEqual(whole.microsecond, 0)

    def test_docker_timestamp_parser_rejects_non_rfc3339_or_overprecision(self):
        for value in (
            "2026-12-01 09:25:23Z", "2026-12-01T09:25:23",
            "2026-12-01T09:25:23.1234567890Z", "2026-12-01t09:25:23z",
            "2026-12-01T09:25:23+0530", "2026-13-01T09:25:23Z",
        ):
            with self.subTest(value=value), self.assertRaisesRegex(
                    ResourceAttestationError, "resource_creation_time_invalid"):
                _created_at(value)

    def attest(self, docker):
        return attest_test_resource_metadata(
            project=PROJECT, network_id=NETWORK_ID, volume_name=VOLUME,
            expected_endpoint=EXPECTED_ENDPOINT, docker=docker, now=NOW)

    def test_accepts_expected_live_inspect_shape_read_only(self):
        result = self.attest(FakeDocker())
        self.assertEqual(result.network_id, NETWORK_ID)
        self.assertEqual(result.volume_name, VOLUME)

    def test_accepts_captured_docker_inspection(self):
        # Actual Docker inspect response from the disposable test resources;
        # only the host's volume mountpoint was replaced with a neutral path.
        fixture = Path(__file__).parent / "fixtures" / "docker-test-resources-inspect.json"
        captured = json.loads(fixture.read_text(encoding="utf-8"))
        docker = FakeDocker()
        docker.network = captured["network"]
        docker.volume = captured["volume"]
        docker.users = tuple(captured["volume_container_ids"])
        result = self.attest(docker)
        self.assertEqual(result.network_id, NETWORK_ID)
        self.assertEqual(result.volume_name, VOLUME)

    def test_rejects_nonlocal_endpoint(self):
        docker = FakeDocker(); docker.endpoint = "tcp://example.invalid:2375"
        with self.assertRaisesRegex(ResourceAttestationError, "docker_endpoint_pin_mismatch"):
            self.attest(docker)

    def test_rejects_different_local_endpoint_before_inspection(self):
        docker = FakeDocker(); docker.endpoint = "unix:///other.sock"
        docker.inspect_network = lambda _: self.fail("network inspection must not follow endpoint mismatch")
        with self.assertRaisesRegex(ResourceAttestationError, "docker_endpoint_pin_mismatch"):
            self.attest(docker)

    def test_rejects_foreign_network_endpoint(self):
        docker = FakeDocker(); docker.network["Containers"] = {"a" * 64: {}}
        with self.assertRaisesRegex(ResourceAttestationError, "test_network_identity_or_isolation_invalid"):
            self.attest(docker)

    def test_rejects_noninternal_or_unowned_network(self):
        for field, value in (("Internal", False), ("Attachable", True),
                             ("Labels", {OWNER_LABEL: "other"}), ("Scope", "swarm")):
            docker = FakeDocker(); docker.network[field] = value
            with self.subTest(field=field), self.assertRaises(ResourceAttestationError):
                self.attest(docker)

    def test_rejects_foreign_volume_user_or_wrong_volume_scope(self):
        docker = FakeDocker(); docker.users = ("a" * 64,)
        with self.assertRaisesRegex(ResourceAttestationError, "test_volume_has_container_users"):
            self.attest(docker)
        docker = FakeDocker(); docker.volume["Driver"] = "nfs"
        with self.assertRaisesRegex(ResourceAttestationError, "test_volume_identity_or_scope_invalid"):
            self.attest(docker)

    def test_rejects_future_timestamp_and_context_change(self):
        docker = FakeDocker(); docker.network["Created"] = "2026-12-01T09:30:00Z"
        with self.assertRaisesRegex(ResourceAttestationError, "test_network_creation_time_invalid"):
            self.attest(docker)
        docker = FakeDocker(); calls = iter((docker.endpoint, "unix:///other.sock"))
        docker.inspect_context = lambda: next(calls)
        with self.assertRaisesRegex(ResourceAttestationError, "docker_endpoint_changed"):
            self.attest(docker)

    def test_rejects_invalid_pins_before_docker_calls(self):
        docker = FakeDocker(); docker.inspect_context = lambda: self.fail("Docker must not be queried")
        with self.assertRaises(ResourceAttestationError):
            attest_test_resource_metadata(project="production", network_id=NETWORK_ID,
                volume_name=VOLUME, expected_endpoint=EXPECTED_ENDPOINT, docker=docker, now=NOW)

    def test_docker_cli_volume_inspection_is_read_only_and_validates_users(self):
        cli = DockerCliRunner()
        volume_json = '{"Name":"' + VOLUME + '","Driver":"local"}'
        with patch.object(cli, "_run", side_effect=[volume_json, ""] ) as run:
            self.assertEqual(cli.inspect_volume(VOLUME)["Driver"], "local")
            self.assertEqual(cli.volume_container_ids(VOLUME), ())
        self.assertEqual(run.call_args_list[0].args,
                         ("volume", "inspect", "--format", "{{json .}}", VOLUME))
        self.assertEqual(run.call_args_list[1].args,
                         ("ps", "-aq", "--no-trunc", "--filter", "volume=" + VOLUME))
        with patch.object(cli, "_run", return_value="short-id"):
            with self.assertRaises(Exception) as caught:
                cli.volume_container_ids(VOLUME)
        self.assertEqual(caught.exception.code, "database_docker_volume_invalid")


if __name__ == "__main__":
    unittest.main()
