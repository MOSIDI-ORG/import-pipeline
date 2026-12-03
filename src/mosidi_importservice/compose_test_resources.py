"""Read-only live metadata/attachment checks for synthetic Docker resources.

This verifies resource identity, network isolation, and current attachments.
Recent creation timestamps do not prove who created a resource; no-volume-user
evidence does not prove that the volume contains no data. This does not create
resources, authorize an import, or attest containers, mounts, leases, or DB state.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import ipaddress
import re
from typing import Mapping, Protocol


OWNER_LABEL = "com.mosidi.test-run"
class ResourceInspector(Protocol):
    def inspect_context(self) -> str: ...
    def inspect_network(self, network_id: str) -> dict[str, object]: ...
    def inspect_volume(self, volume_name: str) -> dict[str, object]: ...
    def volume_container_ids(self, volume_name: str) -> tuple[str, ...]: ...


class ResourceAttestationError(RuntimeError):
    """Stable fail-closed error code; messages contain no host paths/secrets."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class TestResourceMetadata:
    project: str
    network_id: str
    network_name: str
    volume_name: str
    docker_endpoint: str
    network_created_at: datetime
    volume_created_at: datetime


def _created_at(value: object) -> datetime:
    if not isinstance(value, str):
        raise ResourceAttestationError("resource_creation_time_invalid")
    match = re.fullmatch(
        r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})",
        value,
    )
    if match is None:
        raise ResourceAttestationError("resource_creation_time_invalid")
    fraction = (match.group(2) or "")[:6].ljust(6, "0")
    offset = "+00:00" if match.group(3) == "Z" else match.group(3)
    try:
        parsed = datetime.fromisoformat(f"{match.group(1)}.{fraction}{offset}")
    except ValueError:
        raise ResourceAttestationError("resource_creation_time_invalid") from None
    if parsed.tzinfo is None:
        raise ResourceAttestationError("resource_creation_time_invalid")
    return parsed


def attest_test_resource_metadata(*, project: str, network_id: str, volume_name: str,
                                  expected_endpoint: str, docker: ResourceInspector,
                                  now: datetime | None = None) -> TestResourceMetadata:
    """Check read-only Docker evidence for one explicitly named test run.

    Empty attachment lists are observations only. The caller must separately
    establish controlled creation and inspect volume contents before use.
    """
    if (not isinstance(project, str) or not re.fullmatch(r"mosidi-test-[0-9a-f]{12}", project)
            or not isinstance(network_id, str) or not re.fullmatch(r"[0-9a-f]{64}", network_id)
            or network_id == "0" * 64
            or not isinstance(volume_name, str)
            or volume_name != project + "-pgdata"
            or not isinstance(expected_endpoint, str)
            or not expected_endpoint.startswith(("unix:///", "npipe:////./pipe/"))
            or any(not callable(getattr(docker, method, None)) for method in
                   ("inspect_context", "inspect_network", "inspect_volume", "volume_container_ids"))):
        raise ResourceAttestationError("test_resource_pins_invalid")
    current = now or datetime.now(timezone.utc)
    if not isinstance(current, datetime) or current.tzinfo is None:
        raise ResourceAttestationError("test_resource_clock_invalid")
    current = current.astimezone(timezone.utc)
    endpoint = docker.inspect_context()
    if endpoint != expected_endpoint:
        raise ResourceAttestationError("docker_endpoint_pin_mismatch")

    network_name = project + "-net"
    network = docker.inspect_network(network_id)
    if (network.get("Id") != network_id or network.get("Name") != network_name
            or network.get("Driver") != "bridge" or network.get("Scope") != "local"
            or network.get("Internal") is not True or network.get("Attachable") is not False
            or network.get("Ingress") is not False or network.get("ConfigOnly") is not False
            or network.get("ConfigFrom") != {"Network": ""}
            or network.get("Options") != {}
            or network.get("Labels") != {OWNER_LABEL: project.removeprefix("mosidi-test-")}
            or not isinstance(network.get("Containers"), Mapping) or network["Containers"]):
        raise ResourceAttestationError("test_network_identity_or_isolation_invalid")
    try:
        ipam = network["IPAM"]
        configs = ipam["Config"]
        if (not isinstance(ipam, Mapping) or ipam.get("Driver") != "default"
                or ipam.get("Options") != {} or not isinstance(configs, list) or not configs):
            raise ValueError
        for item in configs:
            if not isinstance(item, Mapping):
                raise ValueError
            network_subnet = ipaddress.ip_network(item["Subnet"], strict=True)
            gateway = ipaddress.ip_address(item["Gateway"])
            if gateway not in network_subnet:
                raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ResourceAttestationError("test_network_ipam_invalid") from None
    network_created_at = _created_at(network.get("Created"))
    if network_created_at > current + timedelta(seconds=30):
        raise ResourceAttestationError("test_network_creation_time_invalid")

    volume = docker.inspect_volume(volume_name)
    if (volume.get("Name") != volume_name or volume.get("Driver") != "local"
            or volume.get("Scope") != "local" or volume.get("Options") is not None
            or volume.get("Labels") != {OWNER_LABEL: project.removeprefix("mosidi-test-")}
            or not isinstance(volume.get("Mountpoint"), str) or not volume.get("Mountpoint")):
        raise ResourceAttestationError("test_volume_identity_or_scope_invalid")
    volume_created_at = _created_at(volume.get("CreatedAt"))
    if volume_created_at > current + timedelta(seconds=30):
        raise ResourceAttestationError("test_volume_creation_time_invalid")
    if docker.volume_container_ids(volume_name) != ():
        raise ResourceAttestationError("test_volume_has_container_users")
    if docker.inspect_context() != expected_endpoint:
        raise ResourceAttestationError("docker_endpoint_changed")
    return TestResourceMetadata(project, network_id, network_name, volume_name,
                                endpoint, network_created_at, volume_created_at)
