"""Guarded CLI boundary for importing a completed WFS municipality stage.

This command intentionally accepts an already completed local stage. It does
not fetch WFS data, create the ownership schema, infer ownership policy, or
select a database. A caller must inject a live database-server resource guard
and an explicit connection factory. Without those dependencies, ``main`` is
fail-closed.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping
import json
from pathlib import Path
from typing import Any

from .engine import validate_report_destination, write_report
from .wfs_municipality_target import (
    MunicipalityTargetConfig,
    apply_municipality_stage,
    prepare_municipality_stage,
)

_EXPECTED_COUNTS = {
    "stage_features", "targets_matched", "geometries_changed", "geometries_unchanged",
    "ownership_claimed", "history_rows", "unowned_unchanged_not_claimed",
    "geometries_deleted", "owned_geometries_retained_absent", "source_scope_complete",
}


class MunicipalityCLIError(ValueError):
    """Safe CLI configuration or dependency error."""


def _validate_paths(stage: Path, report: Path) -> tuple[Path, Path]:
    if not isinstance(stage, Path) or not stage.is_absolute():
        raise MunicipalityCLIError("An absolute completed stage path is required")
    marker = stage.with_name(stage.name + ".complete.json")
    if (not stage.is_file() or stage.is_symlink() or not marker.is_file() or marker.is_symlink()):
        raise MunicipalityCLIError("A completed regular WFS stage and marker are required")
    try:
        report = validate_report_destination(report, (stage, marker))
    except Exception:
        raise MunicipalityCLIError("A new absolute report path separate from the stage is required") from None
    return marker, report


def _validate_config(source_id: str, ags_prefix: str, allow_initial_replace: bool,
                     max_features: int) -> MunicipalityTargetConfig:
    config = MunicipalityTargetConfig(source_id, ags_prefix, allow_initial_replace, max_features)
    try:
        config.validate()
    except Exception:
        raise MunicipalityCLIError("Invalid municipality import configuration") from None
    return config


def _guard_callable(resource_guard: Any, connection: Any) -> Callable[[], Any]:
    """Bind every target guard check to this exact active import connection."""
    check = getattr(resource_guard, "check", None)
    if not callable(check):
        raise MunicipalityCLIError("An attested database-server resource guard is required")

    def guard() -> Any:
        snapshot = check(connection)
        # A successful guard must return evidence; None would allow a no-op
        # adapter to masquerade as an active server-capacity check.
        if snapshot is None:
            raise MunicipalityCLIError("The database-server guard returned no measurement")
        return snapshot

    return guard


def _require_live_docker_guard(resource_guard: Any) -> None:
    """Accept only the exact pinned guard factory and lease-bound probe."""
    try:
        from .database_resource_guard import DatabaseResourceGuard, approved_live_probe_types
        from .docker_test_guard_config import (
            ConfiguredTestGuardFactory, TestGuardConfig, _PinnedTestGuard,
        )
        from .lease_bound_database_probe import LeaseBoundUnixSocketDatabaseProbe
        from .database_guard_transport import LeaseBinding
    except Exception:
        raise MunicipalityCLIError("The verified Docker database-server guard is unavailable") from None
    if type(resource_guard) is not _PinnedTestGuard:
        raise MunicipalityCLIError("The exact pinned test guard is required")
    factory = resource_guard._factory
    config = resource_guard._config
    guard = resource_guard._guard
    probe = resource_guard._probe
    types = approved_live_probe_types()
    binding = getattr(probe, "expected_lease_binding", None)
    if (type(factory) is not ConfiguredTestGuardFactory
            or type(config) is not TestGuardConfig
            or type(guard) is not DatabaseResourceGuard
            or guard._probe is not probe
            or factory._config is not config or factory._probe is not probe
            or not factory.preflight_completed
            or type(probe) is not LeaseBoundUnixSocketDatabaseProbe
            or type(probe) not in types
            or getattr(probe, "require_lease", None) is not True
            or type(binding) is not LeaseBinding
            or binding.project != config.project
            or binding.importer_container_id != config.importer_container_id
            or binding.database_container_id != config.database_container_id
            or binding.database_image_id != config.database_image_id
            or binding.database_service != config.database_service
            or probe.lease_binding != binding
            or probe.expected_connection != config.expected_connection):
        raise MunicipalityCLIError("The guard lacks exact test and lease pins")


def _verified_host_probe_available() -> bool:
    try:
        from . import database_resource_guard as module
    except Exception:
        return False
    try:
        from .database_resource_guard import approved_live_probe_types
        from .lease_bound_database_probe import LeaseBoundUnixSocketDatabaseProbe
        types = approved_live_probe_types()
    except Exception:
        return False
    return types == (LeaseBoundUnixSocketDatabaseProbe,)


def _valid_counts(counts: Any, expected_features: int) -> bool:
    if not isinstance(counts, Mapping) or set(counts) != _EXPECTED_COUNTS:
        return False
    if any(isinstance(counts[key], bool) or not isinstance(counts[key], int) or counts[key] < 0
           for key in _EXPECTED_COUNTS - {"source_scope_complete"}):
        return False
    return (counts["stage_features"] == expected_features
            and counts["targets_matched"] == expected_features
            and counts["geometries_changed"] + counts["geometries_unchanged"] == expected_features
            and counts["ownership_claimed"] <= expected_features
            and counts["unowned_unchanged_not_claimed"] <= counts["geometries_unchanged"]
            and max(counts["ownership_claimed"], counts["geometries_changed"]) <= counts["history_rows"]
            and counts["history_rows"] <= min(expected_features,
                                               counts["ownership_claimed"] + counts["geometries_changed"])
            and counts["source_scope_complete"] is False
            and counts["geometries_deleted"] == 0)


def _run_import(stage: Path, source_id: str, ags_prefix: str, report_path: Path, *,
                connection: Any, resource_guard: Any, allow_initial_replace: bool = False,
                max_features: int = 5_000, require_concrete_guard: bool,
                allow_known_brandenburg_numberreturned_zero: bool = False) -> tuple[dict[str, Any], int]:
    """Apply one verified geometry-only stage with explicit connection/guard.

    The caller owns connection creation and must choose the intended database.
    ``resource_guard.check(connection)`` is invoked before stage preparation
    and repeatedly inside the target writer. Any exception after apply starts
    has an unknown database outcome and must be reconciled before a retry.
    """
    result: dict[str, Any] = {
        "operation": "import-municipality-geometry",
        "status": "error",
        "source_id": source_id if isinstance(source_id, str) else None,
        "source_scope_complete": False,
        "writes_performed": False,
        "commit_status": "not_started",
        "report_saved": False,
        "error": None,
        "brandenburg_numberreturned_zero_exception_enabled": (
            allow_known_brandenburg_numberreturned_zero is True),
        "wfs_exception_provenance_status": "not_verified",
        "wfs_exception_provenance_scope": "this_stage_only_no_legacy_inference",
    }
    apply_started = False
    report_validated = False
    try:
        marker, report_path = _validate_paths(stage, report_path)
        report_validated = True
        config = _validate_config(source_id, ags_prefix, allow_initial_replace, max_features)
        if (type(allow_known_brandenburg_numberreturned_zero) is not bool or
                (allow_known_brandenburg_numberreturned_zero and ags_prefix != "12")):
            raise MunicipalityCLIError("The Brandenburg WFS metadata exception requires AGS prefix 12")
        if require_concrete_guard:
            _require_live_docker_guard(resource_guard)
        guard = _guard_callable(resource_guard, connection)
        snapshot = guard()
        if require_concrete_guard:
            identity = getattr(snapshot, "identity", None)
            compose_project = getattr(identity, "compose_project", None)
            if not isinstance(compose_project, str) or not compose_project.startswith("mosidi-test-"):
                raise MunicipalityCLIError("The database target is not an explicitly isolated mosidi-test Compose project")
        prepared = prepare_municipality_stage(
            stage, config, guard,
            allow_wfs_metadata_exceptions=allow_known_brandenburg_numberreturned_zero)
        result.update(stage_sha256=prepared.stage_sha256, stage_features=prepared.stage_records,
                      stage_marker=str(marker), allow_initial_replace=allow_initial_replace,
                      wfs_exception_provenance_status=(
                          "verified_present" if prepared.wfs_metadata_exceptions else "none_in_stage"),
                      metadata_exceptions=[dict(item) for item in prepared.wfs_metadata_exceptions])
        # The target writer commits within this call. If anything escapes after
        # it begins, do not report a definite rollback or retry automatically.
        apply_started = True
        result["writes_performed"] = None
        result["commit_status"] = "unknown"
        counts = apply_municipality_stage(connection, config, prepared, guard)
        result["commit_status"] = "committed"
        if not _valid_counts(counts, prepared.stage_records):
            result["error"] = "invalid_target_count_contract"
            result["status"] = "error"
        else:
            result["writes_performed"] = any(counts[key] for key in
                ("geometries_changed", "ownership_claimed", "history_rows"))
            result.update(status="success", **counts)
    except Exception as exc:
        result["status"] = "error"
        result["error"] = (str(exc) if isinstance(exc, MunicipalityCLIError)
                           else type(exc).__name__)
        if apply_started:
            result["commit_status"] = "unknown"
            result["reconciliation_required"] = True
    try:
        connection.close()
    except Exception:
        result["status"] = "committed_close_error" if result.get("commit_status") == "committed" else "close_error"
        result["error"] = "connection_close_failed"
    if report_validated:
        # The report being atomically persisted must describe its own persisted
        # state. If writing fails, reset only the in-memory/CLI result.
        result["report_saved"] = True
        try:
            write_report(result, report_path)
        except Exception:
            # Keep commit status in stdout: report failure after commit must not
            # look like a safely repeatable import failure.
            result["status"] = "report_error"
            result["error"] = "report_write_failed"
            result["report_saved"] = False
            return result, 3
    return result, 0 if result["status"] == "success" else 1


def run_import(stage: Path, source_id: str, ags_prefix: str, report_path: Path, *,
               connection: Any, resource_guard: Any, allow_initial_replace: bool = False,
               max_features: int = 5_000,
               allow_known_brandenburg_numberreturned_zero: bool = False) -> tuple[dict[str, Any], int]:
    """Public import function requiring the concrete probe-backed test guard."""
    return _run_import(stage, source_id, ags_prefix, report_path, connection=connection,
                       resource_guard=resource_guard, allow_initial_replace=allow_initial_replace,
                       max_features=max_features, require_concrete_guard=True,
                       allow_known_brandenburg_numberreturned_zero=allow_known_brandenburg_numberreturned_zero)


def main(argv: list[str] | None = None, *,
         connection_factory: Callable[[], Any] | None = None,
         guard_factory: Callable[..., Any] | None = None) -> int:
    """CLI entry point; production wiring must inject verified dependencies.

    ``guard_factory(connection, *, stage_paths)`` must return a database guard
    backed by a concrete probe type allowlisted by the guard module. No local-
    only guard or caller-supplied marker opens the gate. The target Compose
    project must be named ``mosidi-test-*``. No standalone Docker resolver is
    provided here.
    """
    parser = argparse.ArgumentParser(description="Apply a completed WFS municipality geometry stage")
    parser.add_argument("--stage", required=True, type=Path)
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--ags-prefix", required=True)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--allow-initial-replace", action="store_true",
                         help="explicitly permit first replacement of unowned geometry rows")
    parser.add_argument("--max-features", type=int, default=5_000)
    parser.add_argument("--allow-known-brandenburg-numberreturned-zero", action="store_true",
                        help="explicitly permit the recorded Brandenburg WFS count exception")
    args = parser.parse_args(argv)
    try:
        marker, report = _validate_paths(args.stage, args.report)
        _validate_config(args.source_id, args.ags_prefix,
                         args.allow_initial_replace, args.max_features)
        if args.allow_known_brandenburg_numberreturned_zero and args.ags_prefix != "12":
            raise MunicipalityCLIError("The Brandenburg WFS metadata exception requires AGS prefix 12")
    except Exception as exc:
        print(json.dumps({"status": "error", "operation": "import-municipality-geometry",
                          "commit_status": "not_started", "report_saved": False,
                          "error": str(exc) if isinstance(exc, MunicipalityCLIError) else "invalid_paths_or_config"},
                         ensure_ascii=False))
        return 2
    if connection_factory is None or guard_factory is None:
        print(json.dumps({"status": "blocked", "operation": "import-municipality-geometry",
                          "commit_status": "not_started", "report_saved": False,
                          "error": "explicit_connection_and_attested_server_guard_required"}, ensure_ascii=False))
        return 2
    if not _verified_host_probe_available():
        print(json.dumps({"status": "blocked", "operation": "import-municipality-geometry",
                          "commit_status": "not_started", "report_saved": False,
                          "error": "no_verified_host_probe_provider_integrated"}, ensure_ascii=False))
        return 2
    connection = None
    try:
        connection = connection_factory()
        # The report must not exist yet; its existing parent is the volume to
        # measure. The stage and marker themselves must already exist.
        resource_guard = guard_factory(connection, stage_paths=(args.stage, marker, report.parent))
        result, code = run_import(args.stage, args.source_id, args.ags_prefix, report,
                                  connection=connection, resource_guard=resource_guard,
                                  allow_initial_replace=args.allow_initial_replace,
                                  max_features=args.max_features,
                                  allow_known_brandenburg_numberreturned_zero=(
                                      args.allow_known_brandenburg_numberreturned_zero))
        connection = None  # run_import owns and closes the import connection
    except Exception as exc:
        result = {"status": "error", "operation": "import-municipality-geometry",
                  "commit_status": "not_started", "report_saved": False,
                  "error": str(exc) if isinstance(exc, MunicipalityCLIError) else type(exc).__name__}
        code = 2
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
