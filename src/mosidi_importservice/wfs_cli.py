"""Explicit test-stage CLI for WFS imports into an isolated MOSIDI database."""
from __future__ import annotations

import argparse
from collections.abc import Mapping
import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from .municipality_reference import check_municipality_references
from .planning_reference import check_planning_references
from .engine import ReportWriteFailure, validate_report_destination, write_report
from .regional_cli import CallableGuard, _connection
from .wfs_feature_store import WFSFeatureStore
from .wfs_pipeline import run_wfs_sources
from .run_paths import RunPathError, make_run_id, resolve_run_path, validate_run_artifacts
from .sources.boris_staging import stage_boris_joined
from .sources.boris_staging import preview_marker
from .wfs_preparation import prepare_wfs_geometry_only
from .wfs_target_compare import prepare_comparison_stage, compare_prepared
from .wfs_staging import stage_wfs_source
from .wfs_municipality_cli import main as municipality_cli
from .docker_test_guard_config import build_test_guard_factory


class WFSCLIError(Exception):
    """A non-sensitive WFS command configuration error."""


_GEOMETRY_SOURCE_ID = re.compile(r"geometry-only:[A-Za-z0-9][A-Za-z0-9._-]{0,179}\Z")


def _new_geometry_stage(stage: Path, input_paths: list[Path]) -> None:
    if (not stage.is_absolute() or not stage.name or not stage.parent.is_dir() or
            stage.exists() or stage.is_symlink()):
        raise WFSCLIError("Stage needs a new absolute path in an existing directory")
    marker = stage.with_name(stage.name + ".complete.json")
    preview = preview_marker(stage)
    if marker.exists() or marker.is_symlink() or preview.exists() or preview.is_symlink():
        raise WFSCLIError("Stage or protected marker already exists")
    output = stage.resolve(strict=False)
    if any(output == path.resolve(strict=False) for path in input_paths):
        raise WFSCLIError("Stage path collides with an input file")


def _stage_source(args: argparse.Namespace) -> int:
    if not args.config.is_absolute():
        raise WFSCLIError("Configuration path must be absolute")
    run_id = make_run_id(args.run_id)
    plans, guard = _configuration(args.config, run_id)
    if len(plans) != 1:
        raise WFSCLIError("stage-source accepts exactly one source")
    stage = Path(plans[0]["stage_path"])
    input_paths = [args.config]
    if "mapping_file" in plans[0]:
        input_paths.append(Path(plans[0]["mapping_file"]))
    source_path = plans[0]["source"].get("path")
    if isinstance(source_path, str):
        input_paths.append(Path(source_path))
    _new_geometry_stage(stage, input_paths)
    guard()
    staged = stage_wfs_source(
        plans[0]["source"], stage, guard,
        allow_metadata_exceptions=args.allow_known_brandenburg_numberreturned_zero,
    )
    metadata_exceptions = list(getattr(staged, "metadata_exceptions", ()))
    print(json.dumps({
        "status": "ok", "operation": "stage-source", "stage": str(staged.destination),
        "stage_records": staged.records, "stage_sha256": staged.sha256,
        "local_stage_complete": True, "source_scope_complete": False,
        "database_updated": False,
        "brandenburg_numberreturned_zero_exception_enabled": (
            args.allow_known_brandenburg_numberreturned_zero is True),
        "wfs_exception_provenance_status": (
            "verified_present" if metadata_exceptions else "none_in_stage"),
        "wfs_exception_provenance_scope": "this_stage_only_no_legacy_inference",
        "metadata_exceptions": metadata_exceptions,
    }, ensure_ascii=False))
    return 0


def _observe_geometry(args: argparse.Namespace) -> int:
    if not args.stage.is_absolute():
        raise WFSCLIError("Stage path must be absolute")
    if (not args.stage.is_file() or args.stage.is_symlink() or
            not args.stage.with_name(args.stage.name + ".complete.json").is_file() or
            args.stage.with_name(args.stage.name + ".complete.json").is_symlink()):
        raise WFSCLIError("A completed, regular local stage and marker are required")
    if not isinstance(args.source_id, str) or not _GEOMETRY_SOURCE_ID.fullmatch(args.source_id):
        raise WFSCLIError("Source ID must be a reserved geometry-only identifier")
    if (not args.key_field or len(set(args.key_field)) != len(args.key_field) or
            any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name) for name in args.key_field)):
        raise WFSCLIError("At least one unique stable key field is required")
    run_id = make_run_id(args.run_id)
    report_path = resolve_run_path(args.report, run_id, "Report")
    try:
        report_path = validate_report_destination(report_path,
            [args.stage, args.stage.with_name(args.stage.name + ".complete.json"), preview_marker(args.stage)])
    except Exception as exc:
        raise WFSCLIError("Report must be new and must not collide with its stage") from None
    guard = CallableGuard([args.stage.parent, report_path.parent])
    guard()
    prepared = prepare_wfs_geometry_only(args.stage, source_id=args.source_id,
                                         key_fields=tuple(args.key_field), guard=guard)
    report: dict[str, Any] = {
        "operation": "observe-geometry", "source_id": args.source_id,
        "status": "error", "source_scope_complete": False,
        "mosidi_municipality_table_updated": False,
        "stage_sha256": prepared.stage_sha256, "stage_records": prepared.stage_records,
        "commit_status": "not_started", "error": None,
    }
    connection = None
    transaction_attempted = False
    try:
        connection = _connection()
        store = WFSFeatureStore(connection)
        transaction_attempted = True
        with store.transaction(args.source_id):
            counts = store.import_geometry_observations(args.source_id, prepared)
            expected = {"features_added", "features_changed", "features_retained_absent",
                        "features_deleted", "attributes_written"}
            if (not isinstance(counts, Mapping) or set(counts) != expected or
                    any(isinstance(counts[name], bool) or not isinstance(counts[name], int) or counts[name] < 0
                        for name in expected) or counts["features_deleted"] != 0 or counts["attributes_written"] != 0):
                raise WFSCLIError("Geometry-only store returned unsafe counts")
        report.update(status="success", commit_status="committed", **counts)
    except Exception as exc:
        if transaction_attempted:
            report["commit_status"] = "unknown"
        report["error"] = type(exc).__name__
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                if report["commit_status"] == "committed":
                    report["commit_status"] = "committed_close_error"
                report["status"] = "error"
                report["error"] = "ConnectionCloseError"
    try:
        write_report(report, report_path)
    except Exception:
        print(json.dumps({"status": "report_error", "commit_status": report["commit_status"],
                          "source_id": args.source_id, "report_saved": False}, ensure_ascii=False))
        return 3
    print(json.dumps({"status": report["status"], "operation": report["operation"],
                      "report": str(report_path), "commit_status": report["commit_status"],
                      "source_scope_complete": False,
                      "mosidi_municipality_table_updated": False}, ensure_ascii=False))
    return 0 if report["status"] == "success" else 1


def _compare_municipality_test(args: argparse.Namespace) -> int:
    report_path = None
    connection = None
    report: dict[str, Any] = {"operation": "compare-municipality-test", "status": "error",
                              "source_scope_complete": False, "writes_performed": False,
                              "transaction_status": "not_started"}
    try:
        if not args.stage.is_absolute() or not args.report.is_absolute():
            raise WFSCLIError("Stage and report paths must be absolute")
        marker = args.stage.with_name(args.stage.name + ".complete.json")
        if (not args.stage.is_file() or args.stage.is_symlink() or
                not marker.is_file() or marker.is_symlink()):
            raise WFSCLIError("A completed regular local stage and marker are required")
        report_path = validate_report_destination(args.report,
            [args.stage, marker, preview_marker(args.stage)])
        guard = CallableGuard([args.stage.parent, report_path.parent])
        guard()
        prepared = prepare_comparison_stage(args.stage, args.source_id, guard)
        guard()
        connection = _connection()
        report["transaction_status"] = "unknown"
        result = compare_prepared(connection, prepared, guard=guard,
            database=args.expected_database, client_host=args.expected_client_host,
            port=args.expected_port, role=args.expected_role,
            server_address=args.expected_server_address, cluster_name=args.expected_cluster_name,
            area_srid=args.area_srid)
        report.update(result)
        report["operation"] = "compare-municipality-test"
        report["transaction_status"] = "read_only_complete"
        report["status"] = result["status"]
    except Exception as exc:
        report["error"] = str(exc) if isinstance(exc, WFSCLIError) else type(exc).__name__
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                report["status"] = "error"
                report["error"] = "ConnectionCloseError"
                if report.get("transaction_status") == "read_only_complete":
                    report["transaction_status"] = "read_only_complete_close_error"
    if report_path is not None:
        try:
            write_report(report, report_path)
        except Exception:
            print(json.dumps({"status": "report_error", "operation": "compare-municipality-test",
                              "transaction_status": report["transaction_status"], "report_saved": False}, ensure_ascii=False))
            return 3
    print(json.dumps({"status": report["status"], "operation": "compare-municipality-test",
                      "report": str(report_path) if report_path else None,
                      "transaction_status": report["transaction_status"], "writes_performed": False}, ensure_ascii=False))
    return 0 if report["status"] == "success" else 1


def _check_references(connection: Any, records: Any) -> None:
    try:
        levels = {record.value["columns"]["granularity"] for record in records}
    except (AttributeError, KeyError, TypeError):
        raise WFSCLIError("Invalid WFS target geography") from None
    if levels == {"Gemeindeebene"}:
        check_municipality_references(connection, records)
    elif levels == {"Planungsräume"}:
        check_planning_references(connection, records)
    else:
        raise WFSCLIError("WFS target geography is not supported")


def _configuration(path: Path, run_id: str | None = None) -> tuple[list[dict[str, Any]], CallableGuard]:
    if not path.is_absolute():
        raise WFSCLIError("Configuration path must be absolute")
    run_id = make_run_id(run_id)
    with path.open("r", encoding="utf-8") as stream:
        data = json.load(stream)
    if not isinstance(data, dict) or not isinstance(data.get("sources"), list) or not 0 < len(data["sources"]) <= 100:
        raise WFSCLIError("Configuration must contain between one and 100 sources")
    directories = []
    for item in data["sources"]:
        if not isinstance(item, dict) or not isinstance(item.get("source"), dict):
            raise WFSCLIError("Invalid WFS source configuration")
        url = item["source"].get("url")
        if not isinstance(url, str) or not url.strip():
            raise WFSCLIError("A WFS URL is required")
        try:
            parts = urlsplit(url)
            query = parse_qsl(parts.query, keep_blank_values=True)
            if (parts.scheme.lower() not in ("http", "https") or not parts.hostname or
                    parts.username or parts.password or parts.fragment or
                    any(key.lower() in {"token", "access_token", "apikey", "api_key", "key", "password",
                                        "secret", "authorization", "signature", "sig"} for key, _ in query)):
                raise ValueError
        except ValueError:
            raise WFSCLIError("WFS URL is invalid or contains credentials") from None
        if "mapping_file" in item:
            mapping_path = Path(item["mapping_file"])
            if "mapping" in item or not mapping_path.is_absolute() or not mapping_path.is_file():
                raise WFSCLIError("Mapping file must be an absolute existing path and must not duplicate mapping")
            with mapping_path.open("r", encoding="utf-8") as stream:
                item["mapping"] = json.load(stream)
        try:
            stage = resolve_run_path(item.get("stage_path", ""), run_id, "Stage")
        except RunPathError as exc:
            raise WFSCLIError(str(exc)) from None
        if not stage.parent.is_dir():
            raise WFSCLIError("Stage parent directory must exist")
        item["stage_path"] = str(stage)
        directories.append(stage.parent)
    return data["sources"], CallableGuard(directories)


def main(argv: list[str] | None = None, *, municipality_connection_factory=None,
         municipality_guard_factory=None) -> int:
    parser = argparse.ArgumentParser(description="WFS import into a configured MOSIDI test database")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("provision", help="Explicitly create the importer's own tables")
    run = sub.add_parser("run", help="Validate and import configured WFS sources with supported target geography")
    run.add_argument("--config", required=True, type=Path)
    run.add_argument("--report", required=True, type=Path)
    run.add_argument("--run-id")
    boris_stage = sub.add_parser(
        "stage-boris", help="Create a local BORIS preview; not eligible for database import"
    )
    boris_stage.add_argument("--source-stage", required=True, type=Path)
    boris_stage.add_argument("--stage", required=True, type=Path)
    stage_source = sub.add_parser(
        "stage-source", help="Fetch one WFS source into a new local complete stage without database access"
    )
    stage_source.add_argument("--config", required=True, type=Path)
    stage_source.add_argument("--run-id")
    stage_source.add_argument("--allow-known-brandenburg-numberreturned-zero", action="store_true",
                              help="publish only the fixed validated Brandenburg app:gem zero-count exception in the v2 stage")
    observe = sub.add_parser(
        "observe-geometry", help="Upsert geometry-only observations from an existing completed local stage"
    )
    observe.add_argument("--stage", required=True, type=Path)
    observe.add_argument("--source-id", required=True)
    observe.add_argument("--key-field", action="append", required=True)
    observe.add_argument("--report", required=True, type=Path)
    observe.add_argument("--run-id")
    municipality = sub.add_parser(
        "apply-municipality",
        help="Apply a completed municipality stage; blocked without a verified server guard",
    )
    municipality.add_argument("--stage", required=True, type=Path)
    municipality.add_argument("--source-id", required=True)
    municipality.add_argument("--ags-prefix", required=True)
    municipality.add_argument("--report", required=True, type=Path)
    municipality.add_argument("--allow-initial-replace", action="store_true")
    municipality.add_argument("--max-features", type=int, default=5_000)
    municipality.add_argument("--allow-known-brandenburg-numberreturned-zero", action="store_true",
                              help="explicitly permit the recorded Brandenburg WFS count exception")
    compare = sub.add_parser(
        "compare-municipality-test",
        help="READ ONLY comparison against public Gemeindeebene on an isolated mosidi-test-* cluster",
    )
    compare.add_argument("--stage", required=True, type=Path)
    compare.add_argument("--source-id", required=True)
    compare.add_argument("--report", required=True, type=Path)
    compare.add_argument("--expected-database", required=True)
    compare.add_argument("--expected-client-host", required=True)
    compare.add_argument("--expected-port", required=True, type=int)
    compare.add_argument("--expected-role", required=True)
    compare.add_argument("--expected-server-address", required=True)
    compare.add_argument("--expected-cluster-name", required=True)
    compare.add_argument("--area-srid", type=int, choices=(25832, 25833),
                         help="optionally measure polygon differences in the explicitly selected projected CRS")
    args = parser.parse_args(argv)
    connection = None
    try:
        if args.command == "apply-municipality":
            forwarded = ["--stage", str(args.stage), "--source-id", args.source_id,
                         "--ags-prefix", args.ags_prefix, "--report", str(args.report),
                         "--max-features", str(args.max_features)]
            if args.allow_initial_replace:
                forwarded.append("--allow-initial-replace")
            if args.allow_known_brandenburg_numberreturned_zero:
                forwarded.append("--allow-known-brandenburg-numberreturned-zero")
            connection_factory = municipality_connection_factory
            guard_factory = municipality_guard_factory
            if connection_factory is None and guard_factory is None:
                # Parse and fully validate the explicitly named local test
                # configuration before handing the lazy DB connector onward.
                config_path = os.environ.get("MOSIDI_TEST_GUARD_CONFIG")
                if not isinstance(config_path, str) or not config_path.strip():
                    print(json.dumps({
                        "status": "blocked", "operation": "apply-municipality",
                        "error": "explicit_test_guard_config_required",
                    }, ensure_ascii=False))
                    return 2
                try:
                    guard_factory = build_test_guard_factory(config_path)
                    guard_factory.preflight()
                    if not guard_factory.preflight_completed:
                        raise RuntimeError("lease preflight unavailable")
                except Exception:
                    # The parser may encounter sensitive paths or underlying
                    # OS details. Never expose them in CLI output. A live lease
                    # socket proof is required before any DB connector is called.
                    print(json.dumps({
                        "status": "blocked", "operation": "apply-municipality",
                        "error": "test_guard_config_or_lease_unavailable",
                    }, ensure_ascii=False))
                    return 2

                def connection_factory():
                    try:
                        guard_factory.validate_dsn(os.environ.get("MOSIDI_DATABASE_DSN"))
                        # Re-attest immediately before opening the PostgreSQL
                        # connection. Long argument/path validation must not
                        # let the startup lease proof age out before connect.
                        guard_factory.preflight()
                        if not guard_factory.preflight_completed:
                            raise RuntimeError("lease preflight unavailable")
                    except Exception:
                        raise WFSCLIError("database_target_not_pinned") from None
                    return _connection()
            return municipality_cli(forwarded,
                connection_factory=connection_factory,
                guard_factory=guard_factory)
        if args.command == "stage-boris":
            if not args.source_stage.is_absolute() or not args.stage.is_absolute():
                raise WFSCLIError("BORIS stage paths must be absolute")
            if not args.source_stage.parent.is_dir() or not args.stage.parent.is_dir():
                raise WFSCLIError("BORIS stage parent directories must exist")
            guard = CallableGuard([args.source_stage.parent, args.stage.parent])
            staged, geometry = stage_boris_joined(args.source_stage, args.stage, guard)
            print(json.dumps({
                "status": "ok", "operation": "stage-boris", "stage": str(staged.destination),
                "records": staged.records, "sha256": staged.sha256,
                "geometry_valid": geometry.valid, "geometry_repaired": geometry.repaired,
                "source_scope_completeness": "not_reverified",
                "database_import_allowed": False,
            }, ensure_ascii=False))
            return 0
        if args.command == "stage-source":
            return _stage_source(args)
        if args.command == "observe-geometry":
            return _observe_geometry(args)
        if args.command == "compare-municipality-test":
            return _compare_municipality_test(args)
        if args.command == "run":
            try:
                run_id = make_run_id(args.run_id)
                report_path = resolve_run_path(args.report, run_id, "Report")
                plans, guard = _configuration(args.config, run_id)
                validate_run_artifacts(args.config, report_path, plans)
            except RunPathError as exc:
                raise WFSCLIError(str(exc)) from None
            guard()
        connection = _connection()
        store = WFSFeatureStore(connection)
        if args.command == "provision":
            store.provision()
            print(json.dumps({"status": "ok", "operation": "provision"}))
            return 0
        report = run_wfs_sources(plans, store, guard, report_destination=report_path,
                                 reference_check=lambda records: _check_references(connection, records))
        success = all(row["status"] == "success" for row in report["sources"])
        print(json.dumps({"status": "ok" if success else "error", "report": str(report_path)}, ensure_ascii=False))
        return 0 if success else 1
    except ReportWriteFailure as exc:
        print(json.dumps({"status": "report_error", "error": str(exc), "sources": exc.report["sources"]}, ensure_ascii=False))
        return 3
    except Exception as exc:
        detail = str(exc) if isinstance(exc, WFSCLIError) else type(exc).__name__
        outcome = {"status": "error", "error": detail}
        if getattr(args, "command", None) == "stage-source":
            outcome.update(
                operation="stage-source",
                brandenburg_numberreturned_zero_exception_enabled=(
                    args.allow_known_brandenburg_numberreturned_zero is True),
                wfs_exception_provenance_status="not_verified",
                wfs_exception_provenance_scope="this_stage_only_no_legacy_inference",
            )
        print(json.dumps(outcome, ensure_ascii=False))
        return 2
    finally:
        if connection is not None:
            connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
