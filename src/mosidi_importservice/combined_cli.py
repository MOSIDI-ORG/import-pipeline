"""Run configured regional CSV and WFS sources with one combined report."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

from .combined_pipeline import run_combined_sources
from .engine import ReportWriteFailure
from .municipality_reference import CSVGeographyCheckedStore
from .postgres_store import PostgresStore
from .regional_cli import CallableGuard, _configuration as csv_configuration, _connection
from .run_paths import make_run_id, resolve_run_path, validate_run_artifacts
from .wfs_cli import _check_references, _configuration as wfs_configuration
from .wfs_feature_store import WFSFeatureStore
from .metadata_integration import prepare_inkar_metadata_rows
from .sources.boris_partition import BORIS_WFS_URL
from .sources.boris_public_store import SOURCE_ID as BORIS_SOURCE_ID


def main(argv: list[str] | None = None) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments and arguments[0] == "preflight-product":
        # This command validates local stages only. It never opens a database
        # connection and cannot authorize or perform a product import.
        from .product_preflight_cli import main as product_preflight_main
        return product_preflight_main(arguments[1:])
    if arguments and arguments[0] == "inspect-target":
        # Read-only inventory of an operator-named source. The command owns
        # and closes its bounded READ ONLY connection; it never provisions.
        from .target_inventory_cli import main as target_inventory_main
        return target_inventory_main(arguments[1:])
    if arguments and arguments[0] == "apply-staged-test":
        # Reuse the same lease-bound, isolated-test implementation; do not
        # open a general connection or weaken its guard through this entrypoint.
        from .test_import_cli import main as staged_test_main
        return staged_test_main(arguments, apply_command="apply-staged-test")
    parser = argparse.ArgumentParser(description="Run configured CSV, WFS, and prepared INKAR imports with one report")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("provision", help="Explicitly create the importer's own tables")
    sub.add_parser("preflight-product", help="Validate local WFS/INKAR inputs and report destinations without database access")
    sub.add_parser("inspect-target", help="Read source rows and optional ownership state in a read-only transaction")
    sub.add_parser("apply-staged-test", help="Apply guarded WFS and INKAR stages to a pinned test database")
    run = sub.add_parser("run", help="Run one or more configured CSV, WFS, or prepared INKAR sources")
    run.add_argument("--csv-config", type=Path)
    run.add_argument("--wfs-config", type=Path)
    run.add_argument("--boris-config", type=Path)
    run.add_argument("--inkar-config", type=Path,
                     help="JSON with source_id, stage_path, expected_stage_sha256, indicator_fields; optional existing bkg_geopackage_path and replace_source_scope")
    run.add_argument("--report", required=True, type=Path)
    run.add_argument("--run-id")
    args = parser.parse_args(arguments)
    connection = None
    try:
        if args.command == "run":
            if all(value is None for value in (args.csv_config, args.wfs_config, args.boris_config, args.inkar_config)):
                raise ValueError("At least one CSV, WFS, BORIS, or INKAR configuration is required")
            run_id = make_run_id(args.run_id)
            report_path = resolve_run_path(args.report, run_id, "Report")
            if args.csv_config is not None:
                csv_plans, csv_guard = csv_configuration(args.csv_config, run_id)
            else:
                csv_plans, csv_guard = [], None
            if args.wfs_config is not None:
                wfs_plans, wfs_guard = wfs_configuration(args.wfs_config, run_id)
            else:
                wfs_plans, wfs_guard = [], None
            plans = [dict(plan, type="csv") for plan in csv_plans] + [dict(plan, type="wfs") for plan in wfs_plans]
            guards = ([csv_guard] if csv_guard is not None else []) + ([wfs_guard] if wfs_guard is not None else [])
            if args.boris_config is not None:
                if (not args.boris_config.is_absolute() or not args.boris_config.is_file()
                        or args.boris_config.is_symlink()):
                    raise ValueError("BORIS configuration must be an absolute regular file")
                with args.boris_config.open("r", encoding="utf-8") as stream:
                    boris = json.load(stream)
                if (not isinstance(boris, dict) or set(boris) != {"source_id", "stage_path"}
                        or boris["source_id"] != BORIS_SOURCE_ID):
                    raise ValueError("BORIS configuration is invalid")
                boris_stage = resolve_run_path(boris["stage_path"], run_id, "BORIS stage")
                plans.append({"type": "boris", "id": BORIS_SOURCE_ID,
                              "source": {"url": BORIS_WFS_URL},
                              "mapping": {"source_id": BORIS_SOURCE_ID},
                              "stage_path": boris_stage})
                guards.append(CallableGuard([boris_stage.parent]))
            # Each config must be protected against every source's outputs.
            if args.csv_config is not None:
                validate_run_artifacts(args.csv_config, report_path, plans)
            if args.wfs_config is not None:
                validate_run_artifacts(args.wfs_config, report_path, plans)
            if args.boris_config is not None:
                validate_run_artifacts(args.boris_config, report_path, plans)
            if args.inkar_config is not None:
                if not args.inkar_config.is_absolute():
                    raise ValueError("INKAR configuration path must be absolute")
                if not args.inkar_config.is_file() or args.inkar_config.is_symlink():
                    raise ValueError("INKAR configuration must be a regular file")
                with args.inkar_config.open("r", encoding="utf-8") as stream:
                    inkar = json.load(stream)
                if not isinstance(inkar, dict):
                    raise ValueError("INKAR configuration must be an object")
                stage_path = Path(inkar.get("stage_path", ""))
                source_id = inkar.get("source_id")
                fields = inkar.get("indicator_fields")
                stage_hash = inkar.get("expected_stage_sha256")
                bkg_path_value = inkar.get("bkg_geopackage_path")
                replace_source_scope = inkar.get("replace_source_scope", False)
                missing_geography = inkar.get("missing_geography", "error")
                allowed_missing = inkar.get("allowed_missing_geography_codes", [])
                metadata_rows = inkar.get("metadata_rows")
                refresh_source_granularities = inkar.get("refresh_source_granularities", False)
                sync_inkar_catalog = inkar.get(
                    "sync_inkar_catalog", source_id == "INKAR" and metadata_rows is None,
                )
                bkg_path = None
                if bkg_path_value is not None:
                    if (not isinstance(bkg_path_value, str) or not bkg_path_value.strip()):
                        raise ValueError("BKG GeoPackage path must identify an existing regular file")
                    bkg_path = Path(bkg_path_value)
                    if (not bkg_path.is_absolute() or not bkg_path.is_file()
                            or bkg_path.is_symlink()):
                        raise ValueError("BKG GeoPackage path must identify an existing regular file")
                    if os.name == "nt" and bkg_path.drive.upper() not in {"D:", "E:"}:
                        raise ValueError("BKG GeoPackage path must use an approved project drive")
                    bkg_path = bkg_path.resolve(strict=True)
                if (type(replace_source_scope) is not bool
                        or (replace_source_scope and source_id != "INKAR")):
                    raise ValueError("Source-scope replacement is limited to source_id INKAR")
                if (type(sync_inkar_catalog) is not bool
                        or (sync_inkar_catalog and source_id != "INKAR")
                        or (sync_inkar_catalog and metadata_rows is not None)):
                    raise ValueError("Automatic catalog sync cannot be combined with explicit metadata rows")
                prepared_metadata_rows = prepare_inkar_metadata_rows(
                    source_id, metadata_rows,
                    refresh_source_granularities=refresh_source_granularities,
                )
                if not stage_path.is_absolute() or not stage_path.parent.is_dir():
                    raise ValueError("INKAR target stage path must be absolute and in an existing directory")
                inkar_config_key = str(args.inkar_config.resolve(strict=True)).casefold()
                protected_inputs = {str(report_path.resolve(strict=False)).casefold(),
                                    str(stage_path.resolve(strict=False)).casefold()}
                if bkg_path is not None:
                    protected_inputs.add(str(bkg_path).casefold())
                if args.csv_config is not None:
                    protected_inputs.add(str(args.csv_config.resolve(strict=False)).casefold())
                if args.wfs_config is not None:
                    protected_inputs.add(str(args.wfs_config.resolve(strict=False)).casefold())
                if args.boris_config is not None:
                    boris_config_key = str(args.boris_config.resolve(strict=True)).casefold()
                    if boris_config_key in {str(stage_path.resolve(strict=False)).casefold(),
                                            str(bkg_path).casefold() if bkg_path is not None else ""}:
                        raise ValueError("BORIS configuration collides with an INKAR input")
                    protected_inputs.add(boris_config_key)
                for configured in plans:
                    if configured.get("type") == "inkar":
                        continue
                    for candidate in (configured.get("stage_path"),
                                      (configured.get("source") or {}).get("path")):
                        if candidate:
                            protected_inputs.add(str(Path(candidate).resolve(strict=False)).casefold())
                if inkar_config_key in protected_inputs:
                    raise ValueError("INKAR configuration collides with a run artifact")
                if missing_geography not in {"error", "retain_with_warning"}:
                    raise ValueError("INKAR missing-geography policy is unsupported")
                if (not isinstance(allowed_missing, list) or
                        (missing_geography == "error" and allowed_missing) or
                        (missing_geography == "retain_with_warning" and not allowed_missing) or
                        len(allowed_missing) > 10_000 or
                        any(not isinstance(code, str) or len(code) != 8 or not code.isdigit()
                            for code in allowed_missing) or len(set(allowed_missing)) != len(allowed_missing)):
                    raise ValueError("INKAR missing-geography allowlist is invalid")
                plans.append({
                    "type": "inkar", "id": source_id, "stage_path": stage_path,
                    "source": {},
                    "mapping": {"source_id": source_id, "indicator_fields": fields,
                                "expected_stage_sha256": stage_hash,
                                "missing_geography": missing_geography,
                                "allowed_missing_geography_codes": allowed_missing,
                                "bkg_geopackage_path": bkg_path,
                                "replace_source_scope": replace_source_scope,
                                "sync_inkar_catalog": sync_inkar_catalog,
                                "metadata_rows": prepared_metadata_rows if metadata_rows is not None else None,
                                "refresh_source_granularities": refresh_source_granularities},
                })
                guarded_dirs = [stage_path.parent]
                if bkg_path is not None:
                    guarded_dirs.append(bkg_path.parent)
                guards.append(CallableGuard(guarded_dirs))

            def guard() -> None:
                for check in guards:
                    check()

            guard()
        connection = _connection()
        wfs_store = WFSFeatureStore(connection)
        if args.command == "provision":
            wfs_store.provision()
            print(json.dumps({"status": "ok", "operation": "provision"}))
            return 0
        stores = {"csv": CSVGeographyCheckedStore(PostgresStore(connection), connection),
                  "wfs": wfs_store, "inkar": connection, "boris": connection}
        report = run_combined_sources(plans, stores, guard, report_destination=report_path,
                                      reference_check=lambda records: _check_references(connection, records))
        success = all(row["status"] == "success" for row in report["sources"])
        print(json.dumps({"status": "ok" if success else "error", "report": str(report_path)}, ensure_ascii=False))
        return 0 if success else 1
    except ReportWriteFailure as exc:
        print(json.dumps({"status": "report_error", "error": str(exc), "sources": exc.report["sources"]},
                         ensure_ascii=False))
        return 3
    except Exception as exc:
        # Config, connection, and library errors can contain credentials/URLs.
        print(json.dumps({"status": "error", "error": type(exc).__name__}, ensure_ascii=False))
        return 2
    finally:
        if connection is not None:
            connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
