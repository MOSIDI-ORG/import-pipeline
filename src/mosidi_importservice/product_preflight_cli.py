"""Read-only validation of local WFS/INKAR stages and report destinations.

This helper verifies local inputs only. It never reads a database DSN,
constructs a database guard, opens a connection, or performs a write. A
successful result means only that the inspected local inputs passed validation.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from . import test_import_cli as staged
from .wfs_municipality_cli import _validate_config
from .wfs_municipality_identity import validate_municipality_identity
from .wfs_municipality_target import _features as validate_prepared_target_features
from .wfs_municipality_target import prepare_municipality_stage


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate local WFS/INKAR inputs and report destinations; no database access or writes"
    )
    parser.add_argument("--wfs-stage", required=True, type=Path)
    parser.add_argument("--wfs-source-id", required=True)
    parser.add_argument("--wfs-ags-prefix", required=True)
    parser.add_argument("--wfs-max-features", type=int, default=5_000)
    parser.add_argument("--allow-initial-replace", action="store_true")
    parser.add_argument("--allow-known-brandenburg-numberreturned-zero", action="store_true")
    parser.add_argument("--inkar-stage", required=True, type=Path)
    parser.add_argument("--inkar-source-id", required=True)
    parser.add_argument("--inkar-metadata-json", type=Path)
    parser.add_argument("--refresh-source-granularities", action="store_true")
    parser.add_argument("--allow-missing-ags", action="append", default=[])
    parser.add_argument("--wfs-report", required=True, type=Path)
    parser.add_argument("--inkar-report", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    return parser


def _validate(args: argparse.Namespace) -> dict[str, Any]:
    wfs_stage, inkar_stage = args.wfs_stage, args.inkar_stage
    wfs_marker = staged._stage_pair(wfs_stage, "WFS")
    inkar_marker = staged._stage_pair(inkar_stage, "INKAR")
    if wfs_stage.resolve() == inkar_stage.resolve():
        raise staged.TestImportCLIError("WFS and INKAR stages must be distinct")
    config = _validate_config(
        args.wfs_source_id, args.wfs_ags_prefix,
        args.allow_initial_replace, args.wfs_max_features,
    )
    allow_exception = args.allow_known_brandenburg_numberreturned_zero
    if type(allow_exception) is not bool or (allow_exception and args.wfs_ags_prefix != "12"):
        raise staged.TestImportCLIError("The Brandenburg WFS metadata exception requires AGS prefix 12")
    allowed_codes = staged._validate_missing_codes(args.allow_missing_ags)
    reserved = [wfs_stage, wfs_marker, inkar_stage, inkar_marker]
    if args.inkar_metadata_json is not None:
        reserved.append(args.inkar_metadata_json)
    reports = staged._validate_report_paths(
        (args.wfs_report, args.inkar_report, args.report), reserved,
    )

    # These are the same bounded stage validators used by the guarded test
    # orchestration. The no-op callback is only a local-read checkpoint; it is
    # not a database or production guard and cannot authorize any writes.
    prepared_wfs = prepare_municipality_stage(
        wfs_stage, config, lambda: None,
        allow_wfs_metadata_exceptions=allow_exception,
    )
    prepared_features = validate_prepared_target_features(prepared_wfs, config)
    for ags, feature in prepared_features.items():
        properties = feature["properties"]
        # WFS does not supply MOSIDI's gf column. Use gf=4 only to exercise the
        # existing identity validator's key/name syntax checks; this synthetic
        # value is not a target observation, live comparison, or ownership proof.
        validate_municipality_identity(
            properties,
            {"ags": ags, "ars": properties.get("ars"),
             "gf": 4, "gen": properties.get("gem_name")},
            allowed_ags_prefix=config.allowed_ags_prefix,
        )
    inkar_evidence = staged._verify_inkar_stage_evidence(inkar_stage, args.inkar_source_id)
    metadata_rows = staged._read_inkar_metadata(
        args.inkar_metadata_json, args.inkar_source_id,
        args.refresh_source_granularities,
    )
    return {
        "schema": "mosidi-local-input-preflight-v1",
        "operation": "local-input-preflight",
        "status": "inputs_valid",
        "writes_performed": False,
        "database_connection_opened": False,
        "wfs": {
            "stage_path": str(wfs_stage),
            "marker_path": str(wfs_marker),
            "stage_sha256": prepared_wfs.stage_sha256,
            "stage_records": prepared_wfs.stage_records,
            "source_scope_complete": prepared_wfs.scope_complete,
            "source_id": args.wfs_source_id,
            "ags_prefix": args.wfs_ags_prefix,
            "allow_initial_replace_requested": args.allow_initial_replace,
            "brandenburg_numberreturned_zero_exception_enabled": allow_exception,
            "wfs_exception_provenance_status": (
                "verified_present" if prepared_wfs.wfs_metadata_exceptions else "none_in_stage"
            ),
            "wfs_exception_provenance_scope": "this_stage_only_no_legacy_inference",
        },
        "inkar": {
            "stage_path": str(inkar_stage),
            "marker_path": str(inkar_marker),
            "stage_records": inkar_evidence.records,
            "stage_sha256": inkar_evidence.sha256,
            "stage_hash_status": "verified_at_preflight",
            "source_id": args.inkar_source_id,
            "explicit_metadata_rows": len(metadata_rows),
            "refresh_source_granularities_requested": args.refresh_source_granularities,
            "allowed_missing_ags_count": len(allowed_codes),
        },
        "report_destinations": [str(path) for path in reports],
        "report_files_created": False,
    }


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        result = _validate(args)
        code = 0
    except Exception as exc:
        allow_exception = getattr(args, "allow_known_brandenburg_numberreturned_zero", False) is True
        result = {
            "schema": "mosidi-local-input-preflight-v1",
            "operation": "local-input-preflight",
            "status": "validation_failed",
            "writes_performed": False,
            "database_connection_opened": False,
            "wfs": {
                "status": "not_verified",
                "brandenburg_numberreturned_zero_exception_enabled": allow_exception,
                "wfs_exception_provenance_status": "not_verified",
                "wfs_exception_provenance_scope": "this_stage_only_no_legacy_inference",
            },
            "error_class": staged._failure_diagnostics(exc)["error_class"],
            "report_files_created": False,
        }
        code = 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
