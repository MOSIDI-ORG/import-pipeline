"""Ordered, isolated orchestration for configured CSV, WFS, and INKAR imports."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
import os
from pathlib import Path
import re
from time import monotonic
from typing import Any

from .engine import ImportFailure, ReportWriteFailure, validate_report_destination, write_report
from .regional_pipeline import run_regional_sources
from .wfs_pipeline import run_wfs_sources
from .inkar_bulk_adapter import run_inkar_bulk_source
from .boris_pipeline import run_boris_source
from .sources.boris_public_store import SOURCE_ID as BORIS_SOURCE_ID
from .metadata_integration import MetadataIntegrationError, prepare_inkar_metadata_rows


def _resolved_project_path(value: Any, label: str) -> Path:
    if not isinstance(value, (str, Path)) or not str(value).strip():
        raise ImportFailure(f"{label} needs an explicit absolute path")
    path = Path(value)
    if not path.is_absolute() or not path.name or not path.parent.is_dir():
        raise ImportFailure(f"{label} needs an absolute path in an existing directory")
    parent = path.parent.resolve(strict=True)
    return parent / path.name


def _path_key(path: Path) -> str:
    return os.path.normcase(str(path.resolve(strict=False)))


def _preflight(plans: Sequence[Mapping[str, Any]], stores: Mapping[str, Any],
               guard: Callable[[], None], report_destination: Path,
               reference_check: Callable[[Sequence[Any]], None] | None) -> tuple[list[dict[str, Any]], Path]:
    if not callable(guard) or not isinstance(stores, Mapping):
        raise ImportFailure("Explicit stores and a guard are required")
    if not isinstance(plans, Sequence) or isinstance(plans, (str, bytes)) or not plans:
        raise ImportFailure("At least one configured source is required")

    normalized: list[dict[str, Any]] = []
    ids: set[str] = set()
    reserved: list[Path] = []
    seen_paths: set[str] = set()
    has_wfs = False
    for plan in plans:
        if not isinstance(plan, Mapping):
            raise ImportFailure("Each configured source must be an object")
        kind, source_id = plan.get("type"), plan.get("id")
        if (kind not in ("wfs", "csv", "inkar", "boris") or not isinstance(source_id, str) or
                not source_id.strip() or len(source_id) > 200 or "://" in source_id):
            raise ImportFailure("Source type or identifier is invalid")
        if kind == "boris" and source_id != BORIS_SOURCE_ID:
            raise ImportFailure("The BORIS source identifier is invalid")
        if source_id in ids:
            raise ImportFailure("Source identifiers must be unique")
        ids.add(source_id)
        source, mapping = plan.get("source"), plan.get("mapping")
        if kind == "inkar":
            if stores.get(kind) is None or not isinstance(mapping, Mapping) or mapping.get("source_id") != source_id:
                raise ImportFailure("An explicit INKAR connection and mapping are required")
            fields = mapping.get("indicator_fields")
            stage_sha = mapping.get("expected_stage_sha256")
            if (not isinstance(fields, list) or not fields or "Indikator" not in fields or
                    any(field not in {"Bereich", "Kuerzel", "Indikator", "ID"} for field in fields) or
                    len(set(fields)) != len(fields) or not isinstance(stage_sha, str) or
                    re.fullmatch(r"[0-9a-fA-F]{64}", stage_sha) is None):
                raise ImportFailure("INKAR indicator mapping and stage SHA-256 must be explicit")
            missing_geography = mapping.get("missing_geography", "error")
            allowed_missing = mapping.get("allowed_missing_geography_codes", [])
            if (missing_geography not in {"error", "retain_with_warning"} or
                    not isinstance(allowed_missing, list) or len(allowed_missing) > 10_000 or
                    (missing_geography == "error" and allowed_missing) or
                    (missing_geography == "retain_with_warning" and not allowed_missing) or
                    any(not isinstance(code, str) or re.fullmatch(r"[0-9]{8}", code) is None
                        for code in allowed_missing) or len(set(allowed_missing)) != len(allowed_missing)):
                raise ImportFailure("INKAR missing-geography policy or allowlist is invalid")
            refresh_metadata = mapping.get("refresh_source_granularities", False)
            raw_metadata = mapping.get("metadata_rows")
            sync_catalog_default = source_id == "INKAR" and raw_metadata is None
            sync_catalog = mapping.get("sync_inkar_catalog", sync_catalog_default)
            if (type(sync_catalog) is not bool or (sync_catalog and source_id != "INKAR")
                    or (sync_catalog and raw_metadata is not None)):
                raise ImportFailure("Automatic catalog sync cannot be combined with explicit metadata rows")
            try:
                prepared_metadata = prepare_inkar_metadata_rows(
                    source_id, raw_metadata,
                    refresh_source_granularities=refresh_metadata,
                )
            except MetadataIntegrationError:
                raise ImportFailure("INKAR metadata configuration is invalid") from None
            mapping = dict(mapping)
            mapping["sync_inkar_catalog"] = sync_catalog
            replace_source_scope = mapping.get("replace_source_scope", False)
            if (type(replace_source_scope) is not bool or
                    (replace_source_scope and source_id != "INKAR")):
                raise ImportFailure("INKAR source-scope replacement is limited to source_id INKAR")
            mapping["replace_source_scope"] = replace_source_scope
            bkg_path = mapping.get("bkg_geopackage_path")
            if bkg_path is not None:
                if not isinstance(bkg_path, (str, Path)) or not str(bkg_path).strip():
                    raise ImportFailure("BKG GeoPackage path must identify an existing regular file")
                bkg_path = Path(bkg_path)
                if (not bkg_path.is_absolute() or not bkg_path.is_file()
                        or bkg_path.is_symlink()):
                    raise ImportFailure("BKG GeoPackage path must identify an existing regular file")
                if os.name == "nt" and bkg_path.drive.upper() not in {"D:", "E:"}:
                    raise ImportFailure("BKG GeoPackage path must use an approved project drive")
                bkg_path = bkg_path.resolve(strict=True)
                mapping["bkg_geopackage_path"] = bkg_path
            mapping["_prepared_metadata_rows"] = prepared_metadata if raw_metadata is not None else None
            mapping["refresh_source_granularities"] = refresh_metadata
            source = {}
        elif not isinstance(source, Mapping) or not isinstance(mapping, Mapping) or mapping.get("source_id") != source_id:
            raise ImportFailure("Source and mapping must identify the same configured source")
        if stores.get(kind) is None:
            raise ImportFailure(f"An injected {kind} store is required")
        if kind == "wfs":
            has_wfs = True
        stage_path = _resolved_project_path(plan.get("stage_path"), "Stage")
        if os.name == "nt" and stage_path.drive.upper() not in {"D:", "E:"}:
            raise ImportFailure("Stage paths must use an approved project drive")
        marker_path = stage_path.with_name(stage_path.name + ".complete.json")
        protected_inputs = [stage_path, marker_path]
        if kind == "boris":
            protected_inputs.append(stage_path.with_name(stage_path.name + ".boris-source-report.json"))
        if kind == "inkar" and mapping.get("bkg_geopackage_path") is not None:
            protected_inputs.append(mapping["bkg_geopackage_path"])
        for path in protected_inputs:
            key = _path_key(path)
            if key in seen_paths:
                raise ImportFailure("Stage and completion-marker paths must be unique")
            seen_paths.add(key)
            if kind == "inkar":
                if not path.is_file() or path.is_symlink():
                    raise ImportFailure("The prepared INKAR stage and marker must exist as regular files")
            elif path.exists() or path.is_symlink():
                raise ImportFailure("Stage and marker paths must be new")
        normalized.append({"type": kind, "id": source_id, "source": source,
                           "mapping": mapping, "stage_path": stage_path})
        reserved.extend(protected_inputs)

    if has_wfs and not callable(reference_check):
        raise ImportFailure("WFS sources require an explicit geography reference check")
    destination = _resolved_project_path(report_destination, "Report")
    if os.name == "nt" and destination.drive.upper() not in {"D:", "E:"}:
        raise ImportFailure("Report paths must use an approved project drive")
    destination = validate_report_destination(destination, reserved)
    destination_key = _path_key(destination)
    if destination_key in seen_paths:
        raise ImportFailure("The shared report path must be distinct from all stage paths")
    return normalized, destination


def _safe_error(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        return type(value).__name__
    if (len(value) > 500 or "://" in value or
            re.search(r"(?:token|password|passwd|secret|authorization)\s*[:=]", value, re.I)):
        return "Fehlerdetails aus Sicherheitsgründen unterdrückt"
    return value


def _normalize_result(kind: str, source_id: str, row: Mapping[str, Any], elapsed: float) -> dict[str, Any]:
    if row.get("source_id") != source_id or row.get("status") not in ("success", "error"):
        raise ImportFailure("Source runner returned an ambiguous result")
    warnings = row.get("warnings") or []
    if not isinstance(warnings, list) or any(not isinstance(item, str) for item in warnings):
        raise ImportFailure("Source runner returned invalid warnings")
    result: dict[str, Any] = {
        "source_id": source_id,
        "source_type": kind,
        "status": row.get("status", "error"),
        "duration_seconds": row.get("duration_seconds", round(elapsed, 3)),
        "added": row.get("added", row.get("attributes_added")),
        "changed": row.get("changed", row.get("attributes_changed")),
        "deleted": row.get("deleted", row.get("attributes_deleted")),
        "warnings": [_safe_error(item) for item in warnings],
        "error": _safe_error(row.get("error")),
    }
    if result["status"] == "success" and any(
            isinstance(result[name], bool) or not isinstance(result[name], int) or result[name] < 0
            for name in ("added", "changed", "deleted")):
        raise ImportFailure("Source runner returned invalid change counts")
    if result["status"] == "success":
        action = row.get("skipped_value_action")
        if action is not None and action not in ("omit", "preserve"):
            raise ImportFailure("Source runner returned an invalid skipped-value action")
        for name in ("skipped_value_deleted", "source_absent_deleted"):
            value = row.get(name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ImportFailure("Source runner returned invalid deletion details")
        for name in ("bkg_geometries_inserted", "unmanaged_replaced_deleted"):
            value = row.get(name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ImportFailure("Source runner returned an invalid geometry or replacement count")
        skipped, absent, replaced = (row.get("skipped_value_deleted", 0),
                                     row.get("source_absent_deleted", 0),
                                     row.get("unmanaged_replaced_deleted", 0))
        if (row.get("skipped_value_deleted") is not None
                and row.get("source_absent_deleted") is not None
                and skipped + absent + replaced != result["deleted"]):
            raise ImportFailure("Source deletion reasons do not match its reported changes")
        if action == "preserve" and skipped:
            raise ImportFailure("Preserve policy cannot report deleted skipped values")
    if result["status"] == "error":
        # A connection error during COMMIT can leave the server's outcome
        # unknown even when the subrunner has reported an error.
        result["commit_state"] = "unknown"
    if kind == "wfs":
        exceptions = row.get("metadata_exceptions", [])
        expected_exception = {
            "code", "format", "endpoint", "type_name", "field", "reported", "parsed", "policy", "occurrences",
        }
        if not isinstance(exceptions, list):
            raise ImportFailure("WFS runner returned invalid metadata exceptions")
        for item in exceptions:
            if (not isinstance(item, Mapping) or set(item) != expected_exception or
                    item.get("code") != "known_wfs_feature_number_returned_mismatch" or
                    item.get("format") != "GML" or
                    item.get("endpoint") != "https://isk.geobasis-bb.de/ows/vg_wfs" or
                    item.get("type_name") != "app:gem" or
                    item.get("field") != "numberReturned" or
                    item.get("reported") != 0 or
                    isinstance(item.get("parsed"), bool) or not isinstance(item.get("parsed"), int) or item["parsed"] <= 0 or
                    item.get("policy") != "explicit_known_brandenburg_app_gem_zero" or
                    isinstance(item.get("occurrences"), bool) or not isinstance(item.get("occurrences"), int) or
                    not 1 <= item["occurrences"] <= 1_000_000):
                raise ImportFailure("WFS runner returned an invalid metadata exception")
        if exceptions:
            result["metadata_exceptions"] = [dict(item) for item in exceptions]
        for name in ("input_features", "mapped_attributes", "skipped_attributes",
                     "attributes_preserved", "features_added", "features_changed", "features_deleted"):
            result[name] = row.get(name)
        for name in ("target_matched", "target_inserted", "target_geometries_matched",
                     "target_geometries_inserted", "source_scope_complete"):
            if name in row:
                value = row[name]
                if name == "source_scope_complete":
                    if type(value) is not bool:
                        raise ImportFailure("WFS runner returned an invalid source scope")
                elif isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise ImportFailure("WFS runner returned invalid target counts")
                result[name] = row[name]
    elif kind == "inkar":
        for name in ("input_rows", "source_rows", "accepted_rows", "bulk_status", "indicator_fields",
                     "missing_geography_policy", "allowed_missing_geography_codes",
                     "metadata_rows_verified", "source_granularities_refreshed",
                     "omitted_geography_rows", "omitted_geography_codes",
                     "unreferenced_geography_rows", "unreferenced_geography_codes",
                     "bkg_geometries_inserted", "unmanaged_replaced_deleted",
                     "replace_source_scope", "sync_inkar_catalog", "catalog_inserted",
                     "catalog_updated", "catalog_deleted"):
            if name in row:
                result[name] = row[name]
        if "indicator_fields" in result and (not isinstance(result["indicator_fields"], list) or
                not result["indicator_fields"] or any(not isinstance(item, str) for item in result["indicator_fields"])):
            raise ImportFailure("INKAR runner returned invalid mapping evidence")
        if (result.get("missing_geography_policy") is not None and
                result["missing_geography_policy"] not in {"error", "retain_with_warning"}):
            raise ImportFailure("INKAR runner returned invalid missing-geography policy")
        if ("metadata_rows_verified" in result and
                (isinstance(result["metadata_rows_verified"], bool) or
                 not isinstance(result["metadata_rows_verified"], int) or result["metadata_rows_verified"] < 0)):
            raise ImportFailure("INKAR runner returned an invalid metadata count")
        if ("source_granularities_refreshed" in result and
                type(result["source_granularities_refreshed"]) is not bool):
            raise ImportFailure("INKAR runner returned an invalid metadata refresh state")
        if "allowed_missing_geography_codes" in result and (
                not isinstance(result["allowed_missing_geography_codes"], list) or
                len(result["allowed_missing_geography_codes"]) > 10_000 or
                any(not isinstance(code, str) or re.fullmatch(r"[0-9]{8}", code) is None
                    for code in result["allowed_missing_geography_codes"]) or
                len(set(result["allowed_missing_geography_codes"])) != len(result["allowed_missing_geography_codes"])):
            raise ImportFailure("INKAR runner returned invalid missing-geography allowlist")
        for name in ("omitted_geography_rows", "unreferenced_geography_rows"):
            value = result.get(name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ImportFailure("INKAR runner returned invalid geography counts")
        for name in ("bkg_geometries_inserted", "unmanaged_replaced_deleted"):
            value = result.get(name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ImportFailure("INKAR runner returned an invalid geometry or replacement count")
        if ("replace_source_scope" in result and
                type(result["replace_source_scope"]) is not bool):
            raise ImportFailure("INKAR runner returned an invalid source-scope replacement flag")
        for name in ("sync_inkar_catalog", "source_granularities_refreshed"):
            if name in result and type(result[name]) is not bool:
                raise ImportFailure("INKAR runner returned an invalid catalog synchronization flag")
        for name in ("catalog_inserted", "catalog_updated", "catalog_deleted"):
            value = result.get(name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                raise ImportFailure("INKAR runner returned an invalid catalog change count")
        for name in ("omitted_geography_codes", "unreferenced_geography_codes"):
            value = result.get(name)
            if value is not None and (not isinstance(value, list) or
                    any(not isinstance(code, str) or re.fullmatch(r"[0-9]{8}", code) is None for code in value)):
                raise ImportFailure("INKAR runner returned invalid geography codes")
    else:
        for name in ("input_rows", "filtered_rows", "skipped_rows", "quality_counts", "geography_mapped", "preserved",
                     "areas_referenced", "atomic_snapshot", "stage_sha256", "target_table"):
            if name in row:
                result[name] = row[name]
    for name in ("skipped_value_action", "skipped_value_deleted", "source_absent_deleted"):
        if name in row and row[name] is not None:
            result[name] = row[name]
    return result


def run_combined_sources(
    plans: Sequence[Mapping[str, Any]], stores: Mapping[str, Any], guard: Callable[[], None], *,
    report_destination: Path,
    reference_check: Callable[[Sequence[Any]], None] | None = None,
) -> dict[str, Any]:
    """Run each configured source independently and write one combined report.

    ``stores`` must explicitly provide the stores for the configured sources. No store
    is created or provisioned here. All configured paths are checked before any
    runner can reach a source transaction.
    """
    normalized, destination = _preflight(plans, stores, guard, report_destination, reference_check)
    started = datetime.now(timezone.utc).isoformat()
    run_start = monotonic()
    results: list[dict[str, Any]] = []
    for plan in normalized:
        kind, source_id = plan["type"], plan["id"]
        clock = monotonic()
        try:
            single = {key: plan[key] for key in ("id", "source", "mapping", "stage_path")}
            if kind == "wfs":
                report = run_wfs_sources([single], stores[kind], guard, reference_check=reference_check)
            elif kind == "csv":
                report = run_regional_sources([single], stores[kind], guard)
            elif kind == "boris":
                row = run_boris_source(stores[kind], single, guard)
                report = {"sources": [row]}
            else:
                row = run_inkar_bulk_source(stores[kind], single, guard)
                report = {"sources": [row]}
            rows = report.get("sources") if isinstance(report, Mapping) else None
            if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], Mapping):
                raise ImportFailure("Source runner returned an invalid result")
            results.append(_normalize_result(kind, source_id, rows[0], monotonic() - clock))
        except Exception as exc:
            detail = _safe_error(str(exc) if isinstance(exc, ImportFailure) else type(exc).__name__)
            results.append({"source_id": source_id, "source_type": kind, "status": "error",
                            "duration_seconds": round(monotonic() - clock, 3),
                            "added": None, "changed": None, "deleted": None,
                            "warnings": [], "error": detail, "commit_state": "unknown"})

    combined = {"started_at": started, "duration_seconds": round(monotonic() - run_start, 3),
                "sources": results}
    try:
        write_report(combined, destination)
    except Exception:
        raise ReportWriteFailure(combined) from None
    return combined
