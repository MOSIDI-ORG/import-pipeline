"""Adapter from a prepared INKAR target stage to the existing atomic bulk writer."""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .engine import ImportFailure, Record
from .inkar_bulk import apply_inkar_bulk_import


def _prepared_target_record(record: Record) -> Record:
    """Unwrap only the already mapped target columns from an INKAR target stage."""
    if not isinstance(record, Record) or not isinstance(record.value, Mapping):
        raise ImportFailure("Prepared INKAR target record is invalid")
    columns = record.value.get("columns")
    expected = {"indikator", "kennziffer", "wert", "zeitbezug", "granularity", "source", "data_type"}
    if (not isinstance(columns, Mapping) or set(columns) != expected or
            columns.get("granularity") != "Gemeindeebene" or
            not isinstance(columns.get("indikator"), str) or not columns["indikator"].strip()):
        raise ImportFailure("Prepared INKAR stage does not contain explicit municipality target columns")
    return Record(record.key, {"columns": dict(columns)})


def run_inkar_bulk_source(connection: Any, plan: Mapping[str, Any], guard: Any) -> dict[str, Any]:
    """Apply one fully mapped stage with the existing transaction and ownership rules."""
    mapping = plan.get("mapping")
    if not isinstance(mapping, Mapping):
        raise ImportFailure("INKAR mapping evidence is missing")
    missing_geography = mapping.get("missing_geography", "error")
    allowed_missing = mapping.get("allowed_missing_geography_codes", [])
    metadata_rows = mapping.get("_prepared_metadata_rows")
    refresh_metadata = mapping.get("refresh_source_granularities", False)
    replace_source_scope = mapping.get("replace_source_scope", False)
    sync_inkar_catalog = mapping.get("sync_inkar_catalog", False)
    if (type(replace_source_scope) is not bool
            or (replace_source_scope and plan.get("id") != "INKAR")):
        raise ImportFailure("INKAR source-scope replacement is limited to source_id INKAR")
    if type(sync_inkar_catalog) is not bool or (sync_inkar_catalog and plan.get("id") != "INKAR"):
        raise ImportFailure("Automatic catalog sync is limited to source_id INKAR")
    metadata_kwargs: dict[str, Any] = {}
    if metadata_rows is not None:
        metadata_kwargs["metadata_rows"] = metadata_rows
        metadata_kwargs["refresh_source_granularities"] = refresh_metadata
    result = apply_inkar_bulk_import(
        connection, plan["stage_path"], plan["id"], _prepared_target_record, guard,
        expected_stage_sha256=mapping.get("expected_stage_sha256"),
        missing_geography=missing_geography,
        allowed_missing_geography_codes=(allowed_missing if missing_geography == "retain_with_warning" else None),
        **({"bkg_geopackage_path": mapping["bkg_geopackage_path"]}
           if mapping.get("bkg_geopackage_path") is not None else {}),
        **({"replace_source_scope": True} if replace_source_scope else {}),
        **({"sync_inkar_catalog": True} if sync_inkar_catalog else {}),
        **metadata_kwargs,
    )
    metadata_refreshed = getattr(
        result, "source_granularities_refreshed", sync_inkar_catalog or refresh_metadata,
    )
    warnings = []
    if not {"Bereich", "Kuerzel", "Indikator"}.issubset(mapping["indicator_fields"]):
        warnings.append("Die Indikatorfelder unterscheiden Bereich und Kürzel nicht vollständig.")
    if result.omitted_geography_records:
        warnings.append(f"Omitted geography rows: {result.omitted_geography_records}")
    if result.unreferenced_geography_records:
        warnings.append(f"Unreferenced municipality rows retained: {result.unreferenced_geography_records}")
    return {
        "source_id": result.source_id,
        "status": "success",
        "added": result.added,
        "changed": result.changed,
        "deleted": result.deleted,
        "warnings": warnings,
        "error": None,
        "input_rows": result.records,
        "source_rows": result.source_records,
        "accepted_rows": result.accepted_records,
        "bulk_status": result.status,
        "omitted_geography_rows": result.omitted_geography_records,
        "omitted_geography_codes": list(result.omitted_geography_codes),
        "unreferenced_geography_rows": result.unreferenced_geography_records,
        "unreferenced_geography_codes": list(result.unreferenced_geography_codes),
        "bkg_geometries_inserted": getattr(result, "bkg_geometries_inserted", 0),
        "unmanaged_replaced_deleted": getattr(result, "unmanaged_replaced_deleted", 0),
        "replace_source_scope": replace_source_scope,
        "sync_inkar_catalog": sync_inkar_catalog,
        "catalog_inserted": getattr(result, "catalog_inserted", 0),
        "catalog_updated": getattr(result, "catalog_updated", 0),
        "catalog_deleted": getattr(result, "catalog_deleted", 0),
        "source_granularities_refreshed": metadata_refreshed,
        "skipped_value_action": "omit" if result.omitted_geography_records else None,
        "skipped_rows": result.omitted_geography_records,
        "skipped_value_deleted": result.omitted_geography_deleted,
        "source_absent_deleted": result.source_absent_deleted,
        "indicator_fields": list(mapping["indicator_fields"]),
        "missing_geography_policy": mapping.get("missing_geography", "error"),
        "allowed_missing_geography_codes": list(mapping.get("allowed_missing_geography_codes", [])),
        **({"metadata_rows_verified": len(metadata_rows)}
           if metadata_rows is not None else {}),
    }
