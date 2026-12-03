"""Insert missing Berlin MSS planning-area geometries without replacing existing rows."""
from __future__ import annotations

from collections.abc import Mapping
import json
import re
from typing import Any

from .engine import ImportFailure, Record
from .geometry_validation import GeometryReport, validate_wfs_geometries
from .staging import StageError, iter_stage_records
from .wfs_preparation import PreparedWFSImport

_SOURCE_ID = "wfs:berlin:mss2025_indizes_542"
_ID_PREFIX = "a_lor_plr_2021."
_TARGET = 'public."Planungsräume"'
_CODE = re.compile(r"[0-9]{8}\Z")
_SHA = re.compile(r"[0-9a-f]{64}\Z")


class PlanningGeometryTargetError(ImportFailure):
    """The prepared source or planning-area target is unsafe."""


def _validated_rows(prepared: Any) -> list[tuple[str, str, str]]:
    if (type(prepared) is not PreparedWFSImport or prepared.source_id != _SOURCE_ID or
            prepared.granularity != "Planungsräume" or prepared.geo_field != "plr_id" or
            prepared.key_fields != ("plr_id",) or not prepared.features or
            type(prepared.geometry.complete) is not bool or not prepared.geometry.complete or
            type(prepared.geometry.records_read) is not int or
            type(prepared.geometry.valid) is not int or type(prepared.geometry.repaired) is not int or
            type(prepared.geometry.skipped) is not int or
            prepared.geometry.records_read != prepared.stage_records or
            prepared.geometry.valid + prepared.geometry.repaired != len(prepared.features) or
            prepared.geometry.skipped != len(prepared.unusable_geometry_records) or
            len(prepared.features) + prepared.geometry.skipped != prepared.geometry.records_read or
            (prepared.geometry.skipped and
             (prepared.unusable_geometry_action != "omit" or
              prepared.unusable_geometry_reason != "topology_unrepairable")) or
            not isinstance(prepared.stage_path, str) or not prepared.stage_path or
            not isinstance(prepared.stage_sha256, str) or _SHA.fullmatch(prepared.stage_sha256) is None or
            type(prepared.stage_records) is not int or prepared.stage_records != prepared.geometry.records_read or
            len(prepared.features) > 100_000 or
            type(prepared.stage_compressed_bytes) is not int or not 0 <= prepared.stage_compressed_bytes <= 512 * 1024 * 1024 or
            type(prepared.snapshot_max_features) is not int or not 0 < prepared.snapshot_max_features <= 100_000 or
            len(prepared.features) > prepared.snapshot_max_features or
            type(prepared.snapshot_max_bytes) is not int or not 0 < prepared.snapshot_max_bytes <= 512 * 1024 * 1024):
        raise PlanningGeometryTargetError("A complete Berlin MSS stage with supported omission policy is required")

    from pathlib import Path
    stage = Path(prepared.stage_path)
    if not stage.is_absolute():
        raise PlanningGeometryTargetError("The Berlin MSS stage path must be absolute")

    # Replay and validate the original complete stage immediately before target
    # mutation. Capture the StageResult only after full generator exhaustion.
    expected: dict[str, str] = {}
    prepared_by_code: dict[str, Mapping[str, Any]] = {}
    omitted_by_code: dict[str, Mapping[str, Any]] = {}
    for record in prepared.features:
        if type(record) is not Record or not isinstance(record.value, Mapping):
            raise PlanningGeometryTargetError("A prepared Berlin feature is invalid")
        props, geometry = record.value.get("properties"), record.value.get("geometry")
        code = props.get("plr_id") if isinstance(props, Mapping) else None
        if (not isinstance(code, str) or _CODE.fullmatch(code) is None or
                record.key != json.dumps([code], separators=(",", ":")) or code in expected or
                not isinstance(geometry, Mapping) or geometry.get("type") not in ("Polygon", "MultiPolygon") or
                set(geometry) != {"type", "coordinates"}):
            raise PlanningGeometryTargetError("The prepared Berlin key or geometry is invalid")
        try:
            geometry_json = json.dumps(geometry, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            json.dumps(record.value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
                "utf-8", "strict")
        except (TypeError, ValueError, UnicodeError):
            raise PlanningGeometryTargetError("A Berlin geometry cannot be represented safely") from None
        expected[code] = geometry_json
        prepared_by_code[code] = record.value
    for record in prepared.unusable_geometry_records:
        value = record.value if type(record) is Record else None
        props = value.get("properties") if isinstance(value, Mapping) else None
        code = props.get("plr_id") if isinstance(props, Mapping) else None
        if (not isinstance(code, str) or _CODE.fullmatch(code) is None or code in prepared_by_code or
                code in omitted_by_code or record.key != json.dumps([code], separators=(",", ":"))):
            raise PlanningGeometryTargetError("An omitted Berlin feature has an invalid or duplicate key")
        omitted_by_code[code] = value

    evidence_box: list[Any] = []

    def checked_stage_records():
        source = iter_stage_records(
            stage, lambda: None,
            allow_wfs_metadata_exceptions=bool(prepared.wfs_metadata_exceptions),
            expected_wfs_metadata_exceptions=prepared.wfs_metadata_exceptions,
        )
        try:
            while True:
                try:
                    record = next(source)
                except StopIteration as stop:
                    evidence_box.append(stop.value)
                    break
                yield record
        finally:
            source.close()

    stage_seen: set[str] = set()

    def check_stage_record(record: Record) -> None:
        props = record.value.get("properties") if isinstance(record.value, Mapping) else None
        code = props.get("plr_id") if isinstance(props, Mapping) else None
        if not isinstance(code, str) or _CODE.fullmatch(code) is None or code in stage_seen:
            raise PlanningGeometryTargetError("The complete Berlin stage has invalid or duplicate keys")
        stage_seen.add(code)

    try:
        source_records = checked_stage_records()
        validation = GeometryReport()
        validated = validate_wfs_geometries(
            source_records, validation,
            unusable_geometry_action=prepared.unusable_geometry_action,
            on_record=check_stage_record,
        )
        accepted_seen: set[str] = set()
        try:
            for record in validated:
                props = record.value["properties"]
                code = props.get("plr_id")
                expected_record = prepared_by_code.get(code)
                if expected_record is None or expected_record != record.value:
                    raise PlanningGeometryTargetError("The Berlin stage differs from its prepared snapshot")
                accepted_seen.add(code)
            skipped_seen: set[str] = set()
            for record in validation.unusable_records or []:
                props = record.value.get("properties") if isinstance(record.value, Mapping) else None
                code = props.get("plr_id") if isinstance(props, Mapping) else None
                if (code not in omitted_by_code or omitted_by_code[code] != record.value or
                        code in skipped_seen):
                    raise PlanningGeometryTargetError("The Berlin skipped features differ from the prepared snapshot")
                skipped_seen.add(code)
            if (not validation.complete or validation.records_read != prepared.stage_records or
                    validation.skipped != prepared.geometry.skipped or
                    validation.valid + validation.repaired != len(prepared.features) or
                    accepted_seen != set(prepared_by_code) or skipped_seen != set(omitted_by_code) or
                    stage_seen != accepted_seen | skipped_seen):
                raise PlanningGeometryTargetError("Prepared Berlin geometries failed completeness validation")
        finally:
            validated.close()
    except StageError as exc:
        raise PlanningGeometryTargetError("The complete Berlin stage failed integrity validation") from exc
    evidence = evidence_box[0] if evidence_box else None
    if (set(expected) != set(prepared_by_code) or evidence is None or
            evidence.sha256 != prepared.stage_sha256 or evidence.records != prepared.stage_records or
            evidence.compressed_bytes != prepared.stage_compressed_bytes):
        raise PlanningGeometryTargetError("Berlin stage integrity evidence differs from the prepared snapshot")

    return [(code, _ID_PREFIX + code, expected[code]) for code in sorted(expected)]


def apply_missing_planungsraum_geometries(cursor: Any, prepared: PreparedWFSImport) -> dict[str, int]:
    """Insert only absent MSS planning areas; caller owns the transaction."""
    connection = getattr(cursor, "connection", None)
    status_name = getattr(getattr(getattr(connection, "info", None), "transaction_status", None), "name", None)
    if connection is None or getattr(connection, "autocommit", False) or status_name != "INTRANS":
        raise PlanningGeometryTargetError("An active caller-owned transaction is required")
    rows = _validated_rows(prepared)
    if not rows:
        raise PlanningGeometryTargetError("An empty Berlin geometry source cannot be applied")

    cursor.execute(f"LOCK TABLE {_TARGET} IN SHARE ROW EXCLUSIVE MODE")
    codes = [row[0] for row in rows]
    cursor.execute(
        f"SELECT nationalco,id,geom IS NOT NULL,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_IsValid(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_IsEmpty(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_SRID(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_NDims(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_GeometryType(geom) END "
        f"FROM {_TARGET} WHERE nationalco=ANY(%s::varchar[]) ORDER BY nationalco,id FOR UPDATE",
        (codes,),
    )
    by_code: dict[str, list[Any]] = {code: [] for code in codes}
    for row in cursor.fetchall():
        if not isinstance(row, (tuple, list)) or len(row) != 8 or row[0] not in by_code:
            raise PlanningGeometryTargetError("The planning-area target query returned an unexpected reference")
        by_code[row[0]].append(row)

    matched = inserted = 0
    absent: list[tuple[str, str, str]] = []
    for code, target_id, geometry_json in rows:
        refs = by_code[code]
        if len(refs) > 1:
            raise PlanningGeometryTargetError("Duplicate planning-area target references are ambiguous")
        if refs:
            existing = refs[0]
            if existing[2:] != (True, True, False, 4326, 2, "ST_MultiPolygon"):
                raise PlanningGeometryTargetError("An existing planning-area target geometry is invalid or empty")
            matched += 1
        else:
            absent.append((code, target_id, geometry_json))

    if absent:
        target_ids = [row[1] for row in absent]
        cursor.execute(f"SELECT id,nationalco FROM {_TARGET} WHERE id=ANY(%s::varchar[]) FOR UPDATE", (target_ids,))
        collisions = cursor.fetchall()
        if collisions:
            raise PlanningGeometryTargetError("A required planning-area ID is already occupied by another target row")

    for code, target_id, geometry_json in absent:
        cursor.execute(
            f"INSERT INTO {_TARGET}(id,nationalco,geom) VALUES (%s,%s,"
            "public.ST_Multi(public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326))) "
            "RETURNING nationalco,id,geom IS NOT NULL,public.ST_IsValid(geom),public.ST_IsEmpty(geom),"
            "public.ST_SRID(geom),"
            "public.ST_NDims(geom),public.ST_GeometryType(geom)",
            (target_id, code, geometry_json),
        )
        inserted_row = cursor.fetchone()
        if (inserted_row is None or tuple(inserted_row) !=
                (code, target_id, True, True, False, 4326, 2, "ST_MultiPolygon")):
            raise PlanningGeometryTargetError("The inserted planning-area geometry failed target validation")
        inserted += 1
    return {"matched": matched, "inserted": inserted}
