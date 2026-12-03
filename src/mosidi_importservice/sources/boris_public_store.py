"""Import a verified complete BORIS stage into an importer-owned public table.

This module does not fetch BORIS, change existing MOSIDI tables, or publish a
GeoServer layer. It keeps one row per fact, its linked WGS84 area geometry,
both source property objects, and the original multi-valued Gemeinde property.
Only the dedicated table created and owned by this importer is replaced.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from ..engine import ImportFailure, Record
from ..staging import StageError, iter_stage_records


TARGET_TABLE = 'public."mosidi_import_boris_bodenrichtwert"'
TARGET_RELATION = "mosidi_import_boris_bodenrichtwert"
SOURCE_ID = "boris:BR_Bodenrichtwert"
TARGET_OWNER_MARKER = "mosidi-importservice:boris-complete-target:v1"
SOURCE_REPORT_FORMAT = "mosidi-boris-complete-source-stage-v1"
_FACT_TYPE = "br:BR_Bodenrichtwert"
_AREA_TYPE = "br:BR_BodenrichtwertFlaeche"
_FACT_ID = re.compile(r"[A-Za-z0-9_.-]{1,200}\Z")
_AREA_URN = re.compile(r"urn:adv:oid:([A-Za-z0-9_.-]{1,200})\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_BATCH_SIZE = 500
_MAX_FACTS = 150_000


class BorisTargetError(ImportFailure):
    """The complete BORIS stage cannot be safely written to its own target."""


@dataclass(frozen=True)
class _StageEvidence:
    stage_path: Path
    report_path: Path
    report_bytes: bytes
    sha256: str
    facts: int
    areas: int
    global_areas: int
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class BorisTargetResult:
    source_id: str
    table: str
    facts_written: int
    areas_referenced: int
    added: int
    changed: int
    deleted: int
    stage_sha256: str
    atomic_snapshot: bool
    warnings: tuple[str, ...]


def _read_json_file(path: Path, label: str) -> tuple[bytes, dict[str, Any]]:
    if path.is_symlink() or not path.is_file():
        raise BorisTargetError(f"BORIS {label} is missing or not a regular file")
    try:
        raw = path.read_bytes()
        value = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise BorisTargetError(f"BORIS {label} is unreadable or malformed") from None
    if not isinstance(value, dict):
        raise BorisTargetError(f"BORIS {label} has an invalid shape")
    return raw, value


def _stage_evidence(stage_path: Path, guard: Callable[[], None]) -> _StageEvidence:
    stage = Path(stage_path)
    if not stage.is_absolute() or stage.is_symlink() or not stage.is_file():
        raise BorisTargetError("BORIS complete stage must be an absolute regular file")
    marker_path = stage.with_name(stage.name + ".complete.json")
    report_path = stage.with_name(stage.name + ".boris-source-report.json")
    preview_path = stage.with_name(stage.name + ".boris-preview-only.json")
    if preview_path.exists() or preview_path.is_symlink():
        raise BorisTargetError("A BORIS preview stage cannot be imported")

    _, marker = _read_json_file(marker_path, "stage completion marker")
    report_bytes, report = _read_json_file(report_path, "source report")
    if (marker.get("format") != "mosidi-jsonl-gzip-stage-v1" or
            marker.get("complete") is not True or
            isinstance(marker.get("records"), bool) or
            not isinstance(marker.get("records"), int) or marker["records"] < 1 or
            not isinstance(marker.get("sha256"), str) or
            _SHA256.fullmatch(marker["sha256"]) is None):
        raise BorisTargetError("BORIS stage completion evidence is invalid")
    source = report.get("source")
    validation = report.get("validation")
    if (report.get("format") != SOURCE_REPORT_FORMAT or report.get("complete") is not True or
            not isinstance(source, dict) or not isinstance(validation, dict) or
            source.get("fact_type") != _FACT_TYPE or source.get("area_type") != _AREA_TYPE or
            source.get("atomic_snapshot") is not False or
            source.get("fact_area_join") !=
            "BR_Bodenrichtwert.gehoertZu -> BR_BodenrichtwertFlaeche.id" or
            validation.get("stage_sha256") != marker.get("sha256") or
            validation.get("facts_staged") != marker.get("records") or
            validation.get("geometry_records_read") != marker.get("records") or
            validation.get("geometry_complete") is not True or
            validation.get("unused_area_count") != 0):
        raise BorisTargetError("BORIS source report does not prove a complete joined stage")

    facts = source.get("number_matched_facts")
    global_areas = source.get("number_matched_areas")
    areas = source.get("number_referenced_areas")
    unreferenced_areas = source.get("number_unreferenced_areas")
    warnings = source.get("warnings")
    if (isinstance(facts, bool) or not isinstance(facts, int) or facts != marker["records"] or
            isinstance(global_areas, bool) or not isinstance(global_areas, int) or global_areas < 1 or
            isinstance(areas, bool) or not isinstance(areas, int) or not 1 <= areas <= global_areas or
            isinstance(unreferenced_areas, bool) or not isinstance(unreferenced_areas, int) or
            unreferenced_areas != global_areas - areas or
            source.get("unreferenced_area_contents_loaded") is not False or
            not isinstance(warnings, list) or
            any(not isinstance(item, str) or not item.strip() for item in warnings) or
            len(warnings) > 100):
        raise BorisTargetError("BORIS source totals or warnings are invalid")
    return _StageEvidence(stage, report_path, report_bytes, marker["sha256"],
                          facts, areas, global_areas, tuple(warnings))


def _json_text(value: Any, label: str) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False,
                          sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        raise BorisTargetError(f"BORIS {label} is not valid JSON data") from None


def _fact_row(record: Record) -> tuple[str, str, str, str, str, str]:
    feature = record.value
    if (not isinstance(feature, Mapping) or
            set(feature) != {"type", "id", "geometry", "properties"} or
            feature.get("type") != "Feature"):
        raise BorisTargetError("BORIS stage contains a malformed joined feature")
    fact_id = feature.get("id")
    if (not isinstance(fact_id, str) or _FACT_ID.fullmatch(fact_id) is None or
            record.key != fact_id):
        raise BorisTargetError("BORIS stage contains an invalid stable fact ID")
    geometry = feature.get("geometry")
    properties = feature.get("properties")
    if (not isinstance(geometry, Mapping) or
            geometry.get("type") not in ("Polygon", "MultiPolygon") or
            not geometry.get("coordinates") or not isinstance(properties, Mapping)):
        raise BorisTargetError("BORIS stage lacks a polygon or source attributes")

    reference = properties.get("gehoertZu")
    if isinstance(reference, Mapping):
        reference = reference.get("href")
    match = _AREA_URN.fullmatch(reference) if isinstance(reference, str) else None
    area_id = match.group(1) if match else reference
    if (not isinstance(area_id, str) or _FACT_ID.fullmatch(area_id) is None or
            properties.get("boris_area_id") != area_id or
            not isinstance(properties.get("boris_area"), Mapping)):
        raise BorisTargetError("BORIS fact-to-area reference is inconsistent")
    if "_boris_preview_only" in properties:
        raise BorisTargetError("BORIS preview content cannot be imported")

    # These two keys are introduced by the validated BORIS join, not source
    # facts. The original source properties (including every gemeinde value)
    # remain unchanged in fact_attributes; area properties are stored separately.
    fact_attributes = {key: value for key, value in properties.items()
                       if key not in ("boris_area_id", "boris_area")}
    area_attributes = properties["boris_area"]
    municipality_values = fact_attributes.get("gemeinde")
    if municipality_values is not None and not isinstance(municipality_values, (list, dict, str)):
        raise BorisTargetError("BORIS Gemeinde assignment has an unsupported structure")
    return (
        fact_id,
        area_id,
        _json_text(fact_attributes, "fact attributes"),
        _json_text(area_attributes, "area attributes"),
        _json_text(municipality_values, "Gemeinde assignments"),
        _json_text(dict(geometry), "polygon geometry"),
    )


def _validated_stage_rows(evidence: _StageEvidence,
                          guard: Callable[[], None]) -> Iterator[tuple[str, str, str, str, str, str]]:
    seen_facts: set[str] = set()
    area_fingerprints: dict[str, str] = {}
    records = iter_stage_records(evidence.stage_path, guard)
    completion = None
    count = 0
    try:
        while True:
            try:
                record = next(records)
            except StopIteration as exhausted:
                completion = exhausted.value
                break
            count += 1
            if count > _MAX_FACTS or count > evidence.facts:
                raise BorisTargetError("BORIS stage exceeds its verified fact total")
            row = _fact_row(record)
            fact_id, area_id, _, area_json, _, geometry_json = row
            if fact_id in seen_facts:
                raise BorisTargetError("BORIS stage contains duplicate fact IDs")
            seen_facts.add(fact_id)
            # One area may be referenced by several facts, but those joined
            # copies must describe exactly the same polygon and area attributes.
            fingerprint = hashlib.sha256((geometry_json + "\n" + area_json).encode("utf-8")).hexdigest()
            prior = area_fingerprints.setdefault(area_id, fingerprint)
            if prior != fingerprint:
                raise BorisTargetError("BORIS facts disagree on a shared area geometry or attributes")
            if count % _BATCH_SIZE == 0:
                guard()
            yield row
    except StageError as exc:
        raise BorisTargetError("BORIS complete stage failed integrity verification") from exc
    finally:
        close = getattr(records, "close", None)
        if callable(close):
            close()
    if (completion is None or completion.sha256 != evidence.sha256 or
            completion.records != evidence.facts or count != evidence.facts or
            len(area_fingerprints) != evidence.areas):
        raise BorisTargetError("BORIS facts or distinct referenced area IDs do not match source report")
    # Re-read the report after the stage stream has completed; refuse a report
    # changed between preflight and loading.
    report_bytes, _ = _read_json_file(evidence.report_path, "source report")
    if report_bytes != evidence.report_bytes:
        raise BorisTargetError("BORIS source report changed during import")


def _column_signature(cursor: Any) -> tuple[tuple[str, str, str, str], ...]:
    cursor.execute(
        "SELECT column_name, data_type, udt_name, is_nullable "
        "FROM information_schema.columns "
        "WHERE table_schema='public' AND table_name=%s ORDER BY ordinal_position",
        (TARGET_RELATION,),
    )
    return tuple(tuple(row) for row in cursor.fetchall())


def _verify_owned_table(cursor: Any) -> None:
    cursor.execute(
        "SELECT c.relkind, pg_get_userbyid(c.relowner), "
        "obj_description(c.oid, 'pg_class'), current_user "
        "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname='public' AND c.relname=%s",
        (TARGET_RELATION,),
    )
    row = cursor.fetchone()
    if row is None:
        raise BorisTargetError("BORIS target table was not created by this importer")
    relkind, owner, comment, current_user = row
    if relkind != "r" or owner != current_user or comment != TARGET_OWNER_MARKER:
        raise BorisTargetError("Existing BORIS target is not verifiably importer-owned")

    expected_columns = (
        ("fact_id", "text", "text", "NO"),
        ("area_id", "text", "text", "NO"),
        ("fact_attributes", "jsonb", "jsonb", "NO"),
        ("area_attributes", "jsonb", "jsonb", "NO"),
        ("gemeinde_assignments", "jsonb", "jsonb", "YES"),
        ("bodenrichtwert", "numeric", "numeric", "YES"),
        ("stichtag", "text", "text", "YES"),
        ("geom", "USER-DEFINED", "geometry", "NO"),
        ("source_stage_sha256", "text", "text", "NO"),
        ("imported_at", "timestamp with time zone", "timestamptz", "NO"),
    )
    if _column_signature(cursor) != expected_columns:
        raise BorisTargetError("Existing BORIS target has an unexpected schema")
    cursor.execute(
        "SELECT contype, pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid='public.mosidi_import_boris_bodenrichtwert'::regclass",
    )
    constraints = cursor.fetchall()
    if not any(kind == "p" and "fact_id" in definition for kind, definition in constraints):
        raise BorisTargetError("BORIS target lacks its fact-ID primary key")
    checks = " ".join(str(definition).lower() for kind, definition in constraints if kind == "c")
    if not all(token in checks for token in ("geometrytype(geom)", "polygon", "multipolygon",
                                              "st_srid(geom)", "st_isvalid(geom)")):
        raise BorisTargetError("BORIS target lacks polygon, SRID, or validity constraints")
    cursor.execute(
        "SELECT postgis_typmod_type(a.atttypmod), postgis_typmod_srid(a.atttypmod) "
        "FROM pg_attribute a WHERE a.attrelid='public.mosidi_import_boris_bodenrichtwert'::regclass "
        "AND a.attname='geom' AND NOT a.attisdropped",
    )
    if cursor.fetchone() != ("Geometry", 4326):
        raise BorisTargetError("BORIS target geometry must be generic EPSG:4326 PostGIS")


def _ensure_owned_table(cursor: Any) -> None:
    cursor.execute(
        "SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname='public' AND c.relname=%s",
        (TARGET_RELATION,),
    )
    existing = cursor.fetchone()
    if existing is None:
        cursor.execute(
            f"CREATE TABLE {TARGET_TABLE} ("
            "fact_id text PRIMARY KEY, "
            "area_id text NOT NULL, "
            "fact_attributes jsonb NOT NULL, "
            "area_attributes jsonb NOT NULL, "
            "gemeinde_assignments jsonb, "
            "bodenrichtwert numeric GENERATED ALWAYS AS ((fact_attributes->>'bodenrichtwert')::numeric) STORED, "
            "stichtag text GENERATED ALWAYS AS (fact_attributes->>'stichtag') STORED, "
            "geom public.geometry(Geometry,4326) NOT NULL, "
            "source_stage_sha256 text NOT NULL CHECK (source_stage_sha256 ~ '^[0-9a-f]{64}$'), "
            "imported_at timestamptz NOT NULL DEFAULT now(), "
            "CONSTRAINT mosidi_boris_polygon_srid_valid CHECK ("
            "GeometryType(geom) IN ('POLYGON','MULTIPOLYGON') AND "
            "ST_SRID(geom)=4326 AND ST_IsValid(geom)))"
        )
        cursor.execute(
            f"COMMENT ON TABLE {TARGET_TABLE} IS '{TARGET_OWNER_MARKER}'"
        )
        cursor.execute(
            f"CREATE INDEX mosidi_import_boris_bodenrichtwert_geom_gix "
            f"ON {TARGET_TABLE} USING GIST (geom)"
        )
        cursor.execute(
            f"CREATE INDEX mosidi_import_boris_bodenrichtwert_area_idx "
            f"ON {TARGET_TABLE} (area_id)"
        )
    _verify_owned_table(cursor)


def _assert_connection_idle(connection: Any) -> None:
    if getattr(connection, "autocommit", False) is True:
        raise BorisTargetError("BORIS target import requires transactions")
    info = getattr(connection, "info", None)
    status = getattr(info, "transaction_status", None)
    if status is not None and getattr(status, "name", None) != "IDLE":
        raise BorisTargetError("BORIS target import requires an idle connection")
    if not callable(getattr(connection, "transaction", None)):
        raise BorisTargetError("BORIS target import requires a transaction-capable connection")


def import_boris_complete_stage(
    connection: Any,
    stage_path: Path,
    guard: Callable[[], None],
) -> BorisTargetResult:
    """Atomically replace only the importer-owned BORIS fact target.

    The complete stage and report are integrity-checked before opening a database
    transaction. A second verified stream is loaded into a transaction-local
    temporary table. Existing rows are deleted only after that stream, all IDs,
    joins, and counts have completed successfully; any later error rolls back.
    """
    if not callable(guard):
        raise BorisTargetError("A BORIS disk-space guard is required")
    _assert_connection_idle(connection)
    evidence = _stage_evidence(Path(stage_path), guard)
    # Full local preflight before any public DDL or target mutation.
    for _ in _validated_stage_rows(evidence, guard):
        pass

    try:
        transaction: AbstractContextManager[Any] = connection.transaction()
        with transaction:
            cursor = connection.cursor()
            try:
                _ensure_owned_table(cursor)
                cursor.execute(f"LOCK TABLE {TARGET_TABLE} IN EXCLUSIVE MODE")
                cursor.execute(
                    f"CREATE TEMP TABLE mosidi_boris_stage (LIKE {TARGET_TABLE} INCLUDING ALL) "
                    "ON COMMIT DROP"
                )
                insert_temp = (
                    "INSERT INTO pg_temp.mosidi_boris_stage "
                    "(fact_id,area_id,fact_attributes,area_attributes,gemeinde_assignments,"
                    "geom,source_stage_sha256) VALUES (%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,"
                    "ST_SetSRID(ST_GeomFromGeoJSON(%s),4326),%s)"
                )
                batch: list[tuple[str, str, str, str, str, str, str]] = []
                inserted = 0
                for row in _validated_stage_rows(evidence, guard):
                    batch.append((*row[:5], row[5], evidence.sha256))
                    if len(batch) >= _BATCH_SIZE:
                        cursor.executemany(insert_temp, batch)
                        inserted += len(batch)
                        batch.clear()
                        guard()
                if batch:
                    cursor.executemany(insert_temp, batch)
                    inserted += len(batch)
                    batch.clear()
                if inserted != evidence.facts:
                    raise BorisTargetError("BORIS staged row count changed during load")
                cursor.execute(
                    "SELECT COUNT(*), COUNT(DISTINCT fact_id), COUNT(DISTINCT area_id), "
                    "BOOL_AND(geom IS NOT NULL AND NOT ST_IsEmpty(geom) AND ST_IsValid(geom) "
                    "AND ST_SRID(geom)=4326 AND GeometryType(geom) IN ('POLYGON','MULTIPOLYGON')) "
                    "FROM pg_temp.mosidi_boris_stage"
                )
                loaded = cursor.fetchone()
                if (loaded is None or loaded[0] != evidence.facts or loaded[1] != evidence.facts or
                        loaded[2] != evidence.areas or loaded[3] is not True):
                    raise BorisTargetError("BORIS temporary target failed its completeness checks")
                guard()
                cursor.execute(
                    "WITH difference AS ("
                    f"SELECT old.fact_id AS old_id, new.fact_id AS new_id, "
                    "(old.area_id IS DISTINCT FROM new.area_id OR "
                    "old.fact_attributes IS DISTINCT FROM new.fact_attributes OR "
                    "old.area_attributes IS DISTINCT FROM new.area_attributes OR "
                    "old.gemeinde_assignments IS DISTINCT FROM new.gemeinde_assignments OR "
                    "ST_AsEWKB(old.geom) IS DISTINCT FROM ST_AsEWKB(new.geom)) AS changed "
                    f"FROM {TARGET_TABLE} old FULL OUTER JOIN pg_temp.mosidi_boris_stage new "
                    "ON old.fact_id=new.fact_id) "
                    "SELECT COUNT(*) FILTER (WHERE old_id IS NULL), "
                    "COUNT(*) FILTER (WHERE new_id IS NULL), "
                    "COUNT(*) FILTER (WHERE old_id IS NOT NULL AND new_id IS NOT NULL AND changed) "
                    "FROM difference"
                )
                delta = cursor.fetchone()
                if (delta is None or len(delta) != 3 or
                        any(isinstance(value, bool) or not isinstance(value, int) or value < 0
                            for value in delta)):
                    raise BorisTargetError("BORIS target change counts could not be verified")
                cursor.execute(f"DELETE FROM {TARGET_TABLE}")
                cursor.execute(
                    f"INSERT INTO {TARGET_TABLE} "
                    "(fact_id,area_id,fact_attributes,area_attributes,gemeinde_assignments,"
                    "geom,source_stage_sha256) "
                    "SELECT fact_id,area_id,fact_attributes,area_attributes,gemeinde_assignments,"
                    "geom,source_stage_sha256 FROM pg_temp.mosidi_boris_stage"
                )
                if cursor.rowcount != evidence.facts:
                    raise BorisTargetError("BORIS target insert count does not match the complete stage")
            finally:
                cursor.close()
    except BorisTargetError:
        raise
    except Exception as exc:
        raise BorisTargetError("BORIS target transaction failed and was rolled back") from exc

    return BorisTargetResult(
        SOURCE_ID, TARGET_TABLE, evidence.facts, evidence.areas,
        delta[0], delta[2], delta[1], evidence.sha256,
        False, evidence.warnings,
    )
