"""One-purpose, test-only insertion of absent BKG municipality rows.

This module is deliberately not wired into the production importer. It accepts
only a pinned ``mosidi-test-*`` lease guard, an explicit operation approval,
and the reviewed 32-row BKG candidate shape. It proves no customer ownership,
complete source scope, boundary policy, or production mapping.
"""
from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from datetime import date, datetime
import gzip
import hashlib
from io import BytesIO
import json
import os
import re
from typing import Any
from pathlib import Path
import stat

from .wfs_municipality_cli import _require_live_docker_guard
from .engine import Record
from .geometry_validation import GeometryReport, validate_wfs_geometries
from .wfs_municipality_target import (
    _plain_table,
    _require_idle,
)

TARGET = 'public."Gemeindeebene"'
CONFIRMATION = "INSERT-32-ABSENT-BKG-TEST-ONLY"
CANDIDATE_STAGE_SHA256 = "cfcbeb0c93986c2247ceac90b8553da1a72d9c93b5019f2abc73c263b0233b02"
CANDIDATE_MANIFEST_SHA256 = "e4058877b065aacf8acda313ffb23e3b70935127c7cfa3b81a10a93c090ab347"
CANDIDATE_SOURCE_SHA256 = "659dafe981af54c99282394d238e16eda896707a02f967f0fe67acaf25e26a18"
_PROPERTY_TYPES = {
    "objid": ("character varying", 16), "beginn": ("date", None),
    "ade": ("integer", None), "gf": ("integer", None),
    "bsg": ("integer", None), "ars": ("character varying", 12),
    "ags": ("character varying", 8), "sdv_ars": ("character varying", 12),
    "gen": ("character varying", 60), "bez": ("character varying", 60),
    "ibz": ("integer", None), "bem": ("character varying", 60),
    "nbd": ("character varying", 4), "sn_l": ("character varying", 2),
    "sn_r": ("character varying", 1), "sn_k": ("character varying", 2),
    "sn_v1": ("character varying", 2), "sn_v2": ("character varying", 2),
    "sn_g": ("character varying", 3), "fk_s3": ("character varying", 2),
    "nuts": ("character varying", 5), "ars_0": ("character varying", 12),
    "wsk": ("date", None), "dlm_id": ("character varying", 16),
    "lkz": ("character varying", 2), "nationalco": ("character varying", 8),
}
_DATE_FIELDS = {name for name, spec in _PROPERTY_TYPES.items() if spec[0] == "date"}
_INT_FIELDS = {name for name, spec in _PROPERTY_TYPES.items() if spec[0] == "integer"}
_NULLABLE_UNRESOLVED = {"lkz", "nationalco"}
_EXPECTED_OVERLAPPING_FEATURES = 17
_MANIFEST_FIELDS = {
    "schema", "status", "target_table", "geometry_column", "geometry_srid", "source_layer",
    "source_srid", "stage_format", "feature_count", "stage_file", "stage_sha256", "properties",
    "property_mappings", "unresolved_nulls", "source", "evidence_sha256", "checks", "limits",
}


class MunicipalityInsertTestError(ValueError):
    """The isolated missing-row insertion contract was not satisfied."""

    def __init__(self, message: str, *, commit_status: str = "not_started") -> None:
        super().__init__(message)
        self.commit_status = commit_status


@contextmanager
def _tracked_transaction(connection: Any, state: dict[str, bool]):
    try:
        with connection.transaction():
            yield
    except MunicipalityInsertTestError:
        if state["write_started"]:
            raise MunicipalityInsertTestError(
                "Insert transaction outcome requires reconciliation before retry",
                commit_status="unknown",
            ) from None
        raise
    except Exception:
        if state["write_started"]:
            raise MunicipalityInsertTestError(
                "Insert transaction outcome requires reconciliation before retry",
                commit_status="unknown",
            ) from None
        raise MunicipalityInsertTestError("The target test transaction failed before insert") from None


def _read_regular(path: Path, maximum: int) -> bytes:
    """Read one canonical regular file boundedly without following links."""
    nofollow = getattr(os, "O_NOFOLLOW", None)
    if nofollow is None:
        raise MunicipalityInsertTestError("Safe candidate file opening is unavailable")
    try:
        if not path.is_absolute() or path.resolve(strict=True) != Path(os.path.abspath(path)):
            raise ValueError
        named = path.lstat()
        if not stat.S_ISREG(named.st_mode) or named.st_size > maximum:
            raise ValueError
        fd = os.open(path, os.O_RDONLY | nofollow | getattr(os, "O_CLOEXEC", 0))
        try:
            opened = os.fstat(fd)
            current = path.stat(follow_symlinks=False)
            same = lambda a, b: (a.st_dev, a.st_ino, a.st_mode) == (b.st_dev, b.st_ino, b.st_mode)
            if (not stat.S_ISREG(opened.st_mode) or not same(opened, named)
                    or not same(current, named)):
                raise ValueError
            data = bytearray()
            while len(data) <= maximum:
                chunk = os.read(fd, min(65_536, maximum + 1 - len(data)))
                if not chunk:
                    break
                data.extend(chunk)
            if len(data) > maximum:
                raise ValueError
        finally:
            os.close(fd)
        return bytes(data)
    except MunicipalityInsertTestError:
        raise
    except Exception:
        raise MunicipalityInsertTestError("The candidate file is unavailable or unsafe") from None


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate json key")
        result[key] = value
    return result


def _read_manifest(path: Path) -> tuple[dict[str, Any], str]:
    """Read the adjacent candidate sidecar boundedly and without following links."""
    try:
        data = _read_regular(path, 1_048_576)
        value = json.loads(data.decode("utf-8", "strict"), object_pairs_hook=_unique_pairs,
                           parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
        if not isinstance(value, dict):
            raise ValueError
        return value, hashlib.sha256(data).hexdigest()
    except MunicipalityInsertTestError:
        raise
    except Exception:
        raise MunicipalityInsertTestError("The candidate sidecar is unavailable or unsafe") from None


def _validate_manifest(path: Path, expected_stage_sha256: str) -> str:
    value, digest = _read_manifest(path)
    names = value.get("properties")
    unresolved = value.get("unresolved_nulls")
    source = value.get("source")
    checks = value.get("checks")
    if (not isinstance(expected_stage_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", expected_stage_sha256) is None
            or set(value) != _MANIFEST_FIELDS
            or value.get("schema") != "mosidi-bkg-32-ags-insert-candidate-v1"
            or value.get("status") != "review_only_candidate_not_importable"
            or value.get("target_table") != "public.Gemeindeebene"
            or value.get("geometry_column") != "geom"
            or value.get("geometry_srid") != 4326
            or value.get("source_layer") != "vg250_gem"
            or value.get("source_srid") != 25832
            or value.get("stage_format") != "application/x-ndjson+gzip"
            or value.get("feature_count") != 32
            or value.get("stage_file") != "features.jsonl.gz"
            or value.get("stage_sha256") != expected_stage_sha256
            or not isinstance(names, list) or len(names) != len(_PROPERTY_TYPES)
            or any(not isinstance(name, str) for name in names)
            or set(names) != set(_PROPERTY_TYPES) or len(set(names)) != len(names)
            or not isinstance(unresolved, dict) or set(unresolved) != _NULLABLE_UNRESOLVED
            or any(not isinstance(reason, str) or not reason.strip() or len(reason) > 512
                   for reason in unresolved.values())
            or not isinstance(source, dict)
            or source.get("file") != "bkg_vg250_ew_2023.gpkg"
            or source.get("sha256") != CANDIDATE_SOURCE_SHA256
            or source.get("layer") != "vg250_gem"
            or source.get("reference_date") != "2023-12-31"
            or not isinstance(checks, dict)
            or checks.get("unique_gf4_matches") != 32
            or checks.get("missing_or_duplicate_keys") != 0
            or checks.get("all_24_mapped_attributes_present") is not True
            or checks.get("candidate_name_and_ags_match") is not True
            or checks.get("overlapping_existing_geometries") != _EXPECTED_OVERLAPPING_FEATURES
            or expected_stage_sha256 != CANDIDATE_STAGE_SHA256
            or digest != CANDIDATE_MANIFEST_SHA256):
        raise MunicipalityInsertTestError("The candidate sidecar does not attest the reviewed test mapping")
    return digest


def _load_candidate(stage: Path, guard) -> tuple[list[tuple[str, dict[str, Any], str]], str, str, int]:
    """Verify the exact review-only GeoJSONL candidate and validate every geometry."""
    if not stage.is_absolute() or stage.name != "features.jsonl.gz":
        raise MunicipalityInsertTestError("The stage path differs from the reviewed candidate")
    manifest_path = stage.parent / "manifest.json"
    stage_bytes = _read_regular(stage, 128 * 1024 * 1024)
    stage_sha256 = hashlib.sha256(stage_bytes).hexdigest()
    if stage_sha256 != CANDIDATE_STAGE_SHA256:
        raise MunicipalityInsertTestError("The candidate stage content differs from its fixed pin")
    manifest_sha256 = _validate_manifest(manifest_path, stage_sha256)
    records: list[Record] = []
    uncompressed = 0
    try:
        with gzip.GzipFile(fileobj=BytesIO(stage_bytes), mode="rb") as stream:
            while True:
                line = stream.readline(8 * 1024 * 1024 + 1)
                if not line:
                    break
                uncompressed += len(line)
                if len(line) > 8 * 1024 * 1024 or uncompressed > 64 * 1024 * 1024:
                    raise ValueError
                value = json.loads(line.decode("utf-8", "strict"), object_pairs_hook=_unique_pairs,
                                   parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
                if (not isinstance(value, dict) or set(value) != {"type", "properties", "geometry"}
                        or value.get("type") != "Feature" or "id" in value):
                    raise ValueError
                properties = value.get("properties")
                ags = properties.get("ags") if isinstance(properties, dict) else None
                if not isinstance(ags, str):
                    raise ValueError
                records.append(Record(json.dumps([ags], separators=(",", ":")),
                                      {"properties": properties, "geometry": value.get("geometry")}))
                if len(records) > 32:
                    raise ValueError
                if len(records) % 8 == 0:
                    guard()
    except MunicipalityInsertTestError:
        raise
    except Exception:
        raise MunicipalityInsertTestError("The candidate JSONL stream is malformed or incomplete") from None
    if len(records) != 32:
        raise MunicipalityInsertTestError("Exactly 32 candidate features are required")
    report = GeometryReport()
    try:
        validated = list(validate_wfs_geometries(records, report))
    except Exception:
        raise MunicipalityInsertTestError("Candidate geometry validation failed") from None
    if not report.complete or report.valid != 32 or report.repaired != 0 or len(validated) != 32:
        raise MunicipalityInsertTestError("All candidate geometries must already be valid and unrepaired")
    feature_map = {}
    for record in validated:
        props = record.value.get("properties")
        ags = props.get("ags") if isinstance(props, Mapping) else None
        if not isinstance(ags, str) or ags in feature_map:
            raise MunicipalityInsertTestError("The candidate stage has a missing or duplicate AGS")
        feature_map[ags] = record.value
    rows = _validate_feature_rows(feature_map, confirmation=CONFIRMATION)
    return rows, stage_sha256, manifest_sha256, report.valid


def _validate_feature_rows(features: Mapping[str, Mapping[str, Any]], *,
                           confirmation: str) -> list[tuple[str, dict[str, Any], str]]:
    if confirmation != CONFIRMATION:
        raise MunicipalityInsertTestError("Explicit test-only insert confirmation is required")
    if not isinstance(features, Mapping) or len(features) != 32:
        raise MunicipalityInsertTestError("Exactly 32 candidate features are required")
    expected_keys = set(_PROPERTY_TYPES)
    rows = []
    seen_ars: set[str] = set()
    for ags, feature in sorted(features.items()):
        if (not isinstance(ags, str) or re.fullmatch(r"[0-9]{8}", ags) is None
                or not isinstance(feature, Mapping)):
            raise MunicipalityInsertTestError("Candidate AGS is invalid")
        properties, geometry = feature.get("properties"), feature.get("geometry")
        if (not isinstance(properties, Mapping) or set(properties) != expected_keys
                or properties.get("ags") != ags or properties.get("gf") != 4
                or not isinstance(geometry, Mapping) or geometry.get("type") != "MultiPolygon"):
            raise MunicipalityInsertTestError("Candidate feature does not match the reviewed MOSIDI shape")
        ars = properties.get("ars")
        if (not isinstance(ars, str) or re.fullmatch(r"[0-9]{12}", ars) is None
                or ars[:5] + ars[-3:] != ags or ars in seen_ars):
            raise MunicipalityInsertTestError("Candidate ARS/AGS identity is invalid or duplicated")
        seen_ars.add(ars)
        normalized = dict(properties)
        for field in _NULLABLE_UNRESOLVED:
            if normalized[field] is not None:
                raise MunicipalityInsertTestError("Unresolved nullable candidate fields must remain null")
        for field in expected_keys - _NULLABLE_UNRESOLVED:
            value = normalized[field]
            if field in _INT_FIELDS:
                if isinstance(value, bool) or not isinstance(value, int):
                    raise MunicipalityInsertTestError("A candidate integer attribute is invalid")
            elif field in _DATE_FIELDS:
                if (not isinstance(value, str)
                        or re.fullmatch(r"[0-9]{4}/[0-9]{2}/[0-9]{2} 00:00:00", value) is None):
                    raise MunicipalityInsertTestError("A candidate date attribute is invalid")
                try:
                    normalized[field] = datetime.strptime(value, "%Y/%m/%d %H:%M:%S").date()
                except ValueError:
                    raise MunicipalityInsertTestError("A candidate date attribute is invalid") from None
            elif (not isinstance(value, str) or not value or "\x00" in value
                  or len(value) > _PROPERTY_TYPES[field][1]):
                raise MunicipalityInsertTestError("A candidate text attribute is invalid")
        try:
            geometry_text = json.dumps(geometry, ensure_ascii=False, allow_nan=False,
                                       separators=(",", ":"))
            geometry_text.encode("utf-8", "strict")
        except (TypeError, ValueError, UnicodeError):
            raise MunicipalityInsertTestError("Candidate geometry JSON is invalid") from None
        rows.append((ags, normalized, geometry_text))
    return rows


def _check_exact_schema(cur: Any) -> None:
    _plain_table(cur, "public", "Gemeindeebene")
    cur.execute(
        "SELECT column_name,data_type,is_nullable,is_identity,is_generated,"
        "character_maximum_length,column_default "
        "FROM information_schema.columns WHERE table_schema='public' "
        "AND table_name='Gemeindeebene' ORDER BY ordinal_position"
    )
    observed = cur.fetchall()
    expected = {"id": ("integer", "NO", "NO", "NEVER", None),
                "geom": ("USER-DEFINED", "YES", "NO", "NEVER", None)}
    expected.update({name: (typ, "YES", "NO", "NEVER", length)
                     for name, (typ, length) in _PROPERTY_TYPES.items()})
    if len(observed) != len(expected) or len({row[0] for row in observed}) != len(expected):
        raise MunicipalityInsertTestError("The target table column layout differs from the reviewed dump")
    for row in observed:
        wanted = expected.get(row[0])
        if wanted is None or tuple(row[1:6]) != wanted:
            raise MunicipalityInsertTestError("The target table column layout differs from the reviewed dump")
        default = row[6]
        if row[0] == "id":
            if not isinstance(default, str) or not default.startswith("nextval("):
                raise MunicipalityInsertTestError("The id sequence default is unavailable")
        elif default is not None:
            raise MunicipalityInsertTestError("Unexpected target column default")
    cur.execute(
        "SELECT pg_get_serial_sequence('public.\"Gemeindeebene\"','id')"
    )
    sequence = cur.fetchone()
    if not sequence or sequence[0] != 'public."VG250_GEM_id_seq"':
        raise MunicipalityInsertTestError("The id sequence binding is unavailable")
    cur.execute(
        "SELECT type,srid,coord_dimension FROM public.geometry_columns WHERE f_table_schema='public' "
        "AND f_table_name='Gemeindeebene' AND f_geometry_column='geom'"
    )
    if cur.fetchone() != ("MULTIPOLYGON", 4326, 2):
        raise MunicipalityInsertTestError("The target geometry type or CRS differs")
    cur.execute(
        "SELECT contype,lower(pg_get_constraintdef(oid)) FROM pg_constraint "
        "WHERE conrelid='public.\"Gemeindeebene\"'::regclass AND contype IN ('p','u','f','c','x')"
    )
    constraints = cur.fetchall()
    if constraints != [("p", "primary key (id)")]:
        raise MunicipalityInsertTestError("The target table has unexpected constraints")
    cur.execute(
        "SELECT i.indisprimary FROM pg_index i WHERE i.indrelid='public.\"Gemeindeebene\"'::regclass "
        "AND i.indisunique ORDER BY i.indisprimary DESC"
    )
    if cur.fetchall() != [(True,)]:
        raise MunicipalityInsertTestError("The target table has unexpected unique indexes")


def apply_missing_municipalities_test(
    connection: Any,
    stage: Path,
    resource_guard: Any,
    *,
    confirmation: str,
) -> dict[str, Any]:
    """Insert exactly the reviewed 32 absent test rows in one guarded transaction.

    This function is not exposed by a production CLI. The exact existing lease-
    bound test guard must attest a ``mosidi-test-*`` project. Existing AGS rows
    at any GF abort the whole operation. ``lkz``/``nationalco`` remain NULL only
    as this test fixture; the 17 positive-area overlaps are measured and reported
    as a test condition, with no conclusion about customer boundary policy. If
    ``commit_status`` on an exception is ``unknown``, the target must be read back
    before any retry.
    """
    if confirmation != CONFIRMATION:
        raise MunicipalityInsertTestError("The isolated insert configuration is not explicitly approved")
    try:
        _require_live_docker_guard(resource_guard)
    except Exception:
        raise MunicipalityInsertTestError("The exact pinned lease-bound test guard is required") from None
    expected_project = getattr(getattr(resource_guard, "_config", None), "project", None)
    if not isinstance(expected_project, str) or not re.fullmatch(r"mosidi-test-[0-9a-f]{12}", expected_project):
        raise MunicipalityInsertTestError("A concrete mosidi-test project pin is required")
    _require_idle(connection)

    def guarded() -> None:
        try:
            snapshot = resource_guard.check(connection)
        except Exception:
            raise MunicipalityInsertTestError("The test resource lease check failed") from None
        identity = getattr(snapshot, "identity", None)
        if getattr(identity, "compose_project", None) != expected_project:
            raise MunicipalityInsertTestError("The live database differs from its test project pin")

    guarded()
    rows, stage_sha256, manifest_sha256, geometry_validated = _load_candidate(stage, guarded)

    columns = list(_PROPERTY_TYPES)
    quoted = ",".join('"' + name + '"' for name in columns)
    placeholders = ",".join(["%s"] * len(columns))
    write_sql = (
        f"INSERT INTO {TARGET} ({quoted},geom) VALUES ({placeholders},"
        "public.ST_Multi(public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326))) "
        "RETURNING id,ags,ars,gen,gf,public.ST_IsValid(geom),public.ST_SRID(geom),"
        "public.ST_GeometryType(geom)"
    )
    guarded()
    overlap_features = None
    transaction_state = {"write_started": False}
    with _tracked_transaction(connection, transaction_state):
        with connection.cursor() as cur:
            cur.execute(f"LOCK TABLE {TARGET} IN SHARE ROW EXCLUSIVE MODE")
            _check_exact_schema(cur)
            cur.execute(
                f"SELECT ags FROM {TARGET} WHERE ags=ANY(%s::varchar[]) ORDER BY ags FOR UPDATE",
                ([ags for ags, _, _ in rows],),
            )
            if cur.fetchall():
                raise MunicipalityInsertTestError("At least one candidate AGS already exists; overwrite is forbidden")
            candidate_json = json.dumps(
                [{"ags": ags, "geometry": json.loads(geometry)} for ags, _, geometry in rows],
                ensure_ascii=False, allow_nan=False, separators=(",", ":"),
            )
            cur.execute(
                "WITH candidate AS (SELECT value->>'ags' ags,"
                "public.ST_Multi(public.ST_SetSRID(public.ST_GeomFromGeoJSON(value->'geometry'),4326)) geom "
                "FROM jsonb_array_elements(%s::jsonb) value) "
                "SELECT count(DISTINCT candidate.ags) FROM candidate JOIN "
                f"{TARGET} existing ON existing.gf=4 AND existing.geom IS NOT NULL "
                "WHERE public.ST_Area(public.ST_Intersection(candidate.geom,existing.geom)) > 0",
                (candidate_json,),
            )
            found = cur.fetchone()
            if (not found or isinstance(found[0], bool) or not isinstance(found[0], int)
                    or found[0] != _EXPECTED_OVERLAPPING_FEATURES):
                raise MunicipalityInsertTestError("The reviewed 17-feature overlap test condition changed")
            overlap_features = found[0]
            inserted = []
            for ags, props, geometry in rows:
                guarded()
                values = [props[name] for name in columns]
                transaction_state["write_started"] = True
                cur.execute(write_sql, (*values, geometry))
                returned = cur.fetchall()
                expected_identity = returned[0] if len(returned) == 1 else None
                if (not expected_identity or isinstance(expected_identity[0], bool)
                        or not isinstance(expected_identity[0], int) or expected_identity[0] <= 0
                        or tuple(expected_identity[1:]) !=
                        (ags, props["ars"], props["gen"], 4, True, 4326, "ST_MultiPolygon")):
                    raise MunicipalityInsertTestError("An inserted municipality did not read back exactly")
                inserted.append(ags)
            if len(inserted) != 32 or len(set(inserted)) != 32:
                raise MunicipalityInsertTestError("The inserted row count is inconsistent")
            if _validate_manifest(stage.parent / "manifest.json", stage_sha256) != manifest_sha256:
                raise MunicipalityInsertTestError("The candidate sidecar changed before commit")
            guarded()
    return {
        "operation": "test_insert_missing_municipalities",
        "status": "success",
        "commit_status": "committed",
        "test_only": True,
        "compose_project": expected_project,
        "stage_sha256": stage_sha256,
        "candidate_manifest_sha256": manifest_sha256,
        "stage_features": 32,
        "rows_inserted": len(inserted),
        "geometry_validated": geometry_validated,
        "id_source": "database_sequence",
        "overlap_features": overlap_features,
        "overlap_policy": "17_existing_geometry_overlaps_are_test_condition_only",
        "source_reference_date": "2023-12-31",
        "boundary_policy": "unresolved_outside_this_test",
        "unresolved_nullable_test_values": {name: None for name in sorted(_NULLABLE_UNRESOLVED)},
        "unresolved_nulls_are_test_options_only": True,
        "customer_ownership_established": False,
        "source_scope_complete": False,
        "customer_write_authority": False,
    }
