"""Insert absent Brandenburg app:gem municipality rows, preserving all rows.

The checked app:gem WFS stage exposes ``ags``, ``ars`` and ``gem_name`` for the
MOSIDI municipality row. The remaining app:gem fields do not have an evidenced
mapping to the supplied ``Gemeindeebene`` schema and are left NULL. Existing
rows, including geometries shared with other sources, are never updated or
deleted. The caller must pass a prepared EPSG:4326 app:gem stage and run this
function inside its source transaction; this function creates no transaction.
"""
from __future__ import annotations

from collections.abc import Mapping
import json
import re
from typing import Any

from .engine import ImportFailure, Record
from .wfs_preparation import PreparedWFSGeometryOnly

_TARGET = 'public."Gemeindeebene"'
_AGS = re.compile(r"12[0-9]{6}\Z")
_ARS = re.compile(r"[0-9]{12}\Z")
_SHA = re.compile(r"[0-9a-f]{64}\Z")


class MunicipalityPreserveError(ImportFailure):
    """The prepared source or target identity is ambiguous or incompatible."""


def _prepared_rows(prepared: Any) -> list[tuple[str, str, str, str]]:
    if (type(prepared) is not PreparedWFSGeometryOnly
            or not isinstance(prepared.source_id, str)
            or not prepared.source_id.startswith("geometry-only:")
            or len(prepared.source_id) > 200
            or prepared.key_fields != ("ags",)
            or type(prepared.scope_complete) is not bool
            or type(prepared.stage_records) is not int
            or not 0 <= prepared.stage_records <= 100_000
            or (prepared.stage_records == 0 and not prepared.scope_complete)
            or not isinstance(prepared.stage_sha256, str)
            or _SHA.fullmatch(prepared.stage_sha256) is None
            or not isinstance(prepared.features, tuple)
            or len(prepared.features) != prepared.geometry.valid + prepared.geometry.repaired
            or not prepared.geometry.complete
            or prepared.geometry.records_read != prepared.stage_records
            or prepared.geometry.valid + prepared.geometry.repaired + prepared.geometry.skipped != prepared.stage_records
            or (prepared.geometry.skipped and
                (not isinstance(prepared.geometry.unusable_records, list) or
                 len(prepared.geometry.unusable_records) != prepared.geometry.skipped))):
        raise MunicipalityPreserveError("A complete prepared Brandenburg app:gem stage is required")

    rows: list[tuple[str, str, str, str]] = []
    seen_ags: set[str] = set()
    seen_ars: set[str] = set()
    for record in prepared.features:
        value = record.value if type(record) is Record else None
        props = value.get("properties") if isinstance(value, Mapping) else None
        geom = value.get("geometry") if isinstance(value, Mapping) else None
        if not isinstance(props, Mapping) or not isinstance(geom, Mapping):
            raise MunicipalityPreserveError("A prepared feature lacks properties or geometry")
        ags, ars, name = props.get("ags"), props.get("ars"), props.get("gem_name")
        if (not isinstance(ags, str) or not _AGS.fullmatch(ags)
                or not isinstance(ars, str) or not _ARS.fullmatch(ars)
                or ars[:5] + ars[-3:] != ags
                or not isinstance(name, str) or not name.strip() or "\x00" in name or len(name) > 60
                or ags in seen_ags or ars in seen_ars):
            raise MunicipalityPreserveError("The app:gem municipality identity is invalid or duplicated")
        if record.key != json.dumps([ags], ensure_ascii=False, separators=(",", ":")):
            raise MunicipalityPreserveError("The prepared app:gem key differs from its AGS")
        if "gen" in props and props["gen"] != name:
            raise MunicipalityPreserveError("The source contains conflicting municipality-name fields")
        if "gf" in props:
            source_gf = props["gf"]
            if not ((type(source_gf) is int and source_gf == 4)
                    or (type(source_gf) is str and source_gf == "4")):
                raise MunicipalityPreserveError("The app:gem feature is not a municipality land row")
        if geom.get("type") not in ("Polygon", "MultiPolygon") or set(geom) != {"type", "coordinates"}:
            raise MunicipalityPreserveError("The app:gem geometry type or shape is unsupported")
        try:
            geometry_json = json.dumps(geom, ensure_ascii=False, allow_nan=False,
                                       separators=(",", ":"))
            geometry_json.encode("utf-8", "strict")
        except (TypeError, ValueError, UnicodeError):
            raise MunicipalityPreserveError("The app:gem geometry cannot be represented safely") from None
        seen_ags.add(ags)
        seen_ars.add(ars)
        rows.append((ags, ars, name, geometry_json))
    return rows


def _validate_target_row(row: Any, source: Mapping[str, Any]) -> None:
    if (not isinstance(row, (tuple, list)) or len(row) != 10
            or isinstance(row[0], bool) or not isinstance(row[0], int)
            or row[1] != source["ags"] or row[2] != 4):
        raise MunicipalityPreserveError("The existing municipality target row is ambiguous")
    if tuple(row[5:]) != (True, True, 4326, 2, "ST_MultiPolygon"):
        raise MunicipalityPreserveError("The existing municipality geometry is not valid EPSG:4326 land geometry")


def apply_new_municipalities(cursor: Any, prepared: PreparedWFSGeometryOnly) -> dict[str, int]:
    """Insert only missing ``gf=4`` municipalities in the caller's transaction.

    Returns ``{"matched": n, "inserted": n}``; matched counts one existing,
    valid land row per AGS. Other GF rows are retained and do not prevent adding
    a missing GF=4 row. Duplicate GF=4 rows abort. The table lock serializes absent-row checks against other
    writers; any error after an insert requires the caller to roll back the
    enclosing source transaction.
    """
    connection = getattr(cursor, "connection", None)
    status = getattr(getattr(connection, "info", None), "transaction_status", None)
    status_name = getattr(status, "name", None)
    if (connection is None or getattr(connection, "autocommit", False)
            or status_name != "INTRANS"):
        raise MunicipalityPreserveError("An active caller-owned database transaction is required")

    rows = _prepared_rows(prepared)
    if not rows:
        return {"matched": 0, "inserted": 0}

    cursor.execute(f"LOCK TABLE {_TARGET} IN SHARE ROW EXCLUSIVE MODE")
    codes = [row[0] for row in rows]
    cursor.execute(
        f"SELECT id,ags,gf,ars,gen,geom IS NOT NULL,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_IsValid(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_SRID(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_NDims(geom) END,"
        f"CASE WHEN geom IS NULL THEN NULL ELSE public.ST_GeometryType(geom) END "
        f"FROM {_TARGET} WHERE ags=ANY(%s::varchar[]) ORDER BY ags,id FOR UPDATE",
        (codes,),
    )
    by_ags: dict[str, list[Any]] = {ags: [] for ags in codes}
    for existing in cursor.fetchall():
        if (not isinstance(existing, (tuple, list)) or len(existing) != 10
                or not isinstance(existing[1], str) or existing[1] not in by_ags
                or (existing[2] is not None and
                    (isinstance(existing[2], bool) or not isinstance(existing[2], int)) )):
            raise MunicipalityPreserveError("The existing municipality query returned an ambiguous row")
        by_ags[existing[1]].append(existing)

    matched = inserted = 0
    insert_sql = (
        f"INSERT INTO {_TARGET} (ags,ars,gen,gf,geom) VALUES (%s,%s,%s,4,"
        "public.ST_Multi(public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326))) "
        "RETURNING id,ags,gf,ars,gen,geom IS NOT NULL,public.ST_IsValid(geom),"
        "public.ST_SRID(geom),public.ST_NDims(geom),public.ST_GeometryType(geom)"
    )
    for ags, ars, name, geometry_json in rows:
        source = {"ags": ags, "ars": ars, "gem_name": name}
        existing_rows = by_ags[ags]
        land_rows = [row for row in existing_rows if row[2] == 4]
        if len(land_rows) > 1:
            raise MunicipalityPreserveError("Multiple existing GF=4 rows make the municipality ambiguous")
        if land_rows:
            _validate_target_row(land_rows[0], source)
            matched += 1
            continue

        cursor.execute(insert_sql, (ags, ars, name, geometry_json))
        inserted_row = cursor.fetchone()
        if inserted_row is None:
            raise MunicipalityPreserveError("The new municipality row was not returned")
        _validate_target_row(inserted_row, source)
        if inserted_row[3] != ars or inserted_row[4] != name:
            raise MunicipalityPreserveError("The inserted municipality properties differ from app:gem")
        inserted += 1

    return {"matched": matched, "inserted": inserted}
