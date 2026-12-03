"""Read-only candidate comparison against the existing MOSIDI municipality table."""
from __future__ import annotations
import json
import math
import re
from pathlib import Path
from typing import Any, Callable

from .wfs_preparation import PreparedWFSGeometryOnly, prepare_wfs_geometry_only

_TABLE = 'public."Gemeindeebene"'
_AGS = re.compile(r"[0-9]{8}\Z")
_SOURCE = re.compile(r"geometry-only:[A-Za-z0-9][A-Za-z0-9._-]{0,179}\Z")

class WFSCompareError(RuntimeError):
    """Non-sensitive target comparison error."""


def prepare_comparison_stage(stage: Path, source_id: str, guard: Callable[[], None]) -> PreparedWFSGeometryOnly:
    if not isinstance(stage, Path) or not stage.is_absolute() or not callable(guard):
        raise WFSCompareError("absolute stage and active resource guard are required")
    if not _SOURCE.fullmatch(source_id):
        raise WFSCompareError("source id must use the reserved geometry-only namespace")
    marker = stage.with_name(stage.name + ".complete.json")
    if (not stage.is_file() or stage.is_symlink() or not marker.is_file() or marker.is_symlink()):
        raise WFSCompareError("completed regular stage and marker are required")
    guard()
    prepared = prepare_wfs_geometry_only(stage, source_id=source_id, key_fields=("ags",), guard=guard)
    if prepared.scope_complete is not False or not prepared.features or prepared.geometry.complete is not True:
        raise WFSCompareError("requires a complete local stage with explicitly incomplete source scope")
    return prepared


def _identity(connection: Any, expected: dict[str, Any], cur: Any) -> None:
    info = getattr(connection, "info", None)
    client = tuple(str(getattr(info, k, "")) for k in ("dbname", "host", "port", "user"))
    wanted = (expected["database"], expected["client_host"], str(expected["port"]), expected["role"])
    if (client != wanted or not expected["cluster_name"].startswith("mosidi-test-") or
            isinstance(expected["port"], bool) or not 1 <= expected["port"] <= 65535 or
            not all(isinstance(expected[k], str) and expected[k] for k in
                    ("database", "client_host", "role", "server_address", "cluster_name"))):
        raise WFSCompareError("client identity or isolated test-cluster label mismatch")
    cur.execute("SELECT current_database(), host(inet_server_addr()), inet_server_port(), current_setting('cluster_name', true)")
    row = cur.fetchone()
    if row != (expected["database"], expected["server_address"], expected["port"], expected["cluster_name"]):
        raise WFSCompareError("server identity mismatch")


def compare_prepared(connection: Any, prepared: PreparedWFSGeometryOnly, *, guard: Callable[[], None],
                     database: str, client_host: str, port: int, role: str,
                     server_address: str, cluster_name: str,
                     area_srid: int | None = None) -> dict[str, Any]:
    expected = {"database": database, "client_host": client_host, "port": port,
                "role": role, "server_address": server_address, "cluster_name": cluster_name}
    if not callable(guard) or not isinstance(prepared, PreparedWFSGeometryOnly):
        raise WFSCompareError("validated stage and active resource guard are required")
    if area_srid is not None and (isinstance(area_srid, bool) or not isinstance(area_srid, int) or
                                  area_srid not in (25832, 25833)):
        raise WFSCompareError("area comparison requires EPSG:25832 or EPSG:25833")
    guard()
    items = []
    with connection.transaction():
        with connection.cursor() as cur:
            # All target rows and optional area metrics must describe one snapshot.
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            _identity(connection, expected, cur)
            cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s",
                        ("public", "Gemeindeebene"))
            columns = {r[0] for r in cur.fetchall()}
            if not {"ags", "gf", "geom"} <= columns:
                return {"status": "schema_missing_or_incomplete", "required_columns": ["ags", "gf", "geom"],
                        "found_columns": sorted(columns), "items": [], "source_scope_complete": False,
                        "writes_performed": False}
            seen: set[str] = set()
            for feature in prepared.features:
                guard()
                value = feature.value
                props = value.get("properties") if isinstance(value, dict) else None
                geometry = value.get("geometry") if isinstance(value, dict) else None
                ags = props.get("ags") if isinstance(props, dict) else None
                if not isinstance(ags, str) or not _AGS.fullmatch(ags) or ags in seen or not isinstance(geometry, dict):
                    raise WFSCompareError("validated stage contains invalid or duplicate AGS/geometry")
                seen.add(ags)
                geojson = json.dumps(geometry, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                cur.execute(
                    f"SELECT ags, gf, geom IS NULL, public.ST_SRID(geom), public.ST_NDims(geom), public.ST_IsEmpty(geom), "
                    f"public.ST_IsValid(geom), CASE WHEN geom IS NOT NULL AND NOT public.ST_IsEmpty(geom) "
                    f"AND public.ST_SRID(geom)=4326 AND public.ST_NDims(geom)=2 AND public.ST_IsValid(geom) "
                    f"THEN public.ST_Equals(geom,public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326)) ELSE NULL END "
                    f"FROM {_TABLE} WHERE ags=%s", (geojson, ags))
                rows = cur.fetchall()
                land = [r for r in rows if r[1] == 4]
                other = [r for r in rows if r[1] != 4]
                if not land:
                    presence, geom_status = "missing_land_match", "not_compared"
                    semantics = "other_or_null_gf_rows_present" if other else "no_target_rows"
                elif len(land) > 1:
                    presence, geom_status, semantics = "ambiguous_land_match", "not_compared", "duplicate_gf4_rows"
                else:
                    row = land[0]
                    presence = "unique_land_match"
                    semantics = "other_or_null_gf_rows_present" if other else "gf4_only"
                    if row[2]: geom_status = "null_geometry"
                    elif row[5] is True: geom_status = "empty_geometry"
                    elif row[3] != 4326: geom_status = "wrong_srid"
                    elif row[4] != 2: geom_status = "wrong_dimension"
                    elif row[6] is not True: geom_status = "invalid_geometry"
                    else: geom_status = "same" if row[7] is True else "different" if row[7] is False else "not_compared"
                item = {"ags": ags, "presence": presence, "geometry": geom_status,
                        "land_row_count": len(land), "other_row_count": len(other), "semantics": semantics}
                if area_srid is not None:
                    item["area_comparison"] = None
                    if geom_status in ("same", "different"):
                        guard()
                        cur.execute(
                            f"WITH pair AS MATERIALIZED (SELECT geom a, "
                            f"public.ST_SetSRID(public.ST_GeomFromGeoJSON(%s),4326) b "
                            f"FROM {_TABLE} WHERE ags=%s AND gf=4), "
                            f"projected AS MATERIALIZED (SELECT public.ST_Transform(a,%s) x, "
                            f"public.ST_Transform(b,%s) y FROM pair WHERE public.ST_IsValid(a) "
                            f"AND public.ST_IsValid(b) AND NOT public.ST_IsEmpty(a) AND NOT public.ST_IsEmpty(b)) "
                            f"SELECT public.ST_Area(x),public.ST_Area(y),"
                            f"public.ST_Area(public.ST_SymDifference(x,y)) FROM projected",
                            (geojson, ags, area_srid, area_srid))
                        measured = cur.fetchall()
                        if len(measured) != 1 or len(measured[0]) != 3:
                            raise WFSCompareError("area comparison returned an ambiguous result")
                        try:
                            if any(isinstance(v, bool) for v in measured[0]):
                                raise ValueError
                            area_a, area_b, difference = (float(v) for v in measured[0])
                        except (TypeError, ValueError, OverflowError):
                            raise WFSCompareError("area comparison returned invalid values") from None
                        union = (area_a + area_b + difference) / 2
                        if (not all(math.isfinite(v) for v in (area_a, area_b, difference, union)) or
                                min(area_a, area_b) <= 0 or difference < 0 or
                                union <= 0 or difference > union * (1 + 1e-9)):
                            raise WFSCompareError("area comparison returned invalid values")
                        item["area_comparison"] = {
                            "srid": area_srid,
                            "symmetric_difference_m2": difference,
                            "union_area_m2": union,
                            "symmetric_difference_percent": 100 * difference / union,
                        }
                items.append(item)
    counts = {key: sum(i["presence"] == key for i in items) for key in
              ("unique_land_match", "missing_land_match", "ambiguous_land_match")}
    result = {"status": "success", "table": "public.Gemeindeebene", "items": items,
            "counts": counts, "source_id": prepared.source_id, "stage_sha256": prepared.stage_sha256,
            "stage_records": prepared.stage_records, "source_scope_complete": False, "writes_performed": False}
    if area_srid is not None:
        measured = [item["area_comparison"] for item in items if item["area_comparison"] is not None]
        result["area_comparison"] = {"srid": area_srid, "measured": len(measured),
                                     "not_comparable": len(items) - len(measured)}
    return result
