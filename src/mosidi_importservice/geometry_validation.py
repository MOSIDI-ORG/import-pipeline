"""Validate and, where possible, repair staged WFS geometries."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
import json
from typing import Any

from .engine import ImportFailure, Record
from .sources.wfs import WFSFetchError, _validate_lonlat_geometry


class GeometryValidationError(ImportFailure):
    """The geometry validation infrastructure or source record is invalid."""


class UnrepairableGeometry(GeometryValidationError):
    """A structurally valid geometry has irreparable topology."""


@dataclass
class GeometryReport:
    records_read: int = 0
    valid: int = 0
    repaired: int = 0
    repaired_with_collapsed_parts: int = 0
    skipped: int = 0
    complete: bool = False
    unusable_records: list[Record] | None = None


def validate_wfs_geometries(
    records: Iterable[Record], report: GeometryReport, *,
    unusable_geometry_action: str = "error",
    on_record: Callable[[Record], None] | None = None,
) -> Iterator[Record]:
    """Yield supported 2D WGS84 features after topological validation.

    Invalid topologies are repaired with OGR/GEOS MakeValid where possible.
    Only deterministic MakeValid failure may be omitted explicitly. Structural,
    coordinate, parser and infrastructure errors always fail closed.
    A consumer must exhaust this iterator and verify ``report.complete`` before
    publishing any stage or target transaction.
    """
    if (not isinstance(report, GeometryReport) or report.complete or
            unusable_geometry_action not in ("error", "omit") or
            (on_record is not None and not callable(on_record))):
        raise GeometryValidationError("A fresh geometry report is required")
    report.unusable_records = []
    try:
        from osgeo import gdal, ogr
    except ImportError as exc:
        raise GeometryValidationError("GDAL/OGR is required for geometry validation") from exc

    allowed = {"Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon"}
    families = {
        "Point": {"Point", "MultiPoint"}, "MultiPoint": {"Point", "MultiPoint"},
        "LineString": {"LineString", "MultiLineString"}, "MultiLineString": {"LineString", "MultiLineString"},
        "Polygon": {"Polygon", "MultiPolygon"}, "MultiPolygon": {"Polygon", "MultiPolygon"},
    }

    def polygonal_part(collection: Any) -> tuple[Any, bool]:
        """Retain all polygon components and flag collapsed lines/points."""
        polygons = ogr.Geometry(ogr.wkbMultiPolygon)
        dropped = False

        def visit(part: Any) -> None:
            nonlocal dropped
            kind = part.GetGeometryName().upper()
            if kind == "POLYGON":
                polygons.AddGeometry(part)
            elif kind in ("MULTIPOLYGON", "GEOMETRYCOLLECTION"):
                for index in range(part.GetGeometryCount()):
                    visit(part.GetGeometryRef(index))
            elif not part.IsEmpty():
                dropped = True

        visit(collection)
        return polygons, dropped

    gdal.PushErrorHandler("CPLQuietErrorHandler")
    try:
        for record in records:
            report.records_read += 1
            if (not isinstance(record, Record) or not isinstance(record.value, Mapping) or
                    not isinstance(record.value.get("properties"), Mapping)):
                raise GeometryValidationError("Invalid WFS record structure")
            if on_record is not None:
                on_record(record)
            geometry = record.value.get("geometry")
            if not isinstance(geometry, dict) or geometry.get("type") not in allowed:
                raise GeometryValidationError("Missing or unsupported WFS geometry")
            collapsed = False
            try:
                _validate_lonlat_geometry(geometry)
                candidate = ogr.CreateGeometryFromJson(json.dumps(geometry, allow_nan=False))
                if candidate is None or candidate.IsEmpty() or candidate.GetCoordinateDimension() != 2:
                    raise GeometryValidationError("Malformed or empty WFS geometry")
                if candidate.IsValid():
                    result = geometry
                    report.valid += 1
                else:
                    fixed = candidate.MakeValid()
                    if fixed is None or fixed.IsEmpty() or not fixed.IsValid() or fixed.GetCoordinateDimension() != 2:
                        if unusable_geometry_action == "omit":
                            report.skipped += 1
                            report.unusable_records.append(record)
                            continue
                        raise UnrepairableGeometry("WFS geometry topology cannot be repaired")
                    if (fixed.GetGeometryName().upper() == "GEOMETRYCOLLECTION" and
                            geometry.get("type") in ("Polygon", "MultiPolygon")):
                        fixed, collapsed = polygonal_part(fixed)
                        if fixed.IsEmpty() or not fixed.IsValid():
                            if unusable_geometry_action == "omit":
                                report.skipped += 1
                                report.unusable_records.append(record)
                                continue
                            raise UnrepairableGeometry("WFS polygon topology cannot be repaired")
                    result = json.loads(fixed.ExportToJson())
                    if result.get("type") not in families[geometry["type"]]:
                        if unusable_geometry_action == "omit":
                            report.skipped += 1
                            report.unusable_records.append(record)
                            continue
                        raise UnrepairableGeometry("WFS repair produced unusable topology")
                    _validate_lonlat_geometry(result)
                    report.repaired += 1
                    if collapsed:
                        report.repaired_with_collapsed_parts += 1
            except GeometryValidationError:
                raise
            except (WFSFetchError, ValueError, TypeError, json.JSONDecodeError) as exc:
                raise GeometryValidationError("Malformed WFS geometry or coordinates") from exc
            value: dict[str, Any] = dict(record.value)
            value["geometry"] = result
            if collapsed:
                value["geometry_repair"] = {"collapsed_lower_dimension_components": True}
            yield Record(record.key, value)
        report.complete = True
    finally:
        gdal.PopErrorHandler()
