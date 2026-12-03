"""Validate a completed BORIS join stage into the common WFS feature stage.

This is a local preparation step only. It does not fetch BORIS or map zones to
the MOSIDI target geography.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
import json
import os
import re

from ..engine import ImportFailure, Record
from ..geometry_validation import GeometryReport, validate_wfs_geometries
from ..staging import StageResult, _destination, _marker_path, iter_stage_records, stage_records


_IDENTIFIER = re.compile(r"[A-Za-z0-9_.-]{1,200}\Z")
_AREA_ID = re.compile(r"urn:adv:oid:([A-Za-z0-9_.-]{1,200})\Z")
_MAX_FEATURES = 150_000
PREVIEW_FIELD = "_boris_preview_only"


def preview_marker(path: Path) -> Path:
    return path.with_name(path.name + ".boris-preview-only.json")


def _boris_features(records: Iterator[Record]) -> Iterator[Record]:
    seen: set[str] = set()
    for record in records:
        value = record.value
        if (not isinstance(record.key, str) or _IDENTIFIER.fullmatch(record.key) is None or
                record.key in seen or len(seen) >= _MAX_FEATURES or not isinstance(value, Mapping) or
                set(value) != {"type", "id", "geometry", "properties"} or
                value.get("type") != "Feature" or value.get("id") != record.key):
            raise ImportFailure("Completed BORIS stage contains an invalid joined feature")
        seen.add(record.key)
        properties = value.get("properties")
        geometry = value.get("geometry")
        if (not isinstance(properties, Mapping) or not isinstance(geometry, Mapping) or
                geometry.get("type") not in ("Polygon", "MultiPolygon")):
            raise ImportFailure("Completed BORIS feature lacks properties or polygon geometry")
        reference = properties.get("gehoertZu")
        if isinstance(reference, Mapping):
            reference = reference.get("href")
        match = _AREA_ID.fullmatch(reference) if isinstance(reference, str) else None
        normalized = match.group(1) if match else (
            reference if isinstance(reference, str) and _IDENTIFIER.fullmatch(reference) else None
        )
        area_id = properties.get("boris_area_id")
        if normalized is None or not isinstance(area_id, str) or normalized != area_id:
            raise ImportFailure("BORIS fact-to-area reference is inconsistent")
        yield Record(record.key, {"properties": dict(properties), "geometry": dict(geometry),
                                  PREVIEW_FIELD: True})


def stage_boris_joined(
    source: Path, destination: Path, guard: Callable[[], None],
) -> tuple[StageResult, GeometryReport]:
    """Read a fully marked joined BORIS stage and publish WFS-shaped features.

    The source marker/hash is verified by ``iter_stage_records`` before records
    are yielded. That proves local artifact integrity, not completeness of the
    upstream WFS scope. The destination is immutable and only appears with a
    completion marker after the whole stream and geometry validation succeed.
    """
    source, destination = _destination(Path(source)), _destination(Path(destination))
    if (not source.is_absolute() or not destination.is_absolute() or
            source.resolve(strict=False) == destination.resolve(strict=False) or
            not source.parent.is_dir() or not destination.parent.is_dir()):
        raise ImportFailure("BORIS source and destination must be distinct absolute project paths")
    if (source.with_name(source.name + ".complete.json") == destination or
            destination.with_name(destination.name + ".complete.json") == source):
        raise ImportFailure("BORIS source and destination artifacts collide")
    if preview_marker(source).exists() or preview_marker(source).is_symlink():
        raise ImportFailure("A BORIS preview cannot establish source completeness")
    preview = preview_marker(destination)
    if preview in (source, _marker_path(source), destination, _marker_path(destination)):
        raise ImportFailure("BORIS preview marker collides with an input artifact")
    if any(path.exists() or path.is_symlink() for path in (destination, _marker_path(destination))):
        raise ImportFailure("BORIS preview destination or completion marker already exists")
    if not callable(guard):
        raise ImportFailure("A BORIS staging guard is required")
    guard()
    try:
        with preview.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump({"format": "mosidi-boris-preview-v1", "source_scope_completeness": "not_reverified",
                       "database_import_allowed": False}, stream, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
    except FileExistsError:
        raise ImportFailure("BORIS preview marker already exists") from None
    original = iter_stage_records(source, guard)
    features = _boris_features(original)
    report = GeometryReport()
    validated = validate_wfs_geometries(features, report, unusable_geometry_action="error")

    def finalize() -> None:
        if not report.complete:
            raise ImportFailure("BORIS geometry validation did not complete")
        guard()

    try:
        result = stage_records(validated, destination, guard, finalize=finalize)
        return result, report
    except BaseException:
        if not destination.exists() and not _marker_path(destination).exists():
            try:
                preview.unlink(missing_ok=True)
            except OSError:
                pass
        raise
    finally:
        validated.close()
        features.close()
        original.close()
