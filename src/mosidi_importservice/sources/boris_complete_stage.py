"""Persist a fully fetched BORIS partition result as an immutable source stage.

This writes local source data only. It performs no WFS request and no database
operation. The result must come directly from a successful
``fetch_boris_partitioned`` call in the same run. BORIS is read in multiple
requests and does not provide an atomic snapshot; that limitation is recorded
in the companion report and is never represented as a single-time snapshot.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re

from ..engine import ImportFailure, Record
from ..geometry_validation import GeometryReport, validate_wfs_geometries
from ..staging import StageResult, _destination, _marker_path, stage_records
from .boris import BorisJoinResult
from .boris_partition import (
    AREA_TYPE,
    BORIS_WFS_URL,
    FACT_TYPE,
    BorisPartitionResult,
)


_IDENTIFIER = re.compile(r"[A-Za-z0-9_.-]{1,200}\Z")
_AREA_URN = re.compile(r"urn:adv:oid:([A-Za-z0-9_.-]{1,200})\Z")
_MAX_FEATURES = 150_000


@dataclass(frozen=True)
class BorisCompleteStageResult:
    """Published source stage and the report required to interpret it."""

    stage: StageResult
    source_report: Path
    geometry: GeometryReport


def _fail(message: str) -> None:
    raise ImportFailure(message)


def _validate_partition(result: BorisPartitionResult) -> None:
    if not isinstance(result, BorisPartitionResult):
        _fail("A completed BORIS partition result is required")
    if result.atomic_snapshot is not False:
        _fail("BORIS partition result must declare a non-atomic source")
    join = result.join
    if not isinstance(join, BorisJoinResult):
        _fail("BORIS partition result lacks a validated join")
    counts = (result.number_matched_facts, result.number_matched_areas,
              result.number_referenced_areas,
              join.fact_count, join.geometry_count)
    if any(isinstance(value, bool) or not isinstance(value, int) or value < 1
           for value in counts):
        _fail("BORIS partition totals are invalid")
    features = join.features
    if not isinstance(features, tuple) or len(features) != result.number_matched_facts:
        _fail("BORIS fact count does not match the complete join")
    if (result.number_referenced_areas > result.number_matched_areas or
            join.fact_count != result.number_matched_facts or
            join.geometry_count != result.number_referenced_areas):
        _fail("BORIS join counts do not match global and referenced totals")
    if (not isinstance(result.warnings, tuple) or
            any(not isinstance(item, str) or not item.strip()
                for item in result.warnings)):
        _fail("BORIS partition warnings are invalid")
    unused = join.unused_geometry_ids
    if (not isinstance(unused, tuple) or
            any(not isinstance(item, str) or not item.strip() for item in unused) or
            len(set(unused)) != len(unused)):
        _fail("BORIS unused geometry report is invalid")
    if unused:
        _fail("BORIS partition contains unjoined area geometries")
    if len(features) > _MAX_FEATURES:
        _fail("BORIS partition exceeds the complete-stage feature limit")

    # Validate the immutable result envelope before staging. Feature contents
    # are checked again while streaming so a statewide result is not copied in
    # memory a second time.


def _records(result: BorisPartitionResult) -> Iterator[Record]:
    seen: set[str] = set()
    for feature in result.join.features:
        if (not isinstance(feature, Mapping) or
                set(feature) != {"type", "id", "geometry", "properties"} or
                feature.get("type") != "Feature"):
            _fail("BORIS join contains an invalid feature")
        feature_id = feature.get("id")
        if (not isinstance(feature_id, str) or
                _IDENTIFIER.fullmatch(feature_id) is None or feature_id in seen):
            _fail("BORIS join contains a missing or duplicate fact identifier")
        seen.add(feature_id)
        geometry = feature.get("geometry")
        properties = feature.get("properties")
        if (not isinstance(geometry, Mapping) or
                geometry.get("type") not in ("Polygon", "MultiPolygon") or
                not geometry.get("coordinates") or
                not isinstance(properties, Mapping)):
            _fail("BORIS joined feature lacks real polygon geometry or attributes")
        reference = properties.get("gehoertZu")
        if isinstance(reference, Mapping):
            reference = reference.get("href")
        match = _AREA_URN.fullmatch(reference) if isinstance(reference, str) else None
        area_id = match.group(1) if match else reference
        if (not isinstance(area_id, str) or _IDENTIFIER.fullmatch(area_id) is None or
                properties.get("boris_area_id") != area_id or
                not isinstance(properties.get("boris_area"), Mapping)):
            _fail("BORIS fact-to-area join metadata is inconsistent")
        if "_boris_preview_only" in properties:
            _fail("BORIS preview data cannot be published as a complete stage")
        # Preserve source properties verbatim, including multi-valued Gemeinde
        # assignments. The join-added area namespace keeps original area
        # attributes alongside the referenced polygon; no averaging is done.
        normalized = {
            "type": "Feature",
            "id": feature_id,
            "geometry": dict(geometry),
            "properties": dict(properties),
        }
        yield Record(feature_id, normalized)


def _source_report(result: BorisPartitionResult,
                   stage: StageResult,
                   geometry: GeometryReport) -> dict:
    return {
        "format": "mosidi-boris-complete-source-stage-v1",
        "complete": True,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source": {
            "endpoint": BORIS_WFS_URL,
            "fact_type": FACT_TYPE,
            "area_type": AREA_TYPE,
            "fact_area_join": "BR_Bodenrichtwert.gehoertZu -> BR_BodenrichtwertFlaeche.id",
            "number_matched_facts": result.number_matched_facts,
            "number_matched_areas": result.number_matched_areas,
            "number_referenced_areas": result.number_referenced_areas,
            "number_unreferenced_areas": result.number_matched_areas - result.number_referenced_areas,
            "unreferenced_area_contents_loaded": False,
            "atomic_snapshot": False,
            "snapshot_note": "Partitionierter Mehrfachabruf; kein atomarer WFS-Snapshot.",
            "warnings": list(result.warnings),
        },
        "preservation": {
            "fact_attributes": "all source properties retained",
            "area_attributes": "all source properties retained under properties.boris_area",
            "gemeinde_assignments": "original values retained, including multiple assignments",
            "aggregation": "none",
        },
        "validation": {
            "facts_staged": stage.records,
            "unused_area_count": len(result.join.unused_geometry_ids),
            "geometry_records_read": geometry.records_read,
            "geometry_valid": geometry.valid,
            "geometry_repaired": geometry.repaired,
            "geometry_repaired_with_collapsed_parts": geometry.repaired_with_collapsed_parts,
            "geometry_complete": geometry.complete,
            "stage_sha256": stage.sha256,
            "stage_compressed_bytes": stage.compressed_bytes,
        },
    }


def _write_report(path: Path, report: Mapping[str, object]) -> None:
    created = False
    try:
        with path.open("x", encoding="utf-8", newline="\n") as stream:
            created = True
            json.dump(report, stream, ensure_ascii=False, allow_nan=False,
                      sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
    except Exception as exc:
        if created:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass
        raise ImportFailure("BORIS source report could not be written") from exc


def stage_boris_complete(
    result: BorisPartitionResult,
    destination: Path,
    guard: Callable[[], None],
) -> BorisCompleteStageResult:
    """Write a complete joined BORIS stage from one successful fetch result.

    Pass the ``BorisPartitionResult`` returned directly by
    ``fetch_boris_partitioned`` in the same process/run. This function never
    fetches, imports to a database, or accepts the preview stage as input. A
    destination is published only after every fact and geometry has passed the
    geometry validator; a companion report records counts, source types and the
    non-atomic retrieval semantics.
    """
    _validate_partition(result)
    target = _destination(Path(destination))
    if not callable(guard):
        _fail("A BORIS staging guard callback is required")
    marker = _marker_path(target)
    report_path = target.with_name(target.name + ".boris-source-report.json")
    if any(path.exists() or path.is_symlink()
           for path in (target, marker, report_path)):
        _fail("BORIS complete-stage destination or report already exists")

    geometry = GeometryReport()
    validated = validate_wfs_geometries(
        _records(result), geometry, unusable_geometry_action="error",
    )

    def finalize() -> None:
        if (not geometry.complete or geometry.records_read != result.number_matched_facts or
                geometry.valid + geometry.repaired != result.number_matched_facts or
                geometry.skipped):
            _fail("BORIS geometry validation did not complete for every fact")
        if result.number_matched_facts != result.join.fact_count:
            _fail("BORIS complete-stage fact total changed during staging")
        guard()

    stage: StageResult | None = None
    report_created = False
    try:
        stage = stage_records(validated, target, guard, finalize=finalize)
        guard()
        _write_report(report_path, _source_report(result, stage, geometry))
        report_created = True
        return BorisCompleteStageResult(stage, report_path, geometry)
    except BaseException:
        if report_created:
            try:
                report_path.unlink(missing_ok=True)
            except OSError:
                pass
        if stage is not None:
            for path in (stage.destination, stage.marker):
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
        raise
    finally:
        close = getattr(validated, "close", None)
        if callable(close):
            close()
