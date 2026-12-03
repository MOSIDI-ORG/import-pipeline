"""Stage a complete, checked WFS source before any target writes."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .adapters import prepare_wfs_with_report
from .engine import ImportFailure, compare_records
from .geometry_validation import GeometryReport, validate_wfs_geometries
from .staging import StageResult, iter_stage_records, stage_records
from .wfs_mapping import WFSMappingReport, iter_wfs_attributes


@dataclass(frozen=True)
class ValidatedWFSStage:
    stage: StageResult
    geometry: GeometryReport


@dataclass(frozen=True)
class MappedWFSStage:
    stage: StageResult
    mapping: WFSMappingReport


@dataclass(frozen=True)
class WFSStageResult(StageResult):
    metadata_exceptions: tuple[dict[str, Any], ...] = ()


def stage_wfs_source(
    config: Mapping[str, Any], destination: Path, guard: Callable[[], None], *,
    allow_metadata_exceptions: bool = False,
    omit_invalid_geometry: bool = False,
) -> WFSStageResult:
    """Fetch and validate the complete source, then publish an immutable stage.

    This intermediate preserves each feature's attributes and normalized
    geometry. An explicitly omitted invalid geometry remains as a null
    geometry on the identified feature for later reporting. Topological repair,
    target-model mapping and database writes are later processing steps and are
    not asserted by a completed stage.
    """
    if not callable(guard):
        raise ImportFailure("A disk-space guard is required")
    guard()
    prepared, metadata_exceptions = prepare_wfs_with_report(
        config, omit_invalid_geometry=omit_invalid_geometry)
    if metadata_exceptions and not allow_metadata_exceptions:
        raise ImportFailure("A WFS metadata exception cannot be published to a reusable stage without a persistent verified report")
    # The source adapter verifies completeness; also reject duplicate record
    # keys and values that cannot be represented in the staging format.
    compare_records([], prepared.records)
    staged = stage_records(iter(prepared.records), Path(destination), guard, finalize=guard,
                           wfs_metadata_exceptions=metadata_exceptions)
    return WFSStageResult(staged.destination, staged.marker, staged.records,
                          staged.compressed_bytes, staged.sha256, metadata_exceptions)


def stage_validated_wfs(source: Path, destination: Path, guard: Callable[[], None]) -> ValidatedWFSStage:
    """Read a completed source stage and publish only valid/repaired features."""
    if not callable(guard):
        raise ImportFailure("A disk-space guard is required")
    report = GeometryReport()
    original = iter_stage_records(Path(source), guard)
    validated = validate_wfs_geometries(original, report)

    def finalize() -> None:
        if not report.complete:
            raise ImportFailure("The WFS geometry check was not completed")
        guard()

    try:
        result = stage_records(validated, Path(destination), guard, finalize=finalize)
        return ValidatedWFSStage(result, report)
    finally:
        validated.close()
        original.close()


def stage_wfs_attributes(
    source: Path, destination: Path, config: Mapping[str, Any], guard: Callable[[], None],
) -> MappedWFSStage:
    """Publish explicitly mapped attributes only after the feature stage verifies.

    The caller is responsible for supplying the correct geometry-validated stage
    and for separately checking geographic references and writing target data.
    """
    if not callable(guard):
        raise ImportFailure("A disk-space guard is required")
    report = WFSMappingReport()
    original = iter_stage_records(Path(source), guard)
    mapped = iter_wfs_attributes(original, config, report)

    def finalize() -> None:
        if not report.complete:
            raise ImportFailure("The WFS attribute mapping was not completed")
        guard()

    try:
        return MappedWFSStage(stage_records(mapped, Path(destination), guard, finalize=finalize), report)
    finally:
        mapped.close()
        original.close()
