"""Validate and stage one configured regional-statistics ZIP source."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .regional_mapping import MappingReport, RegionalMappingError, iter_regional_records
from .sources.standard_zip_csv import iter_standard_zip_csv
from .staging import StageResult, stage_records


@dataclass(frozen=True)
class RegionalStageResult:
    stage: StageResult
    mapping: MappingReport


def stage_regional_archive(
    source: Mapping[str, Any], mapping: Mapping[str, Any], destination: Path,
    guard: Callable[[], None],
) -> RegionalStageResult:
    """Publish a stage only after full ZIP, CSV, mapping and payload checks.

    The stage is an internal intermediate, not a database import.  ``guard`` is
    responsible for checking host disk reserves during the complete operation.
    """
    if not callable(guard):
        raise RegionalMappingError("A disk-space guard is required")
    report = MappingReport()
    rows = iter_standard_zip_csv(source)
    records = iter_regional_records(rows, mapping, report)

    def finalize() -> None:
        if not report.complete:
            raise RegionalMappingError("The regional source was not fully validated")
        guard()

    try:
        result = stage_records(records, Path(destination), guard, finalize=finalize)
        return RegionalStageResult(result, report)
    finally:
        records.close()
        rows.close()
