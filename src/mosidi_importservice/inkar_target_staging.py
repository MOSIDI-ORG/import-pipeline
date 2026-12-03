"""Stage explicitly mapped INKAR attributes without loading them all in memory."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .engine import ImportFailure
from .inkar_mapping import INKARMappingReport, iter_inkar_attributes
from .staging import StageResult, iter_stage_records, stage_records


@dataclass(frozen=True)
class INKARTargetStage:
    stage: StageResult
    mapping: INKARMappingReport


def stage_inkar_attributes(
    source: Path, destination: Path, config: Mapping[str, Any], guard: Callable[[], None],
) -> INKARTargetStage:
    """Publish only a fully verified mapping of a completed INKAR source stage.

    This is an isolated intermediate, not a target import. The consumer must
    verify target identity uniqueness and safe migration of existing source rows.
    """
    if not callable(guard):
        raise ImportFailure("A disk-space guard is required")
    report = INKARMappingReport()
    raw = iter_stage_records(Path(source), guard)
    mapped = iter_inkar_attributes(raw, config, report)

    def finalize() -> None:
        if not report.complete:
            raise ImportFailure("The INKAR target mapping did not complete")
        guard()

    try:
        return INKARTargetStage(stage_records(mapped, Path(destination), guard, finalize=finalize), report)
    finally:
        mapped.close()
        raw.close()
