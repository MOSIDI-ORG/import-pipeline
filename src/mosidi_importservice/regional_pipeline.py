"""Stage complete regional-statistics sources and import them independently."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic
from typing import Any

from .engine import ImportFailure, PreparedSource, ReportWriteFailure, SourcePlan, SourceStore, run_sources, validate_report_destination, write_report
from .regional_staging import stage_regional_archive
from .staging import iter_stage_records


def run_regional_sources(
    plans: Sequence[Mapping[str, Any]], store: SourceStore, guard: Callable[[], None],
    *, report_destination: Path | None = None,
) -> dict[str, Any]:
    """Validate every source before its transaction and report failures separately.

    Each plan supplies an explicit ``id``, local ZIP ``source`` configuration,
    ``mapping`` and a new absolute ``stage_path``.  No production credentials
    or source URLs are written to the report.  This first implementation is
    bounded in memory by the mapping configuration; it is not an INKAR bulk
    streaming implementation.
    """
    if not callable(guard) or not isinstance(plans, Sequence) or not plans:
        raise ImportFailure("At least one regional source and a disk guard are required")
    ids = [plan.get("id") if isinstance(plan, Mapping) else None for plan in plans]
    if (any(not isinstance(source_id, str) or not source_id.strip() or "://" in source_id for source_id in ids)
            or len(set(ids)) != len(ids)):
        raise ImportFailure("Regional source identifiers must be unique non-empty names")
    if report_destination is not None:
        reserved = []
        for plan in plans:
            if isinstance(plan, Mapping) and isinstance(plan.get("stage_path"), (str, Path)):
                stage_path = Path(plan["stage_path"])
                if stage_path.name:
                    reserved.extend((stage_path, stage_path.with_name(stage_path.name + ".complete.json")))
        report_destination = validate_report_destination(Path(report_destination), reserved)

    started = datetime.now(timezone.utc).isoformat()
    start_clock = monotonic()
    results: list[dict[str, Any]] = []
    for plan, source_id in zip(plans, ids):
        clock = monotonic()
        try:
            source, mapping, stage_path = plan["source"], plan["mapping"], Path(plan["stage_path"])
            if not isinstance(source, Mapping) or not isinstance(mapping, Mapping) or mapping.get("source_id") != source_id:
                raise ImportFailure("Source configuration and mapping must identify the same source")
            staged = stage_regional_archive(source, mapping, stage_path, guard)
            # A complete read and integrity recheck precede the target transaction.
            records = tuple(iter_stage_records(staged.stage.destination, guard))
            warnings = [f"{name}: {count}" for name, count in sorted(staged.mapping.warnings.items())]
            skipped_keys = tuple(sorted(staged.mapping.skipped_keys))
            prepared = PreparedSource(
                records, warnings, skipped_value_keys=skipped_keys,
                skipped_value_action=staged.mapping.skipped_value_action,
            )
            result = run_sources([SourcePlan(source_id, lambda: prepared)], store)
            row = dict(result["sources"][0])
            row["duration_seconds"] = round(monotonic() - clock, 3)
            row["input_rows"] = staged.mapping.rows_read
            row["filtered_rows"] = staged.mapping.rows_filtered
            row["skipped_rows"] = staged.mapping.rows_skipped
            row["quality_counts"] = dict(staged.mapping.quality_counts)
            row["geography_mapped"] = staged.mapping.geography_mapped
            row["skipped_value_action"] = staged.mapping.skipped_value_action
            for name in ("skipped_value_deleted", "source_absent_deleted"):
                if row.get(name) is None:
                    row.pop(name, None)
            results.append(row)
        except Exception as exc:
            # Parser/configuration exceptions may carry local paths or URLs.
            # Known ImportFailure messages are deliberately limited to our own
            # non-sensitive text; other exceptions expose only the class name.
            detail = str(exc) if isinstance(exc, ImportFailure) else type(exc).__name__
            results.append({"source_id": source_id, "status": "error", "duration_seconds": round(monotonic() - clock, 3),
                            "added": None, "changed": None, "deleted": None, "warnings": [], "error": detail})

    report = {"started_at": started, "duration_seconds": round(monotonic() - start_clock, 3), "sources": results}
    if report_destination is not None:
        try:
            write_report(report, Path(report_destination))
        except Exception:
            raise ReportWriteFailure(report) from None
    return report
