"""Run the agreed BORIS dataset through the normal combined import."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from .engine import ImportFailure
from .sources.boris_complete_stage import stage_boris_complete
from .sources.boris_partition import BorisFetchError, fetch_boris_partitioned
from .sources.boris_public_store import SOURCE_ID, import_boris_complete_stage


def run_boris_source(connection: Any, plan: Mapping[str, Any],
                     guard: Callable[[], None]) -> dict[str, Any]:
    """Fetch, join and atomically import one complete BORIS source run."""
    if plan.get("id") != SOURCE_ID or not callable(guard):
        raise ImportFailure("The configured BORIS source is invalid")
    stage_path = Path(plan["stage_path"])
    guard()
    try:
        source = fetch_boris_partitioned()
    except BorisFetchError as exc:
        # BorisFetchError messages are adapter-owned safe diagnostics; converting
        # here lets the combined source report retain them without raw exceptions.
        raise ImportFailure(f"BORIS retrieval failed: {exc}") from exc
    stage = stage_boris_complete(source, stage_path, guard)
    del source
    result = import_boris_complete_stage(connection, stage.stage.destination, guard)
    if result.source_id != SOURCE_ID or result.atomic_snapshot is not False:
        raise ImportFailure("The BORIS source result is inconsistent")
    return {
        "source_id": SOURCE_ID,
        "status": "success",
        "added": result.added,
        "changed": result.changed,
        "deleted": result.deleted,
        "warnings": list(result.warnings),
        "error": None,
        "input_rows": result.facts_written,
        "areas_referenced": result.areas_referenced,
        "atomic_snapshot": False,
        "stage_sha256": result.stage_sha256,
        "target_table": result.table,
    }
