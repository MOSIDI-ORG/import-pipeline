"""Safe per-run identifiers and collision checks for import CLI artifacts."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import re
import uuid
from typing import Any


_RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_PLACEHOLDER = "{run_id}"


class RunPathError(ValueError):
    """A run identifier or artifact path is unsafe or colliding."""


def make_run_id(value: str | None = None) -> str:
    """Validate a requested run ID or generate a unique path-safe one."""
    if value is not None:
        if not isinstance(value, str) or not _RUN_ID.fullmatch(value):
            raise RunPathError("Run ID must contain 1-64 letters, digits, '_' or '-'")
        return value
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"{stamp}_{uuid.uuid4().hex}"


def resolve_run_path(value: str | Path, run_id: str, label: str) -> Path:
    """Resolve only the literal ``{run_id}`` token; require an absolute path."""
    run_id = make_run_id(run_id)
    if not isinstance(value, (str, Path)):
        raise RunPathError(f"{label} path is invalid")
    raw = str(value)
    if _PLACEHOLDER in raw:
        raw = raw.replace(_PLACEHOLDER, run_id)
    if "{" in raw or "}" in raw:
        raise RunPathError(f"{label} path contains an unsupported placeholder")
    path = Path(raw)
    if not path.is_absolute():
        raise RunPathError(f"{label} path must be absolute")
    try:
        # Resolve the parent but retain the final component, so a dangling
        # output symlink cannot be silently turned into its target path.
        return path.parent.resolve(strict=False) / path.name
    except (OSError, RuntimeError):
        raise RunPathError(f"{label} path cannot be resolved") from None


def validate_run_artifacts(
    config_path: Path,
    report_path: Path,
    sources: list[dict[str, Any]],
) -> None:
    """Reject existing outputs and all source/config/report/stage collisions.

    This function performs no writes and creates no directories. Stage
    completion markers are treated as reserved outputs too.
    """
    config = _canonical(config_path, "Configuration")
    report_path = Path(report_path)
    if report_path.exists() or report_path.is_symlink():
        raise RunPathError("Report must be new and its parent directory must exist")
    report = _canonical(report_path, "Report")
    if not report.parent.is_dir():
        raise RunPathError("Report must be new and its parent directory must exist")

    inputs = {config}
    stages: list[Path] = []
    for item in sources:
        if not isinstance(item, dict):
            raise RunPathError("Invalid source configuration")
        source = item.get("source")
        if isinstance(source, dict) and "path" in source:
            inputs.add(_canonical(Path(source["path"]), "Source"))
        if "mapping_file" in item:
            inputs.add(_canonical(Path(item["mapping_file"]), "Mapping"))

        stage_path = Path(item.get("stage_path", ""))
        if not stage_path.is_absolute() or not stage_path.name:
            raise RunPathError("Stage path must be absolute")
        marker_path = stage_path.with_name(stage_path.name + ".complete.json")
        if stage_path.exists() or stage_path.is_symlink() or marker_path.exists() or marker_path.is_symlink():
            raise RunPathError("Stage path or its completion marker already exists")
        stage = _canonical(stage_path, "Stage")
        if not stage.parent.is_dir():
            raise RunPathError("Stage parent directory must exist")
        marker = stage.with_name(stage.name + ".complete.json")
        stages.extend((stage, marker))

    keys = [_path_key(path) for path in stages]
    if len(keys) != len(set(keys)):
        raise RunPathError("Stage paths or completion markers collide")
    outputs = set(keys)
    report_key = _path_key(report)
    if report_key in outputs or report_key in {_path_key(path) for path in inputs}:
        raise RunPathError("Report path collides with a source, configuration, or stage")
    if outputs & {_path_key(path) for path in inputs}:
        raise RunPathError("Stage path collides with a source or configuration")


def _canonical(path: Path, label: str) -> Path:
    if not isinstance(path, Path) or not path.is_absolute():
        raise RunPathError(f"{label} path must be absolute")
    try:
        return path.resolve(strict=False)
    except (OSError, RuntimeError):
        raise RunPathError(f"{label} path cannot be resolved") from None


def _path_key(path: Path) -> str:
    return os.path.normcase(str(path.resolve(strict=False)))
