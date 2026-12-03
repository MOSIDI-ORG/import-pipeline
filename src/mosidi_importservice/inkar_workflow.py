"""Lesender INKAR-Abruf mit vollständiger Prüfung vor einer späteren Übernahme."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .download import download_https_archive
from .inkar_staging import stage_inkar_archive
from .staging import StageResult


@dataclass(frozen=True)
class INKARWorkflowResult:
    archive: Path
    archive_bytes: int
    stage: StageResult
    index: Path


def stage_inkar_from_https(
    url: str,
    archive: Path,
    member: str,
    destination: Path,
    index_path: Path,
    *,
    max_archive_bytes: int,
    download_guard: Callable[[int], None],
    stage_guard: Callable[[], None],
    raumbezug: str | None = None,
    expected_sha256: str | None = None,
    index_reserve_bytes: int = 1_073_741_824,
) -> INKARWorkflowResult:
    """Lade ein neues Archiv und prüfe es vollständig in einer getrennten Stage.

    Die beiden Guards müssen die tatsächlichen Host- und Laufwerksreserven
    durchsetzen. Archiv und Index bleiben bis zur gezielten Bereinigung durch
    den Aufrufer erhalten. Zieltabellen werden hier nicht gelesen oder verändert.
    """
    count = download_https_archive(
        url, archive, max_bytes=max_archive_bytes, guard=download_guard,
        expected_sha256=expected_sha256,
    )
    result = stage_inkar_archive(
        {"path": archive, "zip_member": member, "delimiter": ";", "encoding": "utf-8"},
        destination, index_path, stage_guard, raumbezug=raumbezug,
        index_reserve_bytes=index_reserve_bytes,
    )
    return INKARWorkflowResult(Path(archive), count, result, Path(index_path))
