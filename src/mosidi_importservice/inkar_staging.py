"""INKAR-Archiv vollständig prüfen und isoliert für eine spätere Übernahme puffern.

Der Zwischenstand ist noch keine PostgreSQL-Übernahme. Insbesondere fehlen die
Zuordnung zum verbindlichen THB-Zielschema und eine Zieltransaktion.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
import os
from pathlib import Path
from typing import Any

from .key_index import KeyIndex
from .sources.csv_stream import iter_csv_member
from .sources.inkar import normalize_inkar_rows
from .staging import StageResult, stage_records


class INKARStagingError(RuntimeError):
    """Ungültige Konfiguration für den isolierten INKAR-Zwischenstand."""


def stage_inkar_archive(
    source: Mapping[str, Any],
    destination: Path,
    index_path: Path,
    guard: Callable[[], None],
    *,
    raumbezug: str | None = None,
    index_reserve_bytes: int = 1_073_741_824,
    expected_archive_signature: tuple[int, int, int, int, int] | None = None,
    publication_guard: Callable[[], None] | None = None,
) -> StageResult:
    """Lese ZIP64/Deflate64 und erstelle erst nach CRC- und Schlüsselprüfung eine Stage.

    ``guard`` muss auf TOM die zentrale C:-Reserve sowie den verfügbaren Platz
    des Arbeitslaufwerks überwachen. ``destination`` und ``index_path`` müssen
    neu und vom Aufrufer eindeutig gewählt sein. Der Index ist ein separater,
    dem Aufrufer gehörender Zwischenstand und nach Gebrauch gezielt zu räumen.
    ``publication_guard`` läuft nach dem Indexabschluss unmittelbar vor
    Stage-Publikation. Es werden keine Zieldatenbanken verändert.
    """
    if not callable(guard):
        raise INKARStagingError("Ein Platzwächter ist erforderlich.")
    if publication_guard is not None and not callable(publication_guard):
        raise INKARStagingError("Der Publikationswächter ist ungültig.")
    target, index_file = Path(destination), Path(index_path)
    if not target.is_absolute() or not index_file.is_absolute():
        raise INKARStagingError("Stage und Index benötigen absolute Arbeitsdateien.")
    if target.resolve(strict=False) == index_file.resolve(strict=False):
        raise INKARStagingError("Stage und Schlüsselindex benötigen getrennte Dateien.")
    marker = target.with_name(target.name + ".complete.json")
    if target.exists() or marker.exists():
        raise INKARStagingError("Die Stage oder ihr Marker existiert bereits.")
    try:
        archive = Path(source["path"])
        member = source["zip_member"]
    except (KeyError, TypeError):
        raise INKARStagingError("Archivdatei und ZIP-Mitglied sind erforderlich.") from None
    if not archive.is_file() or not isinstance(member, str) or not member:
        raise INKARStagingError("Das INKAR-Archiv oder ZIP-Mitglied ist ungültig.")
    source_config = dict(source)
    if expected_archive_signature is not None:
        if (not isinstance(expected_archive_signature, (tuple, list)) or
                len(expected_archive_signature) != 5 or
                any(isinstance(value, bool) or not isinstance(value, int) or value < 0
                    for value in expected_archive_signature)):
            raise INKARStagingError("Die erwartete Archivsignatur ist ungültig.")
        try:
            with archive.open("rb") as stream:
                info = os.fstat(stream.fileno())
            actual_signature = (info.st_dev, info.st_ino, info.st_size,
                                info.st_mtime_ns, info.st_ctime_ns)
        except Exception:
            raise INKARStagingError("Das INKAR-Archiv ist nicht verfügbar.") from None
        if tuple(expected_archive_signature) != actual_signature:
            raise INKARStagingError("Das INKAR-Archiv stimmt nicht mit der erwarteten Datei überein.")
        source_config["expected_file_signature"] = expected_archive_signature
    guard()
    index = KeyIndex(index_file, reserve_bytes=index_reserve_bytes)
    rows = iter_csv_member(source_config)
    try:
        records = normalize_inkar_rows(rows, raumbezug=raumbezug, key_index=index)

        def finalize() -> None:
            guard()
            index.finish()
            index.close()
            if publication_guard is not None:
                publication_guard()

        return stage_records(records, target, guard, finalize=finalize)
    except BaseException as exc:
        # Den ursprünglichen Fehler erhalten; ein Teilindex ist nicht freigegeben.
        index.__exit__(type(exc), exc, exc.__traceback__)
        raise
    finally:
        rows.close()
