"""Generic source records, comparison, reporting, and store protocol.

``SourceStore`` defines the contract used by source pipelines; the PostgreSQL
implementation lives in :mod:`postgres_store`. MOSIDI-specific target mapping
and geometry handling live in their respective pipeline modules.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
from time import monotonic
from typing import Any, ContextManager, Protocol
import os


class ImportFailure(Exception):
    """Ein für den Bericht bestimmter Fehler ohne Zugangsdaten oder Quell-URL."""


class ReportWriteFailure(ImportFailure):
    """The source transactions ended but their report could not be persisted."""

    def __init__(self, report: Mapping[str, Any]) -> None:
        super().__init__("Der Lauf wurde ausgeführt, aber der Bericht konnte nicht gespeichert werden.")
        self.report = report


@dataclass(frozen=True)
class Record:
    key: str
    value: Mapping[str, Any]


@dataclass(frozen=True)
class PreparedSource:
    """Vollständig abgerufene und normalisierte Quelle vor dem Datenbankschritt."""

    records: Sequence[Record]
    warnings: Sequence[str] = ()
    preserve_keys: Sequence[str] = ()
    skipped_value_keys: Sequence[str] = ()
    skipped_value_action: str | None = None


@dataclass(frozen=True)
class SourcePlan:
    source_id: str
    prepare: Callable[[], PreparedSource]
    allow_empty: bool = False


class SourceStore(Protocol):
    def transaction(self, source_id: str) -> ContextManager[None]:
        """Exklusive Quellsperre und Transaktion; Fehler müssen zurückrollen."""
        ...

    def read_source(self, source_id: str) -> Sequence[Record]:
        ...

    def replace_source(self, source_id: str, records: Sequence[Record]) -> None:
        """Nur Attribute dieser Quelle ersetzen; geteilte Geometrien erhalten."""
        ...


@dataclass(frozen=True)
class ChangeCounts:
    added: int
    changed: int
    deleted: int


@dataclass
class SourceResult:
    source_id: str
    status: str
    duration_seconds: float
    added: int | None = None
    changed: int | None = None
    deleted: int | None = None
    preserved: int | None = None
    skipped_value_action: str | None = None
    skipped_value_deleted: int | None = None
    source_absent_deleted: int | None = None
    warnings: list[str] = field(default_factory=list)
    error: str | None = None


def _index(records: Sequence[Record]) -> dict[str, Mapping[str, Any]]:
    indexed: dict[str, Mapping[str, Any]] = {}
    for record in records:
        if not isinstance(record.key, str) or not record.key.strip():
            raise ImportFailure("Ein Datensatz hat keinen gültigen Quellschlüssel.")
        if record.key in indexed:
            raise ImportFailure("Die Quelle enthält widersprüchliche oder doppelte Schlüssel.")
        if not isinstance(record.value, Mapping):
            raise ImportFailure("Ein Datensatz hat kein gültiges Werteobjekt.")
        try:
            # Vergleich und spätere Berichte benötigen eindeutige JSON-Werte.
            json.dumps(record.value, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ImportFailure("Ein Datensatz enthält nicht unterstützte Werte.") from exc
        indexed[record.key] = record.value
    return indexed


def compare_records(previous: Sequence[Record], current: Sequence[Record]) -> ChangeCounts:
    """Fachliche Änderungen nach Schlüsseln zählen, vor dem technischen Ersatz."""
    old = _index(previous)
    new = _index(current)
    old_keys, new_keys = old.keys(), new.keys()
    return ChangeCounts(
        added=len(new_keys - old_keys),
        changed=sum(old[key] != new[key] for key in old_keys & new_keys),
        deleted=len(old_keys - new_keys),
    )


def run_sources(plans: Sequence[SourcePlan], store: SourceStore) -> dict[str, Any]:
    """Jede Quelle isoliert verarbeiten; ein Fehler stoppt andere Quellen nicht."""
    ids = [plan.source_id for plan in plans]
    if any(not isinstance(source_id, str) or not source_id.strip() for source_id in ids):
        raise ImportFailure("Eine Quellenkennung fehlt oder ist ungültig.")
    if len(set(ids)) != len(ids):
        raise ImportFailure("Eine Quellenkennung ist mehrfach konfiguriert.")
    started = datetime.now(timezone.utc)
    run_start = monotonic()
    results: list[SourceResult] = []
    for plan in plans:
        source_start = monotonic()
        phase = "Vorbereitung"
        try:
            prepared = plan.prepare()
            if not isinstance(prepared, PreparedSource):
                raise ImportFailure("Die Quelle lieferte keinen geprüften Zwischenbestand.")
            records = tuple(prepared.records)
            current = _index(records)
            preserve = prepared.preserve_keys
            skipped_keys = prepared.skipped_value_keys
            if (isinstance(preserve, (str, bytes)) or not isinstance(preserve, Sequence) or
                    any(not isinstance(key, str) or not key.strip() for key in preserve) or
                    len(set(preserve)) != len(preserve) or set(preserve).intersection(current)):
                raise ImportFailure("Ungültige oder widersprüchliche Schlüssel zum Erhalt des Altbestands.")
            preserve_set = set(preserve)
            if (isinstance(skipped_keys, (str, bytes)) or not isinstance(skipped_keys, Sequence) or
                    any(not isinstance(key, str) or not key.strip() for key in skipped_keys) or
                    len(set(skipped_keys)) != len(skipped_keys) or set(skipped_keys).intersection(current) or
                    set(skipped_keys).intersection(preserve_set)):
                raise ImportFailure("Ungültige oder widersprüchliche Schlüssel ausgelassener Quellwerte.")
            action = prepared.skipped_value_action
            if (action is not None and action not in ("omit", "preserve")) or (skipped_keys and action is None):
                raise ImportFailure("Ungültige Policy für ausgelassene Quellwerte.")
            skipped_set = set(skipped_keys)
            preserve_set.update(skipped_set if action == "preserve" else ())
            omit_set = skipped_set if action == "omit" else set()
            if (isinstance(prepared.warnings, (str, bytes)) or not isinstance(prepared.warnings, Sequence) or
                    any(not isinstance(warning, str) for warning in prepared.warnings)):
                raise ImportFailure("Die Warnungen der Quelle sind ungültig.")
            warnings = list(prepared.warnings)
            if not records and not plan.allow_empty:
                raise ImportFailure("Leerer Abruf wurde zum Schutz des Altbestands abgelehnt.")
            phase = "Datenbankübernahme"
            with store.transaction(plan.source_id):
                previous = store.read_source(plan.source_id)
                # Apply the validated skipped-value policy to keys explicitly
                # reported by a complete source; other missing keys are counted
                # as absent from the snapshot. Only this source is replaced.
                preserved_records = tuple(record for record in previous if record.key in preserve_set)
                effective = records + preserved_records
                counts = compare_records(previous, effective)
                previous_keys = set(_index(previous))
                skipped_deleted = len(previous_keys.intersection(omit_set))
                source_absent_deleted = len(previous_keys - current.keys() - preserve_set - omit_set)
                if counts.deleted != skipped_deleted + source_absent_deleted:
                    raise ImportFailure("Löschzählung passt nicht zur vollständigen Quelle.")
                store.replace_source(plan.source_id, effective)
                if preserved_records:
                    warnings.append(f"Vorherige Werte mangels verwertbarem Quellwert erhalten: {len(preserved_records)}")
                success = SourceResult(
                    source_id=plan.source_id,
                    status="success",
                    duration_seconds=round(monotonic() - source_start, 3),
                    added=counts.added,
                    changed=counts.changed,
                    deleted=counts.deleted,
                    preserved=len(preserved_records),
                    skipped_value_action=action,
                    skipped_value_deleted=skipped_deleted,
                    source_absent_deleted=source_absent_deleted,
                    warnings=warnings,
                )
            results.append(success)
        except Exception as exc:
            # Fremde Ausnahme-Nachrichten können URLs oder Zugangsdaten enthalten.
            detail = str(exc) if isinstance(exc, ImportFailure) else type(exc).__name__
            results.append(SourceResult(
                source_id=plan.source_id,
                status="error",
                duration_seconds=round(monotonic() - source_start, 3),
                error=f"{phase}: {detail}",
            ))
    return {
        "started_at": started.isoformat(),
        "duration_seconds": round(monotonic() - run_start, 3),
        "sources": [asdict(result) for result in results],
    }


def validate_report_destination(destination: Path, reserved: Sequence[Path] = ()) -> Path:
    """Validate a new report path before a caller starts any database work."""
    destination = Path(destination)
    if (not destination.is_absolute() or not destination.name or not destination.parent.is_dir() or
            destination.exists() or destination.is_symlink()):
        raise ImportFailure("Der Bericht benötigt einen neuen absoluten Pfad in einem bestehenden Verzeichnis.")
    resolved = destination.resolve(strict=False)
    for candidate in reserved:
        candidate = Path(candidate)
        if candidate.is_absolute() and candidate.resolve(strict=False) == resolved:
            raise ImportFailure("Bericht und Zwischenbestand benötigen getrennte Pfade.")
    return destination


def write_report(report: Mapping[str, Any], destination: Path) -> None:
    """Neuen Bericht atomar ablegen, ohne einen vorhandenen zu überschreiben."""
    destination = validate_report_destination(destination)
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=destination.parent,
            prefix=f".{destination.name}.", suffix=".tmp", delete=False,
        ) as stream:
            temporary = stream.name
            json.dump(report, stream, ensure_ascii=False, allow_nan=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "nt":
            os.rename(temporary, destination)
        else:
            os.link(temporary, destination)
            os.unlink(temporary)
        temporary = None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)
