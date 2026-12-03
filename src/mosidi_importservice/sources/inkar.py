"""Stream-Normalisierung belegter INKAR-2025-CSV-Zeilen.

Die Eingabe sind Mapping-Zeilen wie sie ``csv.DictReader`` liefert. Der
Semikolon-CSV-Parser/Archivleser ist separat; dieses Modul liest keine Dateien.
Optionales ``raumbezug`` filtert exakt auf den angegebenen Feldwert. Werte,
einschließlich ``Wert`` mit Dezimalkomma, bleiben unverändert.
"""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
import json
from typing import Any, Protocol

from ..engine import ImportFailure, Record

REQUIRED_COLUMNS = (
    "Bereich", "ID", "Kuerzel", "Indikator", "Raumbezug",
    "Kennziffer", "Name", "Zeitbezug", "Wert",
)
KEY_COLUMNS = ("Kennziffer", "Bereich", "Kuerzel", "Indikator", "Zeitbezug")


class INKARSourceError(ImportFailure):
    """Malformed or ambiguous INKAR source row."""


class KeyIndex(Protocol):
    """Caller-owned uniqueness index; add returns False for a duplicate."""

    def add(self, key: str) -> bool: ...


class BoundedMemoryKeyIndex:
    """Capped in-memory default; large imports need an explicitly managed index."""

    def __init__(self, max_keys: int = 100_000) -> None:
        if not isinstance(max_keys, int) or isinstance(max_keys, bool) or max_keys < 1:
            raise ValueError("max_keys must be a positive integer")
        self.max_keys = max_keys
        self._keys: set[str] = set()

    def add(self, key: str) -> bool:
        if key in self._keys:
            return False
        if len(self._keys) >= self.max_keys:
            raise INKARSourceError("Das konfigurierte Schlüssel-Limit wurde überschritten.")
        self._keys.add(key)
        return True


def normalize_inkar_rows(
    rows: Iterable[Mapping[str, Any]], *, raumbezug: str | None = None,
    key_index: KeyIndex | None = None, max_keys: int = 100_000,
) -> Iterator[Record]:
    """Yield validated records without materializing the source.

    Requires the documented 2025 columns. Duplicate composite keys are
    rejected. The default in-memory index is capped at ``max_keys``; larger
    imports can inject a caller-managed index. Consume the complete stream
    before considering it validated. This function performs no DB operations.
    """
    if key_index is None:
        try:
            key_index = BoundedMemoryKeyIndex(max_keys)
        except (TypeError, ValueError) as exc:
            raise INKARSourceError("Das Schlüssel-Limit ist ungültig.") from exc
    if raumbezug is not None and (not isinstance(raumbezug, str) or not raumbezug.strip()):
        raise INKARSourceError("Der konfigurierte Raumbezug ist ungültig.")

    header = getattr(rows, "fieldnames", None)
    if header is not None and (len(header) != len(set(header)) or any(c not in header for c in REQUIRED_COLUMNS)):
        raise INKARSourceError("Die INKAR-CSV enthält nicht die erforderlichen Spalten.")

    row_count = 0
    for row in rows:
        row_count += 1
        if not isinstance(row, Mapping) or any(column not in row for column in REQUIRED_COLUMNS):
            raise INKARSourceError("Eine INKAR-Zeile enthält nicht alle erforderlichen Spalten.")
        if None in row:
            raise INKARSourceError("Eine INKAR-Zeile enthält zusätzliche oder fehlerhafte Felder.")
        if any(not isinstance(row[column], str) for column in REQUIRED_COLUMNS):
            raise INKARSourceError("Eine INKAR-Zeile enthält unvollständige Feldwerte.")
        if raumbezug is not None and row["Raumbezug"] != raumbezug:
            continue
        key_values = [row[column] for column in KEY_COLUMNS]
        if any(not value.strip() for value in key_values):
            raise INKARSourceError("Eine INKAR-Zeile hat unvollständige Schlüsselfelder.")
        key = json.dumps(key_values, ensure_ascii=False, separators=(",", ":"))
        try:
            unique = key_index.add(key)
        except INKARSourceError:
            raise
        except Exception as exc:
            raise INKARSourceError("Der Schlüsselindex konnte die Prüfung nicht abschließen.") from exc
        if not unique:
            raise INKARSourceError("Die INKAR-Quelle enthält doppelte zusammengesetzte Schlüssel.")
        yield Record(key, dict(row))
    if row_count == 0 and header is None:
        raise INKARSourceError("Für die INKAR-Quelle fehlt eine CSV-Kopfzeile.")
