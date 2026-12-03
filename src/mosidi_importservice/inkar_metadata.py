"""Read-only lookup of INKAR indicator metadata from the supplied workbook.

The catalog preserves workbook cell values and never treats workbook ``M_ID``
as equivalent to a CSV ``ID``. Indicator matching is exact against either
``Kurzname`` or ``Name``; ambiguous matches remain explicit.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
from typing import Any


EXPECTED_SHEETS = (
    "Nutzungshinweise",
    "Raumbeobachtung DE",
    "ZOM",
    "SDG",
    "Raumbeobachtung EU",
)
REQUIRED_METADATA_COLUMNS = (
    "Kurzname",
    "Name",
    "Algorithmus",
    "M_ID",
    "Kürzel",
    "Anmerkungen",
    "Statistische Grundlagen",
)
HEADER_ROW = 2


class MetadataWorkbookError(ValueError):
    """The source workbook is unreadable or does not match its expected shape."""


@dataclass(frozen=True)
class MetadataRecord:
    """One original workbook metadata row, without value normalization."""

    sheet: str
    excel_row: int
    values: tuple[tuple[str, Any], ...]

    def as_dict(self) -> dict[str, Any]:
        """Return a new mapping with the exact original cell values."""
        return dict(self.values)


@dataclass(frozen=True)
class LookupResult:
    status: str
    candidates: tuple[MetadataRecord, ...]

    @property
    def record(self) -> MetadataRecord | None:
        return self.candidates[0] if self.status == "unique" else None


class INKARMetadataCatalog:
    """In-memory read-only catalog; workbook reads are integrity checked."""

    def __init__(self, records: tuple[MetadataRecord, ...], sha256: str):
        self.records = records
        self.sha256 = sha256

    @classmethod
    def from_xlsx(cls, path: str | Path) -> "INKARMetadataCatalog":
        source = Path(path)
        before = _sha256(source)
        try:
            try:
                from openpyxl import load_workbook
            except ImportError as exc:
                raise MetadataWorkbookError(
                    "openpyxl is required to read the INKAR metadata workbook."
                ) from exc

            records: list[MetadataRecord] = []
            workbook = load_workbook(source, read_only=True, data_only=False)
            try:
                if tuple(workbook.sheetnames) != EXPECTED_SHEETS:
                    raise MetadataWorkbookError("Unexpected INKAR worksheet names/order.")
                for worksheet in workbook.worksheets[1:]:
                    iterator = worksheet.iter_rows(values_only=True)
                    next(iterator, None)  # Title row; retain source metadata below.
                    header = next(iterator, None)
                    if not header or any(not isinstance(value, str) or not value for value in header):
                        raise MetadataWorkbookError(
                            f"Invalid header row in worksheet {worksheet.title!r}."
                        )
                    if len(header) != len(set(header)) or not set(REQUIRED_METADATA_COLUMNS).issubset(header):
                        raise MetadataWorkbookError(
                            f"Unexpected metadata columns in worksheet {worksheet.title!r}."
                        )
                    if not any(column in header for column in ("Gemeinden", "Kreise", "NUTS2")):
                        raise MetadataWorkbookError(
                            f"Missing area column in worksheet {worksheet.title!r}."
                        )
                    for excel_row, cells in enumerate(iterator, start=HEADER_ROW + 1):
                        if all(value is None for value in cells):
                            continue
                        values = tuple((column, cells[i] if i < len(cells) else None)
                                       for i, column in enumerate(header))
                        records.append(MetadataRecord(worksheet.title, excel_row, values))
            finally:
                workbook.close()
        finally:
            after = _sha256(source)
            if before != after:
                raise MetadataWorkbookError("Source workbook changed while it was being read.")
        return cls(tuple(records), before)

    def lookup(
        self,
        kuerzel: str,
        indikator: str,
        *,
        sheet: str | None = None,
    ) -> LookupResult:
        """Match exactly on code and either short or long indicator name.

        ``sheet`` is an opt-in exact filter. No ID, fuzzy matching, trimming,
        case folding, or first-candidate selection is performed.
        """
        if not isinstance(kuerzel, str) or not isinstance(indikator, str):
            raise TypeError("Kürzel and Indikator must be strings.")
        if sheet is not None and sheet not in EXPECTED_SHEETS[1:]:
            raise ValueError("Unknown metadata worksheet filter.")
        found = []
        seen = set()
        for item in self.records:
            if sheet is not None and item.sheet != sheet:
                continue
            data = item.as_dict()
            if data.get("Kürzel") != kuerzel:
                continue
            if indikator not in (data.get("Kurzname"), data.get("Name")):
                continue
            identity = (item.sheet, item.excel_row)
            if identity not in seen:
                seen.add(identity)
                found.append(item)
        candidates = tuple(found)
        status = "missing" if not candidates else "unique" if len(candidates) == 1 else "ambiguous"
        return LookupResult(status, candidates)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()
