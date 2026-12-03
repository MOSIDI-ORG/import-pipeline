"""Bounded-memory mapping of staged INKAR municipality records to attributes."""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
import json
import re
from typing import Any

from .engine import ImportFailure, Record
from .regional_mapping import _decimal, _indicator, _year
from .sources.inkar import KEY_COLUMNS, REQUIRED_COLUMNS


class INKARMappingError(ImportFailure):
    """An INKAR row or explicit target mapping is unsafe."""


@dataclass
class INKARMappingReport:
    rows_read: int = 0
    rows_mapped: int = 0
    complete: bool = False


def iter_inkar_attributes(
    records: Iterable[Record], config: Mapping[str, Any], report: INKARMappingReport,
) -> Iterator[Record]:
    """Map a verified raw stage without materializing it or touching a database.

    ``indicator_fields`` explicitly selects the source fields forming the
    target indicator; the choice must be reconciled with existing MOSIDI data.
    All rows must be valid numeric municipality records. Unsupported/missing
    values abort the mapping rather than silently deleting an older value.
    A later target import must independently enforce target-key uniqueness.
    """
    try:
        source, level, fields = config["source_id"], config["granularity"], config["indicator_fields"]
        data_type = config.get("data_type")
        if (not isinstance(source, str) or not source.strip() or len(source) > 200 or "://" in source or
                level != "Gemeindeebene" or not isinstance(fields, (list, tuple)) or not fields or
                any(field not in {"Bereich", "Kuerzel", "Indikator", "ID"} for field in fields) or
                len(set(fields)) != len(fields) or "Indikator" not in fields or
                (data_type is not None and (not isinstance(data_type, str) or len(data_type) > 50))):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise INKARMappingError("Invalid or incomplete INKAR target mapping") from None
    if not isinstance(report, INKARMappingReport) or report != INKARMappingReport():
        raise INKARMappingError("A fresh INKAR mapping report is required")
    for record in records:
        report.rows_read += 1
        if not isinstance(record, Record) or not isinstance(record.value, Mapping):
            raise INKARMappingError("INKAR stage record is invalid")
        row = record.value
        if any(column not in row or not isinstance(row[column], str) for column in REQUIRED_COLUMNS):
            raise INKARMappingError("INKAR stage record lacks required source fields")
        expected_key = json.dumps([row[column] for column in KEY_COLUMNS], ensure_ascii=False, separators=(",", ":"))
        if record.key != expected_key:
            raise INKARMappingError("INKAR stage key does not match its source fields")
        if row["Raumbezug"] != "Gemeinden" or not re.fullmatch(r"[0-9]{8}", row["Kennziffer"]):
            raise INKARMappingError("INKAR stage contains an unsupported geography")
        parts = [row[field].strip() for field in fields]
        if any(not part for part in parts):
            raise INKARMappingError("INKAR stage has an incomplete indicator identity")
        try:
            year = _year(row["Zeitbezug"])
            value = _decimal(row["Wert"], ",")
        except ValueError:
            raise INKARMappingError("INKAR stage contains an unsupported time or numeric value") from None
        columns = {"indikator": _indicator(parts), "kennziffer": row["Kennziffer"], "wert": value,
                   "zeitbezug": year, "granularity": level, "source": source, "data_type": data_type}
        report.rows_mapped += 1
        yield Record(record.key, {"columns": columns})
    if not report.rows_mapped:
        raise INKARMappingError("INKAR stage contains no mapped municipality records")
    report.complete = True
