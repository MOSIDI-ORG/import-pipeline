"""Explicit mapping of regional-statistics flat CSV rows to MOSIDI attributes.

The caller supplies the source identity, spatial level, filter, key and indicator
fields.  No assumption is made about a source's municipality identifiers or its
metadata.  A complete, validated source still has to be staged before writing.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any

from .engine import ImportFailure, Record
from .geography_crosswalk import GeographyCrosswalk, GeographyCrosswalkError


class RegionalMappingError(ImportFailure):
    """A source configuration or a complete set of source rows is unsafe."""


@dataclass
class MappingReport:
    rows_read: int = 0
    rows_filtered: int = 0
    rows_mapped: int = 0
    rows_skipped: int = 0
    warnings: dict[str, int] = field(default_factory=dict)
    quality_counts: dict[str, int] = field(default_factory=dict)
    skipped_keys: set[str] = field(default_factory=set)
    geography_mapped: int = 0
    complete: bool = False
    skipped_value_action: str = "omit"

    def skip(self, reason: str, key: str) -> None:
        self.rows_skipped += 1
        self.warnings[reason] = self.warnings.get(reason, 0) + 1
        self.skipped_keys.add(key)

    def warn(self, reason: str) -> None:
        self.warnings[reason] = self.warnings.get(reason, 0) + 1


def _field_list(value: Any, label: str) -> tuple[str, ...]:
    if (not isinstance(value, (list, tuple)) or not value or
            any(not isinstance(name, str) or not name.strip() for name in value) or
            len(set(value)) != len(value)):
        raise RegionalMappingError(f"{label} must contain unique, non-empty field names")
    return tuple(value)


def _year(value: str) -> int:
    value = value.strip()
    if re.fullmatch(r"[0-9]{4}", value):
        result = int(value)
        if 1 <= result <= 9999:
            return result
    try:
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            return date.fromisoformat(value).year
    except ValueError:
        pass
    raise ValueError("invalid year")


def _decimal(value: str, decimal_separator: str) -> str:
    value = value.strip()
    sep = re.escape(decimal_separator)
    if not re.fullmatch(rf"[+-]?[0-9]+(?:{sep}[0-9]+)?", value):
        raise ValueError("invalid numeric value")
    try:
        result = Decimal(value.replace(decimal_separator, "."))
    except InvalidOperation:
        raise ValueError("invalid numeric value") from None
    if not result.is_finite():
        raise ValueError("invalid numeric value")
    # Numeric equality must stay stable when PostgreSQL normalizes signed zero
    # or a source changes only insignificant decimal trailing zeroes.
    canonical = format(result, "f")
    if "." in canonical:
        canonical = canonical.rstrip("0").rstrip(".")
    return "0" if result == 0 else canonical


def _indicator(values: list[str]) -> str:
    # Escape both delimiters and escapes so distinct source tuples cannot alias.
    return "|".join(value.replace("\\", "\\\\").replace("|", "\\|") for value in values)


def iter_regional_records(
    rows: Iterable[Mapping[str, str]], config: Mapping[str, Any], report: MappingReport,
) -> Iterator[Record]:
    """Map a bounded complete CSV stream, rejecting duplicate target identities.

    Required config: source_id, granularity, geo_field, time_field, value_field,
    indicator_fields, key_fields, and a non-empty filters mapping. Filter values
    are non-empty lists of accepted exact strings. Missing/invalid data rows are
    counted and omitted; a structural error or duplicate key aborts the source.
    ``report.complete`` becomes true only after the iterable is fully consumed.
    """
    try:
        source = config["source_id"]
        granularity = config["granularity"]
        geo_field, time_field, value_field = (config[x] for x in ("geo_field", "time_field", "value_field"))
        indicator_fields = _field_list(config["indicator_fields"], "indicator_fields")
        key_fields = _field_list(config["key_fields"], "key_fields")
        filters = config["filters"]
        separator = config.get("decimal_separator", ",")
        numeric_symbols = config.get("numeric_symbols", {})
        quality_field = config.get("quality_field")
        required_quality = config.get("required_quality")
        crosswalk_spec = config.get("geo_crosswalk")
        missing_geography = config.get("missing_geography", "error")
        data_type = config.get("data_type")
        skipped_value_action = config.get("skipped_value_action", "omit")
        limit = config.get("max_rows", 500_000)
        if (not isinstance(source, str) or not source.strip() or len(source) > 200 or
                not isinstance(granularity, str) or not granularity.strip() or len(granularity) > 50 or
                any(not isinstance(v, str) or not v.strip() for v in (geo_field, time_field, value_field)) or
                separator not in (",", ".") or
                (data_type is not None and (not isinstance(data_type, str) or len(data_type) > 50)) or
                isinstance(limit, bool) or not isinstance(limit, int) or not 0 < limit <= 2_000_000 or
                not isinstance(filters, Mapping) or not filters or
                not isinstance(numeric_symbols, Mapping) or
                skipped_value_action not in ("omit", "preserve")):
            raise ValueError
        if missing_geography not in ("error", "skip") or (crosswalk_spec is None and missing_geography != "error"):
            raise ValueError
        if ((quality_field is None) != (required_quality is None) or
                (quality_field is not None and
                 (not isinstance(quality_field, str) or not quality_field.strip() or
                  not isinstance(required_quality, str) or not re.fullmatch(r"[A-Za-z0-9._/-]{1,8}", required_quality)))):
            raise ValueError
        if any(not isinstance(key, str) or not key or not isinstance(value, str)
               for key, value in numeric_symbols.items()):
            raise ValueError
        for value in numeric_symbols.values():
            _decimal(value, ".")
        if any(not isinstance(k, str) or not k or not isinstance(v, (list, tuple)) or not v or
               any(not isinstance(item, str) for item in v) for k, v in filters.items()):
            raise ValueError
        # Every component of the source identity must be represented in the
        # target identity, or fixed to one value by the source filter.
        fixed = {key for key, values in filters.items() if len(set(values)) == 1}
        if not set(key_fields).issubset(set(indicator_fields) | {geo_field, time_field} | fixed):
            raise ValueError
        needed = set(key_fields) | set(indicator_fields) | {geo_field, time_field, value_field} | set(filters)
        if quality_field is not None:
            needed.add(quality_field)
    except (KeyError, TypeError, ValueError):
        raise RegionalMappingError("Invalid or incomplete regional CSV mapping") from None
    try:
        crosswalk = GeographyCrosswalk(crosswalk_spec, granularity) if crosswalk_spec is not None else None
    except GeographyCrosswalkError:
        raise RegionalMappingError("Invalid or ambiguous geographic crosswalk") from None
    if not isinstance(report, MappingReport) or report.complete:
        raise RegionalMappingError("A fresh mapping report is required")
    report.skipped_value_action = skipped_value_action

    seen_source: set[str] = set()
    seen_target: set[tuple[str, str, int]] = set()
    for row in rows:
        report.rows_read += 1
        if report.rows_read > limit:
            raise RegionalMappingError("Source exceeds the configured in-memory mapping limit")
        if not isinstance(row, Mapping) or any(name not in row or not isinstance(row[name], str) for name in needed):
            raise RegionalMappingError("Source row does not match the configured CSV fields")
        if any(row[name] not in values for name, values in filters.items()):
            report.rows_filtered += 1
            continue

        key = json.dumps([row[name] for name in key_fields], ensure_ascii=False, separators=(",", ":"))
        if key in seen_source:
            raise RegionalMappingError("Source contains a duplicate configured key")
        seen_source.add(key)

        geo = row[geo_field].strip()
        parts = [row[name].strip() for name in indicator_fields]
        if not geo or not parts[0]:
            report.skip("missing_key", key)
            continue
        try:
            year = _year(row[time_field])
            raw_value = row[value_field].strip()
            if raw_value in numeric_symbols:
                value = _decimal(numeric_symbols[raw_value], ".")
                report.warn("configured_numeric_symbol")
            else:
                value = _decimal(raw_value, separator)
        except ValueError:
            report.skip("invalid_time_or_value", key)
            continue
        if crosswalk is not None:
            mapped_geo = crosswalk.lookup(geo, year)
            if mapped_geo is None:
                if missing_geography == "skip":
                    report.skip("missing_geography_crosswalk", key)
                    continue
                raise RegionalMappingError("A geographic key has no evidenced mapping for its year")
            geo = mapped_geo
            report.geography_mapped += 1
        if quality_field is not None:
            quality = row[quality_field]
            if quality != required_quality:
                raise RegionalMappingError("A numeric source value has an unexpected quality flag")
            report.quality_counts[quality] = report.quality_counts.get(quality, 0) + 1
        elif row.get("value_q"):
            raise RegionalMappingError("A numeric source value has an unconfigured quality flag")
        indicator = _indicator(parts)
        identity = (indicator, geo, year)
        if identity in seen_target:
            raise RegionalMappingError("Different source rows map to the same target identity")
        seen_target.add(identity)
        columns = {"indikator": indicator, "kennziffer": geo, "wert": value,
                   "zeitbezug": year, "granularity": granularity, "source": source,
                   "data_type": data_type}
        report.rows_mapped += 1
        yield Record(key, {"columns": columns})

    if not report.rows_mapped:
        raise RegionalMappingError("Source contains no valid mapped rows")
    report.complete = True
