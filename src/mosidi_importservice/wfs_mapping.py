"""Map explicitly selected WFS properties to MOSIDI numeric attributes.

The original feature stage retains geometries and all properties.  This mapper
does not write geometries, metadata or target data; those remain separate steps.
Its keys use configured source properties, not potentially transient WFS IDs.
"""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import json
import math
import re
from typing import Any
from .sources.boris_staging import PREVIEW_FIELD

from .engine import ImportFailure, Record


class WFSMappingError(ImportFailure):
    """A feature or mapping cannot be safely represented in the target."""


@dataclass
class WFSMappingReport:
    features_read: int = 0
    values_mapped: int = 0
    values_skipped: int = 0
    complete: bool = False
    skipped_keys: list[tuple[str, str, str]] = field(default_factory=list)


def _number(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise WFSMappingError("A configured WFS value is not numeric")
    if isinstance(value, float) and not math.isfinite(value):
        raise WFSMappingError("A configured WFS value is not finite")
    raw = str(value).strip()
    if len(raw) > 200 or not re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", raw):
        raise WFSMappingError("A configured WFS value is not numeric")
    try:
        number = Decimal(raw)
    except InvalidOperation:
        raise WFSMappingError("A configured WFS value is not numeric") from None
    if not number.is_finite() or abs(number.adjusted()) > 150:
        raise WFSMappingError("A configured WFS value is outside the supported range")
    result = format(number, "f")
    if len(result) > 200:
        raise WFSMappingError("A configured WFS value is outside the supported range")
    if "." in result:
        result = result.rstrip("0").rstrip(".")
    return "0" if number == 0 else result


def iter_wfs_attributes(
    features: Iterable[Record], config: Mapping[str, Any], report: WFSMappingReport,
) -> Iterator[Record]:
    """Map complete features using explicitly configured IDs and value fields.

    ``value_fields`` maps each source property to a unique target indicator.
    Null values fail the complete source unless ``null_policy`` is explicitly
    set to ``skip``; skipping may remove previously imported values. Duplicate
    source keys and target identities abort before a consumer can safely commit.
    The caller must exhaust the iterator and check ``report.complete``.
    """
    try:
        source = config["source_id"]
        level = config["granularity"]
        geo_field = config["geo_field"]
        year_field = config["year_field"]
        key_fields = config["key_fields"]
        values = config["value_fields"]
        policy = config.get("null_policy", "error")
        time_format = config.get("time_format", "YYYY")
        data_type = config.get("data_type")
        sentinel_values = config.get("sentinel_values", {})
        limit = config.get("max_features", 100_000)
        if (not isinstance(source, str) or not source.strip() or len(source) > 200 or "://" in source or
                not isinstance(level, str) or not level.strip() or len(level) > 50 or
                any(not isinstance(v, str) or not v.strip() for v in (geo_field, year_field)) or
                not isinstance(key_fields, (list, tuple)) or not key_fields or
                any(not isinstance(v, str) or not v.strip() for v in key_fields) or
                len(set(key_fields)) != len(key_fields) or
                not isinstance(values, Mapping) or not values or len(values) > 1_000 or
                any(not isinstance(k, str) or not k.strip() or not isinstance(v, str) or not v.strip()
                    for k, v in values.items()) or len(set(values.values())) != len(values) or
                policy not in ("error", "skip") or time_format not in ("YYYY", "YYYYMM") or
                not isinstance(sentinel_values, Mapping) or
                any(k not in values or not isinstance(v, (list, tuple)) or not v for k, v in sentinel_values.items()) or
                (data_type is not None and (not isinstance(data_type, str) or len(data_type) > 50)) or
                isinstance(limit, bool) or not isinstance(limit, int) or not 0 < limit <= 2_000_000):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise WFSMappingError("Invalid or incomplete WFS attribute mapping") from None
    if not isinstance(report, WFSMappingReport) or report != WFSMappingReport():
        raise WFSMappingError("A fresh WFS mapping report is required")

    source_keys: set[tuple[str, ...]] = set()
    target_keys: set[tuple[str, str, int]] = set()
    normalized_sentinels: dict[str, set[str]] = {}
    for name, sentinels in sentinel_values.items():
        try:
            normalized = [_number(value) for value in sentinels]
            if len(normalized) != len(set(normalized)):
                raise WFSMappingError("Duplicate configured WFS sentinel")
            normalized_sentinels[name] = set(normalized)
        except WFSMappingError:
            raise WFSMappingError("Invalid configured WFS sentinel") from None
    report.skipped_keys = []
    needed = set(key_fields) | {geo_field, year_field} | set(values)
    for feature in features:
        report.features_read += 1
        if report.features_read > limit:
            raise WFSMappingError("WFS source exceeds the configured feature limit")
        if not isinstance(feature, Record) or not isinstance(feature.value, Mapping):
            raise WFSMappingError("WFS feature has an invalid structure")
        if PREVIEW_FIELD in feature.value:
            raise WFSMappingError("BORIS preview cannot be mapped as a complete WFS source")
        props = feature.value.get("properties")
        if not isinstance(props, Mapping) or not needed.issubset(props):
            raise WFSMappingError("WFS feature lacks a configured property")
        identity = tuple(props[field] for field in key_fields)
        if any(isinstance(v, bool) or not isinstance(v, (str, int)) or not str(v).strip()
               for v in identity):
            raise WFSMappingError("WFS feature has an invalid stable key")
        identity = tuple(str(v) for v in identity)
        if identity in source_keys:
            raise WFSMappingError("WFS features contain a duplicate stable key")
        source_keys.add(identity)
        geo = props[geo_field]
        year = props[year_field]
        if not isinstance(geo, str) or not geo.strip():
            raise WFSMappingError("WFS feature has an invalid geographic key")
        raw_time = str(year)
        pattern = r"[0-9]{4}" if time_format == "YYYY" else r"[0-9]{6}"
        if (isinstance(year, bool) or not re.fullmatch(pattern, raw_time) or
                not 1 <= int(raw_time[:4]) <= 9999 or
                (time_format == "YYYYMM" and not 1 <= int(raw_time[4:]) <= 12)):
            raise WFSMappingError("WFS feature has an invalid reference year")
        geo, year = geo.strip(), int(raw_time[:4])
        for property_name, indicator in values.items():
            target = (indicator, geo, year)
            if target in target_keys:
                raise WFSMappingError("WFS features map to a duplicate target identity")
            target_keys.add(target)
            value = props[property_name]
            key = json.dumps([*identity, property_name], ensure_ascii=False, separators=(",", ":"))
            feature_key = json.dumps(list(identity), ensure_ascii=False, separators=(",", ":"))
            is_sentinel = False
            if value is not None and property_name in normalized_sentinels:
                is_sentinel = _number(value) in normalized_sentinels[property_name]
            if value is None or is_sentinel:
                if value is None and policy != "skip":
                    raise WFSMappingError("A configured WFS value is null")
                report.values_skipped += 1
                report.skipped_keys.append((key, feature_key, property_name))
                continue
            columns = {"indikator": indicator, "kennziffer": geo, "wert": _number(value),
                       "zeitbezug": year, "granularity": level, "source": source,
                       "data_type": data_type}
            report.values_mapped += 1
            yield Record(key, {"columns": columns})
    if not report.values_mapped:
        raise WFSMappingError("WFS source contains no mapped values")
    report.complete = True
