"""Explicit, time-bounded geographic key mappings; never match by name."""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
import re
from typing import Any


class GeographyCrosswalkError(ValueError):
    """The configured geographic crosswalk is invalid or ambiguous."""


@dataclass(frozen=True)
class GeographyInterval:
    source: str
    target: str
    valid_from: int
    valid_to: int
    evidence: str


class GeographyCrosswalk:
    """Resolve only explicitly evidenced, non-overlapping one-to-one mappings.

    This validates the configuration's shape and temporal consistency, not the
    truth of its evidence or the existence of target geometries. Geographic
    splits and ambiguous historical transformations cannot be represented.
    """

    def __init__(self, config: Mapping[str, Any], target_granularity: str) -> None:
        if (not isinstance(config, Mapping) or set(config) != {"target_granularity", "entries"} or
                config["target_granularity"] != target_granularity or
                not isinstance(config["entries"], list) or not 0 < len(config["entries"]) <= 100_000):
            raise GeographyCrosswalkError("Invalid crosswalk configuration")
        grouped: dict[str, list[GeographyInterval]] = defaultdict(list)
        target_pattern = (r"(?:0[1-9]|1[0-2])" if target_granularity == "Bezirke"
                          else r"[0-9]{5,12}")
        for entry in config["entries"]:
            if not isinstance(entry, Mapping) or set(entry) != {"source", "target", "valid_from", "valid_to", "evidence"}:
                raise GeographyCrosswalkError("Crosswalk entries require source, target, validity and evidence")
            source, target = entry["source"], entry["target"]
            start, end, evidence = entry["valid_from"], entry["valid_to"], entry["evidence"]
            if (not isinstance(source, str) or not source or source.strip() != source or len(source) > 80 or
                    any(ord(c) < 32 for c in source) or
                    not isinstance(target, str) or not re.fullmatch(target_pattern, target) or
                    isinstance(start, bool) or not isinstance(start, int) or
                    isinstance(end, bool) or not isinstance(end, int) or not 1 <= start <= end <= 9999 or
                    not isinstance(evidence, str) or not evidence.strip() or len(evidence) > 2048):
                raise GeographyCrosswalkError("Invalid crosswalk entry")
            grouped[source].append(GeographyInterval(source, target, start, end, evidence))
        self._grouped: dict[str, tuple[GeographyInterval, ...]] = {}
        for source, entries in grouped.items():
            entries.sort(key=lambda item: item.valid_from)
            if any(left.valid_to >= right.valid_from for left, right in zip(entries, entries[1:])):
                raise GeographyCrosswalkError("Overlapping crosswalk intervals are ambiguous")
            self._grouped[source] = tuple(entries)

    def lookup(self, source: str, year: int) -> str | None:
        if (not isinstance(source, str) or not source or isinstance(year, bool) or
                not isinstance(year, int) or not 1 <= year <= 9999):
            raise GeographyCrosswalkError("Invalid source key or year")
        return next((entry.target for entry in self._grouped.get(source, ())
                     if entry.valid_from <= year <= entry.valid_to), None)
