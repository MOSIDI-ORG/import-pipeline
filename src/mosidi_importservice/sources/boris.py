"""Fail-closed join for BORIS facts and the referenced area geometries.

The BORIS WFS publishes BR_Bodenrichtwert facts separately from
BR_BodenrichtwertFlaeche polygons. This module joins already fetched and
normalized complete feature sets; transport/paging must provide verified
numberMatched totals to this boundary.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any


class BorisJoinError(ValueError):
    """BORIS records cannot be joined without ambiguity or data loss."""


@dataclass(frozen=True)
class BorisJoinResult:
    features: tuple[dict[str, Any], ...]
    fact_count: int
    geometry_count: int
    unused_geometry_ids: tuple[str, ...]


def _identifier(value: Any, role: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise BorisJoinError(f"{role} lacks a valid stable identifier")
    if value.startswith("urn:adv:oid:"):
        value = value[len("urn:adv:oid:"):]
    if not value or any(c.isspace() for c in value):
        raise BorisJoinError(f"{role} has an invalid identifier")
    return value


def _feature_id(feature: Mapping[str, Any], role: str) -> str:
    raw = feature.get("id")
    return _identifier(raw, role)


def _href(properties: Mapping[str, Any]) -> str:
    raw = properties.get("gehoertZu")
    if isinstance(raw, Mapping):
        raw = raw.get("href")
    if not isinstance(raw, str) or not raw:
        raise BorisJoinError("BORIS fact has no gehoertZu reference")
    return _identifier(raw, "gehoertZu reference")


def join_boris_features(
    facts: Sequence[Mapping[str, Any]],
    geometries: Sequence[Mapping[str, Any]],
    *,
    expected_facts: int,
    expected_geometries: int,
) -> BorisJoinResult:
    """Join complete BORIS feature sets, rejecting count or reference gaps.

    Multiple factual records may refer to one area. Each reference must resolve
    to exactly one unique geometry feature. Unreferenced geometry features are
    reported, not silently treated as a 1:1 relation.
    """
    for expected in (expected_facts, expected_geometries):
        if isinstance(expected, bool) or not isinstance(expected, int) or expected < 1:
            raise BorisJoinError("BORIS numberMatched totals must be positive integers")
    if len(facts) != expected_facts or len(geometries) != expected_geometries:
        raise BorisJoinError("BORIS feature count does not match verified numberMatched totals")

    areas: dict[str, Mapping[str, Any]] = {}
    for area in geometries:
        if not isinstance(area, Mapping):
            raise BorisJoinError("BORIS geometry feature is invalid")
        area_id = _feature_id(area, "BORIS geometry")
        if area_id in areas:
            raise BorisJoinError("BORIS geometry identifier is ambiguous")
        geometry = area.get("geometry")
        if not isinstance(geometry, Mapping) or geometry.get("type") not in ("Polygon", "MultiPolygon"):
            raise BorisJoinError("BORIS area feature has no supported polygon geometry")
        if not geometry.get("coordinates"):
            raise BorisJoinError("BORIS area polygon is empty")
        areas[area_id] = area

    fact_ids: set[str] = set()
    used_areas: set[str] = set()
    pending: list[tuple[str, Mapping[str, Any], Mapping[str, Any], Mapping[str, Any]]] = []
    for fact in facts:
        if not isinstance(fact, Mapping):
            raise BorisJoinError("BORIS fact feature is invalid")
        fact_id = _feature_id(fact, "BORIS fact")
        if fact_id in fact_ids:
            raise BorisJoinError("BORIS fact identifier is duplicated")
        fact_ids.add(fact_id)
        properties = fact.get("properties")
        if not isinstance(properties, Mapping):
            raise BorisJoinError("BORIS fact properties are invalid")
        area_id = _href(properties)
        area = areas.get(area_id)
        if area is None:
            raise BorisJoinError("BORIS gehoertZu reference has no matching area geometry")
        area_geometry = area.get("geometry")
        if not isinstance(area_geometry, Mapping):
            raise BorisJoinError("BORIS referenced area geometry is ambiguous")
        area_properties = area.get("properties")
        if area_properties is not None and not isinstance(area_properties, Mapping):
            raise BorisJoinError("BORIS area properties are invalid")
        used_areas.add(area_id)
        pending.append((fact_id, properties, area_geometry,
                        {"boris_area_id": area_id,
                         "boris_area": dict(area_properties or {})}))

    joined_features: list[dict[str, Any]] = []
    for fact_id, properties, geometry, area_meta in pending:
        if set(properties).intersection(area_meta):
            raise BorisJoinError("BORIS fact properties collide with reserved area namespace")
        joined_features.append({
            "type": "Feature",
            "id": fact_id,
            "geometry": dict(geometry),
            "properties": {**dict(properties), **area_meta},
        })
    joined = tuple(joined_features)
    unused = tuple(sorted(set(areas) - used_areas))
    return BorisJoinResult(joined, len(facts), len(geometries), unused)
