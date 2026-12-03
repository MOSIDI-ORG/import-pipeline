"""Prepare a bounded WFS feature snapshot and its mapped attributes together."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import json
from pathlib import Path
import re
import stat
from typing import Any

from .engine import ImportFailure, Record
from .geometry_validation import GeometryReport, validate_wfs_geometries
from .staging import iter_stage_records
from .sources.boris_staging import PREVIEW_FIELD, preview_marker
from .wfs_mapping import WFSMappingReport, iter_wfs_attributes


@dataclass(frozen=True)
class PreparedWFSImport:
    """A complete local snapshot; it does not imply any database import."""

    features: tuple[Record, ...]
    attributes: tuple[Record, ...]
    geometry: GeometryReport
    mapping: WFSMappingReport
    key_fields: tuple[str, ...] = ()
    value_fields: tuple[tuple[str, str], ...] = ()
    sentinel_values: tuple[tuple[str, tuple[str, ...]], ...] = ()
    null_policy: str = "error"
    source_id: str | None = None
    granularity: str | None = None
    geo_field: str | None = None
    year_field: str | None = None
    time_format: str = "YYYY"
    data_type: str | None = None
    skipped_value_action: str = "omit"
    unusable_geometry_action: str = "error"
    unusable_geometry_records: tuple[Record, ...] = ()
    unusable_geometry_reason: str | None = None
    stage_path: str | None = None
    stage_sha256: str | None = None
    stage_records: int | None = None
    stage_compressed_bytes: int | None = None
    snapshot_max_bytes: int = 256 * 1024 * 1024
    snapshot_max_features: int = 100_000
    wfs_metadata_exceptions: tuple[Mapping[str, Any], ...] = ()


@dataclass(frozen=True)
class PreparedWFSGeometryOnly:
    """Geometry-only observations and exact exception provenance."""

    features: tuple[Record, ...]
    geometry: GeometryReport
    key_fields: tuple[str, ...]
    source_id: str
    stage_path: str
    stage_sha256: str
    stage_records: int
    stage_compressed_bytes: int
    scope_complete: bool = False
    wfs_metadata_exceptions: tuple[Mapping[str, Any], ...] = ()
    unkeyed_skipped: int = 0
    absence_deletion_safe: bool = True


def prepare_wfs_geometry_only(
    stage: Path, *, source_id: str, key_fields: tuple[str, ...],
    guard: Callable[[], None], max_feature_bytes: int = 256 * 1024 * 1024,
    max_features: int = 100_000,
    allow_wfs_metadata_exceptions: bool = False,
    source_scope_complete: bool = False,
    unusable_geometry_action: str = "error",
    omit_brandenburg_app_gem_feature_issues: bool = False,
) -> PreparedWFSGeometryOnly:
    """Validate geometry observations without requiring or inventing indicators.

    A checked local stage alone does not establish the provider's complete live
    scope. The caller may set ``source_scope_complete`` only after a complete
    source fetch in the same run.
    The ``omit`` policy records unrecoverable topological failures as omissions.
    The app:gem option is restricted to a geometry-only source and AGS key:
    it also omits a null/missing/empty polygon and features with absent or blank
    ``ars``/``gem_name``. A missing/invalid AGS is omitted without a stable key
    and disables absence-based observation deletion for this run. Duplicate
    valid AGS values and invalid values of present required fields remain fatal.
    The upstream app:gem/EPSG:4326 fetch option can preserve a feature and its
    identity with null geometry when that feature geometry is unusable. It does
    not relax response parsing, feature counts, pagination, source completeness,
    or CRS identity/transformation failures.
    The known Brandenburg count exception remains blocked unless explicitly
    enabled; its exact bounded marker values are passed to the stage reader and
    retained in the prepared observation.
    """
    if (not callable(guard) or not isinstance(source_id, str) or
            not source_id.startswith("geometry-only:") or len(source_id) > 200 or
            not isinstance(key_fields, tuple) or not key_fields or
            len(set(key_fields)) != len(key_fields) or
            any(not isinstance(k, str) or not k.strip() for k in key_fields) or
            isinstance(max_features, bool) or not isinstance(max_features, int) or
            not 0 < max_features <= 100_000 or isinstance(max_feature_bytes, bool) or
            not isinstance(max_feature_bytes, int) or not 0 < max_feature_bytes <= 512 * 1024 * 1024 or
            type(allow_wfs_metadata_exceptions) is not bool or
            type(source_scope_complete) is not bool or
            type(omit_brandenburg_app_gem_feature_issues) is not bool or
            (omit_brandenburg_app_gem_feature_issues and
             (key_fields != ("ags",) or unusable_geometry_action != "omit")) or
            unusable_geometry_action not in ("error", "omit")):
        raise ImportFailure("Invalid geometry-only WFS preparation parameters")
    preview = preview_marker(Path(stage))
    if preview.exists() or preview.is_symlink():
        raise ImportFailure("BORIS preview has no verified complete source scope and cannot be imported")
    marker = Path(stage).with_name(Path(stage).name + ".complete.json")
    manifest = None
    expected_exceptions: tuple[Mapping[str, Any], ...] = ()
    if allow_wfs_metadata_exceptions:
        try:
            marker_stat = marker.lstat()
            if not stat.S_ISREG(marker_stat.st_mode) or marker_stat.st_size > 1_048_576:
                raise ValueError
            manifest_text = marker.read_text(encoding="utf-8")
            manifest = json.loads(manifest_text)
            raw_exceptions = manifest.get("wfs_metadata_exceptions", [])
            if (not isinstance(raw_exceptions, list) or len(raw_exceptions) > 5_000 or
                    any(not isinstance(item, dict) for item in raw_exceptions)):
                raise ValueError
            expected_exceptions = tuple(dict(item) for item in raw_exceptions)
        except Exception:
            raise ImportFailure("WFS stage exception provenance is invalid") from None
    if manifest is None:
        try:
            manifest = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ImportFailure("WFS stage marker is unavailable") from exc
    # Check declared limits before the stage reader hashes and decompresses it.
    if (not isinstance(manifest, dict) or manifest.get("complete") is not True or
            not isinstance(manifest.get("sha256"), str) or len(manifest["sha256"]) != 64 or
            any(c not in "0123456789abcdef" for c in manifest["sha256"].lower()) or
            isinstance(manifest.get("records"), bool) or not isinstance(manifest.get("records"), int) or
            not 0 <= manifest["records"] <= max_features or
            isinstance(manifest.get("compressed_bytes"), bool) or
            not isinstance(manifest.get("compressed_bytes"), int) or
            not 0 <= manifest["compressed_bytes"] <= 512 * 1024 * 1024):
        raise ImportFailure("WFS stage marker is invalid")
    report = GeometryReport()
    original = iter_stage_records(
        Path(stage), guard,
        allow_wfs_metadata_exceptions=allow_wfs_metadata_exceptions,
        expected_wfs_metadata_exceptions=expected_exceptions,
    )
    seen: set[str] = set()
    size = 0
    unkeyed_skipped = 0
    absence_deletion_safe = True

    def check(record: Record) -> bool:
        nonlocal size
        if not isinstance(record.value, Mapping) or PREVIEW_FIELD in record.value:
            raise ImportFailure("BORIS preview has no verified complete source scope and cannot be imported")
        size += len(json.dumps(record.value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8"))
        if size > max_feature_bytes or report.records_read > max_features:
            raise ImportFailure("Geometry-only WFS stage exceeds configured bounds")
        props = record.value.get("properties") if isinstance(record.value, Mapping) else None
        if omit_brandenburg_app_gem_feature_issues and not isinstance(props, Mapping):
            return False
        if not isinstance(props, Mapping):
            raise ImportFailure("WFS feature properties are missing or invalid")
        if omit_brandenburg_app_gem_feature_issues:
            ags = props.get("ags")
            if not isinstance(ags, str) or re.fullmatch(r"12[0-9]{6}", ags) is None:
                return False
        vals = [props.get(name) for name in key_fields]
        if any(isinstance(v, bool) or not isinstance(v, (str, int)) or not str(v).strip() for v in vals):
            raise ImportFailure("Geometry-only WFS stable key is invalid")
        key = json.dumps([str(v) for v in vals], ensure_ascii=False, separators=(",", ":"))
        if key in seen:
            raise ImportFailure("Duplicate geometry-only WFS key")
        seen.add(key)
        return True
    def is_missing_app_gem_geometry(record: Record) -> bool:
        value = record.value
        geometry = value.get("geometry") if isinstance(value, Mapping) else None
        if geometry is None or not isinstance(geometry, Mapping):
            return True
        if geometry.get("type") not in {"Polygon", "MultiPolygon"} or "coordinates" not in geometry:
            return True
        coordinates = geometry.get("coordinates")
        while isinstance(coordinates, list):
            if not coordinates:
                return True
            coordinates = coordinates[0]
        return False

    def checked_records():
        nonlocal unkeyed_skipped, absence_deletion_safe
        for record in original:
            if omit_brandenburg_app_gem_feature_issues:
                if not check(record):
                    unkeyed_skipped += 1
                    absence_deletion_safe = False
                    report.records_read += 1
                    report.skipped += 1
                    report.unusable_records.append(record)
                    continue
                props = record.value["properties"]
                missing_fields = any(
                    name not in props or props[name] is None or
                    (isinstance(props[name], str) and not props[name].strip())
                    for name in ("ars", "gem_name")
                )
                if missing_fields or is_missing_app_gem_geometry(record):
                    report.unusable_records.append(record)
                    report.records_read += 1
                    report.skipped += 1
                    continue
                yield record
            else:
                yield record

    validation_options = ({"on_record": lambda _record: None}
                          if omit_brandenburg_app_gem_feature_issues else
                          {"on_record": check})
    if unusable_geometry_action == "omit":
        validation_options["unusable_geometry_action"] = "omit"
    validated = validate_wfs_geometries(checked_records(), report, **validation_options)
    try:
        feature_list = []
        repaired_size = 0
        for feature in validated:
            repaired_size += len(json.dumps(feature.value, ensure_ascii=False, allow_nan=False,
                                            separators=(",", ":")).encode("utf-8"))
            if repaired_size > max_feature_bytes:
                raise ImportFailure("Repaired geometry-only WFS stage exceeds configured size bound")
            key = json.dumps([str(feature.value["properties"][name]) for name in key_fields],
                             ensure_ascii=False, separators=(",", ":"))
            feature_list.append(Record(key, feature.value))
        features = tuple(feature_list)
        try:
            if json.loads(marker.read_text(encoding="utf-8")) != manifest:
                raise ValueError
        except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
            raise ImportFailure("WFS stage marker changed after validation") from None
        try:
            raw_exceptions = manifest.get("wfs_metadata_exceptions", [])
            if (not isinstance(raw_exceptions, list) or len(raw_exceptions) > 5_000 or
                    any(not isinstance(item, dict) for item in raw_exceptions)):
                raise ValueError
            if not expected_exceptions:
                expected_exceptions = tuple(dict(item) for item in raw_exceptions)
            elif tuple(dict(item) for item in raw_exceptions) != expected_exceptions:
                raise ValueError
        except Exception:
            raise ImportFailure("WFS stage exception provenance is invalid") from None
        if (not report.complete or len(features) + report.skipped != report.records_read or
                report.records_read != manifest["records"] or
                len(seen) + unkeyed_skipped != report.records_read):
            raise ImportFailure("Geometry-only stage is incomplete or inconsistent")
        guard()
        return PreparedWFSGeometryOnly(features, report, key_fields, source_id,
            str(Path(stage).resolve()), manifest["sha256"], manifest["records"],
            manifest["compressed_bytes"], source_scope_complete, expected_exceptions,
            unkeyed_skipped, absence_deletion_safe)
    finally:
        validated.close()
        original.close()


def prepare_wfs_import(
    stage: Path, config: Mapping[str, Any], guard: Callable[[], None], *,
    max_feature_bytes: int = 256 * 1024 * 1024, max_features: int = 100_000,
    allow_wfs_metadata_exceptions: bool = False,
    expected_wfs_metadata_exceptions: tuple[Mapping[str, Any], ...] = (),
) -> PreparedWFSImport:
    """Recheck a complete stage and create one bounded, consistent snapshot.

    By default every geometry must be usable. Explicit ``omit`` retains the raw
    records for deterministic topological failures only, bound to the complete
    checked stage so the store can replay their identity and omission proof.
    Structural, coordinate, parser and infrastructure failures remain fatal.
    The caller persists accepted features and attributes in one transaction.
    """
    if (not callable(guard) or isinstance(max_features, bool) or not isinstance(max_features, int) or
            not 0 < max_features <= 100_000 or isinstance(max_feature_bytes, bool) or
            not isinstance(max_feature_bytes, int) or not 0 < max_feature_bytes <= 512 * 1024 * 1024):
        raise ImportFailure("Invalid WFS preparation limits or disk guard")
    preview = preview_marker(Path(stage))
    if preview.exists() or preview.is_symlink():
        raise ImportFailure("BORIS preview has no verified complete source scope and cannot be imported")
    skipped_value_action = config.get("skipped_value_action", "omit")
    if skipped_value_action not in ("omit", "preserve"):
        raise ImportFailure("Invalid WFS skipped-value action")
    unusable_geometry_action = config.get("unusable_geometry_action", "error")
    if unusable_geometry_action not in ("error", "omit"):
        raise ImportFailure("Invalid WFS unusable-geometry action")
    key_fields = config.get("key_fields")
    if (not isinstance(key_fields, (list, tuple)) or not key_fields or
            any(not isinstance(name, str) or not name.strip() for name in key_fields) or
            len(set(key_fields)) != len(key_fields)):
        raise ImportFailure("WFS stable key fields are invalid")
    original = iter_stage_records(
        Path(stage), guard,
        allow_wfs_metadata_exceptions=allow_wfs_metadata_exceptions,
        expected_wfs_metadata_exceptions=expected_wfs_metadata_exceptions,
    )
    geometry = GeometryReport()
    input_keys: set[str] = set()
    input_size = 0

    def check_input(record: Record) -> None:
        nonlocal input_size
        if PREVIEW_FIELD in record.value:
            raise ImportFailure("BORIS preview has no verified complete source scope and cannot be imported")
        if geometry.records_read > max_features:
            raise ImportFailure("WFS snapshot exceeds the feature limit")
        input_size += len(json.dumps(record.value, ensure_ascii=False, allow_nan=False,
                                     separators=(",", ":")).encode("utf-8"))
        if input_size > max_feature_bytes:
            raise ImportFailure("WFS snapshot exceeds the in-memory size limit")
        properties = record.value["properties"]
        parts = []
        for name in key_fields:
            value = properties.get(name)
            if (isinstance(value, bool) or not isinstance(value, (str, int)) or
                    (isinstance(value, str) and not value.strip())):
                raise ImportFailure("WFS stable key is missing or invalid")
            parts.append(str(value))
        key = json.dumps(parts, ensure_ascii=False, separators=(",", ":"))
        if key in input_keys:
            raise ImportFailure("Duplicate stable WFS feature key")
        input_keys.add(key)
        if len(input_keys) % 100 == 0:
            guard()

    validated = validate_wfs_geometries(original, geometry,
                                        unusable_geometry_action=unusable_geometry_action,
                                        on_record=check_input)
    features: list[Record] = []
    prepared_size = 0
    try:
        for feature in validated:
            prepared_size += len(json.dumps(feature.value, ensure_ascii=False, allow_nan=False,
                                            separators=(",", ":")).encode("utf-8"))
            if prepared_size > max_feature_bytes:
                raise ImportFailure("Repaired WFS snapshot exceeds the in-memory size limit")
            features.append(feature)
        if not geometry.complete or (geometry.skipped and unusable_geometry_action != "omit"):
            raise ImportFailure("The complete WFS geometry set could not be preserved")
        mapping = WFSMappingReport()
        attributes = tuple(iter_wfs_attributes(features, config, mapping))
        if not mapping.complete:
            raise ImportFailure("The WFS attribute mapping did not complete")
        # Preserve the stable source identity with each feature, independently
        # of the WFS session's opaque feature ID.
        stable_features = tuple(Record(
            json.dumps([str(feature.value["properties"][name]) for name in key_fields],
                       ensure_ascii=False, separators=(",", ":")),
            feature.value,
        ) for feature in features)
        guard()
        sentinels = tuple((name, tuple(str(value) for value in values))
                          for name, values in config.get("sentinel_values", {}).items())
        marker = Path(stage).with_name(Path(stage).name + ".complete.json")
        try:
            manifest = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ImportFailure("WFS stage marker is unavailable") from exc
        if (not isinstance(manifest, dict) or manifest.get("complete") is not True or
                not isinstance(manifest.get("sha256"), str) or
                manifest.get("records") != geometry.records_read or
                isinstance(manifest.get("compressed_bytes"), bool) or
                not isinstance(manifest.get("compressed_bytes"), int) or
                not 0 <= manifest["compressed_bytes"] <= 512 * 1024 * 1024):
            raise ImportFailure("WFS stage marker disagrees with the complete snapshot")
        marker_exceptions = manifest.get("wfs_metadata_exceptions", [])
        expected_exceptions = [dict(item) for item in expected_wfs_metadata_exceptions]
        if marker_exceptions != expected_exceptions:
            raise ImportFailure("WFS stage exception provenance changed after validation")
        skipped = tuple(Record(
            json.dumps([str(record.value["properties"][name]) for name in key_fields],
                       ensure_ascii=False, separators=(",", ":")),
            record.value,
        ) for record in (geometry.unusable_records or []))
        if len(input_keys) != geometry.records_read or len(stable_features) + len(skipped) != geometry.records_read:
            raise ImportFailure("WFS stable-key snapshot is incomplete")
        return PreparedWFSImport(stable_features, attributes, geometry, mapping,
                                 tuple(key_fields), tuple(config["value_fields"].items()), sentinels,
                                 config.get("null_policy", "error"), config.get("source_id"),
                                 config.get("granularity"), config.get("geo_field"),
                                 config.get("year_field"), config.get("time_format", "YYYY"),
                                 config.get("data_type"), skipped_value_action,
                                 unusable_geometry_action, skipped,
                                 "topology_unrepairable" if skipped else None,
                                 str(Path(stage).resolve()), manifest["sha256"],
                                 geometry.records_read, manifest["compressed_bytes"],
                                 max_feature_bytes, max_features,
                                 tuple(dict(item) for item in expected_wfs_metadata_exceptions))
    finally:
        validated.close()
        original.close()
