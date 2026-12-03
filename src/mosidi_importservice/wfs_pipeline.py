"""Fetch, prepare and atomically import independent WFS sources."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic
from typing import Any

from .engine import ImportFailure, Record, ReportWriteFailure, validate_report_destination, write_report
from .wfs_preparation import prepare_wfs_geometry_only, prepare_wfs_import
from .wfs_staging import stage_wfs_source


def run_wfs_sources(
    plans: Sequence[Mapping[str, Any]], store: Any, guard: Callable[[], None], *,
    report_destination: Path | None = None,
    reference_check: Callable[[Sequence[Any]], None] | None = None,
) -> dict[str, Any]:
    """Import complete sources independently through ``WFSFeatureStore``.

    Each plan requires ``id``, WFS ``source``, explicit attribute ``mapping``
    and a new absolute ``stage_path``. All feature properties and geometries
    are retained by the feature store; existing shared geometries and metadata
    are not modified.  An equal before/after hit count does not establish an
    atomic snapshot on a service without a snapshot/version facility.
    """
    if (not callable(guard) or not isinstance(plans, Sequence) or not plans or
            (reference_check is not None and not callable(reference_check))):
        raise ImportFailure("At least one WFS source and a disk guard are required")
    ids = [plan.get("id") if isinstance(plan, Mapping) else None for plan in plans]
    if (any(not isinstance(x, str) or not x.strip() or len(x) > 200 or "://" in x for x in ids)
            or len(set(ids)) != len(ids)):
        raise ImportFailure("WFS source identifiers must be unique non-empty names")
    if report_destination is not None:
        reserved = []
        for plan in plans:
            if isinstance(plan, Mapping) and isinstance(plan.get("stage_path"), (str, Path)):
                stage_path = Path(plan["stage_path"])
                if stage_path.name:
                    reserved.extend((stage_path, stage_path.with_name(stage_path.name + ".complete.json")))
        report_destination = validate_report_destination(Path(report_destination), reserved)

    started = datetime.now(timezone.utc).isoformat()
    start_clock = monotonic()
    results: list[dict[str, Any]] = []
    for plan, source_id in zip(plans, ids):
        clock = monotonic()
        metadata_exceptions: list[dict[str, Any]] = []
        try:
            source, mapping = plan["source"], plan["mapping"]
            stage_path = Path(plan["stage_path"])
            if (not isinstance(source, Mapping) or not isinstance(mapping, Mapping)
                    or mapping.get("source_id") != source_id or not stage_path.is_absolute()):
                raise ImportFailure("WFS source, mapping and stage configuration do not match")
            municipality_geometry = mapping.get("kind") == "municipality_geometry"
            planning_geometry = mapping.get("insert_missing_planungsraum_geometries", False)
            if type(planning_geometry) is not bool:
                raise ImportFailure("The Berlin planning geometry opt-in must be a boolean")
            if planning_geometry and (
                    source_id != "wfs:berlin:mss2025_indizes_542" or
                    source.get("url") != "https://gdi.berlin.de/services/wfs/mss_2025" or
                    source.get("type_name") != "mss_2025:mss2025_indizes_542" or
                    source.get("srs_name") != "EPSG:4326" or
                    mapping.get("granularity") != "Planungsräume" or
                    mapping.get("geo_field") != "plr_id" or
                    tuple(mapping.get("key_fields", ())) != ("plr_id",)):
                raise ImportFailure("Missing Berlin planning geometries are enabled only for the checked MSS layer")
            if municipality_geometry and (set(mapping) != {"source_id", "kind"} or
                    not source_id.startswith("geometry-only:") or
                    source.get("type_name") != "app:gem" or source.get("srs_name") != "EPSG:4326"):
                raise ImportFailure("The municipality geometry mapping requires Brandenburg app:gem in EPSG:4326")
            app_gem_brandenburg = municipality_geometry
            staged = stage_wfs_source(
                source, stage_path, guard, allow_metadata_exceptions=True,
                omit_invalid_geometry=app_gem_brandenburg)
            metadata_exceptions = list(staged.metadata_exceptions)
            if municipality_geometry:
                prepared_geometry = prepare_wfs_geometry_only(
                    staged.destination, source_id=source_id, key_fields=("ags",), guard=guard,
                    allow_wfs_metadata_exceptions=bool(metadata_exceptions),
                    source_scope_complete=True,
                    unusable_geometry_action="omit",
                    omit_brandenburg_app_gem_feature_issues=app_gem_brandenburg,
                )
                if staged.records != prepared_geometry.geometry.records_read:
                    raise ImportFailure("WFS staged and prepared feature counts disagree")
                warnings = ["Der WFS-Abruf belegt keinen atomaren Datenstand.",
                            "Vorhandene gemeinsame Geometrien wurden erhalten."]
                if metadata_exceptions:
                    warnings.append("Eine konfigurierte WFS-Zählmetadaten-Ausnahme wurde angewendet; Details stehen unter metadata_exceptions.")
                if prepared_geometry.geometry.repaired:
                    warnings.append(f"Reparierte Geometrien: {prepared_geometry.geometry.repaired}")
                if prepared_geometry.geometry.skipped:
                    if prepared_geometry.unkeyed_skipped:
                        reason = "unbrauchbarer Geometrie, fehlendem ARS/Gemeindenamen oder ungültigem AGS"
                    else:
                        reason = "unbrauchbarer Geometrie oder fehlendem ARS/Gemeindenamen"
                    warnings.append(f"Gemeindeobjekte mit {reason} ausgelassen: {prepared_geometry.geometry.skipped}")
                with store.transaction(source_id):
                    counts = store.import_municipality_geometries(source_id, prepared_geometry)
                    expected = {"features_added", "features_changed", "features_retained_absent",
                                "features_deleted", "attributes_written", "target_matched", "target_inserted"}
                    if (not isinstance(counts, Mapping) or set(counts) != expected or
                            any(isinstance(counts[name], bool) or not isinstance(counts[name], int) or
                                counts[name] < 0 for name in expected) or
                            counts["attributes_written"] or
                            counts["target_matched"] + counts["target_inserted"] != len(prepared_geometry.features)):
                        raise ImportFailure("Municipality geometry store returned invalid counts")
                    success = {"source_id": source_id, "status": "success",
                               "duration_seconds": round(monotonic() - clock, 3),
                               "input_features": prepared_geometry.geometry.records_read,
                               "usable_features": len(prepared_geometry.features),
                               "mapped_attributes": 0, "skipped_attributes": 0,
                               "added": counts["features_added"], "changed": counts["features_changed"],
                               "deleted": counts["features_deleted"], **counts,
                               "source_scope_complete": prepared_geometry.scope_complete, "warnings": warnings,
                               "metadata_exceptions": metadata_exceptions, "error": None}
                    if prepared_geometry.unkeyed_skipped:
                        success["warnings"].append(
                            f"Features ohne gültigen AGS ausgelassen: {prepared_geometry.unkeyed_skipped}; "
                            "Abwesenheitslöschungen für Quellbeobachtungen waren in diesem Lauf gesperrt.")
                        if counts["features_retained_absent"]:
                            success["warnings"].append(
                                "Nicht sicher zuordenbare frühere Quellbeobachtungen blieben erhalten: "
                                f"{counts['features_retained_absent']}")
                results.append(success)
                continue
            prepared = prepare_wfs_import(
                staged.destination, mapping, guard,
                allow_wfs_metadata_exceptions=bool(staged.metadata_exceptions),
                expected_wfs_metadata_exceptions=staged.metadata_exceptions,
            )
            if staged.records != prepared.geometry.records_read:
                raise ImportFailure("WFS staged and prepared feature counts disagree")
            warnings = ["Der WFS-Abruf belegt keinen atomaren Datenstand."]
            if metadata_exceptions:
                warnings.append("Eine ausdrücklich konfigurierte WFS-Zählmetadaten-Ausnahme wurde angewendet; Details stehen unter metadata_exceptions.")
            if reference_check is None:
                warnings.append("Die Zuordnung zu vorhandenen Zielgeometrien wurde nicht geprüft.")
            if prepared.geometry.repaired:
                warnings.append(f"Reparierte Geometrien: {prepared.geometry.repaired}")
            if prepared.geometry.skipped:
                warnings.append(f"Topologisch nicht reparierbare Geometrien gemäß omit-Policy ausgelassen: {prepared.geometry.skipped}")
            collapsed = sum(bool(record.value.get("geometry_repair", {}).get(
                "collapsed_lower_dimension_components")) for record in prepared.features)
            if collapsed:
                warnings.append(f"Geometrien mit kollabierten Teilstücken: {collapsed}")
            if prepared.mapping.values_skipped:
                warnings.append(f"Übersprungene ungültige WFS-Werte: {prepared.mapping.values_skipped}")
            with store.transaction(source_id):
                target_geometry_counts: Mapping[str, int] = {}
                if planning_geometry:
                    target_geometry_counts = store.insert_missing_planungsraum_geometries(source_id, prepared)
                    if (not isinstance(target_geometry_counts, Mapping) or
                            set(target_geometry_counts) != {"target_geometries_matched", "target_geometries_inserted"} or
                            any(isinstance(target_geometry_counts[name], bool) or
                                not isinstance(target_geometry_counts[name], int) or
                                target_geometry_counts[name] < 0 for name in target_geometry_counts) or
                            sum(target_geometry_counts.values()) != len(prepared.features)):
                        raise ImportFailure("Planning geometry store returned invalid counts")
                if reference_check is not None:
                    # A feature may have only skipped measurements. Check its
                    # geography too, before persisting the source snapshot.
                    try:
                        references = tuple(Record(feature.key, {"columns": {
                            "kennziffer": feature.value["properties"][prepared.geo_field],
                            "granularity": prepared.granularity,
                        }}) for feature in prepared.features)
                    except (AttributeError, KeyError, TypeError):
                        raise ImportFailure("A WFS feature lacks its geographic reference") from None
                    reference_check(references)
                counts = store.import_prepared(source_id, prepared)
                expected = {"features_added", "features_changed", "features_deleted",
                            "features_geometry_skipped_deleted", "features_source_absent_deleted",
                            "geometry_skipped_features",
                            "attributes_added", "attributes_changed", "attributes_deleted",
                            "skipped_value_deleted", "attributes_geometry_skipped_deleted",
                            "source_absent_deleted",
                            "skipped_value_action", "attributes_preserved"}
                numeric_counts = set(counts) - {"skipped_value_action"} if isinstance(counts, Mapping) else set()
                if (not isinstance(counts, Mapping) or set(counts) != expected or
                        any(isinstance(counts[name], bool) or not isinstance(counts[name], int) or counts[name] < 0
                            for name in numeric_counts) or
                        counts.get("skipped_value_action") not in ("omit", "preserve")):
                    raise ImportFailure("WFS store returned invalid change counts")
                if counts["skipped_value_action"] != prepared.skipped_value_action:
                    raise ImportFailure("WFS store reported a different skipped-value action")
                if (counts["skipped_value_deleted"] + counts["attributes_geometry_skipped_deleted"] +
                        counts["source_absent_deleted"] != counts["attributes_deleted"] or
                        counts["features_geometry_skipped_deleted"] + counts["features_source_absent_deleted"] !=
                        counts["features_deleted"] or
                        counts["geometry_skipped_features"] != prepared.geometry.skipped or
                        counts["features_geometry_skipped_deleted"] > counts["geometry_skipped_features"] or
                        (counts["skipped_value_action"] == "preserve" and counts["skipped_value_deleted"])):
                    raise ImportFailure("WFS deletion reasons do not match the reported changes")
                if counts["skipped_value_deleted"]:
                    warnings.append(f"Eigene Werte wegen ungültiger Quellwerte ausgelassen: {counts['skipped_value_deleted']}")
                if counts["attributes_geometry_skipped_deleted"] or counts["features_geometry_skipped_deleted"]:
                    warnings.append("Zuvor eigene Daten zu nicht reparierbaren Geometrien wurden gelöscht und historisiert.")
                if counts["source_absent_deleted"]:
                    warnings.append(f"Eigene Werte wegen fehlender Quellschlüssel gelöscht: {counts['source_absent_deleted']}")
                if counts["attributes_preserved"]:
                    warnings.append(f"Eigene Werte gemäß preserve-Policy erhalten: {counts['attributes_preserved']}")
                success = {"source_id": source_id, "status": "success",
                           "duration_seconds": round(monotonic() - clock, 3),
                           "input_features": prepared.geometry.records_read,
                           "usable_features": len(prepared.features),
                           "mapped_attributes": len(prepared.attributes),
                           "skipped_attributes": prepared.mapping.values_skipped,
                            **target_geometry_counts, **counts, "warnings": warnings,
                            "metadata_exceptions": metadata_exceptions, "error": None}
            results.append(success)
        except Exception as exc:
            # URLs, tokens and foreign exception text must never enter reports.
            detail = str(exc) if isinstance(exc, ImportFailure) else type(exc).__name__
            results.append({"source_id": source_id, "status": "error",
                            "duration_seconds": round(monotonic() - clock, 3),
                            "warnings": (["Eine ausdrücklich konfigurierte WFS-Zählmetadaten-Ausnahme wurde angewendet; Details stehen unter metadata_exceptions."]
                                         if metadata_exceptions else []),
                            "metadata_exceptions": metadata_exceptions, "error": detail})

    report = {"started_at": started, "duration_seconds": round(monotonic() - start_clock, 3),
              "sources": results}
    if report_destination is not None:
        try:
            write_report(report, report_destination)
        except Exception:
            raise ReportWriteFailure(report) from None
    return report
