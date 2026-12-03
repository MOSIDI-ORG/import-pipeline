"""Prepare configured CSV/WFS readers for the generic source-check workflow.

These adapters validate source keys and retain raw source values. MOSIDI target
mapping and database writes are handled by the dedicated pipeline modules.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from .engine import ImportFailure, PreparedSource, Record
from .sources.csv_source import CSVSourceError, read_csv_source
from .sources.wfs import WFSFetchError, fetch_wfs, fetch_wfs_with_report


def prepare_csv(config: Mapping[str, Any]) -> PreparedSource:
    """CSV vollständig lesen und anhand expliziter Quellfelder indizieren.

    ``config`` enthält ``source`` mit der Konfiguration des CSV-Lesers sowie
    ``key_fields`` mit einer nichtleeren Liste von Quellspalten. Alle Werte
    bleiben zunächst Strings. Es findet noch keine Zielmodellzuordnung statt.
    """
    source = config.get("source")
    key_fields = config.get("key_fields")
    if not isinstance(source, Mapping) or not isinstance(key_fields, list) or not key_fields:
        raise ImportFailure("CSV-Quelle und Schlüsselfelder müssen konfiguriert sein.")
    if any(not isinstance(name, str) or not name for name in key_fields):
        raise ImportFailure("CSV-Schlüsselfelder sind ungültig.")
    if len(set(key_fields)) != len(key_fields):
        raise ImportFailure("CSV-Schlüsselfelder sind mehrfach konfiguriert.")
    try:
        rows = read_csv_source(source)
    except CSVSourceError as exc:
        # Der Adapter selbst entfernt Zugangsdaten aus Fehlern.
        raise ImportFailure(f"CSV-Abruf fehlgeschlagen: {exc}") from exc
    records = []
    for row in rows:
        if any(field not in row or not row[field].strip() for field in key_fields):
            raise ImportFailure("Ein CSV-Datensatz hat einen unvollständigen Schlüssel.")
        # JSON-Arrays vermeiden Kollisionen durch Trennzeichen in Quellwerten.
        key = json.dumps([row[field] for field in key_fields], ensure_ascii=False,
                         separators=(",", ":"))
        records.append(Record(key, dict(row)))
    return PreparedSource(records)


def prepare_wfs(config: Mapping[str, Any]) -> PreparedSource:
    """Vollständige WFS-Antwort nach Feature-ID indizieren.

    Koordinatentransformation, Geometrievalidierung und Schema-Mapping sind
    eigenständige, noch ausstehende Verarbeitungsschritte.
    """
    try:
        features = fetch_wfs(config)
    except WFSFetchError as exc:
        # Keine fremden URL- oder Zugangsdaten aus Transportfehlern protokollieren.
        raise ImportFailure("WFS-Abruf oder Vollständigkeitsprüfung fehlgeschlagen.") from exc
    return _prepared_wfs_records(features)


def prepare_wfs_with_report(config: Mapping[str, Any], *,
                            omit_invalid_geometry: bool = False) -> tuple[PreparedSource, tuple[dict[str, Any], ...]]:
    """Prepare features and retain explicitly accepted provider metadata quirks."""
    try:
        fetched = fetch_wfs_with_report(config, omit_invalid_geometry=omit_invalid_geometry)
    except WFSFetchError as exc:
        # Keine fremden URL- oder Zugangsdaten aus Transportfehlern protokollieren.
        raise ImportFailure("WFS-Abruf oder Vollständigkeitsprüfung fehlgeschlagen.") from exc
    return _prepared_wfs_records(fetched.features, allow_missing_properties=omit_invalid_geometry), fetched.metadata_exceptions


def _prepared_wfs_records(features: list[dict], *, allow_missing_properties: bool = False) -> PreparedSource:
    records = []
    for feature in features:
        key = feature.get("id")
        properties = feature.get("properties")
        if key is None or (not isinstance(properties, Mapping) and not allow_missing_properties):
            raise ImportFailure("Ein WFS-Objekt hat keine ID oder keine Attribute.")
        records.append(Record(str(key), {
            "properties": dict(properties) if isinstance(properties, Mapping) else {},
            "geometry": feature.get("geometry"),
        }))
    return PreparedSource(records)
