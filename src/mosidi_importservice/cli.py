"""Nur lesende Prüfung konfigurierter Quellen.

JSON: {"sources": [{"id": "...", "kind": "csv"|"wfs", "config": {...}}]}.
CSV-Konfiguration nutzt ``source.path`` und ``key_fields``; WFS nutzt die
Konfiguration von ``prepare_wfs``. Keine Zielmodell- oder DB-Prüfung.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from .adapters import prepare_csv, prepare_wfs
from .engine import ImportFailure, compare_records

SCOPE = {
    "source_retrieval_and_key_validation_requested": True,
    "target_model_checked": False,
    "postgres_postgis_import_checked": False,
    "geometry_checked": False,
    "acceptance_checked": False,
    "complete_delivery": False,
}


def _validate(document: Any) -> list[dict[str, Any]]:
    if not isinstance(document, dict) or not isinstance(document.get("sources"), list):
        raise ValueError
    sources = document["sources"]
    if not sources:
        raise ValueError
    seen: set[str] = set()
    for item in sources:
        if not isinstance(item, dict) or not isinstance(item.get("id"), str) or not item["id"].strip():
            raise ValueError
        if item["id"] in seen or item.get("kind") not in ("csv", "wfs") or not isinstance(item.get("config"), dict):
            raise ValueError
        seen.add(item["id"])
        cfg = item["config"]
        if item["kind"] == "csv":
            source = cfg.get("source")
            keys = cfg.get("key_fields")
            if (not isinstance(source, dict) or not isinstance(source.get("path"), str)
                    or not source["path"].strip() or "url" in source
                    or not isinstance(keys, list) or not keys
                    or any(not isinstance(key, str) or not key.strip() for key in keys)
                    or len(set(keys)) != len(keys)):
                raise ValueError
        else:
            url = cfg.get("url")
            if not isinstance(url, str) or not url.strip() or not isinstance(cfg.get("type_name"), str) or not cfg["type_name"].strip():
                raise ValueError
            parsed = urlsplit(url)
            if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError
    return sources


def check_sources(config_path: str) -> tuple[dict[str, Any], int]:
    try:
        with Path(config_path).open("r", encoding="utf-8") as stream:
            sources = _validate(json.load(stream))
    except Exception:
        return {"status": "error", "error": "invalid_configuration", "sources": [], "scope": SCOPE}, 2
    results = []
    for item in sources:
        try:
            prepared = (prepare_csv if item["kind"] == "csv" else prepare_wfs)(item["config"])
            compare_records([], prepared.records)
            results.append({"id": item["id"], "kind": item["kind"], "status": "ok", "record_count": len(prepared.records)})
        except Exception:
            results.append({"id": item["id"], "kind": item["kind"], "status": "error", "error": "source_check_failed"})
    status = "ok" if all(row["status"] == "ok" for row in results) else "error"
    return {"status": status, "sources": results, "scope": SCOPE}, (0 if status == "ok" else 1)


def main(argv: list[str] | None = None) -> int:
    import argparse
    parser = argparse.ArgumentParser(description="Read-only source checks")
    parser.add_argument("--check-sources", required=True, metavar="CONFIG.json")
    args = parser.parse_args(argv)
    result, code = check_sources(args.check_sources)
    print(json.dumps(result, ensure_ascii=False))
    return code
