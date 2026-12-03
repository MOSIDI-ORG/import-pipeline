"""Prepare a downloaded INKAR archive for a later Combined import run.

When ``replace_source_scope`` is true, the subsequent apply replaces all
existing rows owned by source_id INKAR, including other geographic levels;
this archive currently stages municipality rows only, so prior INKAR values at
other levels are removed as part of that explicit replacement.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from typing import Any
from urllib.parse import urlsplit

from .download import download_https_archive
from .inkar_bulk import _normalize_retained_geographies
from .metadata_integration import prepare_inkar_metadata_rows
from .run_paths import make_run_id, resolve_run_path
from .staging import _marker_path


_PATH_FIELDS = (
    "archive_path", "raw_stage_path", "raw_index_path", "raw_report_path",
    "target_stage_path", "mapping_report_path", "combined_config_path",
)
_INDICATOR_FIELDS = {"Bereich", "Kuerzel", "Indikator", "ID"}


class ArchivePrepareError(ValueError):
    """Invalid run configuration or a failed local preparation step."""


def _validate_config(config: Any, config_path: Path, run_id: str) -> dict[str, Any]:
    if not isinstance(config, dict):
        raise ArchivePrepareError("Configuration must be a JSON object")
    required = {"archive_url", "zip_member", "raumbezug", "source_id", "indicator_fields", "max_archive_bytes", *_PATH_FIELDS}
    optional = {
        "archive_sha256", "metadata_rows", "refresh_source_granularities",
        "missing_geography", "allowed_missing_geography_codes",
        "bkg_geopackage_path", "replace_source_scope",
        "sync_inkar_catalog",
    }
    if set(config) - required - optional or required - set(config):
        raise ArchivePrepareError("Configuration fields are incomplete or unsupported")

    url = config["archive_url"]
    parsed = urlsplit(url) if isinstance(url, str) else None
    if (parsed is None or parsed.scheme != "https" or not parsed.hostname or parsed.username or
            parsed.password or parsed.query or parsed.fragment):
        raise ArchivePrepareError("An HTTPS archive URL without query or embedded credentials is required")
    member = config["zip_member"]
    if not isinstance(member, str) or not member or "\x00" in member:
        raise ArchivePrepareError("An explicit ZIP member is required")
    raumbezug = config["raumbezug"]
    # The current mapper writes to Gemeindeebene; do not silently label any
    # other geographic level as a municipality.
    if raumbezug != "Gemeinden":
        raise ArchivePrepareError("Only the INKAR Gemeinden Raumbezug is supported")
    source_id = config["source_id"]
    if (not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200 or
            "://" in source_id or re.search(r"(?:token|password|passwd|secret|authorization)\s*[:=]", source_id, re.I)):
        raise ArchivePrepareError("Source identifier is invalid")
    replace_source_scope = config.get("replace_source_scope", False)
    if (type(replace_source_scope) is not bool
            or (replace_source_scope and source_id != "INKAR")):
        raise ArchivePrepareError("Source replacement must be boolean and is enabled only for source_id INKAR")
    has_explicit_metadata = config.get("metadata_rows") is not None
    sync_inkar_catalog = config.get("sync_inkar_catalog", source_id == "INKAR" and not has_explicit_metadata)
    if (type(sync_inkar_catalog) is not bool
            or (sync_inkar_catalog and source_id != "INKAR")
            or (sync_inkar_catalog and has_explicit_metadata)):
        raise ArchivePrepareError("Automatic catalog sync cannot be combined with explicit metadata rows")
    bkg_geopackage_path: Path | None = None
    if "bkg_geopackage_path" in config:
        raw_bkg_path = config["bkg_geopackage_path"]
        if not isinstance(raw_bkg_path, str) or not raw_bkg_path:
            raise ArchivePrepareError("BKG GeoPackage path must name an existing absolute regular file")
        candidate = Path(raw_bkg_path)
        if not candidate.is_absolute() or candidate.is_symlink() or not candidate.is_file():
            raise ArchivePrepareError("BKG GeoPackage path must name an existing absolute regular file")
        try:
            bkg_geopackage_path = candidate.resolve(strict=True)
        except Exception as exc:
            raise ArchivePrepareError("BKG GeoPackage path cannot be resolved") from exc
    fields = config["indicator_fields"]
    if (not isinstance(fields, list) or not fields or "Indikator" not in fields or
            any(field not in _INDICATOR_FIELDS for field in fields) or len(set(fields)) != len(fields)):
        raise ArchivePrepareError("Explicit INKAR indicator fields are required")
    max_bytes = config["max_archive_bytes"]
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        raise ArchivePrepareError("A positive maximum archive size is required")
    archive_sha = config.get("archive_sha256")
    if archive_sha is not None and (not isinstance(archive_sha, str) or re.fullmatch(r"[0-9a-fA-F]{64}", archive_sha) is None):
        raise ArchivePrepareError("Archive SHA-256 is invalid")

    refresh_metadata = config.get("refresh_source_granularities", False)
    try:
        prepared_metadata = prepare_inkar_metadata_rows(
            source_id, config.get("metadata_rows"),
            refresh_source_granularities=refresh_metadata,
        )
    except Exception as exc:
        raise ArchivePrepareError("INKAR metadata configuration is invalid") from exc

    missing_geography = config.get("missing_geography", "error")
    allowed_missing = config.get("allowed_missing_geography_codes", [])
    if not isinstance(missing_geography, str) or missing_geography not in {"error", "retain_with_warning"}:
        raise ArchivePrepareError("Missing-geography policy is invalid")
    if (not isinstance(allowed_missing, list) or len(allowed_missing) > 10_000 or
            (missing_geography == "error" and allowed_missing) or
            (missing_geography == "retain_with_warning" and not allowed_missing) or
            any(not isinstance(code, str) or re.fullmatch(r"[0-9]{8}", code) is None
                for code in allowed_missing) or
            len(set(allowed_missing)) != len(allowed_missing)):
        raise ArchivePrepareError("Missing-geography allowlist is invalid")
    if missing_geography == "retain_with_warning":
        try:
            normalized_missing = _normalize_retained_geographies(missing_geography, allowed_missing)
        except Exception as exc:
            raise ArchivePrepareError("Missing-geography allowlist is invalid") from exc
    else:
        normalized_missing = ()

    resolved: dict[str, Path] = {}
    for field in _PATH_FIELDS:
        value = config[field]
        if not isinstance(value, str) or "{run_id}" not in value:
            raise ArchivePrepareError(f"{field} must be an absolute path template containing {{run_id}}")
        path = resolve_run_path(value, run_id, field)
        if not path.parent.is_dir():
            raise ArchivePrepareError(f"{field} parent directory must already exist")
        if path.exists() or path.is_symlink():
            raise ArchivePrepareError("Run outputs must be new")
        resolved[field] = path

    archive = resolved["archive_path"]
    raw_stage = resolved["raw_stage_path"]
    target_stage = resolved["target_stage_path"]
    outputs = [
        archive, raw_stage, _marker_path(raw_stage),
        resolved["raw_index_path"],
        *(Path(str(resolved["raw_index_path"]) + suffix) for suffix in ("-wal", "-shm", "-journal")),
        resolved["raw_report_path"], target_stage, _marker_path(target_stage),
        resolved["mapping_report_path"], resolved["combined_config_path"],
    ]
    normalized = [os.path.normcase(str(path.resolve(strict=False))) for path in outputs]
    if len(set(normalized)) != len(normalized):
        raise ArchivePrepareError("Run output paths collide")
    config_key = os.path.normcase(str(config_path.resolve(strict=True)))
    if config_key in set(normalized):
        raise ArchivePrepareError("An output path collides with its configuration")
    if bkg_geopackage_path is not None:
        bkg_key = os.path.normcase(str(bkg_geopackage_path))
        if bkg_key in set(normalized) or bkg_key == config_key:
            raise ArchivePrepareError("BKG GeoPackage input collides with a run output or its configuration")

    return {
        **config, "run_id": run_id, "paths": resolved,
        "prepared_metadata_rows": prepared_metadata,
        "normalized_missing_geography_codes": normalized_missing,
        "resolved_bkg_geopackage_path": bkg_geopackage_path,
        "replace_source_scope": replace_source_scope,
        "sync_inkar_catalog": sync_inkar_catalog,
    }


def _target_stage_sha256(stage: Path, reported_sha256: Any) -> str:
    if not isinstance(reported_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", reported_sha256) is None:
        raise ArchivePrepareError("The target-stage report lacks a valid SHA-256")
    digest = hashlib.sha256()
    try:
        with stage.open("rb") as stream:
            while True:
                block = stream.read(1024 * 1024)
                if not block:
                    break
                digest.update(block)
        marker = json.loads(_marker_path(stage).read_text(encoding="utf-8"))
    except Exception:
        raise ArchivePrepareError("The completed target stage could not be verified") from None
    actual = digest.hexdigest()
    if (actual != reported_sha256 or not isinstance(marker, dict) or
            marker.get("complete") is not True or marker.get("sha256") != actual):
        raise ArchivePrepareError("The target stage changed after mapping")
    return actual


def _publish_config(path: Path, payload: dict[str, Any]) -> None:
    temporary: str | None = None
    try:
        fd, temporary = tempfile.mkstemp(prefix=".mosidi-inkar-config-", suffix=".tmp", dir=path.parent)
        with os.fdopen(fd, "wb") as stream:
            stream.write((json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "nt":
            os.rename(temporary, path)
        else:
            os.link(temporary, path)
            os.unlink(temporary)
        temporary = None
    except Exception:
        raise ArchivePrepareError("Combined INKAR configuration could not be published") from None
    finally:
        if temporary is not None:
            try:
                os.unlink(temporary)
            except OSError:
                pass


def run_prepare_run(config_arg: str | os.PathLike[str], run_id_arg: str | None = None) -> tuple[dict[str, Any], int]:
    """Download, stage, map and publish a Combined-ready config; never access a database."""
    result: dict[str, Any] = {
        "operation": "prepare-run", "status": "failed", "database_accessed": False,
        "run_id": None, "archive_bytes": None, "raw_records": None,
        "target_records": None, "target_stage_sha256": None,
        "combined_config_path": None, "error": None,
    }
    try:
        config_path = Path(config_arg)
        if not config_path.is_absolute() or not config_path.is_file() or config_path.is_symlink():
            raise ArchivePrepareError("An absolute regular configuration file is required")
        run_id = make_run_id(run_id_arg)
        config = json.loads(config_path.read_text(encoding="utf-8"))
        prepared = _validate_config(config, config_path, run_id)
        paths = prepared["paths"]

        from . import inkar_bulk_cli

        def download_guard(required_bytes: int) -> None:
            inkar_bulk_cli.resource_guard_paths(paths["archive_path"], paths["raw_stage_path"])
            free = shutil.disk_usage(paths["archive_path"].parent).free
            if free < required_bytes + inkar_bulk_cli._MIN_WORK_FREE:
                raise ArchivePrepareError("Archive volume cannot retain the configured local reserve")

        result["run_id"] = run_id
        result["combined_config_path"] = str(paths["combined_config_path"])
        result["archive_bytes"] = download_https_archive(
            prepared["archive_url"], paths["archive_path"],
            max_bytes=prepared["max_archive_bytes"], guard=download_guard,
            expected_sha256=prepared.get("archive_sha256"),
        )

        raw_report, raw_code = inkar_bulk_cli.run_stage_archive(
            str(paths["archive_path"]), prepared["zip_member"],
            str(paths["raw_stage_path"]), str(paths["raw_index_path"]),
            str(paths["raw_report_path"]), max_archive_bytes=prepared["max_archive_bytes"],
            raumbezug=prepared["raumbezug"],
        )
        if raw_code != 0 or raw_report.get("status") != "staged":
            result.update(status="raw_stage_failed", error=raw_report.get("error") or "stage_archive_failed")
            return result, 2
        result["raw_records"] = raw_report.get("stage_records")

        map_report, map_code = inkar_bulk_cli.run_map(
            str(paths["raw_stage_path"]), str(paths["target_stage_path"]),
            prepared["source_id"], prepared["indicator_fields"], str(paths["mapping_report_path"]),
        )
        if map_code != 0 or map_report.get("status") != "mapped":
            result.update(status="target_mapping_failed", error=map_report.get("error") or "target_mapping_failed")
            return result, 2
        actual_sha = _target_stage_sha256(paths["target_stage_path"], map_report.get("target_sha256"))
        result["target_records"] = map_report.get("target_records")
        result["target_stage_sha256"] = actual_sha

        combined = {
            "source_id": prepared["source_id"],
            "stage_path": str(paths["target_stage_path"]),
            "expected_stage_sha256": actual_sha,
            "indicator_fields": list(prepared["indicator_fields"]),
        }
        for field in ("metadata_rows", "refresh_source_granularities"):
            if field in prepared:
                combined[field] = prepared[field]
        if "missing_geography" in prepared or "allowed_missing_geography_codes" in prepared:
            combined["missing_geography"] = prepared.get("missing_geography", "error")
            combined["allowed_missing_geography_codes"] = list(prepared["normalized_missing_geography_codes"])
        if prepared["resolved_bkg_geopackage_path"] is not None:
            combined["bkg_geopackage_path"] = str(prepared["resolved_bkg_geopackage_path"])
        combined["replace_source_scope"] = prepared["replace_source_scope"]
        combined["sync_inkar_catalog"] = prepared["sync_inkar_catalog"]
        _publish_config(paths["combined_config_path"], combined)
        result["status"] = "prepared"
        return result, 0
    except Exception as exc:
        result.update(status="failed", error=type(exc).__name__)
        return result, 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Download and prepare a scheduled INKAR source without database access")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--run-id")
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    result, code = run_prepare_run(args.config, args.run_id)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return code
