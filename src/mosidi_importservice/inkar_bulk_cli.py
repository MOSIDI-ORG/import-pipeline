"""Guarded entry point for an already completed INKAR target stage.

``apply`` remains blocked until server-side database disk capacity can be
measured and guarded throughout the transaction. A client disk check is not
evidence about a remote PostgreSQL server volume.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import sys
from typing import Any

from .inkar_bulk import (
    INKARBulkError,
    _normalize_geography_reference,
    _normalize_retained_geographies,
    prepare_inkar_bulk_import,
)
from .inkar_staging import stage_inkar_archive
from .inkar_target_staging import stage_inkar_attributes
from .staging import StageError, _FORMAT, _marker_path, iter_stage_records

_GIB = 1024 ** 3
_MIN_SYSTEM_FREE = 12 * _GIB
_MIN_WORK_FREE = 25 * _GIB
_MAX_STAGE_RECORDS = 5_000
_MAX_RECORD_BYTES = 8 * 1024
_MAX_STAGE_BYTES = 41 * 1024 * 1024


class BulkCLIError(ValueError):
    """A required path or resource guard failed safely."""

    def __init__(self, message: str, *, code: str = "bulk_cli_error"):
        super().__init__(message)
        self.code = code


def _paths(stage_arg: str, report_arg: str) -> tuple[Path, Path]:
    stage = Path(stage_arg)
    report = Path(report_arg)
    if not stage.is_absolute() or not report.is_absolute():
        raise BulkCLIError("Absolute stage and report paths are required")
    try:
        stage = stage.resolve(strict=True)
        report_parent = report.parent.resolve(strict=True)
        report = report_parent / report.name
    except Exception:
        raise BulkCLIError("Stage or report parent is unavailable") from None
    if not stage.is_file() or not _marker_path(stage).is_file() or not report.name:
        raise BulkCLIError("Stage or report path is invalid")
    marker = _marker_path(stage)
    if report in (stage, marker) or report.exists() or report.is_symlink():
        raise BulkCLIError("Report path collides with an existing artifact")
    if stage == marker or marker == report:
        raise BulkCLIError("Report path collides with the stage marker")
    return stage, report


def _disk_roots(stage: Path) -> tuple[Path, Path]:
    if os.name == "nt":
        system = Path(os.environ.get("SystemDrive", "C:") + "\\")
        work = Path(stage.drive + "\\")
    else:
        system = Path("/")
        work = stage
    return system, work


def resource_guard(stage: Path) -> None:
    """Check local C/system and stage/work volumes; never claims DB coverage."""
    system, work = _disk_roots(stage)
    try:
        system_free = shutil.disk_usage(system).free
        work_free = shutil.disk_usage(work).free
    except Exception:
        raise BulkCLIError("Local storage capacity could not be checked") from None
    if system_free < _MIN_SYSTEM_FREE:
        raise BulkCLIError("System volume is below its required free-space reserve")
    if work_free < _MIN_WORK_FREE:
        raise BulkCLIError("Stage volume is below its required free-space reserve")


def _map_volumes(source: Path, target: Path, platform_name: str) -> tuple[Path, set[Path]]:
    if platform_name == "nt":
        system = Path(os.environ.get("SystemDrive", "C:") + "\\")
        work_volumes = {Path(path.drive + "\\") for path in (source, target)}
    else:
        system = Path("/")
        work_volumes = {source.parent, target.parent}
    return system, work_volumes


def resource_guard_paths(source: Path, target: Path) -> None:
    """Guard the system and every local volume used by the source/target stages."""
    system, work_volumes = _map_volumes(source, target, os.name)
    try:
        usage = {volume: shutil.disk_usage(volume).free for volume in work_volumes | {system}}
    except Exception:
        raise BulkCLIError("Local storage capacity could not be checked") from None
    if usage[system] < _MIN_SYSTEM_FREE:
        raise BulkCLIError("System volume is below its required free-space reserve")
    for volume in work_volumes:
        if usage[volume] < _MIN_WORK_FREE:
            raise BulkCLIError("Source or target volume is below its required free-space reserve")


def _map_paths(source_arg: str, target_arg: str, report_arg: str) -> tuple[Path, Path, Path]:
    source, target, report = Path(source_arg), Path(target_arg), Path(report_arg)
    if any(not path.is_absolute() for path in (source, target, report)):
        raise BulkCLIError("Absolute source, target and report paths are required")
    try:
        source = source.resolve(strict=True)
        target = target.parent.resolve(strict=True) / target.name
        report = report.parent.resolve(strict=True) / report.name
    except Exception:
        raise BulkCLIError("A source or destination path is unavailable") from None
    source_marker = _marker_path(source)
    target_marker = _marker_path(target)
    paths = (source, source_marker, target, target_marker, report)
    normalized = [os.path.normcase(str(path)) for path in paths]
    if len(set(normalized)) != len(normalized):
        raise BulkCLIError("Source, target, marker and report paths collide")
    if not source.is_file() or not source_marker.is_file():
        raise BulkCLIError("A completed source stage is required")
    if target.exists() or target.is_symlink() or target_marker.exists() or target_marker.is_symlink():
        raise BulkCLIError("Target stage or completion marker already exists")
    if report.exists() or report.is_symlink():
        raise BulkCLIError("Report path already exists")
    if not target.name or not report.name:
        raise BulkCLIError("Target stage and report paths are invalid")
    return source, target, report


def run_map(source_arg: str, target_arg: str, source_id: str, indicator_fields: list[str],
            report_arg: str) -> tuple[dict[str, Any], int]:
    """Locally map a complete raw stage; do not connect to a database."""
    result: dict[str, Any] = {
        "operation": "map", "status": "failed", "stage_published": False,
        "source_id": None,
        "indicator_fields": None,
        "source_records": None, "target_records": None, "target_sha256": None,
        "database_accessed": False,
    }
    report_fd = None
    stage_published = False
    stage_attempted = False
    target: Path | None = None
    code = 2
    try:
        source, target, report_path = _map_paths(source_arg, target_arg, report_arg)
        report_fd = _reserve_report(report_path)
        if (not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200 or
                "://" in source_id or re.search(r"(?:token|password|passwd|secret|authorization)\s*[:=]", source_id, re.I)):
            raise BulkCLIError("Source identifier is invalid")
        if (not isinstance(indicator_fields, list) or not indicator_fields or
                any(field not in {"Bereich", "Kuerzel", "Indikator", "ID"} for field in indicator_fields) or
                "Indikator" not in indicator_fields or len(set(indicator_fields)) != len(indicator_fields)):
            raise BulkCLIError("Explicit INKAR indicator fields are invalid")
        result.update(source_id=source_id, indicator_fields=list(indicator_fields))
        guard = lambda: resource_guard_paths(source, target)
        guard()
        stage_attempted = True
        staged = stage_inkar_attributes(
            source, target,
            {"source_id": source_id, "granularity": "Gemeindeebene",
             "indicator_fields": indicator_fields},
            guard,
        )
        stage_published = True
        result.update(status="mapped", stage_published=True,
                      source_records=staged.mapping.rows_read,
                      target_records=staged.mapping.rows_mapped,
                      target_sha256=staged.stage.sha256)
        code = 0
    except Exception as exc:
        # Expose only stable error classes/codes; source contents and paths stay local.
        uncertain = bool(stage_attempted and target is not None and
                         (target.exists() or target.is_symlink() or
                          _marker_path(target).exists() or _marker_path(target).is_symlink()))
        result.update(status="stage_published_report_pending" if stage_published else
                      "stage_publication_unknown" if uncertain else "failed",
                      stage_published=True if stage_published else None if uncertain else False,
                      error=exc.code if isinstance(exc, BulkCLIError) else
                      "stage_integrity_failure" if isinstance(exc, StageError) else type(exc).__name__)
    finally:
        if report_fd is not None:
            try:
                _write_report(report_fd, result)
            except Exception:
                published = result["stage_published"]
                result.update(status="stage_published_report_failed" if published is True else
                              "stage_publication_unknown_report_failed" if published is None else "report_write_failed",
                              stage_published=published, error="report_write_failed")
                code = 3
            finally:
                os.close(report_fd)
    if result["status"] != "mapped":
        return result, code if code == 3 else 2
    return result, 0


def _archive_paths(archive_arg: str, stage_arg: str, index_arg: str,
                   report_arg: str) -> tuple[Path, Path, Path, Path]:
    archive, stage, index, report = map(Path, (archive_arg, stage_arg, index_arg, report_arg))
    if any(not path.is_absolute() for path in (archive, stage, index, report)):
        raise BulkCLIError("Absolute archive, stage, index and report paths are required")
    archive_was_symlink = archive.is_symlink()
    try:
        archive = archive.resolve(strict=True)
        stage = stage.parent.resolve(strict=True) / stage.name
        index = index.parent.resolve(strict=True) / index.name
        report = report.parent.resolve(strict=True) / report.name
    except Exception:
        raise BulkCLIError("An archive or output parent is unavailable") from None
    marker = _marker_path(stage)
    index_sidecars = tuple(Path(str(index) + suffix) for suffix in ("-wal", "-shm", "-journal"))
    outputs = (stage, marker, index, *index_sidecars, report)
    all_paths = (archive, *outputs)
    normalized = [os.path.normcase(str(path)) for path in all_paths]
    if len(set(normalized)) != len(normalized):
        raise BulkCLIError("Archive, stage, marker, index and report paths collide")
    if archive_was_symlink or not archive.is_file():
        raise BulkCLIError("A regular local archive file is required")
    if (not stage.name or not index.name or not report.name or
            any(path.exists() or path.is_symlink() for path in outputs)):
        raise BulkCLIError("Every output path must be new")
    try:
        stage_device = stage.parent.stat().st_dev
        if index.parent.stat().st_dev != stage_device or report.parent.stat().st_dev != stage_device:
            raise BulkCLIError("Stage, index and report must use the same local volume")
    except BulkCLIError:
        raise
    except Exception:
        raise BulkCLIError("Output volume could not be verified") from None
    return archive, stage, index, report


def _archive_signature(archive: Path) -> tuple[int, int, int, int, int]:
    try:
        with archive.open("rb") as stream:
            info = os.fstat(stream.fileno())
        return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
    except Exception:
        raise BulkCLIError("Archive file is unavailable", code="archive_unavailable") from None


def run_stage_archive(archive_arg: str, member: str, stage_arg: str, index_arg: str,
                      report_arg: str, *, max_archive_bytes: int,
                      raumbezug: str | None = None) -> tuple[dict[str, Any], int]:
    """Build a raw INKAR stage from a local archive without database access."""
    result: dict[str, Any] = {
        "operation": "stage-archive", "status": "failed", "stage_published": False,
        "stage_records": None, "stage_sha256": None, "archive_bytes": None,
        "index_state": "not_started", "source_signature_status": "unchecked",
        "database_accessed": False,
    }
    report_fd = None
    stage_attempted = False
    stage: Path | None = None
    index: Path | None = None
    code = 2
    try:
        if (isinstance(max_archive_bytes, bool) or not isinstance(max_archive_bytes, int)
                or max_archive_bytes < 1):
            raise BulkCLIError("A positive archive size limit is required", code="invalid_archive_limit")
        if not isinstance(member, str) or not member or "\x00" in member:
            raise BulkCLIError("A ZIP member name is required", code="invalid_zip_member")
        archive, stage, index, report_path = _archive_paths(
            archive_arg, stage_arg, index_arg, report_arg)
        report_fd = _reserve_report(report_path)
        archive_signature = _archive_signature(archive)
        archive_bytes = archive_signature[2]
        if archive_bytes < 1 or archive_bytes > max_archive_bytes:
            raise BulkCLIError("Archive size is outside the configured limit", code="archive_over_limit")
        result["source_signature_status"] = "bound"
        if raumbezug is not None and (not raumbezug.strip() or len(raumbezug) > 200):
            raise BulkCLIError("The optional Raumbezug filter is invalid", code="invalid_raumbezug")
        result["archive_bytes"] = archive_bytes
        def guard() -> None:
            resource_guard_paths(archive, stage)

        def verify_archive_signature() -> None:
            if _archive_signature(archive) != archive_signature:
                raise BulkCLIError("Archive changed during staging", code="archive_changed")

        guard()
        stage_attempted = True
        result["index_state"] = "unknown"
        staged = stage_inkar_archive(
            {"path": archive, "zip_member": member, "delimiter": ";", "encoding": "utf-8"},
            stage, index, guard, raumbezug=raumbezug,
            expected_archive_signature=archive_signature,
            publication_guard=verify_archive_signature,
        )
        result.update(status="staged", stage_published=True, index_state="complete",
                      stage_records=staged.records, stage_sha256=staged.sha256)
        code = 0
        try:
            post_signature = _archive_signature(archive)
        except BulkCLIError as exc:
            result.update(status="stage_published_source_check_failed",
                          source_signature_status="unavailable_after_publication",
                          error=exc.code)
            code = 2
        else:
            if post_signature != archive_signature:
                result.update(status="stage_published_source_changed",
                              source_signature_status="changed_after_publication",
                              error="archive_changed_after_publication")
                code = 2
    except Exception as exc:
        uncertain = bool(stage_attempted and stage is not None and
                         (stage.exists() or stage.is_symlink() or
                          _marker_path(stage).exists() or _marker_path(stage).is_symlink()))
        source_signature_status = (
            "changed_during_staging"
            if isinstance(exc, BulkCLIError) and exc.code == "archive_changed"
            else result["source_signature_status"]
        )
        result.update(status="stage_publication_unknown" if uncertain else "failed",
                      stage_published=None if uncertain else False,
                      source_signature_status=source_signature_status,
                      error=exc.code if isinstance(exc, BulkCLIError) else
                      "stage_integrity_failure" if isinstance(exc, StageError) else type(exc).__name__)
    finally:
        if report_fd is not None:
            try:
                _write_report(report_fd, result)
            except Exception:
                published = result["stage_published"]
                result.update(status="stage_published_report_failed" if published is True else
                              "stage_publication_unknown_report_failed" if published is None else
                              "report_write_failed", stage_published=published,
                              error="report_write_failed")
                code = 3
            finally:
                os.close(report_fd)
    return result, 0 if result["status"] == "staged" else code if code == 3 else 2


def _stage_signature(stage: Path) -> tuple[tuple[int, ...], tuple[int, ...]]:
    try:
        paths = (stage, _marker_path(stage))
        signatures = []
        for path in paths:
            info = path.stat()
            signatures.append((info.st_dev, info.st_ino, info.st_size,
                               info.st_mtime_ns, info.st_ctime_ns))
        return signatures[0], signatures[1]
    except Exception:
        raise BulkCLIError("Stage files are unavailable", code="stage_files_unavailable") from None


def _bounded_marker(stage: Path) -> tuple[int, tuple[tuple[int, ...], tuple[int, ...]]]:
    signature = _stage_signature(stage)
    try:
        metadata = json.loads(_marker_path(stage).read_text(encoding="utf-8"))
    except Exception:
        raise BulkCLIError("Stage marker is invalid", code="stage_marker_invalid") from None
    if (not isinstance(metadata, dict) or metadata.get("format") != _FORMAT
            or metadata.get("complete") is not True):
        raise BulkCLIError("Stage marker is invalid", code="stage_marker_invalid")
    records = metadata.get("records")
    if isinstance(records, bool) or not isinstance(records, int) or records < 0:
        raise BulkCLIError("Stage marker count is invalid", code="stage_marker_invalid")
    if records > _MAX_STAGE_RECORDS:
        raise BulkCLIError("Stage marker exceeds the small-check limit",
                           code="stage_marker_over_limit")
    compressed_bytes = metadata.get("compressed_bytes")
    if (isinstance(compressed_bytes, bool) or not isinstance(compressed_bytes, int)
            or compressed_bytes < 0 or compressed_bytes > _MAX_STAGE_BYTES
            or signature[0][2] != compressed_bytes):
        raise BulkCLIError("Stage size does not match the bounded marker",
                           code="stage_size_mismatch")
    digest = metadata.get("sha256")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise BulkCLIError("Stage marker digest is invalid", code="stage_marker_invalid")
    return records, signature


def validate_small_stage(stage: Path, guard: Any) -> tuple[int, tuple[tuple[int, ...], tuple[int, ...]]]:
    """Fully verify a bounded stage before any database connection is opened."""
    guard()
    expected, initial_signature = _bounded_marker(stage)
    if expected == 0:
        raise BulkCLIError("Empty stage is not importable", code="stage_empty")
    actual = 0
    try:
        for _record in iter_stage_records(stage, guard, max_record_bytes=_MAX_RECORD_BYTES):
            actual += 1
            if actual > _MAX_STAGE_RECORDS:
                raise BulkCLIError("Stage data exceeds the small-check limit",
                                   code="stage_actual_over_limit")
            if actual % 100 == 0:
                guard()
    except BulkCLIError:
        raise
    except StageError:
        raise BulkCLIError("Stage failed full integrity validation",
                           code="stage_integrity_failure") from None
    except Exception:
        raise BulkCLIError("Stage failed full integrity validation",
                           code="stage_integrity_failure") from None
    if actual != expected:
        raise BulkCLIError("Stage record count differs from its marker",
                           code="stage_record_count_mismatch")
    guard()
    if _stage_signature(stage) != initial_signature:
        raise BulkCLIError("Stage changed during preflight", code="stage_changed")
    return actual, initial_signature


def _reserve_report(path: Path) -> int:
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    try:
        return os.open(path, flags, 0o600)
    except Exception:
        raise BulkCLIError("Report path could not be exclusively reserved") from None


def _write_report(fd: int, report: dict[str, Any]) -> None:
    payload = (json.dumps(report, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
    os.lseek(fd, 0, os.SEEK_SET)
    os.ftruncate(fd, 0)
    with os.fdopen(os.dup(fd), "wb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())


def run(operation: str, stage_arg: str, source_id: str, report_arg: str, *,
        missing_geography: str = "error", allowed_missing_geography_codes: list[str] | None = None,
        geography_reference: tuple[str, str] | None = None) -> tuple[dict[str, Any], int]:
    if operation not in {"check", "apply"}:
        return {"status": "error", "error": "invalid_operation"}, 2
    report_fd = None
    report_path: Path | None = None
    return_code = 2
    result: dict[str, Any] = {
        "operation": operation,
        "status": "error",
        "database_storage_checked": False,
        "stage_checked_before_database": False,
        "stage_records": None,
        "counts": {"inserted": None, "changed": None, "deleted": None},
        "counts_known": False,
    }
    try:
        if operation != "check" and (missing_geography != "error" or
                                     allowed_missing_geography_codes is not None or
                                     geography_reference is not None):
            raise BulkCLIError("Geography options are available only for check", code="invalid_geography_options")
        if missing_geography not in {"error", "retain_with_warning"}:
            raise BulkCLIError("Unsupported check policy", code="invalid_geography_options")
        if missing_geography == "retain_with_warning" and allowed_missing_geography_codes is None:
            raise BulkCLIError("An explicit missing-geography allowlist is required", code="invalid_geography_options")
        try:
            allowed_codes = _normalize_retained_geographies(missing_geography, allowed_missing_geography_codes)
            reference = _normalize_geography_reference(geography_reference)
        except INKARBulkError:
            raise BulkCLIError("Invalid geography options", code="invalid_geography_options") from None
        if not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200:
            raise BulkCLIError("Source identifier is invalid")
        stage, report_path = _paths(stage_arg, report_arg)
        report_fd = _reserve_report(report_path)
        resource_guard(stage)
        if operation == "apply":
            result.update(status="blocked", error="database_storage_reserve_unverifiable")
        else:
            guard = lambda: resource_guard(stage)
            staged_count, stage_signature = validate_small_stage(stage, guard)
            result.update(stage_records=staged_count, stage_checked_before_database=True)
            dsn = os.environ.get("MOSIDI_DATABASE_DSN")
            if not dsn:
                raise BulkCLIError("MOSIDI_DATABASE_DSN is not configured")
            import psycopg

            connection = None
            try:
                if _stage_signature(stage) != stage_signature:
                    raise BulkCLIError("Stage changed after preflight", code="stage_changed")
                connection = psycopg.connect(dsn, connect_timeout=15)
                def guarded_stage() -> None:
                    resource_guard(stage)
                    if _stage_signature(stage) != stage_signature:
                        raise BulkCLIError("Stage changed during import", code="stage_changed")
                prepared = prepare_inkar_bulk_import(
                    connection, stage, source_id, lambda record: record, guarded_stage,
                    missing_geography=missing_geography,
                    allowed_missing_geography_codes=allowed_codes,
                    geography_reference=reference,
                )
                result.update(status=prepared.status, stage_records=prepared.records,
                              geography_reference=list(reference), missing_geography=missing_geography,
                              unreferenced_geography_records=prepared.unreferenced_geography_records,
                              unreferenced_geography_codes=list(prepared.unreferenced_geography_codes),
                              counts={"inserted": 0, "changed": 0, "deleted": 0},
                              counts_known=True)
                return_code = 0
            finally:
                if connection is not None:
                    connection.close()
    except Exception as exc:
        # Exception messages can contain DSNs, paths, SQL parameters or server details.
        result.update(status="failed_or_commit_state_unknown" if operation == "apply" else "failed",
                      error=exc.code if isinstance(exc, BulkCLIError) else
                      "stage_integrity_failure" if isinstance(exc, StageError) else type(exc).__name__)
        return_code = 2
    finally:
        if report_fd is not None:
            try:
                _write_report(report_fd, result)
            except Exception:
                result.update(status="report_write_failed", error="report_write_failed")
                return_code = 3
            finally:
                os.close(report_fd)
    return result, return_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guarded INKAR staging/check/apply")
    sub = parser.add_subparsers(dest="operation", required=True)
    prepare_command = sub.add_parser(
        "prepare-run",
        help="Download and prepare one configured INKAR source without database access",
    )
    prepare_command.add_argument("--config", required=True, metavar="ABSOLUTE_JSON")
    prepare_command.add_argument("--run-id")
    stage_command = sub.add_parser("stage-archive", help="Build a raw stage from an existing local ZIP archive")
    stage_command.add_argument("--archive", required=True, metavar="ABSOLUTE_ARCHIVE")
    stage_command.add_argument("--zip-member", required=True, metavar="MEMBER")
    stage_command.add_argument("--stage", required=True, metavar="NEW_ABSOLUTE_STAGE")
    stage_command.add_argument("--index", required=True, metavar="NEW_ABSOLUTE_INDEX")
    stage_command.add_argument("--report", required=True, metavar="NEW_ABSOLUTE_JSON")
    stage_command.add_argument("--max-archive-bytes", required=True, type=int)
    stage_command.add_argument("--raumbezug")
    map_command = sub.add_parser("map", help="Locally map a verified raw INKAR stage")
    map_command.add_argument("--source-stage", required=True, metavar="ABSOLUTE_SOURCE_STAGE")
    map_command.add_argument("--target-stage", required=True, metavar="NEW_ABSOLUTE_TARGET_STAGE")
    map_command.add_argument("--source-id", required=True)
    map_command.add_argument("--indicator-field", action="append", required=True,
                             choices=("Bereich", "Kuerzel", "Indikator", "ID"))
    map_command.add_argument("--report", required=True, metavar="NEW_ABSOLUTE_JSON")
    for operation in ("check", "apply"):
        command = sub.add_parser(operation)
        command.add_argument("--stage", required=True, metavar="ABSOLUTE_STAGE")
        command.add_argument("--source-id", required=True)
        command.add_argument("--report", required=True, metavar="NEW_ABSOLUTE_JSON")
        if operation == "check":
            command.add_argument("--geography-reference", nargs=2, metavar=("SCHEMA", "TABLE"))
            command.add_argument("--missing-geography", choices=("error", "retain_with_warning"), default="error")
            command.add_argument("--allow-missing-ags", action="append", dest="allowed_missing_geography_codes")
    args = parser.parse_args(argv)
    if args.operation == "prepare-run":
        from .inkar_archive_prepare import run_prepare_run
        report, code = run_prepare_run(args.config, args.run_id)
    elif args.operation == "stage-archive":
        report, code = run_stage_archive(
            args.archive, args.zip_member, args.stage, args.index, args.report,
            max_archive_bytes=args.max_archive_bytes, raumbezug=args.raumbezug,
        )
    elif args.operation == "map":
        report, code = run_map(args.source_stage, args.target_stage, args.source_id,
                               args.indicator_field, args.report)
    else:
        options = ({"missing_geography": args.missing_geography,
                    "allowed_missing_geography_codes": args.allowed_missing_geography_codes,
                    "geography_reference": tuple(args.geography_reference) if args.geography_reference else None}
                   if args.operation == "check" else {})
        report, code = run(args.operation, args.stage, args.source_id, args.report, **options)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
