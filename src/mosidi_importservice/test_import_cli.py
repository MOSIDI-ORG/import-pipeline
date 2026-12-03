"""Explicit combined WFS/INKAR apply path for isolated MOSIDI test clusters.

This command never selects a database. It requires the complete pinned test
configuration, a fresh signed lease preflight before each connection, and the
same lease-bound server guard for each independently committed step. It does
not provision target tables or choose an INKAR mapping.
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from datetime import datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import stat
from typing import Any

from .engine import Record, validate_report_destination, write_report
from .metadata_integration import prepare_inkar_metadata_rows
from .staging import StageResult, iter_stage_records
from . import regional_cli, wfs_municipality_cli
from .database_guard_transport import GuardTransportError
from .database_resource_guard import DatabaseResourceGuardError
from .docker_test_guard_config import build_test_guard_factory
from .docker_test_guard_controller import TestGuardControllerError
from .host_guard_lease import LeaseError
from .inkar_bulk import (
    _mapped_values, apply_inkar_bulk_import, prepare_inkar_bulk_import,
)

_TEMP_TABLESPACE = "mosidi_tmp"
_EXPECTED_TEMP_PATH = "/var/lib/postgresql/mosidi_tmp"
_MAX_METADATA_BYTES = 1_048_576
_MAX_METADATA_ROWS = 2_000
_METADATA_TIMESTAMP_FIELDS = frozenset({
    "dct_modified", "dct_issued", "dct_temporal_startdata",
    "dct_temporal_enddate", "imported",
})
_ISO_LOCAL_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?\Z"
)
# Keep both JSONB decimal precision and scale far below PostgreSQL NUMERIC's
# supported limits (131072 significant digits and scale 16383).
_MAX_JSON_DECIMAL_DIGITS = 10_000
_MAX_JSON_DECIMAL_EXPONENT = 10_000
_INKAR_COUNTS = (
    "records", "added", "changed", "deleted", "source_records",
    "accepted_records", "omitted_geography_records", "omitted_geography_codes",
    "omitted_geography_deleted", "source_absent_deleted",
    "unreferenced_geography_records", "unreferenced_geography_codes",
)
_SAFE_GUARD_ERROR_CODES = {
    DatabaseResourceGuardError: frozenset({
        "database_server_identity_mismatch", "database_storage_below_reserve",
        "database_server_sample_stale", "database_temp_tablespace_unverified",
        "database_server_probe_unavailable", "database_filesystem_sample_invalid",
        "database_target_pin_mismatch", "database_docker_unavailable",
        "local_storage_below_reserve", "host_memory_below_reserve",
        "host_memory_probe_unavailable", "host_probe_failed",
    }),
    GuardTransportError: frozenset({
        "host_guard_unavailable", "independent_monitor_failed",
        "database_target_pin_mismatch", "database_storage_below_reserve",
        "host_memory_below_reserve", "host_memory_probe_unavailable", "host_probe_failed",
        "protocol_lease_untrusted", "protocol_lease_missing", "transport_pin_mismatch",
        "resource_limits_invalid",
    }),
    LeaseError: frozenset({
        "lease_renewal_failed", "watchdog_ack_timeout", "watchdog_renewal_rejected",
        "docker_command_failed", "successful_cycle_target_mismatch",
        "parent_process_identity_changed", "docker_endpoint_not_local",
        "host_probe_failed", "independent_monitor_failed",
    }),
    TestGuardControllerError: frozenset({
        "controller_monitor_or_target_failed", "controller_lease_renewal_failed",
        "controller_lease_target_mismatch", "controller_target_unverified",
        "host_probe_failed", "independent_monitor_failed",
    }),
}
_SAFE_SQLSTATE = re.compile(r"[0-9A-Z]{5}\Z")
_SAFE_EXCEPTION_TYPES = {
    ValueError: "ValueError", TypeError: "TypeError", RuntimeError: "RuntimeError",
    OSError: "OSError", ImportError: "ImportError", KeyError: "KeyError",
    IndexError: "IndexError", TimeoutError: "TimeoutError", AssertionError: "AssertionError",
    DatabaseResourceGuardError: "DatabaseResourceGuardError",
    GuardTransportError: "GuardTransportError", LeaseError: "LeaseError",
    TestGuardControllerError: "TestGuardControllerError",
}


class TestImportCLIError(ValueError):
    """Safe validation error; no configuration contents are included."""


_SAFE_EXCEPTION_TYPES[TestImportCLIError] = "TestImportCLIError"


def _failure_diagnostics(exc: BaseException) -> dict[str, str]:
    """Expose only bounded exception metadata; never serialize exception text."""
    error_type = type(exc)
    details = {"error_class": _SAFE_EXCEPTION_TYPES.get(error_type, "Exception")}
    psycopg_error = False
    try:
        import psycopg
        from psycopg import errors as psycopg_errors
        error_types = {psycopg.Error}
        error_types.update(
            candidate for candidate in vars(psycopg_errors).values()
            if isinstance(candidate, type) and issubclass(candidate, psycopg.Error)
        )
        psycopg_error = error_type in error_types
    except Exception:
        pass
    if psycopg_error:
        details["error_class"] = "PsycopgError"
        try:
            sqlstate = getattr(exc, "sqlstate", None)
        except Exception:
            sqlstate = None
        if type(sqlstate) is str and _SAFE_SQLSTATE.fullmatch(sqlstate):
            details["sqlstate"] = sqlstate
    allowed_codes = _SAFE_GUARD_ERROR_CODES.get(error_type, ())
    try:
        code = getattr(exc, "code", None)
    except Exception:
        code = None
    if type(code) is str and code in allowed_codes:
        details["guard_error_code"] = code
    return details


def _reject_json_constant(_value: str) -> None:
    raise ValueError("non-standard JSON constant")


def _unique_json_object(pairs):
    values = {}
    for key, value in pairs:
        if key in values:
            raise ValueError("duplicate key")
        values[key] = value
    return values


def _validate_postgres_text(value: str) -> None:
    if "\x00" in value:
        raise ValueError("NUL is not supported by PostgreSQL text")
    value.encode("utf-8", errors="strict")


def _validate_jsonb_value(value: Any) -> None:
    if isinstance(value, str):
        _validate_postgres_text(value)
    elif isinstance(value, Decimal):
        parts = value.as_tuple()
        if (len(parts.digits) > _MAX_JSON_DECIMAL_DIGITS
                or abs(parts.exponent) > _MAX_JSON_DECIMAL_EXPONENT
                or (value and abs(value.adjusted()) > _MAX_JSON_DECIMAL_DIGITS)):
            raise ValueError("JSONB numeric exceeds the conservative bound")
    elif isinstance(value, list):
        for item in value:
            _validate_jsonb_value(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            _validate_postgres_text(key)
            _validate_jsonb_value(item)


def _stage_pair(stage: Path, label: str) -> Path:
    if not isinstance(stage, Path) or not stage.is_absolute() or stage.is_symlink() or not stage.is_file():
        raise TestImportCLIError(f"An absolute regular {label} stage is required")
    marker = stage.with_name(stage.name + ".complete.json")
    if marker.is_symlink() or not marker.is_file():
        raise TestImportCLIError(f"A completed {label} stage is required")
    return marker


def _validate_report_paths(paths: Sequence[Path], reserved: Sequence[Path]) -> tuple[Path, ...]:
    if len(paths) != 3:
        raise TestImportCLIError("Three distinct report paths are required")
    try:
        validated = tuple(validate_report_destination(path, reserved) for path in paths)
    except Exception:
        raise TestImportCLIError("Reports require new absolute paths in existing directories") from None
    canonical = [path.resolve(strict=False) for path in validated]
    if len(set(canonical)) != len(canonical) or len({p.parent for p in validated}) != 1:
        raise TestImportCLIError("All reports must use distinct files in one existing directory")
    return validated


def _validate_missing_codes(codes: Sequence[str]) -> tuple[str, ...]:
    if (len(codes) > 10_000 or any(len(code) != 8 or not code.isascii() or not code.isdigit()
                                   for code in codes)
            or len(set(codes)) != len(codes)):
        raise TestImportCLIError("Missing-geography codes must be unique eight-digit values")
    return tuple(codes)


def _verify_inkar_stage(stage: Path, source_id: str) -> int:
    """Read and validate the entire mapped stage before the WFS transaction."""
    return _verify_inkar_stage_evidence(stage, source_id).records


def _verify_inkar_stage_evidence(stage: Path, source_id: str) -> StageResult:
    """Return the verified stage identity only after fully validating its rows."""
    if not source_id or len(source_id) > 200:
        raise TestImportCLIError("Invalid INKAR source identifier")
    count = 0
    stream = iter_stage_records(stage, lambda: None)
    try:
        while True:
            try:
                record = next(stream)
            except StopIteration as exhausted:
                evidence = exhausted.value
                break
            if not isinstance(record, Record):
                raise ValueError
            mapped = _mapped_values(record, source_id, lambda item: item)
            # The later bulk writer supports only municipality records with
            # eight-digit keys. Reject a mixed or malformed stage before the
            # independently committed WFS step can start.
            if (mapped[5] != "Gemeindeebene" or not isinstance(mapped[2], str)
                    or re.fullmatch(r"[0-9]{8}", mapped[2]) is None):
                raise ValueError("unsupported municipality scope")
            count += 1
    except Exception:
        raise TestImportCLIError("The complete mapped INKAR stage failed validation") from None
    finally:
        try:
            stream.close()
        except Exception:
            raise TestImportCLIError("The INKAR stage could not be closed safely") from None
    if count == 0:
        raise TestImportCLIError("An empty INKAR stage is not accepted")
    if not isinstance(evidence, StageResult) or evidence.records != count:
        raise TestImportCLIError("INKAR stage evidence is unavailable or inconsistent")
    return evidence


def _read_inkar_metadata(path: Path | None, source_id: str,
                         refresh_source_granularities: bool) -> tuple[dict[str, Any], ...]:
    """Read bounded explicit metadata and apply the existing full validator."""
    rows = None
    if path is not None:
        if not isinstance(path, Path) or not path.is_absolute():
            raise TestImportCLIError("Metadata input must be an absolute regular file")
        try:
            nofollow = getattr(os, "O_NOFOLLOW", None)
            nonblock = getattr(os, "O_NONBLOCK", None)
            if (type(nofollow) is not int or nofollow == 0
                    or type(nonblock) is not int or nonblock == 0):
                raise TestImportCLIError("Secure metadata file opening is unavailable")
            before = os.lstat(path)
            if not stat.S_ISREG(before.st_mode):
                raise TestImportCLIError("Metadata input must be a regular file")
            flags = os.O_RDONLY | nofollow | nonblock
            fd = os.open(path, flags)
            try:
                after = os.fstat(fd)
                if (not stat.S_ISREG(after.st_mode)
                        or before.st_dev != after.st_dev or before.st_ino != after.st_ino
                        or not isinstance(after.st_ino, int) or after.st_ino == 0):
                    raise TestImportCLIError("Metadata input changed during secure opening")
                chunks = []
                total = 0
                while total <= _MAX_METADATA_BYTES:
                    chunk = os.read(fd, min(65_536, _MAX_METADATA_BYTES + 1 - total))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    total += len(chunk)
                if total > _MAX_METADATA_BYTES:
                    raise TestImportCLIError("Metadata input exceeds the size limit")
                raw = b"".join(chunks)
            finally:
                os.close(fd)
            data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object,
                              parse_constant=_reject_json_constant)
            if not isinstance(data, list) or len(data) > _MAX_METADATA_ROWS:
                raise ValueError("invalid metadata row collection")
            rows = data
        except TestImportCLIError:
            raise
        except Exception:
            raise TestImportCLIError("Metadata input is not valid bounded UTF-8 JSON") from None
    try:
        rows = prepare_inkar_metadata_rows(
            source_id, rows,
            refresh_source_granularities=refresh_source_granularities,
        )
    except Exception:
        raise TestImportCLIError("Explicit INKAR metadata failed validation") from None
    for row in rows:
        for field, value in row.items():
            if field in _METADATA_TIMESTAMP_FIELDS:
                if value is not None:
                    if not isinstance(value, str) or not _ISO_LOCAL_TIMESTAMP.fullmatch(value):
                        raise TestImportCLIError("Explicit INKAR metadata has an invalid timestamp type")
                    try:
                        if "." in value:
                            prefix, fraction = value.split(".", 1)
                            parse_value = prefix + "." + fraction.ljust(6, "0")
                        else:
                            parse_value = value
                        parsed = datetime.fromisoformat(parse_value)
                    except ValueError:
                        raise TestImportCLIError("Explicit INKAR metadata has an invalid timestamp type") from None
                    if parsed.tzinfo is not None:
                        raise TestImportCLIError("Explicit INKAR metadata has an invalid timestamp type")
            elif field == "details":
                if value is not None:
                    if not isinstance(value, str):
                        raise TestImportCLIError("Explicit INKAR details must be JSON text or null")
                    try:
                        _validate_postgres_text(value)
                        json_value = json.loads(
                            value, object_pairs_hook=_unique_json_object,
                            parse_float=Decimal, parse_int=Decimal,
                            parse_constant=_reject_json_constant,
                        )
                        _validate_jsonb_value(json_value)
                    except Exception:
                        raise TestImportCLIError("Explicit INKAR details must be JSON text or null") from None
            elif value is not None and not isinstance(value, str):
                raise TestImportCLIError("Explicit INKAR metadata text fields must be strings or null")
            elif isinstance(value, str):
                try:
                    _validate_postgres_text(value)
                except Exception:
                    raise TestImportCLIError("Explicit INKAR metadata text fields must be valid PostgreSQL text") from None
    return rows


def _idle(connection: Any) -> bool:
    status = getattr(getattr(connection, "info", None), "transaction_status", None)
    return getattr(status, "name", None) == "IDLE" or getattr(status, "value", status) == 0


def _configure_temp_tablespace(connection: Any, resource_guard: Any) -> None:
    if not callable(getattr(connection, "commit", None)) or not callable(getattr(connection, "cursor", None)):
        raise TestImportCLIError("A transactional psycopg3 connection is required")
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT set_config('temp_tablespaces', %s, false)", (_TEMP_TABLESPACE,))
        cursor.fetchone()
    finally:
        cursor.close()
    connection.commit()
    cursor = connection.cursor()
    try:
        cursor.execute("SHOW temp_tablespaces")
        row = cursor.fetchone()
    finally:
        cursor.close()
    connection.commit()
    if not isinstance(row, (tuple, list)) or len(row) != 1:
        raise TestImportCLIError("Temporary tablespace readback is incomplete")
    value = row[0]
    if not isinstance(value, str) or value.strip() not in {_TEMP_TABLESPACE, f'"{_TEMP_TABLESPACE}"'}:
        raise TestImportCLIError("The required isolated temporary tablespace is not active")
    snapshot = resource_guard.check(connection)
    identity = getattr(snapshot, "identity", None)
    if (identity is None
            or _TEMP_TABLESPACE not in getattr(identity, "registered_tablespaces", ())
            or getattr(identity, "permanent_tablespace_paths", {}).get(_TEMP_TABLESPACE) != _EXPECTED_TEMP_PATH
            or _TEMP_TABLESPACE not in getattr(identity, "temp_tablespaces", ())
            or getattr(identity, "temp_tablespace_paths", {}).get(_TEMP_TABLESPACE) != _EXPECTED_TEMP_PATH
            or not _idle(connection)):
        raise TestImportCLIError("The pinned server does not attest the configured temp tablespace")


def _connection_and_guard(factory: Any, connection_factory: Callable[[], Any],
                          stage_paths: tuple[Path, Path, Path]) -> tuple[Any, Any]:
    dsn = os.environ.get("MOSIDI_DATABASE_DSN")
    factory.validate_dsn(dsn)
    factory.preflight()
    if not factory.preflight_completed:
        raise TestImportCLIError("A fresh lease preflight is required")
    connection = connection_factory()
    try:
        guard = factory(connection, stage_paths=stage_paths)
        wfs_municipality_cli._require_live_docker_guard(guard)
        return connection, guard
    except Exception:
        try:
            connection.close()
        except Exception:
            pass
        raise


def _inkar_report(result: Any, status: str, commit_status: str,
                  source_id: str, expected_records: int, error: str | None = None) -> dict[str, Any]:
    data: dict[str, Any] = {
        "operation": "inkar-bulk-apply", "status": status,
        "commit_status": commit_status, "source_id": source_id,
        "stage_records_validated": expected_records,
    }
    if result is not None:
        for name in _INKAR_COUNTS:
            value = getattr(result, name, None)
            if value is not None:
                data[name] = list(value) if name.endswith("codes") else value
    if error:
        data["error"] = error
    return data


def _wfs_exception_state(enabled: bool, status: str = "not_verified") -> dict[str, Any]:
    return {
        "brandenburg_numberreturned_zero_exception_enabled": enabled,
        "wfs_exception_provenance_status": status,
        "wfs_exception_provenance_scope": "this_stage_only_no_legacy_inference",
    }


def _execute(args: argparse.Namespace, *, connection_factory: Callable[[], Any] | None = None,
             factory_builder: Callable[[str], Any] | None = None,
             wfs_runner: Callable[..., tuple[dict[str, Any], int]] | None = None,
             inkar_apply: Callable[..., Any] | None = None,
             inkar_prepare: Callable[..., Any] | None = None) -> tuple[dict[str, Any], int]:
    wfs_stage, inkar_stage = args.wfs_stage, args.inkar_stage
    wfs_marker = _stage_pair(wfs_stage, "WFS")
    inkar_marker = _stage_pair(inkar_stage, "INKAR")
    if wfs_stage.resolve() == inkar_stage.resolve():
        raise TestImportCLIError("WFS and INKAR stages must be distinct")
    try:
        args.wfs_config = wfs_municipality_cli._validate_config(
            args.wfs_source_id, args.wfs_ags_prefix, args.allow_initial_replace, args.wfs_max_features)
    except Exception:
        raise TestImportCLIError("Invalid WFS test-import configuration") from None
    allow_wfs_exception = getattr(args, "allow_known_brandenburg_numberreturned_zero", False)
    if type(allow_wfs_exception) is not bool or (allow_wfs_exception and args.wfs_ags_prefix != "12"):
        raise TestImportCLIError("The Brandenburg WFS metadata exception requires AGS prefix 12")
    allowed_codes = _validate_missing_codes(args.allow_missing_ags)
    reports = _validate_report_paths(
        (args.wfs_report, args.inkar_report, args.report),
        (wfs_stage, wfs_marker, inkar_stage, inkar_marker,
         *((args.inkar_metadata_json,) if getattr(args, "inkar_metadata_json", None) is not None else ())),
    )
    wfs_report, inkar_report_path, overall_path = reports
    if args.temp_tablespace != _TEMP_TABLESPACE:
        raise TestImportCLIError("Only the explicitly provisioned mosidi_tmp tablespace is supported")

    config_path = os.environ.get("MOSIDI_TEST_GUARD_CONFIG")
    if not config_path:
        raise TestImportCLIError("An explicit test-guard configuration is required")
    builder = factory_builder or build_test_guard_factory
    connection_factory = connection_factory or regional_cli._connection
    wfs_runner = wfs_runner or wfs_municipality_cli.run_import
    inkar_apply = inkar_apply or apply_inkar_bulk_import
    inkar_prepare = inkar_prepare or prepare_inkar_bulk_import
    factory = builder(config_path)
    factory.validate_dsn(os.environ.get("MOSIDI_DATABASE_DSN"))
    inkar_stage_evidence = _verify_inkar_stage_evidence(inkar_stage, args.inkar_source_id)
    inkar_records = inkar_stage_evidence.records
    metadata_rows = _read_inkar_metadata(
        getattr(args, "inkar_metadata_json", None), args.inkar_source_id,
        getattr(args, "refresh_source_granularities", False),
    )

    wfs_exception_state = _wfs_exception_state(allow_wfs_exception)
    overall: dict[str, Any] = {
        "operation": "combined-mosidi-test-import", "status": "blocked",
        "phase": "preflight", "partial_commit": False, "report_saved": False,
        "wfs": {"status": "not_started", "commit_status": "not_started",
                **wfs_exception_state},
        "inkar": _inkar_report(None, "not_started", "not_started", args.inkar_source_id,
                                inkar_records),
    }
    wfs_result: dict[str, Any] = overall["wfs"]
    inkar_result = overall["inkar"]
    try:
        # Prepare the exact same INKAR stage on its own guarded test connection
        # before WFS can commit. This detects stage/target blockers early, but
        # does not reserve the target; apply below must repeat all checks.
        overall["phase"] = "inkar_preflight"
        connection, guard = _connection_and_guard(
            factory, connection_factory, (inkar_stage, inkar_marker, inkar_report_path.parent))
        if not _idle(connection):
            raise TestImportCLIError("The new INKAR preflight connection is not idle")
        _configure_temp_tablespace(connection, guard)
        resource_check = lambda: guard.check(connection)
        prepared = inkar_prepare(
            connection, inkar_stage, args.inkar_source_id, lambda record: record,
            resource_check, missing_geography=("retain_with_warning" if allowed_codes else "error"),
            allowed_missing_geography_codes=(allowed_codes if allowed_codes else None),
            geography_reference=("public", "Gemeindeebene"),
            expected_stage_sha256=inkar_stage_evidence.sha256,
        )
        if (type(getattr(prepared, "records", None)) is not int
                or prepared.records != inkar_records
                or getattr(prepared, "status", None) != "validated_no_changes"):
            raise TestImportCLIError("INKAR preflight did not validate the complete stage")
        connection.close()
        if getattr(connection, "closed", None) is not True:
            raise TestImportCLIError("INKAR preflight connection close is unverified")
        connection = None

        # Keep the existing WFS result/uncertainty handling and separate writer.
        overall["phase"] = "preflight"
        connection, guard = _connection_and_guard(
            factory, connection_factory, (wfs_stage, wfs_marker, wfs_report.parent))
        # If the runner itself raises, its transaction outcome cannot be
        # inferred. Keep that uncertainty in the top-level result.
        wfs_result = {"status": "in_progress", "commit_status": "unknown",
                      "report_saved": False, **wfs_exception_state}
        overall["wfs"] = wfs_result
        result, code = wfs_runner(
            wfs_stage, args.wfs_source_id, args.wfs_ags_prefix, wfs_report,
            connection=connection, resource_guard=guard,
            allow_initial_replace=args.allow_initial_replace,
            max_features=args.wfs_max_features,
            allow_known_brandenburg_numberreturned_zero=allow_wfs_exception,
        )
        connection = None  # The WFS runner owns and closes this connection.
        wfs_result = result
        overall["wfs"] = result
        if code != 0 or result.get("status") != "success" or not result.get("report_saved"):
            committed = result.get("commit_status") == "committed"
            uncertain = result.get("commit_status") == "unknown"
            overall.update(status=("partial" if committed else "error"), phase="wfs",
                            partial_commit=committed, commit_uncertain=uncertain,
                            reconciliation_required=committed or uncertain,
                            error="wfs_step_did_not_complete")
            return _persist_reports(overall, inkar_result, inkar_report_path, overall_path,
                                    1 if committed or uncertain or code != 2 else 2)

        overall["phase"] = "inkar_preflight"
        connection, guard = _connection_and_guard(
            factory, connection_factory, (inkar_stage, inkar_marker, inkar_report_path.parent))
        if not _idle(connection):
            raise TestImportCLIError("The new INKAR connection is not idle")
        _configure_temp_tablespace(connection, guard)
        resource_check = lambda: guard.check(connection)
        overall["phase"] = "inkar_apply"
        inkar_result = _inkar_report(None, "in_progress", "unknown", args.inkar_source_id,
                                     inkar_records)
        overall["inkar"] = inkar_result
        applied = inkar_apply(
            connection, inkar_stage, args.inkar_source_id, lambda record: record,
            resource_check, missing_geography=("retain_with_warning" if allowed_codes else "error"),
            allowed_missing_geography_codes=(allowed_codes if allowed_codes else None),
            geography_reference=("public", "Gemeindeebene"),
            metadata_rows=metadata_rows,
            refresh_source_granularities=getattr(args, "refresh_source_granularities", False),
            expected_stage_sha256=inkar_stage_evidence.sha256,
        )
        inkar_result = _inkar_report(applied, "success", "committed", args.inkar_source_id,
                                     inkar_records)
        overall["inkar"] = inkar_result
        try:
            connection.close()
            connection = None
        except Exception:
            overall.update(status="error", phase="inkar_close", partial_commit=False,
                            commit_uncertain=False, reconciliation_required=False,
                            error="connection_close_failed")
            return _persist_reports(overall, inkar_result, inkar_report_path, overall_path, 1)
        overall.update(status="success", phase="complete", partial_commit=False)
        return _persist_reports(overall, inkar_result, inkar_report_path, overall_path, 0)
    except Exception as exc:
        failure_diagnostics = _failure_diagnostics(exc)
        if 'connection' in locals() and connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        wfs_committed = wfs_result.get("commit_status") == "committed"
        wfs_uncertain = wfs_result.get("commit_status") == "unknown"
        inkar_committed = inkar_result.get("commit_status") == "committed"
        inkar_started = overall.get("phase") == "inkar_apply"
        if not inkar_committed:
            inkar_result = _inkar_report(None, "error", "unknown" if inkar_started else "not_started",
                                         args.inkar_source_id, inkar_records,
                                         "step_failed")
            if inkar_started:
                inkar_result["failure_diagnostics"] = failure_diagnostics
            overall["inkar"] = inkar_result
        commit_uncertain = wfs_uncertain or (inkar_started and not inkar_committed)
        partial = wfs_committed and not inkar_committed
        overall.update(
            status=("partial" if partial else ("error" if commit_uncertain else "blocked")),
            phase=overall.get("phase", "preflight"),
            partial_commit=partial,
            commit_uncertain=commit_uncertain,
            reconciliation_required=partial or commit_uncertain,
            error="combined_import_step_failed",
            failure_diagnostics=failure_diagnostics,
        )
        return _persist_reports(overall, inkar_result, inkar_report_path, overall_path,
                                1 if partial or commit_uncertain or inkar_committed else 2)


def _persist_reports(overall: dict[str, Any], inkar: dict[str, Any],
                     inkar_path: Path, overall_path: Path, code: int) -> tuple[dict[str, Any], int]:
    try:
        inkar["report_saved"] = True
        write_report(inkar, inkar_path)
        overall["report_saved"] = True
        write_report(overall, overall_path)
    except Exception:
        inkar["report_saved"] = False
        overall["report_saved"] = False
        overall["status"] = "report_error"
        overall["error"] = "report_write_failed"
        return overall, 3
    return overall, code


def _parser(*, apply_command: str = "apply") -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Apply WFS and INKAR only to a pinned mosidi-test database")
    sub = parser.add_subparsers(dest="command", required=True)
    apply = sub.add_parser(apply_command, help="apply one WFS stage followed by one INKAR stage")
    apply.add_argument("--wfs-stage", required=True, type=Path)
    apply.add_argument("--wfs-source-id", required=True)
    apply.add_argument("--wfs-ags-prefix", required=True)
    apply.add_argument("--wfs-report", required=True, type=Path)
    apply.add_argument("--wfs-max-features", type=int, default=5_000)
    apply.add_argument("--allow-initial-replace", action="store_true",
                       help="explicitly allow replacing unowned test geometry on initial WFS apply")
    apply.add_argument("--allow-known-brandenburg-numberreturned-zero", action="store_true",
                       help="explicitly accept only the verified Brandenburg app:gem numberReturned=0 stage exception")
    apply.add_argument("--inkar-stage", required=True, type=Path)
    apply.add_argument("--inkar-source-id", required=True)
    apply.add_argument("--inkar-report", required=True, type=Path)
    apply.add_argument("--inkar-metadata-json", type=Path,
                       help="optional bounded JSON array of explicit INKAR metadata rows")
    apply.add_argument("--refresh-source-granularities", action="store_true",
                       help="explicitly refresh source_granularities after metadata insertion")
    apply.add_argument("--allow-missing-ags", action="append", default=[], metavar="CODE",
                       help="explicit eight-digit code permitted to remain without geometry; repeat per code")
    apply.add_argument("--temp-tablespace", required=True)
    apply.add_argument("--report", required=True, type=Path, help="overall JSON report path")
    return parser


def main(argv: list[str] | None = None, *, apply_command: str = "apply") -> int:
    args = _parser(apply_command=apply_command).parse_args(argv)
    try:
        report, code = _execute(args)
    except Exception as exc:
        allow_exception = getattr(args, "allow_known_brandenburg_numberreturned_zero", False) is True
        report = {"operation": "combined-mosidi-test-import", "status": "blocked",
                  "phase": "validation", "partial_commit": False,
                  "report_saved": False, "error": "validation_or_preflight_failed",
                  "failure_diagnostics": _failure_diagnostics(exc),
                  "wfs": {"status": "not_started", "commit_status": "not_started",
                          **_wfs_exception_state(allow_exception)}}
        code = 2
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
