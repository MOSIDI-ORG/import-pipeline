"""Bounded, read-only inventory of an operator-named source in MOSIDI."""
from __future__ import annotations

from typing import Any, Callable

from .postgres_store import PostgresStore

_TARGET = "public.dashboard_data_de"
_MAP = "pipeline_meta.mosidi_import_record_map"
_MAX_GRANULARITIES = 50
_DEFAULT_STATEMENT_TIMEOUT_MS = 900_000
_MIN_STATEMENT_TIMEOUT_MS = 1_000
_MAX_STATEMENT_TIMEOUT_MS = 3_600_000
_BEGIN = "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
_TIMEOUTS = (
    "SET LOCAL lock_timeout = '2000ms'",
    "SET LOCAL idle_in_transaction_session_timeout = '20000ms'",
)


class TargetInventoryError(RuntimeError):
    """Safe inventory failure code; never includes server or DSN text."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _is_idle(connection: Any) -> bool:
    status = getattr(getattr(connection, "info", None), "transaction_status", None)
    if getattr(status, "name", None) == "IDLE":
        return True
    try:
        return status is not None and int(status) == 0
    except (TypeError, ValueError):
        return False


def _source_id(value: Any) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 200:
        raise TargetInventoryError("invalid_source_id")
    return value


def _statement_timeout(value: Any) -> int:
    if type(value) is not int or not _MIN_STATEMENT_TIMEOUT_MS <= value <= _MAX_STATEMENT_TIMEOUT_MS:
        raise TargetInventoryError("statement_timeout_out_of_range")
    return value


def _one(cursor: Any) -> Any:
    row = cursor.fetchone()
    if not isinstance(row, (tuple, list)) or len(row) != 1:
        raise TargetInventoryError("unexpected_catalog_result")
    return row[0]


def _column_types(cursor: Any, schema: str, table: str) -> dict[str, tuple[str, str]]:
    cursor.execute(
        "SELECT column_name, data_type, udt_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
        (schema, table),
    )
    rows = cursor.fetchall()
    if not isinstance(rows, list) or any(
        not isinstance(row, (tuple, list)) or len(row) != 3
        or any(not isinstance(value, str) for value in row) for row in rows
    ):
        raise TargetInventoryError("target_schema_unreadable")
    return {row[0]: (row[1], row[2]) for row in rows}


def _is_text_type(column: tuple[str, str]) -> bool:
    return column in {("text", "text"), ("character varying", "varchar")}


def _target_rows(cursor: Any, source_id: str, has_percentile: bool) -> list[dict[str, Any]]:
    percentile_select = (
        "count(*) FILTER (WHERE wert_percentile IS NOT NULL), "
        "min(wert_percentile)::text, max(wert_percentile)::text"
        if has_percentile else "NULL::bigint, NULL::text, NULL::text"
    )
    cursor.execute(
        "SELECT granularity, count(*), " + percentile_select + " "
        f"FROM {_TARGET} WHERE source=%s GROUP BY granularity "
        "ORDER BY granularity NULLS FIRST LIMIT %s",
        (source_id, _MAX_GRANULARITIES + 1),
    )
    rows = cursor.fetchall()
    if not isinstance(rows, list) or len(rows) > _MAX_GRANULARITIES:
        raise TargetInventoryError("granularity_inventory_exceeds_limit")
    result = []
    for row in rows:
        if not isinstance(row, (tuple, list)) or len(row) != 5:
            raise TargetInventoryError("target_query_result_invalid")
        granularity, count, percentile_count, percentile_min, percentile_max = row
        if type(count) is not int or count < 0:
            raise TargetInventoryError("target_count_invalid")
        item: dict[str, Any] = {"granularity": granularity, "rows": count}
        if has_percentile:
            if type(percentile_count) is not int or percentile_count < 0 or percentile_count > count:
                raise TargetInventoryError("percentile_count_invalid")
            item["wert_percentile"] = {
                "present_rows": percentile_count,
                "minimum": percentile_min,
                "maximum": percentile_max,
            }
        result.append(item)
    return result


def _ownership_inventory(cursor: Any, source_id: str) -> dict[str, Any] | None:
    cursor.execute("SELECT pg_catalog.to_regclass(%s)", (_MAP,))
    if _one(cursor) is None:
        return None
    try:
        PostgresStore._validate_map(cursor)
    except Exception:
        raise TargetInventoryError("ownership_ledger_schema_unverified") from None
    cursor.execute(
        "SELECT count(*) FILTER (WHERE m.active), "
        "count(*) FILTER (WHERE NOT m.active), "
        "count(*) FILTER (WHERE m.active AND d.id IS NULL), "
        "count(*) FILTER (WHERE m.active AND d.id IS NOT NULL AND d.source IS DISTINCT FROM %s) "
        f"FROM {_MAP} m LEFT JOIN {_TARGET} d ON d.id=m.target_id WHERE m.source_id=%s",
        (source_id, source_id),
    )
    row = cursor.fetchone()
    if (not isinstance(row, (tuple, list)) or len(row) != 4
            or any(type(value) is not int or value < 0 for value in row)):
        raise TargetInventoryError("ownership_counts_invalid")
    cursor.execute(
        "SELECT d.granularity, count(*), "
        "count(*) FILTER (WHERE m.source_id=%s), "
        "count(*) FILTER (WHERE m.target_id IS NOT NULL AND m.source_id IS DISTINCT FROM %s), "
        "count(*) FILTER (WHERE m.target_id IS NULL) "
        f"FROM {_TARGET} d LEFT JOIN {_MAP} m ON m.target_id=d.id AND m.active "
        "WHERE d.source=%s GROUP BY d.granularity "
        "ORDER BY d.granularity NULLS FIRST LIMIT %s",
        (source_id, source_id, source_id, _MAX_GRANULARITIES + 1),
    )
    ownership_rows = cursor.fetchall()
    if not isinstance(ownership_rows, list) or len(ownership_rows) > _MAX_GRANULARITIES:
        raise TargetInventoryError("ownership_by_granularity_exceeds_limit")
    rows = []
    for item in ownership_rows:
        if (not isinstance(item, (tuple, list)) or len(item) != 5
                or any(type(value) is not int or value < 0 for value in item[1:])
                or sum(item[2:]) != item[1]):
            raise TargetInventoryError("ownership_by_granularity_invalid")
        rows.append({
            "granularity": item[0],
            "target_rows": item[1],
            "owned_by_requested_source": item[2],
            "owned_by_other_source": item[3],
            "without_active_owner": item[4],
        })
    return {
        "status": "schema_verified",
        "active_mappings_for_source_id": row[0],
        "inactive_tombstones_for_source_id": row[1],
        "active_mappings_without_target_row": row[2],
        "active_mappings_with_different_target_source": row[3],
        "source_target_rows_by_ownership_and_granularity": rows,
        "ownership_semantics": (
            "For rows whose target source equals source_id: owned_by_requested_source has an active "
            "ledger mapping with the same source_id; owned_by_other_source has an active mapping "
            "under a different source_id; without_active_owner has no active mapping."
        ),
    }


def inspect_target(
    source_id: str,
    connection_factory: Callable[[], Any],
    statement_timeout_ms: int = _DEFAULT_STATEMENT_TIMEOUT_MS,
) -> tuple[dict[str, Any], int]:
    """Read target counts in an explicit read-only transaction; never provision or commit."""
    base: dict[str, Any] = {
        "schema": "mosidi-target-inventory-v1",
        "operation": "read-only-target-inventory",
        "status": "failed",
        "writes_performed": False,
        "transaction_mode": "unverified",
        "transaction_end": "unverified",
    }
    connection = None
    cursor = None
    transaction_started = False
    result = dict(base)
    exit_code = 2
    try:
        source_id = _source_id(source_id)
        result["source_id"] = source_id
        statement_timeout_ms = _statement_timeout(statement_timeout_ms)
        result["statement_timeout_ms"] = statement_timeout_ms
        if not callable(connection_factory):
            raise TargetInventoryError("connection_factory_invalid")
        connection = connection_factory()
        if connection is None or not callable(getattr(connection, "cursor", None)):
            raise TargetInventoryError("database_connection_invalid")
        if not _is_idle(connection):
            raise TargetInventoryError("database_connection_not_idle")
        if not isinstance(getattr(connection, "autocommit", None), bool):
            raise TargetInventoryError("database_transaction_mode_unverifiable")
        # Switch only an idle, freshly owned connection to explicit SQL transaction mode.
        connection.autocommit = True
        cursor = connection.cursor()
        transaction_started = True
        cursor.execute(_BEGIN)
        result["transaction_mode"] = "read_only_repeatable_read"
        for statement in _TIMEOUTS:
            cursor.execute(statement)
        cursor.execute(f"SET LOCAL statement_timeout = '{statement_timeout_ms}ms'")
        cursor.execute("SHOW transaction_read_only")
        if str(_one(cursor)).lower() != "on":
            raise TargetInventoryError("read_only_transaction_not_confirmed")
        cursor.execute(
            "SELECT current_database(), "
            "(SELECT oid::text FROM pg_catalog.pg_database WHERE datname=current_database())"
        )
        database = cursor.fetchone()
        if (not isinstance(database, (tuple, list)) or len(database) != 2
                or not all(isinstance(value, str) and value for value in database)):
            raise TargetInventoryError("database_identity_unreadable")
        result["database_identity"] = {"name": database[0], "oid": database[1]}
        result["database_identity_scope"] = "current PostgreSQL database only; not a claim that this is the customer target"
        cursor.execute("SELECT pg_catalog.to_regclass(%s)", (_TARGET,))
        if _one(cursor) is None:
            raise TargetInventoryError("target_table_missing")
        columns = _column_types(cursor, "public", "dashboard_data_de")
        required = {"id", "source", "granularity", "indikator", "kennziffer", "zeitbezug"}
        if not required.issubset(columns):
            raise TargetInventoryError("target_schema_incompatible")
        if (columns["id"][0] != "integer" or columns["id"][1] != "int4"
                or not _is_text_type(columns["source"])
                or not _is_text_type(columns["granularity"])):
            raise TargetInventoryError("target_key_columns_incompatible")
        has_percentile = "wert_percentile" in columns
        if has_percentile and columns["wert_percentile"][1] not in {
            "numeric", "float4", "float8", "int2", "int4", "int8"
        }:
            raise TargetInventoryError("percentile_column_type_incompatible")
        rows = _target_rows(cursor, source_id, has_percentile)
        ownership = _ownership_inventory(cursor, source_id)
        if ownership is not None:
            target_counts = {row["granularity"]: row["rows"] for row in rows}
            ownership_counts = {
                row["granularity"]: row["target_rows"]
                for row in ownership["source_target_rows_by_ownership_and_granularity"]
            }
            if target_counts != ownership_counts:
                raise TargetInventoryError("ownership_inventory_count_mismatch")
        result.update({
            "status": "read_only_complete" if ownership is not None else "read_only_incomplete",
            "target": _TARGET,
            "source_rows_by_granularity": rows,
            "wert_percentile_column": "present" if has_percentile else "absent",
            "ownership_ledger": ownership if ownership is not None else {
                "status": "not_present", "unowned_legacy_rows": "not_assessed_without_ledger"},
            "transaction_end": "pending_rollback",
        })
        exit_code = 0 if ownership is not None else 4
    except Exception as exc:
        result.update({"status": "read_failed", "error_class": (
            exc.code if isinstance(exc, TargetInventoryError) else type(exc).__name__),
            "transaction_end": "pending_rollback" if transaction_started else "not_started"})
        exit_code = 2
    finally:
        rollback_ok = not transaction_started
        if cursor is not None and transaction_started:
            try:
                cursor.execute("ROLLBACK")
                rollback_ok = _is_idle(connection)
            except Exception:
                rollback_ok = False
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                rollback_ok = False
        if connection is not None:
            try:
                connection.close()
                if getattr(connection, "closed", None) is not True:
                    rollback_ok = False
            except Exception:
                rollback_ok = False
        if not rollback_ok:
            result.update(status="read_failed", error_class="read_only_rollback_unverified",
                          transaction_end="unverified")
            exit_code = 2
        elif transaction_started:
            result["transaction_end"] = "rolled_back_read_only"
    return result, exit_code
