"""Set-wise application of an already staged INKAR source in one transaction.

This is an internal database building block, not a stand-alone import command.
The caller must fully verify and COPY the source stage into the temporary table
defined by :mod:`inkar_bulk` before invoking it. It never provisions schema,
loads legacy data, alters geometries, or commits the caller's transaction.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import re
from typing import Any

from .inkar_bulk import (
    INKARBulkError, _STAGE_TABLE, _municipality_geography_status, _validate_destination_state,
    _normalize_geography_reference, _normalize_retained_geographies, _retained_geography_details,
    _validate_municipality_references, _validate_target_schema,
)
from .metadata_integration import (
    MetadataIntegrationError,
    ensure_inkar_metadata,
    prepare_inkar_metadata_rows,
    refresh_inkar_source_granularities,
    sync_inkar_catalog_from_stage,
)
from .postgres_store import PostgresStore

_MAP = "pipeline_meta.mosidi_import_record_map"
_HISTORY = "pipeline_meta.mosidi_import_change_history"
_TARGET = "public.dashboard_data_de"
_STAGE = f"pg_temp.{_STAGE_TABLE}"
_APPLY_GRANULARITY = "Gemeindeebene"
_FIELDS = ("indikator", "kennziffer", "wert", "zeitbezug", "granularity", "source", "data_type")
_INSERT_BATCH_SIZE = 1_000_000


@dataclass(frozen=True)
class BulkApplyCounts:
    added: int
    changed: int
    deleted: int
    source_records: int = 0
    accepted_records: int = 0
    omitted_geography_records: int = 0
    omitted_geography_codes: tuple[str, ...] = ()
    omitted_geography_deleted: int = 0
    source_absent_deleted: int = 0
    unreferenced_geography_records: int = 0
    unreferenced_geography_codes: tuple[str, ...] = ()
    unmanaged_replaced_deleted: int = 0
    catalog_inserted: int = 0
    catalog_updated: int = 0
    catalog_deleted: int = 0
    source_granularities_refreshed: bool = False


def _state(alias: str) -> str:
    # Numeric values are represented as strings, matching PostgresStore's
    # history contract. Identifiers are fixed module constants, never input.
    return (f"jsonb_build_object('indikator',{alias}.indikator,'kennziffer',{alias}.kennziffer,"
            f"'wert',{alias}.wert::text,'zeitbezug',{alias}.zeitbezug,"
            f"'granularity',{alias}.granularity,'source',{alias}.source,'data_type',{alias}.data_type)")


def _changed(left: str, right: str) -> str:
    return (f"ROW({','.join(left + '.' + name for name in _FIELDS)}) IS DISTINCT FROM "
            f"ROW({','.join(right + '.' + name for name in _FIELDS)})")


def _check_count(cursor: Any, expected: int, operation: str) -> None:
    if cursor.rowcount != expected:
        raise INKARBulkError(f"Bulk {operation} affected an unexpected number of rows")


def _stage_key_ranges(cursor: Any, expected: int):
    """Walk the complete, unique stage in bounded key ranges, without committing."""
    previous = None
    covered = 0
    while covered < expected:
        if previous is None:
            where, params = "", (_INSERT_BATCH_SIZE,)
        else:
            where, params = "WHERE source_key > %s ", (previous, _INSERT_BATCH_SIZE)
        cursor.execute(
            "SELECT max(source_key),count(*) FROM ("
            f"SELECT source_key FROM {_STAGE} {where}ORDER BY source_key LIMIT %s"
            ") AS batch_keys", params,
        )
        upper, count = cursor.fetchone()
        if upper is None or not count or covered + count > expected:
            raise INKARBulkError("Bounded stage ranges do not cover the accepted source")
        covered += count
        yield previous, upper
        previous = upper


def _stage_key_predicate(lower: str | None, upper: str) -> tuple[str, tuple[str, ...]]:
    if lower is None:
        return "s.source_key <= %s", (upper,)
    return "s.source_key > %s AND s.source_key <= %s", (lower, upper)


def _percentile_guard(cursor: Any, source_id: str, *, replace_source_scope: bool = False) -> None:
    cursor.execute(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute "
        "WHERE attrelid='public.dashboard_data_de'::regclass AND attname='wert_percentile' "
        "AND attnum>0 AND NOT attisdropped)"
    )
    if not cursor.fetchone()[0]:
        return
    scope_predicate = "d.source=%s" if replace_source_scope else "d.granularity=%s"
    scope_value = source_id if replace_source_scope else _APPLY_GRANULARITY
    cursor.execute(
        f"SELECT 1 FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
        f"WHERE m.source_id=%s AND m.active AND {scope_predicate} AND "
        "(d.indikator IS NULL OR d.granularity IS NULL OR btrim(d.indikator)='' "
        "OR btrim(d.granularity)='') LIMIT 1", (source_id, scope_value),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("Owned record has an incomplete indicator identity")
    if not replace_source_scope:
        cursor.execute(
            "WITH affected(indikator,granularity) AS ("
            f"SELECT indikator,granularity FROM {_STAGE} UNION "
            f"SELECT d.indikator,d.granularity FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
            f"WHERE m.source_id=%s AND m.active AND {scope_predicate}) "
            f"SELECT 1 FROM affected a JOIN {_TARGET} d "
            "ON d.indikator=a.indikator AND d.granularity=a.granularity "
            f"WHERE {scope_predicate} AND d.wert_percentile IS NOT NULL LIMIT 1",
            (source_id, scope_value, scope_value),
        )
    if cursor.fetchone() is not None:
        raise INKARBulkError("Affected indicator has populated percentiles; refresh policy is unresolved")


def _validate_stage_ownership_scope(cursor: Any, source_id: str) -> None:
    """Reject staged keys owned outside the fixed scope; preserve other keys."""
    cursor.execute(
        f"SELECT 1 FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
        f"JOIN {_STAGE} s ON s.source_key=m.source_key "
        "WHERE m.source_id=%s AND m.active AND d.granularity IS DISTINCT FROM %s LIMIT 1",
        (source_id, _APPLY_GRANULARITY),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("A staged source key is already owned at another granularity")
    cursor.execute(
        f"SELECT 1 FROM {_MAP} m JOIN {_STAGE} s ON s.source_key=m.source_key "
        f"LEFT JOIN LATERAL (SELECT h.operation,h.before_state FROM {_HISTORY} h "
        "WHERE h.source_id=m.source_id AND h.source_key=m.source_key "
        "ORDER BY h.event_id DESC LIMIT 1) latest ON TRUE "
        "WHERE m.source_id=%s AND NOT m.active AND "
        "(latest.operation IS DISTINCT FROM 'delete' OR "
        "latest.before_state->>'granularity' IS DISTINCT FROM %s) LIMIT 1",
        (source_id, _APPLY_GRANULARITY),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("A staged tombstone has no proven municipality deletion history")


def _validate_replacement_destination(cursor: Any, source_id: str, *,
                                      check_stage_collisions: bool = True) -> None:
    """Validate ledger ownership while allowing legacy rows in the exact replace scope."""
    PostgresStore._prepare_namespace(cursor, create_missing=False)
    PostgresStore._validate_migrations(cursor)
    PostgresStore._validate_map(cursor)
    PostgresStore._validate_history(cursor)
    cursor.execute(f"SELECT version FROM {_MAP.rsplit('.', 1)[0]}.mosidi_import_schema_migrations ORDER BY version")
    if [row[0] for row in cursor.fetchall()] != [1, 2]:
        raise INKARBulkError("Ownership ledger versions are not exactly [1, 2]")
    cursor.execute(
        f"SELECT 1 FROM {_MAP} m LEFT JOIN {_TARGET} d ON d.id=m.target_id "
        "WHERE m.source_id=%s AND m.active AND "
        "(d.id IS NULL OR d.source IS DISTINCT FROM m.source_id) LIMIT 1",
        (source_id,),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("An owned target reference is missing or belongs to another source")
    replacement_scope = "d.source=%s" if source_id == "INKAR" else "d.granularity=%s"
    replacement_value = source_id if source_id == "INKAR" else _APPLY_GRANULARITY
    cursor.execute(
        f"SELECT 1 FROM {_TARGET} d JOIN {_MAP} m ON m.target_id=d.id AND m.active "
        f"WHERE d.source=%s AND {replacement_scope} AND m.source_id IS DISTINCT FROM %s LIMIT 1",
        (source_id, replacement_value, source_id),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("A replacement-scope row is owned by a different source key")
    if not check_stage_collisions:
        return
    cursor.execute(
        f"SELECT 1 FROM {_STAGE} s JOIN {_TARGET} d "
        "ON d.indikator=s.indikator AND d.granularity=s.granularity "
        "AND d.source IS DISTINCT FROM s.source LIMIT 1",
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("Indicator and granularity overlap another source")
    cursor.execute(
        f"SELECT 1 FROM {_STAGE} s JOIN {_TARGET} d "
        "ON d.indikator=s.indikator AND d.kennziffer=s.kennziffer "
        "AND d.zeitbezug=s.zeitbezug AND d.granularity=s.granularity AND d.source=s.source "
        f"JOIN {_MAP} m ON m.target_id=d.id AND m.active "
        "WHERE m.source_id IS DISTINCT FROM s.source OR m.source_key IS DISTINCT FROM s.source_key LIMIT 1",
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("A staged target identity is owned by a different source key")


def apply_prepared_inkar_stage(cursor: Any, source_id: str, expected_records: int,
                               guard: Callable[[], None], *,
                               metadata_rows: Sequence[Mapping[str, Any]] | None = None,
                               refresh_source_granularities: bool = False,
                               sync_inkar_catalog: bool = False,
                               missing_geography: str = "error",
                               allowed_missing_geography_codes: Sequence[str] | None = None,
                               geography_reference: Sequence[str] | None = None,
                               replace_source_scope: bool = False) -> BulkApplyCounts:
    """Apply a complete COPY stage and report factual changes, without commit.

    Requires an existing non-autocommit psycopg3 transaction and the exact
    temporary staging table created by the INKAR preflight. The caller owns
    the transaction and must roll it back on *any* exception. Source and target
    locks are acquired here and retained until that transaction finishes.
    """
    if sync_inkar_catalog and metadata_rows is not None:
        raise INKARBulkError("Automatic catalog sync cannot be combined with explicit metadata rows")
    if (not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200 or
            isinstance(expected_records, bool) or not isinstance(expected_records, int) or
            expected_records < 1 or not callable(guard) or
            not isinstance(missing_geography, str) or
            missing_geography not in {"error", "omit_and_delete_owned", "retain_with_warning"} or
            not isinstance(replace_source_scope, bool) or
            (replace_source_scope and source_id != "INKAR") or
            type(sync_inkar_catalog) is not bool or
            (sync_inkar_catalog and source_id != "INKAR")):
        raise INKARBulkError("A non-empty source, stage count and resource guard are required")
    allowed_codes = _normalize_retained_geographies(missing_geography, allowed_missing_geography_codes)
    reference = _normalize_geography_reference(geography_reference)
    connection = getattr(cursor, "connection", None)
    status = getattr(getattr(connection, "info", None), "transaction_status", None)
    try:
        in_transaction = status is not None and int(status) == 2
    except (TypeError, ValueError):
        in_transaction = False
    if connection is None or getattr(connection, "autocommit", True) or not in_transaction:
        raise INKARBulkError("An active caller-owned psycopg3 transaction is required")

    try:
        metadata = prepare_inkar_metadata_rows(
            source_id, metadata_rows,
            refresh_source_granularities=refresh_source_granularities,
        )
    except MetadataIntegrationError as exc:
        raise INKARBulkError(str(exc)) from exc

    guard()
    cursor.execute(
        "SELECT contype,pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid=to_regclass(%s) AND contype IN ('p','u') ORDER BY contype",
        (_STAGE,),
    )
    constraints = [(kind, re.sub(r"\s+", "", definition).lower()) for kind, definition in cursor.fetchall()]
    if constraints != [("p", "primarykey(source_key)"),
                       ("u", "unique(indikator,kennziffer,zeitbezug,granularity,source)")]:
        raise INKARBulkError("The temporary stage lacks the exact source and target uniqueness constraints")
    cursor.execute(f"SELECT count(*), count(*) FILTER (WHERE source IS DISTINCT FROM %s "
                   "OR source_key IS NULL OR indikator IS NULL OR kennziffer IS NULL "
                   "OR wert IS NULL OR zeitbezug IS NULL OR granularity IS NULL "
                   "OR granularity <> 'Gemeindeebene' OR kennziffer !~ '^[0-9]{8}$') "
                   f"FROM {_STAGE}",
                   (source_id,))
    count, wrong_source = cursor.fetchone()
    if count != expected_records or wrong_source:
        raise INKARBulkError("The complete staged count or source does not match")
    cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("mosidi-import:" + source_id,))
    cursor.execute(f"LOCK TABLE {_TARGET} IN SHARE ROW EXCLUSIVE MODE")
    cursor.execute(f"LOCK TABLE {_MAP} IN SHARE ROW EXCLUSIVE MODE")
    _validate_target_schema(cursor)
    _validate_stage_ownership_scope(cursor, source_id)
    omitted_records = 0
    omitted_codes: tuple[str, ...] = ()
    omitted_geography_deleted = 0
    source_absent_deleted = 0
    unreferenced_geography_records = 0
    unreferenced_geography_codes: tuple[str, ...] = ()
    removal_scope = "d.source=%s" if replace_source_scope else "d.granularity=%s"
    removal_scope_value = source_id if replace_source_scope else _APPLY_GRANULARITY
    if missing_geography == "omit_and_delete_owned":
        if replace_source_scope:
            _validate_replacement_destination(cursor, source_id)
        else:
            _validate_destination_state(cursor, source_id, check_stage_collisions=False)
        missing, ambiguous, invalid, codes = _municipality_geography_status(cursor, reference)
        if ambiguous or invalid:
            raise INKARBulkError(
                "Municipality land geometries are unsafe: "
                f"missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
            )
        if len(codes) > 10_000:
            raise INKARBulkError("Too many missing-geography codes to report safely")
        if missing != len(codes):
            raise INKARBulkError("Missing-geography code report is incomplete")
        cursor.execute(
            f"SELECT count(*) FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
            f"JOIN {_STAGE} s ON s.source_key=m.source_key "
            "WHERE m.source_id=%s AND m.active AND d.granularity=%s AND s.kennziffer = ANY(%s)",
            (source_id, _APPLY_GRANULARITY, codes),
        )
        omitted_geography_deleted = cursor.fetchone()[0]
        cursor.execute(
            f"SELECT count(*) FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
            f"WHERE m.source_id=%s AND m.active AND {removal_scope} "
            f"AND NOT EXISTS (SELECT 1 FROM {_STAGE} s WHERE s.source_key=m.source_key)",
            (source_id, removal_scope_value),
        )
        source_absent_deleted = cursor.fetchone()[0]
        if codes:
            cursor.execute(
                f"SELECT count(*) FROM {_STAGE} WHERE kennziffer = ANY(%s)", (codes,)
            )
            omitted_records = cursor.fetchone()[0]
            cursor.execute(f"DELETE FROM {_STAGE} WHERE kennziffer = ANY(%s)", (codes,))
            if cursor.rowcount != omitted_records:
                raise INKARBulkError("Missing-geography stage exclusion count changed")
            omitted_codes = tuple(sorted(codes))
        cursor.execute(f"SELECT count(*) FROM {_STAGE}")
        accepted_records = cursor.fetchone()[0]
        if accepted_records < 1:
            raise INKARBulkError("No INKAR rows remain after missing-geography exclusion")
    else:
        accepted_records = expected_records
    if replace_source_scope:
        _validate_replacement_destination(cursor, source_id)
    else:
        _validate_destination_state(cursor, source_id)
    if missing_geography != "omit_and_delete_owned":
        cursor.execute(
            f"SELECT count(*) FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
            f"WHERE m.source_id=%s AND m.active AND {removal_scope} "
            f"AND NOT EXISTS (SELECT 1 FROM {_STAGE} s WHERE s.source_key=m.source_key)",
            (source_id, removal_scope_value),
        )
        source_absent_deleted = cursor.fetchone()[0]
    if missing_geography == "retain_with_warning":
        # A deliberate opt-in may retain source values for codes
        # without a current polygon. Ambiguous or invalid polygons remain fatal.
        unreferenced_geography_records, unreferenced_geography_codes = _retained_geography_details(
            cursor, allowed_codes, reference,
        )
    else:
        _validate_municipality_references(cursor, reference)
    _percentile_guard(cursor, source_id, replace_source_scope=replace_source_scope)
    for row in metadata:
        cursor.execute(
            f"SELECT 1 FROM {_STAGE} WHERE indikator=%s AND granularity=%s LIMIT 1",
            (row["table_name"], row["dcatde_politicalgeocodingleveluri"]),
        )
        if cursor.fetchone() is None:
            raise INKARBulkError("Metadata identity is absent from the staged source")
    guard()

    unmanaged_replaced = 0
    if replace_source_scope:
        cursor.execute(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute "
            "WHERE attrelid='public.dashboard_data_de'::regclass AND attname='wert_percentile' "
            "AND attnum>0 AND NOT attisdropped)"
        )
        if cursor.fetchone()[0]:
            cursor.execute(
                f"UPDATE {_TARGET} SET wert_percentile=NULL "
                "WHERE source=%s AND wert_percentile IS NOT NULL",
                (source_id,),
            )
        cursor.execute(
            f"SELECT count(*) FROM {_TARGET} d WHERE d.source=%s AND {removal_scope.replace('d.', '')} "
            f"AND NOT EXISTS (SELECT 1 FROM {_MAP} m WHERE m.target_id=d.id AND m.active)",
            (source_id, removal_scope_value),
        )
        unmanaged_replaced = cursor.fetchone()[0]
        cursor.execute(
            f"DELETE FROM {_TARGET} d WHERE d.source=%s AND {removal_scope.replace('d.', '')} "
            f"AND NOT EXISTS (SELECT 1 FROM {_MAP} m WHERE m.target_id=d.id AND m.active)",
            (source_id, removal_scope_value),
        )
        _check_count(cursor, unmanaged_replaced, "unmanaged source-scope replacement")

    cursor.execute(
        f"SELECT count(*) FROM {_STAGE} s LEFT JOIN {_MAP} m "
        "ON m.source_id=%s AND m.source_key=s.source_key WHERE m.active IS NOT TRUE", (source_id,)
    )
    added = cursor.fetchone()[0]
    cursor.execute(
        f"SELECT count(*) FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
        f"JOIN {_STAGE} s ON s.source_key=m.source_key "
        f"WHERE m.source_id=%s AND m.active AND d.granularity=%s AND {_changed('d', 's')}",
        (source_id, _APPLY_GRANULARITY)
    )
    changed = cursor.fetchone()[0]
    cursor.execute(
        f"SELECT count(*) FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
        f"WHERE m.source_id=%s AND m.active AND {removal_scope} "
        f"AND NOT EXISTS (SELECT 1 FROM {_STAGE} s WHERE s.source_key=m.source_key)",
        (source_id, removal_scope_value)
    )
    deleted = cursor.fetchone()[0] + unmanaged_replaced
    if deleted != omitted_geography_deleted + source_absent_deleted + unmanaged_replaced:
        raise INKARBulkError("Deletion reason counts do not match the complete-source deletion count")
    managed_deleted = deleted - unmanaged_replaced
    guard()

    cursor.execute(
        f"INSERT INTO {_HISTORY}(source_id,source_key,operation,target_id,before_state,after_state) "
        f"SELECT m.source_id,m.source_key,'change',d.id,{_state('d')},{_state('s')} "
        f"FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
        f"JOIN {_STAGE} s ON s.source_key=m.source_key "
        f"WHERE m.source_id=%s AND m.active AND d.granularity=%s AND {_changed('d', 's')}",
        (source_id, _APPLY_GRANULARITY)
    )
    _check_count(cursor, changed, "change history")
    cursor.execute(
        f"UPDATE {_TARGET} d SET indikator=s.indikator,kennziffer=s.kennziffer,wert=s.wert,"
        "zeitbezug=s.zeitbezug,granularity=s.granularity,source=s.source,data_type=s.data_type "
        f"FROM {_MAP} m JOIN {_STAGE} s ON s.source_key=m.source_key "
        f"WHERE m.source_id=%s AND m.active AND d.id=m.target_id AND d.source=m.source_id "
        f"AND d.granularity=%s AND {_changed('d', 's')}", (source_id, _APPLY_GRANULARITY)
    )
    _check_count(cursor, changed, "update")
    guard()

    cursor.execute(
        f"INSERT INTO {_HISTORY}(source_id,source_key,operation,target_id,before_state,after_state) "
        f"SELECT m.source_id,m.source_key,'delete',d.id,{_state('d')},NULL "
        f"FROM {_MAP} m JOIN {_TARGET} d ON d.id=m.target_id "
        f"WHERE m.source_id=%s AND m.active AND {removal_scope} "
        f"AND NOT EXISTS (SELECT 1 FROM {_STAGE} s WHERE s.source_key=m.source_key)",
        (source_id, removal_scope_value)
    )
    _check_count(cursor, managed_deleted, "deletion history")
    cursor.execute(
        f"WITH removed AS (DELETE FROM {_TARGET} d USING {_MAP} owned "
        "WHERE owned.source_id=%s AND owned.active AND d.id=owned.target_id "
        f"AND d.source=owned.source_id AND {removal_scope} "
        f"AND NOT EXISTS (SELECT 1 FROM {_STAGE} s WHERE s.source_key=owned.source_key) "
        "RETURNING d.id) "
        f"UPDATE {_MAP} m SET target_id=NULL,active=FALSE FROM removed r "
        "WHERE m.source_id=%s AND m.active AND m.target_id=r.id",
        (source_id, removal_scope_value, source_id)
    )
    _check_count(cursor, managed_deleted, "deletion and tombstone update")
    guard()

    # Bound the materialized INSERT/RETURNING intermediates without committing:
    # all ranges, checks and metadata remain in the caller's one transaction.
    inserted_count = 0
    for lower, upper in _stage_key_ranges(cursor, accepted_records):
        predicate, bounds = _stage_key_predicate(lower, upper)
        cursor.execute(
            "WITH inserted AS ("
            f"INSERT INTO {_TARGET}(indikator,kennziffer,wert,zeitbezug,granularity,source,data_type) "
            "SELECT s.indikator,s.kennziffer,s.wert,s.zeitbezug,s.granularity,s.source,s.data_type "
            f"FROM {_STAGE} s LEFT JOIN {_MAP} old ON old.source_id=%s AND old.source_key=s.source_key "
            f"WHERE old.active IS NOT TRUE AND ({predicate}) "
            "RETURNING id,indikator,kennziffer,wert,zeitbezug,granularity,source,data_type), "
            "mapped AS ("
            f"INSERT INTO {_MAP} AS previous(source_id,source_key,target_id,active) "
            "SELECT i.source,s.source_key,i.id,TRUE FROM inserted i "
            f"JOIN {_STAGE} s ON i.indikator=s.indikator AND i.kennziffer=s.kennziffer "
            "AND i.zeitbezug=s.zeitbezug AND i.granularity=s.granularity AND i.source=s.source "
            "AND i.wert IS NOT DISTINCT FROM s.wert AND i.data_type IS NOT DISTINCT FROM s.data_type "
            f"AND ({predicate}) "
            "ON CONFLICT(source_id,source_key) DO UPDATE SET target_id=EXCLUDED.target_id,active=TRUE "
            "WHERE previous.active=FALSE RETURNING source_id,source_key,target_id) "
            f"INSERT INTO {_HISTORY}(source_id,source_key,operation,target_id,before_state,after_state) "
            f"SELECT m.source_id,m.source_key,'add',m.target_id,NULL,{_state('s')} "
            f"FROM mapped m JOIN {_STAGE} s ON s.source_key=m.source_key",
            (source_id, *bounds, *bounds),
        )
        inserted_count += cursor.rowcount
        guard()
    if inserted_count != added:
        raise INKARBulkError("Bulk insert and ownership mapping affected an unexpected number of rows")

    # Verify after *all* writes, preserving the final-state check even if a
    # destination trigger changes rows outside the current insertion range.
    for lower, upper in _stage_key_ranges(cursor, accepted_records):
        predicate, bounds = _stage_key_predicate(lower, upper)
        # OFFSET 0 retains the correlated, indexed ownership lookup instead of
        # allowing a whole-map hash join and spill for each bounded range.
        cursor.execute(
            f"SELECT count(*) FROM {_STAGE} s WHERE ({predicate}) "
            f"AND NOT EXISTS (SELECT 1 FROM {_MAP} m "
            f"JOIN {_TARGET} d ON d.id=m.target_id "
            "WHERE m.source_id=%s AND m.source_key=s.source_key AND m.active "
            f"AND NOT ({_changed('d', 's')}) OFFSET 0)",
            (*bounds, source_id),
        )
        if cursor.fetchone()[0]:
            raise INKARBulkError("The applied target state differs from the complete stage")
        guard()
    catalog_counts = {"inserted": 0, "updated": 0, "deleted": 0}
    try:
        if sync_inkar_catalog:
            catalog_counts = sync_inkar_catalog_from_stage(
                cursor, source_id=source_id, replace_source_scope=replace_source_scope,
            )
        for row in metadata:
            ensure_inkar_metadata(cursor, row)
        if refresh_source_granularities and not sync_inkar_catalog:
            refresh_inkar_source_granularities(cursor)
    except MetadataIntegrationError as exc:
        raise INKARBulkError(str(exc)) from exc
    return BulkApplyCounts(
        added, changed, deleted, expected_records, accepted_records,
        omitted_records, omitted_codes, omitted_geography_deleted, source_absent_deleted,
        unreferenced_geography_records, unreferenced_geography_codes, unmanaged_replaced,
        catalog_counts["inserted"], catalog_counts["updated"], catalog_counts["deleted"],
        sync_inkar_catalog or refresh_source_granularities,
    )
