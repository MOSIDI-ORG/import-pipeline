"""Bounded-memory, COPY-based preparation and transactional INKAR import."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re
from typing import Any

from .engine import Record
from .bkg_municipality import (
    BKGGeometryError,
    add_missing_bkg_municipalities,
    prepare_bkg_geometry_stage,
)
from .metadata_integration import prepare_inkar_metadata_rows
from .postgres_store import PostgresStore, PostgresStoreError
from .staging import StageResult, iter_stage_records


_STAGE_TABLE = "mosidi_inkar_bulk_stage"
_DECIMAL = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_TARGET_FIELDS = {"id", "indikator", "kennziffer", "wert", "zeitbezug", "granularity", "source", "data_type"}
_TEMP_UNIQUE_COLLATION_PEERS = (
    ("source_key", "pipeline_meta.mosidi_import_record_map", "source_key"),
    ("source_key", "pipeline_meta.mosidi_import_change_history", "source_key"),
    ("source", "public.dashboard_data_de", "source"),
    ("source", "pipeline_meta.mosidi_import_record_map", "source_id"),
    ("source", "pipeline_meta.mosidi_import_change_history", "source_id"),
    ("indikator", "public.dashboard_data_de", "indikator"),
    ("kennziffer", "public.dashboard_data_de", "kennziffer"),
    ("granularity", "public.dashboard_data_de", "granularity"),
)
_COLLATION_LOOKUP_SQL = (
    "SELECT a.attcollation "
    "FROM pg_catalog.pg_attribute AS a "
    "JOIN pg_catalog.pg_collation AS c ON c.oid = a.attcollation "
    "WHERE a.attrelid = pg_catalog.to_regclass(%s) "
    "AND a.attname = %s AND a.attnum > 0 AND NOT a.attisdropped"
)


class INKARBulkError(PostgresStoreError):
    """Unsafe stage or destination state; transaction must be rolled back."""


def _column_collation_oid(cursor: Any, relation: str, column: str) -> int:
    cursor.execute(_COLLATION_LOOKUP_SQL, (relation, column))
    rows = cursor.fetchall()
    if (type(rows) is not list or len(rows) != 1
            or type(rows[0]) not in (tuple, list) or len(rows[0]) != 1
            or type(rows[0][0]) is not int or rows[0][0] <= 0):
        raise INKARBulkError("Unable to verify PostgreSQL text collation for INKAR uniqueness")
    return rows[0][0]


def _verify_temp_unique_collations(cursor: Any) -> None:
    """Require PostgreSQL collation identity for temp/persistent uniqueness peers."""
    cache: dict[tuple[str, str], int] = {}

    def oid(relation: str, column: str) -> int:
        key = (relation, column)
        if key not in cache:
            cache[key] = _column_collation_oid(cursor, relation, column)
        return cache[key]

    for temp_column, persistent_relation, persistent_column in _TEMP_UNIQUE_COLLATION_PEERS:
        if oid(f"pg_temp.{_STAGE_TABLE}", temp_column) != oid(
                persistent_relation, persistent_column):
            raise INKARBulkError("PostgreSQL collation mismatch for INKAR uniqueness")


def _validate_stage_evidence(stage_result: Any, records: int,
                             expected_stage_sha256: str | None) -> None:
    if (not isinstance(stage_result, StageResult)
            or type(records) is not int
            or type(getattr(stage_result, "records", None)) is not int
            or stage_result.records != records
            or not isinstance(getattr(stage_result, "sha256", None), str)
            or _SHA256.fullmatch(stage_result.sha256) is None):
        raise INKARBulkError("The complete INKAR stage evidence is unavailable or inconsistent")
    if expected_stage_sha256 is not None and stage_result.sha256 != expected_stage_sha256:
        raise INKARBulkError("The INKAR stage changed after its initial verification")


@dataclass(frozen=True)
class BulkPrepareResult:
    source_id: str
    records: int
    status: str = "validated_no_changes"
    unreferenced_geography_records: int = 0
    unreferenced_geography_codes: tuple[str, ...] = ()


@dataclass(frozen=True)
class BulkImportResult:
    source_id: str
    records: int
    added: int
    changed: int
    deleted: int
    status: str = "applied"
    source_records: int = 0
    accepted_records: int = 0
    omitted_geography_records: int = 0
    omitted_geography_codes: tuple[str, ...] = ()
    omitted_geography_deleted: int = 0
    source_absent_deleted: int = 0
    unreferenced_geography_records: int = 0
    unreferenced_geography_codes: tuple[str, ...] = ()
    bkg_geometries_inserted: int = 0
    unmanaged_replaced_deleted: int = 0
    catalog_inserted: int = 0
    catalog_updated: int = 0
    catalog_deleted: int = 0
    source_granularities_refreshed: bool = False


def _mapped_values(record: Record, source_id: str, mapper: Callable[[Record], Record]) -> tuple[Any, ...]:
    """Validate one explicitly mapped record and return its COPY row."""
    if not isinstance(record, Record) or not isinstance(record.key, str) or not record.key:
        raise INKARBulkError("Stage record has no valid source key")
    try:
        mapped = mapper(record)
    except Exception as exc:
        raise INKARBulkError("The explicit INKAR target mapper failed") from exc
    if not isinstance(mapped, Record) or mapped.key != record.key:
        raise INKARBulkError("Target mapper must preserve the original staged source key")
    try:
        columns = PostgresStore._columns(mapped, source_id)
    except PostgresStoreError as exc:
        raise INKARBulkError("Mapped record does not satisfy the target contract") from exc
    raw = columns["wert"]
    if not _DECIMAL.fullmatch(raw):
        raise INKARBulkError("Mapped value is not a finite decimal")
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise INKARBulkError("Mapped value is not a finite decimal") from exc
    if not value.is_finite():
        raise INKARBulkError("Mapped value is not a finite decimal")
    return (
        record.key,
        columns["indikator"],
        columns["kennziffer"],
        value,
        columns["zeitbezug"],
        columns["granularity"],
        columns["source"],
        columns.get("data_type"),
    )


def _validate_target_schema(cursor: Any) -> None:
    cursor.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
        ("public", "dashboard_data_de"),
    )
    columns = [row[0] for row in cursor.fetchall()]
    if set(columns) not in (_TARGET_FIELDS, _TARGET_FIELDS | {"wert_percentile"}):
        raise INKARBulkError("Target table columns do not match the supported store schema")


def _require_idle_psycopg3_connection(connection: Any) -> None:
    """Refuse to enter a transaction that could commit caller-owned work."""
    info = getattr(connection, "info", None)
    status = getattr(info, "transaction_status", None)
    status_name = getattr(status, "name", None)
    status_value = getattr(status, "value", status)
    if status_name != "IDLE" and status_value != 0:
        raise INKARBulkError("Only an idle psycopg3 connection is accepted")


def _validate_destination_state(cursor: Any, source_id: str, *,
                                check_stage_collisions: bool = True) -> None:
    # Require the store's exact ownership/history ledger before trusting it.
    PostgresStore._prepare_namespace(cursor, create_missing=False)
    PostgresStore._validate_migrations(cursor)
    PostgresStore._validate_map(cursor)
    PostgresStore._validate_history(cursor)
    cursor.execute("SELECT version FROM pipeline_meta.mosidi_import_schema_migrations ORDER BY version")
    if [row[0] for row in cursor.fetchall()] != [1, 2]:
        raise INKARBulkError("Ownership ledger versions are not exactly [1, 2]")
    cursor.execute(
        "SELECT d.id FROM public.dashboard_data_de d "
        "LEFT JOIN pipeline_meta.mosidi_import_record_map m "
        "ON m.target_id=d.id AND m.source_id=d.source "
        "WHERE d.source=%s AND m.target_id IS NULL LIMIT 1",
        (source_id,),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("Existing source rows lack importer ownership records")
    cursor.execute(
        "SELECT m.source_key FROM pipeline_meta.mosidi_import_record_map m "
        "LEFT JOIN public.dashboard_data_de d ON d.id=m.target_id "
        "WHERE m.source_id=%s AND m.active "
        "AND (d.id IS NULL OR d.source IS DISTINCT FROM m.source_id) LIMIT 1",
        (source_id,),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("An owned target reference is missing or belongs to another source")
    if not check_stage_collisions:
        return
    cursor.execute(
        f"SELECT 1 FROM (SELECT DISTINCT indikator,granularity FROM pg_temp.{_STAGE_TABLE}) i "
        "JOIN public.dashboard_data_de d "
        "ON d.indikator=i.indikator AND d.granularity=i.granularity "
        "WHERE d.source IS DISTINCT FROM %s LIMIT 1",
        (source_id,),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("Indicator and granularity overlap another source")
    cursor.execute(
        f"SELECT 1 FROM pg_temp.{_STAGE_TABLE} i "
        "JOIN public.dashboard_data_de d "
        "ON d.indikator=i.indikator AND d.kennziffer=i.kennziffer "
        "AND d.zeitbezug=i.zeitbezug AND d.granularity=i.granularity "
        "AND d.source=i.source "
        "LEFT JOIN pipeline_meta.mosidi_import_record_map m "
        "ON m.source_id=i.source AND m.source_key=i.source_key AND m.target_id=d.id AND m.active "
        "WHERE m.target_id IS NULL LIMIT 1",
        (),
    )
    if cursor.fetchone() is not None:
        raise INKARBulkError("A target key already exists without matching ownership")


def _normalize_geography_reference(reference: Sequence[str] | None) -> tuple[str, str]:
    """Return a safe, explicitly named schema/table for read-only reference checks."""
    if reference is None:
        return ("public", "Gemeindeebene")
    if (not isinstance(reference, (tuple, list)) or len(reference) != 2 or
            any(not isinstance(part, str) or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", part) is None
                for part in reference) or reference[0].lower().startswith("pg_") or
            reference[0].lower() == "information_schema"):
        raise INKARBulkError("Geography reference must be an explicit safe schema/table pair")
    return reference[0], reference[1]


def _municipality_geography_status(
    cursor: Any, geography_reference: Sequence[str] | None = None,
) -> tuple[int, int, int, list[str]]:
    schema, table = _normalize_geography_reference(geography_reference)
    # The names are validated above, quoted separately and never accepted as SQL.
    relation = f'"{schema}"."{table}"'
    try:
        cursor.execute(f"LOCK TABLE {relation} IN SHARE MODE")
    except Exception as exc:
        raise INKARBulkError("Geography reference must be an existing table") from exc
    cursor.execute(
        "SELECT c.relkind FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=%s AND c.relname=%s",
        (schema, table),
    )
    kind = cursor.fetchone()
    if kind is None or kind[0] not in ("r", "p"):
        raise INKARBulkError("Geography reference must be an existing table")
    cursor.execute(
        "WITH refs AS ("
        f"SELECT i.kennziffer, COUNT(g.ags) AS ref_count, "
        "BOOL_AND(COALESCE(g.geom IS NOT NULL AND NOT public.ST_IsEmpty(g.geom) "
        "AND public.ST_IsValid(g.geom) AND public.ST_SRID(g.geom)=4326, FALSE)) AS geom_valid "
        f"FROM (SELECT DISTINCT kennziffer FROM pg_temp.{_STAGE_TABLE}) i "
        f"LEFT JOIN {relation} g ON g.ags=i.kennziffer AND g.gf=4 "
        "GROUP BY i.kennziffer"
        ") "
        "SELECT COUNT(*) FILTER (WHERE ref_count=0), "
        "COUNT(*) FILTER (WHERE ref_count>1), "
        "COUNT(*) FILTER (WHERE ref_count=1 AND geom_valid IS NOT TRUE), "
        "ARRAY(SELECT kennziffer FROM refs WHERE ref_count=0 ORDER BY kennziffer LIMIT 10001) "
        "FROM refs"
    )
    missing, ambiguous, invalid, codes = cursor.fetchone()
    return missing, ambiguous, invalid, list(codes or [])


def _validate_municipality_references(
    cursor: Any, geography_reference: Sequence[str] | None = None,
) -> None:
    missing, ambiguous, invalid, _ = _municipality_geography_status(cursor, geography_reference)
    if missing or ambiguous or invalid:
        raise INKARBulkError(
            "Municipality land geometries are unsafe: "
            f"missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
        )


def _normalize_retained_geographies(
    missing_geography: str, allowed_codes: Sequence[str] | None,
) -> tuple[str, ...] | None:
    """Validate an explicit limit on the codes allowed to remain unreferenced."""
    if missing_geography not in {"error", "omit_and_delete_owned", "retain_with_warning"}:
        raise INKARBulkError("Unsupported missing-geography import mode")
    if allowed_codes is None:
        return None
    if (missing_geography != "retain_with_warning" or
            not isinstance(allowed_codes, Sequence) or isinstance(allowed_codes, (str, bytes)) or
            len(allowed_codes) > 10_000 or
            any(not isinstance(code, str) or re.fullmatch(r"[0-9]{8}", code) is None
                for code in allowed_codes) or len(set(allowed_codes)) != len(allowed_codes)):
        raise INKARBulkError("Missing-geography allowlist is invalid")
    return tuple(sorted(allowed_codes))


def _retained_geography_details(
    cursor: Any, allowed_codes: tuple[str, ...] | None,
    geography_reference: Sequence[str] | None = None,
) -> tuple[int, tuple[str, ...]]:
    """Check locked references and report retained values without writing them."""
    missing, ambiguous, invalid, codes = _municipality_geography_status(cursor, geography_reference)
    if ambiguous or invalid:
        raise INKARBulkError(
            "Municipality land geometries are unsafe: "
            f"missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
        )
    if len(codes) > 10_000 or missing != len(codes):
        raise INKARBulkError("Missing-geography code report is incomplete or too large")
    if allowed_codes is not None:
        unexpected = set(codes).difference(allowed_codes)
        if unexpected:
            raise INKARBulkError(f"Unexpected missing-geography codes: {len(unexpected)}")
    records = 0
    if codes:
        cursor.execute(f"SELECT count(*) FROM pg_temp.{_STAGE_TABLE} WHERE kennziffer = ANY(%s)", (codes,))
        records = cursor.fetchone()[0]
        if records < missing:
            raise INKARBulkError("Missing-geography row count is inconsistent")
    return records, tuple(sorted(codes))


def _add_bkg_geometries_if_requested(
    cursor: Any,
    bkg_geopackage_path: str | Path | None,
    geography_reference: tuple[str, str],
    guard: Callable[[], None],
    allowed_codes: tuple[str, ...] | None,
) -> int:
    """Repair selected missing default-table geometries inside the caller tx."""
    if bkg_geopackage_path is None:
        return 0
    if geography_reference != ("public", "Gemeindeebene"):
        raise INKARBulkError(
            "BKG geometry repair is supported only for public.Gemeindeebene"
        )
    try:
        if isinstance(bkg_geopackage_path, str) and not bkg_geopackage_path.strip():
            raise ValueError("empty path")
        path = Path(bkg_geopackage_path)
        cursor.execute('LOCK TABLE public."Gemeindeebene" IN SHARE ROW EXCLUSIVE MODE')
        missing, ambiguous, invalid, codes = _municipality_geography_status(
            cursor, geography_reference,
        )
        if ambiguous or invalid:
            raise INKARBulkError(
                "Municipality land geometries are unsafe before BKG repair: "
                f"missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
            )
        if missing != len(codes) or len(codes) > 10_000:
            raise INKARBulkError("Missing-geography code report is incomplete or too large")
        allowed_set = None if allowed_codes is None else set(allowed_codes)
        selected = codes if allowed_set is None else [
            code for code in codes if code in allowed_set
        ]
        if not selected:
            return 0
        guard()
        prepared = prepare_bkg_geometry_stage(
            path, allowed_ags=selected, guard=guard,
        )
        result = add_missing_bkg_municipalities(cursor, prepared)
        inserted = result.get("inserted") if isinstance(result, dict) else None
        if type(inserted) is not int or inserted < 0 or inserted > len(selected):
            raise INKARBulkError("BKG geometry insert count is invalid")
        return inserted
    except INKARBulkError:
        raise
    except BKGGeometryError as exc:
        raise INKARBulkError(f"BKG geometry repair failed: {exc}") from exc
    except Exception as exc:
        raise INKARBulkError("BKG geometry repair failed") from exc


def prepare_inkar_bulk_import(
    connection: Any,
    stage: str | Path,
    source_id: str,
    mapper: Callable[[Record], Record],
    guard: Callable[[], None],
    *,
    missing_geography: str = "error",
    allowed_missing_geography_codes: Sequence[str] | None = None,
    geography_reference: Sequence[str] | None = None,
    expected_stage_sha256: str | None = None,
) -> BulkPrepareResult:
    """COPY a verified stage to a temporary table and validate destination.

    No persistent target, ownership-map, history, metadata, or geometry row is
    changed. The function refuses autocommit connections and non-psycopg3 COPY
    interfaces. Temporary data is dropped on transaction completion. When
    ``expected_stage_sha256`` is supplied, the complete iterator-end evidence
    must match it; omitting the pin preserves existing API callers.
    """
    result = _process_inkar_bulk_import(
        connection, stage, source_id, mapper, guard, apply=False,
        missing_geography=missing_geography,
        allowed_missing_geography_codes=allowed_missing_geography_codes,
        geography_reference=geography_reference,
        expected_stage_sha256=expected_stage_sha256,
    )
    assert isinstance(result, BulkPrepareResult)
    return result


def apply_inkar_bulk_import(
    connection: Any,
    stage: str | Path,
    source_id: str,
    mapper: Callable[[Record], Record],
    guard: Callable[[], None],
    *,
    metadata_rows: Sequence[Mapping[str, Any]] | None = None,
    refresh_source_granularities: bool = False,
    sync_inkar_catalog: bool = False,
    missing_geography: str = "error",
    allowed_missing_geography_codes: Sequence[str] | None = None,
    geography_reference: Sequence[str] | None = None,
    expected_stage_sha256: str | None = None,
    bkg_geopackage_path: str | Path | None = None,
    replace_source_scope: bool = False,
) -> BulkImportResult:
    """Apply one fully verified stage atomically; roll back every error.

    Explicitly provision the importer's own schema first. Existing unowned
    source rows are preserved by default. Explicit ``replace_source_scope``
    permits replacement of legacy rows at all geographic levels for the
    literal INKAR source only. The current stage imports municipalities;
    old INKAR district and state values therefore disappear on replacement.
    A resource guard remains required.
    When supplied, ``expected_stage_sha256`` is checked after COPY and before
    any persistent apply work; omitting it preserves existing API callers.
    """
    rows = prepare_inkar_metadata_rows(
        source_id, metadata_rows, refresh_source_granularities=refresh_source_granularities,
    )
    if sync_inkar_catalog and metadata_rows is not None:
        raise INKARBulkError("Automatic catalog sync cannot be combined with explicit metadata rows")
    result = _process_inkar_bulk_import(
        connection, stage, source_id, mapper, guard, apply=True,
        metadata_rows=None if sync_inkar_catalog else rows,
        refresh_source_granularities=refresh_source_granularities,
        sync_inkar_catalog=sync_inkar_catalog,
        missing_geography=missing_geography,
        allowed_missing_geography_codes=allowed_missing_geography_codes,
        geography_reference=geography_reference,
        expected_stage_sha256=expected_stage_sha256,
        bkg_geopackage_path=bkg_geopackage_path,
        replace_source_scope=replace_source_scope,
    )
    assert isinstance(result, BulkImportResult)
    return result


def _process_inkar_bulk_import(
    connection: Any,
    stage: str | Path,
    source_id: str,
    mapper: Callable[[Record], Record],
    guard: Callable[[], None],
    *,
    apply: bool,
    metadata_rows: Sequence[Mapping[str, Any]] | None = None,
    refresh_source_granularities: bool = False,
    sync_inkar_catalog: bool = False,
    missing_geography: str = "error",
    allowed_missing_geography_codes: Sequence[str] | None = None,
    geography_reference: Sequence[str] | None = None,
    expected_stage_sha256: str | None = None,
    bkg_geopackage_path: str | Path | None = None,
    replace_source_scope: bool = False,
) -> BulkPrepareResult | BulkImportResult:
    if not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200:
        raise INKARBulkError("Source identifier is invalid")
    if not callable(mapper) or not callable(guard):
        raise INKARBulkError("An explicit mapper and resource guard are required")
    if (type(replace_source_scope) is not bool
            or (replace_source_scope and (not apply or source_id != "INKAR"))):
        raise INKARBulkError("Legacy replacement requires an apply run for source INKAR")
    if (expected_stage_sha256 is not None
            and (not isinstance(expected_stage_sha256, str)
                 or _SHA256.fullmatch(expected_stage_sha256) is None)):
        raise INKARBulkError("Expected INKAR stage SHA-256 pin is invalid")
    if not isinstance(missing_geography, str):
        raise INKARBulkError("Unsupported missing-geography import mode")
    allowed_codes = _normalize_retained_geographies(missing_geography, allowed_missing_geography_codes)
    reference = _normalize_geography_reference(geography_reference)
    if (bkg_geopackage_path is not None
            and (not apply or not isinstance(bkg_geopackage_path, (str, Path)))):
        raise INKARBulkError("BKG GeoPackage path is available only for apply runs")
    if not apply and missing_geography == "omit_and_delete_owned":
        raise INKARBulkError("The read-only preflight cannot omit geography records")
    if connection is None or not callable(getattr(connection, "cursor", None)):
        raise INKARBulkError("A psycopg3 connection is required")
    if getattr(connection, "autocommit", False):
        raise INKARBulkError("Connection autocommit must be disabled")
    transaction = getattr(connection, "transaction", None)
    if not callable(transaction):
        raise INKARBulkError("Connection does not expose psycopg3 transaction support")
    _require_idle_psycopg3_connection(connection)

    # Catch destination schema and ownership blockers before hashing,
    # decompressing, or COPY-loading a multi-million-row stage.  This is only
    # an early check: the destination must be checked again under the locks
    # acquired after staging, because another writer may change it meanwhile.
    with transaction():
        guard()
        cursor = connection.cursor()
        try:
            _validate_target_schema(cursor)
            if replace_source_scope:
                from .inkar_bulk_apply import _validate_replacement_destination
                _validate_replacement_destination(cursor, source_id, check_stage_collisions=False)
            else:
                _validate_destination_state(cursor, source_id, check_stage_collisions=False)
        finally:
            cursor.close()
    _require_idle_psycopg3_connection(connection)

    count = 0
    preflight_unreferenced_records = 0
    preflight_unreferenced_codes: tuple[str, ...] = ()
    bkg_geometries_inserted = 0
    with transaction():
        guard()
        cursor = connection.cursor()
        try:
            cursor.execute(
                f"CREATE TEMP TABLE { _STAGE_TABLE } ("
                "source_key text PRIMARY KEY, indikator text NOT NULL, kennziffer text NOT NULL, "
                "wert numeric NOT NULL, zeitbezug integer NOT NULL, granularity text NOT NULL, "
                "source text NOT NULL, data_type text, "
                "UNIQUE (indikator, kennziffer, zeitbezug, granularity, source)"
                ") ON COMMIT DROP"
            )
            # PostgreSQL UNIQUE and equality semantics depend on collation.
            # Compare actual catalog OIDs before COPY; Python/SQLite equality
            # cannot establish the target database's constraint semantics.
            _verify_temp_unique_collations(cursor)
            copy = getattr(cursor, "copy", None)
            if not callable(copy):
                raise INKARBulkError("psycopg3 cursor COPY support is required")
            copy_sql = (
                f"COPY pg_temp.{_STAGE_TABLE} "
                "(source_key, indikator, kennziffer, wert, zeitbezug, granularity, source, data_type) FROM STDIN"
            )
            # Some psycopg versions replace an exception raised during COPY
            # with the server's cancellation error when the context exits.
            # Preserve the original stage/mapper/guard error after COPY has
            # been cancelled so callers receive the actionable failure.
            copy_failure: Exception | None = None
            stage_result: StageResult | None = None
            stage_stream = iter_stage_records(Path(stage), guard)
            try:
                with copy(copy_sql) as writer:
                    try:
                        while True:
                            try:
                                staged = next(stage_stream)
                            except StopIteration as exhausted:
                                stage_result = exhausted.value
                                break
                            writer.write_row(_mapped_values(staged, source_id, mapper))
                            count += 1
                            if count % 500 == 0:
                                guard()
                        _validate_stage_evidence(stage_result, count, expected_stage_sha256)
                    except Exception as exc:
                        copy_failure = exc
                        raise
                    finally:
                        try:
                            stage_stream.close()
                        except Exception as close_error:
                            if copy_failure is None:
                                copy_failure = close_error
                            raise
            except Exception:
                if copy_failure is not None:
                    raise copy_failure from None
                raise
            if count == 0:
                raise INKARBulkError("Empty stage rejected; existing data must be preserved")
            # Do not retain geometry keys in Python. Enforce the currently
            # supported target level while records stream into the Temp-Tabelle.
            cursor.execute(
                f"SELECT 1 FROM pg_temp.{_STAGE_TABLE} "
                "WHERE granularity <> 'Gemeindeebene' "
                "OR kennziffer !~ '^[0-9]{8}$' LIMIT 1"
            )
            if cursor.fetchone() is not None:
                raise INKARBulkError("Only eight-digit Gemeindeebene keys are supported")

            # Stage is now fully hash/marker/JSON validated and loaded. Acquire
            # source and target locks only for the subsequent target checks.
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("mosidi-import:" + source_id,))
            cursor.execute("LOCK TABLE public.dashboard_data_de IN SHARE ROW EXCLUSIVE MODE")
            _validate_target_schema(cursor)
            if apply:
                bkg_geometries_inserted = _add_bkg_geometries_if_requested(
                    cursor, bkg_geopackage_path, reference, guard, allowed_codes,
                )
                # Imported here to avoid a module cycle; the callee verifies the
                # stage constraints, ownership, geography and affected groups.
                from .inkar_bulk_apply import apply_prepared_inkar_stage
                counts = apply_prepared_inkar_stage(
                    cursor, source_id, count, guard, metadata_rows=metadata_rows,
                    refresh_source_granularities=refresh_source_granularities,
                    sync_inkar_catalog=sync_inkar_catalog,
                    missing_geography=missing_geography,
                    allowed_missing_geography_codes=allowed_codes,
                    geography_reference=reference,
                    replace_source_scope=replace_source_scope,
                )
            else:
                from .inkar_bulk_apply import _percentile_guard
                _validate_destination_state(cursor, source_id)
                if missing_geography == "retain_with_warning":
                    preflight_unreferenced_records, preflight_unreferenced_codes = _retained_geography_details(
                        cursor, allowed_codes, reference,
                    )
                else:
                    _validate_municipality_references(cursor, reference)
                _percentile_guard(cursor, source_id)
        finally:
            cursor.close()
    if apply:
        if counts.omitted_geography_records:
            status = "applied_with_geography_omissions"
        elif counts.unreferenced_geography_records:
            status = "applied_with_unreferenced_geographies"
        else:
            status = "applied"
        return BulkImportResult(
            source_id, count, counts.added, counts.changed, counts.deleted, status,
            counts.source_records, counts.accepted_records,
            counts.omitted_geography_records, counts.omitted_geography_codes,
            counts.omitted_geography_deleted, counts.source_absent_deleted,
            counts.unreferenced_geography_records, counts.unreferenced_geography_codes,
            bkg_geometries_inserted,
            counts.unmanaged_replaced_deleted,
            counts.catalog_inserted, counts.catalog_updated, counts.catalog_deleted,
            counts.source_granularities_refreshed,
        )
    return BulkPrepareResult(source_id, count, unreferenced_geography_records=preflight_unreferenced_records,
                             unreferenced_geography_codes=preflight_unreferenced_codes)
