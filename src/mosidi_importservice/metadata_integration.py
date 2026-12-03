"""Fail-closed metadata insertion for the existing MOSIDI catalog."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


class MetadataIntegrationError(ValueError):
    """Metadata or transaction state cannot be proven safe."""


_TABLE = "public.table_metadata"
_VIEW = "public.source_granularities"
_COLUMNS = frozenset({
    "dct_title", "dct_description", "dct_catalog_title", "dct_catalog_description",
    "dct_catalog_publisher", "dct_accessurl", "dct_license", "dct_identifier",
    "dcatde_contributorid", "dct_distribution", "dct_language", "geometry_type",
    "dcatde_politicalgeocodingleveluri", "dcatde_politicalgeocodinguri",
    "dcatde_geocodingtext", "dct_modified", "dct_issued", "dct_accrualperiodicity",
    "dct_temporal_startdata", "dct_temporal_enddate", "table_name", "details",
    "imported", "dct_type", "legend_url", "dcat_ap_id", "dcat_ap_title",
})
_REQUIRED = ("table_name", "dcatde_politicalgeocodingleveluri")


def validate_inkar_metadata(metadata: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and copy one explicit source-specific row without DB access."""
    if not isinstance(metadata, Mapping) or not metadata:
        raise MetadataIntegrationError("Explicit metadata values are required")
    values = dict(metadata)
    if set(values) - _COLUMNS:
        raise MetadataIntegrationError("Unknown or structurally unsafe metadata column")
    if any(column not in values or not isinstance(values[column], str) or not values[column].strip()
           for column in _REQUIRED):
        raise MetadataIntegrationError("Metadata table identity is incomplete")
    if values.get("dct_catalog_publisher") != "INKAR":
        raise MetadataIntegrationError("Publisher must be explicitly set to INKAR")
    expected_id = f"{values['table_name']}_{values['dcatde_politicalgeocodingleveluri']}_INKAR"
    if values.get("dcat_ap_id") != expected_id:
        raise MetadataIntegrationError("A matching source-specific INKAR dcat_ap_id is required")
    return values


def prepare_inkar_metadata_rows(
    source_id: str,
    metadata_rows: Sequence[Mapping[str, Any]] | None,
    *,
    refresh_source_granularities: bool = False,
) -> tuple[dict[str, Any], ...]:
    """Freeze opt-in metadata and reject a view refresh without matching rows."""
    if not isinstance(refresh_source_granularities, bool):
        raise MetadataIntegrationError("View refresh switch must be boolean")
    if metadata_rows is None:
        if refresh_source_granularities:
            raise MetadataIntegrationError("View refresh requires explicit checked metadata")
        return ()
    if not isinstance(metadata_rows, Sequence) or isinstance(metadata_rows, (str, bytes)):
        raise MetadataIntegrationError("Metadata rows must be an explicit sequence")
    if not metadata_rows:
        if refresh_source_granularities:
            raise MetadataIntegrationError("View refresh requires explicit checked metadata")
        return ()
    if source_id != "INKAR":
        raise MetadataIntegrationError("Metadata integration is restricted to source_id INKAR")
    rows = tuple(validate_inkar_metadata(row) for row in metadata_rows)
    identities = [(row["table_name"], row["dcatde_politicalgeocodingleveluri"]) for row in rows]
    if len(set(identities)) != len(identities):
        raise MetadataIntegrationError("Duplicate metadata identities were supplied")
    return rows


def _existing_identity(cursor: Any, values: Mapping[str, Any]) -> bool:
    cursor.execute(
        f"SELECT 1 FROM {_TABLE} WHERE table_name=%s "
        "AND dcatde_politicalgeocodingleveluri=%s FOR UPDATE",
        (values["table_name"], values["dcatde_politicalgeocodingleveluri"]),
    )
    return cursor.fetchone() is not None


def _explicit_values_match(cursor: Any, values: Mapping[str, Any]) -> bool:
    columns = tuple(values)
    predicates = " AND ".join(f'"{column}" IS NOT DISTINCT FROM %s' for column in columns)
    cursor.execute(
        f"SELECT 1 FROM {_TABLE} WHERE table_name=%s "
        f"AND dcatde_politicalgeocodingleveluri=%s AND {predicates} FOR UPDATE",
        (values["table_name"], values["dcatde_politicalgeocodingleveluri"],
         *(values[column] for column in columns)),
    )
    return cursor.fetchone() is not None


def ensure_inkar_metadata(cursor: Any, metadata: Mapping[str, Any]) -> None:
    """Insert if absent, otherwise accept only an exact explicit-value match."""
    connection = getattr(cursor, "connection", None)
    if connection is None or not _active_transaction(connection):
        raise MetadataIntegrationError("An active caller-owned transaction is required")
    values = validate_inkar_metadata(metadata)
    if _existing_identity(cursor, values):
        if not _explicit_values_match(cursor, values):
            raise MetadataIntegrationError("Existing metadata conflicts with the explicit row")
        return
    columns = tuple(values)
    names = ", ".join('"' + name + '"' for name in columns)
    placeholders = ", ".join(["%s"] * len(columns))
    cursor.execute(
        f"INSERT INTO {_TABLE} ({names}) VALUES ({placeholders}) "
        "ON CONFLICT (table_name, dcatde_politicalgeocodingleveluri) DO NOTHING",
        tuple(values[column] for column in columns),
    )
    if not _explicit_values_match(cursor, values):
        raise MetadataIntegrationError("Metadata insert did not produce the explicit row")


def refresh_inkar_source_granularities(cursor: Any) -> None:
    """Refresh the delivered view inside an active transaction."""
    connection = getattr(cursor, "connection", None)
    if connection is None or not _active_transaction(connection):
        raise MetadataIntegrationError("An active caller-owned transaction is required")
    cursor.execute(f"REFRESH MATERIALIZED VIEW {_VIEW}")


def sync_inkar_catalog_from_stage(cursor: Any, *, source_id: str,
                                 replace_source_scope: bool) -> dict[str, int]:
    """Synchronize only the INKAR indicator catalog from the validated stage.

    The caller must have loaded and validated ``pg_temp.mosidi_inkar_stage``
    and hold its import transaction.  Identity and year bounds are derived
    solely from that stage.  The historical ``dashboard_data_metadata`` table
    is intentionally outside this path.
    """
    connection = getattr(cursor, "connection", None)
    if source_id != "INKAR" or type(replace_source_scope) is not bool:
        raise MetadataIntegrationError("Automatic catalog sync is restricted to source_id INKAR")
    if connection is None or not _active_transaction(connection):
        raise MetadataIntegrationError("An active caller-owned transaction is required")

    stage = "pg_temp.mosidi_inkar_bulk_stage"
    catalog_stage = "pg_temp.mosidi_inkar_catalog_stage"
    cursor.execute(f"LOCK TABLE {_TABLE} IN SHARE ROW EXCLUSIVE MODE")

    # Scan and aggregate the 33.5-million-row stage once. The compact temp
    # table is reused for ownership checks, writes, and stale-row removal.
    cursor.execute(
        f"CREATE TEMP TABLE mosidi_inkar_catalog_stage ON COMMIT DROP AS "
        f"SELECT indikator,granularity,min(zeitbezug) AS year_start, "
        f"max(zeitbezug) AS year_end FROM {stage} GROUP BY indikator,granularity"
    )
    cursor.execute(
        f"SELECT 1 FROM {catalog_stage} WHERE year_start < 1 OR year_end > 294276 LIMIT 1"
    )
    if cursor.fetchone() is not None:
        raise MetadataIntegrationError("Stage contains a year outside the supported timestamp range")

    # Existing rows outside the exact imported type are not safe to interpret
    # as indicator metadata and must never be silently changed or removed.
    cursor.execute(
        f"SELECT 1 FROM {_TABLE} WHERE dct_catalog_publisher='INKAR' "
        "AND dct_type IS DISTINCT FROM 'indikator' LIMIT 1"
    )
    if cursor.fetchone() is not None:
        raise MetadataIntegrationError("Existing INKAR catalog rows have an unresolved type")

    # A primary-key collision with another publisher or catalog type is a
    # material ownership conflict. Fail before any catalog mutation.
    cursor.execute(
        f"SELECT 1 FROM {_TABLE} m JOIN {catalog_stage} s "
        "ON m.table_name=s.indikator "
        "AND m.dcatde_politicalgeocodingleveluri=s.granularity "
        "WHERE m.dct_catalog_publisher IS DISTINCT FROM 'INKAR' "
        "OR m.dct_type IS DISTINCT FROM 'indikator' LIMIT 1"
    )
    if cursor.fetchone() is not None:
        raise MetadataIntegrationError("Stage identity conflicts with foreign or non-indicator metadata")

    cursor.execute(
        f"UPDATE {_TABLE} m SET dcat_ap_id=d.indikator || '_' || d.granularity || '_INKAR', "
        "dct_temporal_startdata=make_date(d.year_start,1,1)::timestamp, "
        "dct_temporal_enddate=make_date(d.year_end,1,1)::timestamp "
        f"FROM {catalog_stage} d WHERE m.table_name=d.indikator "
        "AND m.dcatde_politicalgeocodingleveluri=d.granularity "
        "AND m.dct_catalog_publisher='INKAR' AND m.dct_type='indikator' "
        "AND ROW(m.dcat_ap_id,m.dct_temporal_startdata,m.dct_temporal_enddate) "
        "IS DISTINCT FROM ROW(d.indikator || '_' || d.granularity || '_INKAR',"
        "make_date(d.year_start,1,1)::timestamp,make_date(d.year_end,1,1)::timestamp)"
    )
    updated = max(0, int(cursor.rowcount))

    cursor.execute(
        f"INSERT INTO {_TABLE} (table_name,dcatde_politicalgeocodingleveluri,"
        "dct_catalog_publisher,dcat_ap_id,dct_type,dct_title,"
        "dct_temporal_startdata,dct_temporal_enddate) "
        f"SELECT d.indikator,d.granularity,'INKAR',"
        "d.indikator || '_' || d.granularity || '_INKAR','indikator',d.indikator,"
        "make_date(d.year_start,1,1)::timestamp,make_date(d.year_end,1,1)::timestamp "
        f"FROM {catalog_stage} d "
        f"WHERE NOT EXISTS (SELECT 1 FROM {_TABLE} m WHERE m.table_name=d.indikator "
        "AND m.dcatde_politicalgeocodingleveluri=d.granularity)"
    )
    inserted = max(0, int(cursor.rowcount))

    deleted = 0
    if replace_source_scope:
        cursor.execute(
            f"DELETE FROM {_TABLE} m WHERE m.dct_catalog_publisher='INKAR' "
            "AND m.dct_type='indikator' AND NOT EXISTS ("
            f"SELECT 1 FROM {catalog_stage} s WHERE s.indikator=m.table_name "
            "AND s.granularity=m.dcatde_politicalgeocodingleveluri)"
        )
        deleted = max(0, int(cursor.rowcount))

    refresh_inkar_source_granularities(cursor)
    return {"inserted": inserted, "updated": updated, "deleted": deleted}


def _active_transaction(connection: Any) -> bool:
    if getattr(connection, "autocommit", False):
        return False
    status = getattr(getattr(connection, "info", None), "transaction_status", None)
    if status is None:
        getter = getattr(connection, "get_transaction_status", None)
        status = getter() if callable(getter) else None
    try:
        return int(status) == 2  # psycopg and psycopg2: INTRANS
    except (TypeError, ValueError):
        return False


def insert_inkar_metadata(
    connection: Any,
    metadata: Mapping[str, Any],
    *,
    refresh_source_granularities: bool = False,
) -> None:
    """Insert one explicit INKAR metadata row inside the caller's transaction.

    Existing rows are never updated. View refresh is opt-in because it fully
    recomputes a materialized view over ``dashboard_data_de``.
    """
    if not _active_transaction(connection):
        raise MetadataIntegrationError("An active caller-owned transaction is required")
    values = validate_inkar_metadata(metadata)
    columns = tuple(values)
    cursor = connection.cursor()
    try:
        if _existing_identity(cursor, values):
            raise MetadataIntegrationError("Metadata identity already exists; refusing overwrite")
        names = ", ".join('"' + name + '"' for name in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        cursor.execute(f"INSERT INTO {_TABLE} ({names}) VALUES ({placeholders})",
                       tuple(values[name] for name in columns))
        if refresh_source_granularities:
            cursor.execute(f"REFRESH MATERIALIZED VIEW {_VIEW}")
    finally:
        cursor.close()
