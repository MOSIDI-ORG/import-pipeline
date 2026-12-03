"""Fail-closed PostgreSQL store for explicitly mapped INKAR source rows.

The store owns only rows it has inserted and recorded in its private ownership
map. Provisioning is explicit. It does not alter metadata or geometry tables.
"""
from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any

from .engine import ImportFailure, Record


_MAP = "mosidi_import_record_map"
_MIGRATIONS = "mosidi_import_schema_migrations"
_HISTORY = "mosidi_import_change_history"
_SCHEMA = "pipeline_meta"
_WFS_OBJECTS = {"mosidi_wfs_features", "mosidi_wfs_change_history", "mosidi_wfs_schema_migrations"}
_TARGET = "dashboard_data_de"
_VALUE_KEYS = {"indikator", "kennziffer", "wert", "zeitbezug", "granularity", "source"}
_DECIMAL = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")


class PostgresStoreError(ImportFailure):
    """Unsafe configuration or a target state that cannot be proven owned."""


class PostgresStore:
    """Implement ``SourceStore`` using an injected psycopg/psycopg2 connection.

    Call :meth:`provision` explicitly before imports. The supplied connection is
    caller-owned and must target the intended database. All target writes are
    limited to ``dashboard_data_de`` rows referenced by this store's map.
    """

    def __init__(self, connection: Any) -> None:
        if connection is None or not callable(getattr(connection, "cursor", None)):
            raise PostgresStoreError("A PostgreSQL DB-API connection is required")
        self._connection = connection
        self._active_source: str | None = None

    def provision(self) -> None:
        """Provision only a free namespace or validate a known compatible version."""
        self._require_idle(self._connection)
        self._provision_owned_transaction()

    @staticmethod
    def _require_idle(connection: Any) -> None:
        """Never commit or roll back work that belongs to the caller."""
        if getattr(connection, "autocommit", False):
            raise PostgresStoreError("Connection autocommit must be disabled")
        status = getattr(getattr(connection, "info", None), "transaction_status", None)
        if status is None:
            getter = getattr(connection, "get_transaction_status", None)
            status = getter() if callable(getter) else None
        try:
            is_idle = status is not None and int(status) == 0
        except (TypeError, ValueError):
            is_idle = False
        if not is_idle:
            raise PostgresStoreError("An idle PostgreSQL connection is required")

    def _provision_owned_transaction(self) -> None:
        """Provision and commit only a transaction owned by this import service."""
        cursor = self._connection.cursor()
        try:
            if getattr(self._connection, "autocommit", False):
                raise PostgresStoreError("Connection autocommit must be disabled for provisioning")
            names = [_MAP, _MIGRATIONS, _HISTORY]
            self._prepare_namespace(cursor)
            cursor.execute(
                "SELECT c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=%s AND c.relname = ANY(%s)", (_SCHEMA, names)
            )
            found = dict(cursor.fetchall())
            present = set(found)
            if not present:
                cursor.execute(
                    f"CREATE TABLE {_SCHEMA}.{_MIGRATIONS} (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
                )
                cursor.execute(
                    f"CREATE TABLE {_SCHEMA}.{_MAP} (source_id text NOT NULL, source_key text NOT NULL, target_id integer, "
                    "active boolean NOT NULL, PRIMARY KEY (source_id, source_key), UNIQUE (target_id), "
                    "CHECK ((active AND target_id IS NOT NULL) OR (NOT active AND target_id IS NULL)))"
                )
                self._create_history(cursor)
                cursor.execute(f"INSERT INTO {_SCHEMA}.{_MIGRATIONS}(version) VALUES (%s),(%s)", (1, 2))
                expected_versions = [1, 2]
            elif present == {_MAP, _MIGRATIONS}:
                if any(found[n] != "r" for n in present):
                    raise PostgresStoreError("Existing store namespace contains a non-table relation")
                self._validate_migrations(cursor)
                self._validate_map(cursor)
                cursor.execute(f"SELECT version FROM {_SCHEMA}.{_MIGRATIONS} ORDER BY version")
                versions = [r[0] for r in cursor.fetchall()]
                if versions != [1]:
                    raise PostgresStoreError("Partial store namespace has no supported v1 upgrade proof")
                self._create_history(cursor)
                cursor.execute(f"INSERT INTO {_SCHEMA}.{_MIGRATIONS}(version) VALUES (%s)", (2,))
                expected_versions = [1, 2]
            elif present == {_MAP, _MIGRATIONS, _HISTORY}:
                if any(found[n] != "r" for n in present):
                    raise PostgresStoreError("Existing store namespace contains a non-table relation")
                self._validate_migrations(cursor)
                self._validate_map(cursor)
                self._validate_history(cursor)
                cursor.execute(f"SELECT version FROM {_SCHEMA}.{_MIGRATIONS} ORDER BY version")
                expected_versions = [r[0] for r in cursor.fetchall()]
                if expected_versions != [1, 2]:
                    raise PostgresStoreError("Store migration versions are unknown or incomplete")
            else:
                raise PostgresStoreError("Partial store namespace collision; refusing adoption")
            # Fresh and upgraded namespaces are validated before the shared commit
            # boundary. WFSFeatureStore relies on failures rolling back its DDL too.
            if not present:
                self._validate_migrations(cursor)
                self._validate_map(cursor)
                self._validate_history(cursor)
            cursor.execute(f"SELECT version FROM {_SCHEMA}.{_MIGRATIONS} ORDER BY version")
            if [r[0] for r in cursor.fetchall()] != expected_versions:
                raise PostgresStoreError("Migration ledger does not match the supported store version")
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        finally:
            cursor.close()

    @staticmethod
    def _prepare_namespace(cursor: Any, create_missing: bool = True) -> None:
        all_owned = {_MAP, _MIGRATIONS, _HISTORY, *_WFS_OBJECTS}
        # Legacy public objects are never migrated, shadowed or adopted implicitly.
        cursor.execute(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public' AND c.relname = ANY(%s) AND c.relkind IN ('r','p','v','m','f')",
            (list(all_owned),),
        )
        if cursor.fetchall():
            raise PostgresStoreError("Legacy importer objects in public require explicit reviewed migration")
        cursor.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s", (_SCHEMA,))
        exists = cursor.fetchone() is not None
        if not exists:
            if not create_missing:
                raise PostgresStoreError("pipeline_meta must be explicitly provisioned before INKAR preflight")
            cursor.execute(f"CREATE SCHEMA {_SCHEMA}")
        else:
            cursor.execute(
                "SELECT c.relname,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=%s AND c.relkind IN ('r','p','v','m','f')", (_SCHEMA,),
            )
            objects = dict(cursor.fetchall())
            if set(objects) - all_owned:
                raise PostgresStoreError("pipeline_meta contains unexpected objects; refusing adoption")
            for group in ({_MAP, _MIGRATIONS, _HISTORY}, _WFS_OBJECTS):
                present = set(objects) & group
                if present and present != group:
                    legacy_v1 = group == {_MAP, _MIGRATIONS, _HISTORY} and present == {_MAP, _MIGRATIONS}
                    if not legacy_v1:
                        if group == _WFS_OBJECTS:
                            from .wfs_feature_store import WFSFeatureStoreError
                            raise WFSFeatureStoreError("pipeline_meta contains a partial WFS namespace")
                        raise PostgresStoreError("pipeline_meta contains a partial importer namespace")
                    PostgresStore._validate_migrations(cursor)
                    PostgresStore._validate_map(cursor)
                    cursor.execute(f"SELECT version FROM {_SCHEMA}.{_MIGRATIONS} ORDER BY version")
                    if [row[0] for row in cursor.fetchall()] != [1]:
                        raise PostgresStoreError("Partial attribute namespace lacks the exact supported v1 migration proof")
            if {_MAP, _MIGRATIONS, _HISTORY} <= set(objects):
                PostgresStore._validate_migrations(cursor)
                PostgresStore._validate_map(cursor)
                PostgresStore._validate_history(cursor)
                cursor.execute(f"SELECT version FROM {_SCHEMA}.{_MIGRATIONS} ORDER BY version")
                if [row[0] for row in cursor.fetchall()] != [1, 2]:
                    raise PostgresStoreError("pipeline_meta attribute migration proof is unsupported")
            if set(objects) & _WFS_OBJECTS:
                from .wfs_feature_store import WFSFeatureStore
                WFSFeatureStore._validate_namespace_relations(cursor)

    @staticmethod
    def _create_history(cursor: Any) -> None:
        cursor.execute(
                f"CREATE TABLE {_SCHEMA}.{_HISTORY} ("
                "event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
                "source_id text NOT NULL, source_key text NOT NULL, "
                "operation text NOT NULL CHECK (operation IN ('add','change','delete')), "
                "target_id integer NOT NULL, before_state jsonb, after_state jsonb, "
                "occurred_at timestamptz NOT NULL DEFAULT now(), "
                "CHECK ((operation='add' AND before_state IS NULL AND after_state IS NOT NULL) OR "
                "(operation='change' AND before_state IS NOT NULL AND after_state IS NOT NULL) OR "
                "(operation='delete' AND before_state IS NOT NULL AND after_state IS NULL)))"
            )

    @staticmethod
    def _table_columns(cursor: Any, table: str) -> list[tuple[str, str, str, str]]:
        cursor.execute(
            "SELECT column_name, data_type, is_nullable, is_identity FROM information_schema.columns "
            "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position", (_SCHEMA, table)
        )
        return cursor.fetchall()

    @staticmethod
    def _constraints(cursor: Any, table: str) -> list[tuple[str, str, str]]:
        cursor.execute(
            "SELECT contype, pg_get_constraintdef(oid), conname FROM pg_constraint "
            "WHERE conrelid=%s::regclass AND contype IN ('p','u','c') ORDER BY contype, conname", (_SCHEMA + "." + table,)
        )
        return cursor.fetchall()

    @classmethod
    def _validate_migrations(cls, cursor: Any) -> None:
        if cls._table_columns(cursor, _MIGRATIONS) != [
            ("version", "integer", "NO", "NO"),
            ("applied_at", "timestamp with time zone", "NO", "NO"),
        ]:
            raise PostgresStoreError("Migration ledger has an incompatible schema")
        cons = cls._constraints(cursor, _MIGRATIONS)
        if [(c, re.sub(r"\s+", " ", d).lower()) for c, d, _ in cons] != [("p", "primary key (version)")]:
            raise PostgresStoreError("Migration ledger has incompatible constraints")

    @classmethod
    def _validate_map(cls, cursor: Any) -> None:
        if cls._table_columns(cursor, _MAP) != [
            ("source_id", "text", "NO", "NO"), ("source_key", "text", "NO", "NO"),
            ("target_id", "integer", "YES", "NO"), ("active", "boolean", "NO", "NO"),
        ]:
            raise PostgresStoreError("Ownership map has an incompatible schema")
        cons = [(c, re.sub(r"\s+", "", d).lower()) for c, d, _ in cls._constraints(cursor, _MAP)]
        checks = [d for c, d in cons if c == "c"]
        if (len(cons) != 3
                or [d for c, d in cons if c == "p"] != ["primarykey(source_id,source_key)"]
                or [d for c, d in cons if c == "u"] != ["unique(target_id)"]
                or len(checks) != 1
                or checks[0] != "check(((activeand(target_idisnotnull))or((notactive)and(target_idisnull))))"):
            raise PostgresStoreError("Ownership map lacks the exact source-key, target uniqueness, or tombstone constraints")

    @classmethod
    def _validate_history(cls, cursor: Any) -> None:
        expected = [
            ("event_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"),
            ("source_key", "text", "NO", "NO"), ("operation", "text", "NO", "NO"),
            ("target_id", "integer", "NO", "NO"), ("before_state", "jsonb", "YES", "NO"),
            ("after_state", "jsonb", "YES", "NO"), ("occurred_at", "timestamp with time zone", "NO", "NO"),
        ]
        if cls._table_columns(cursor, _HISTORY) != expected:
            raise PostgresStoreError("Change-history table has an incompatible schema")
        cons = [(c, re.sub(r"\s+", " ", d).lower()) for c, d, _ in cls._constraints(cursor, _HISTORY)]
        if len([1 for c, _ in cons if c == "p"]) != 1 or len([1 for c, _ in cons if c == "c"]) != 2:
            raise PostgresStoreError("Change-history table lacks expected primary key and state constraints")

    @staticmethod
    def _source_id(source_id: str) -> str:
        if not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200:
            raise PostgresStoreError("Source identifier is invalid")
        return source_id

    @staticmethod
    def _columns(record: Record, source_id: str) -> dict[str, Any]:
        if not isinstance(record, Record) or not isinstance(record.key, str) or not record.key.strip():
            raise PostgresStoreError("Record key is invalid")
        value = record.value
        if not isinstance(value, Mapping) or set(value) != {"columns"}:
            raise PostgresStoreError("Record must contain only mapped columns")
        columns = value["columns"]
        if not isinstance(columns, Mapping) or not _VALUE_KEYS <= set(columns) or set(columns) - (_VALUE_KEYS | {"data_type"}):
            raise PostgresStoreError("Record column mapping is incomplete or contains unknown fields")
        if columns["source"] != source_id:
            raise PostgresStoreError("Record source does not match the active source")
        for name in ("indikator", "kennziffer", "granularity", "source"):
            if not isinstance(columns[name], str) or not columns[name].strip():
                raise PostgresStoreError(f"Mapped field {name} must be a non-empty string")
        year = columns["zeitbezug"]
        if isinstance(year, bool) or not isinstance(year, int):
            raise PostgresStoreError("zeitbezug must be an integer")
        raw = columns["wert"]
        if not isinstance(raw, str) or not _DECIMAL.fullmatch(raw):
            raise PostgresStoreError("wert must be a decimal string using a period separator")
        try:
            number = Decimal(raw)
        except InvalidOperation as exc:
            raise PostgresStoreError("wert is not a valid decimal") from exc
        if not number.is_finite():
            raise PostgresStoreError("wert must be finite")
        data_type = columns.get("data_type")
        if data_type is not None and not isinstance(data_type, str):
            raise PostgresStoreError("data_type must be text or null")
        # Normalize the optional field so read/compare is stable across runs.
        normalized = dict(columns)
        normalized["data_type"] = data_type
        normalized["wert"] = raw
        return normalized

    @contextmanager
    def transaction(self, source_id: str) -> Iterator[None]:
        source_id = self._source_id(source_id)
        if self._active_source is not None:
            raise PostgresStoreError("Nested or concurrent use of one store instance is unsupported")
        if getattr(self._connection, "autocommit", False):
            raise PostgresStoreError("Connection autocommit must be disabled for source isolation")
        self._require_idle(self._connection)
        cursor = self._connection.cursor()
        self._active_source = source_id
        try:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("mosidi-import:" + source_id,))
            # The MOSIDI get_ternary_data function partitions by indicator and
            # granularity, not source.  Serialize with other table writers so
            # the cross-source compatibility check cannot race an insert.
            cursor.execute(f"LOCK TABLE public.{_TARGET} IN SHARE ROW EXCLUSIVE MODE")
            yield
            self._connection.commit()
        except Exception:
            self._connection.rollback()
            raise
        finally:
            self._active_source = None
            cursor.close()

    def _require_source(self, source_id: str) -> str:
        source_id = self._source_id(source_id)
        if self._active_source != source_id:
            raise PostgresStoreError("Database access requires the matching source transaction")
        return source_id

    def _reject_unmapped_legacy_rows(self, source_id: str, cursor: Any) -> None:
        cursor.execute(
            f"SELECT d.id FROM public.{_TARGET} d "
            f"LEFT JOIN pipeline_meta.{_MAP} m ON m.target_id = d.id AND m.source_id=d.source "
            "WHERE d.source = %s AND m.target_id IS NULL LIMIT 1", (source_id,)
        )
        if cursor.fetchone() is not None:
            raise PostgresStoreError("Existing rows for this source have no ownership record; refusing import")

    @staticmethod
    def _reject_foreign_indicator_collisions(source_id: str, cursor: Any,
                                            columns: Sequence[Mapping[str, Any]]) -> None:
        # The delivered MOSIDI SQL combines values from different sources if
        # they share an indicator and granularity.  Refuse that ambiguous case
        # until a source-aware application policy has been established.
        pairs = sorted({(item["indikator"], item["granularity"]) for item in columns})
        for offset in range(0, len(pairs), 1000):
            batch = pairs[offset:offset + 1000]
            cursor.execute(
                f"SELECT 1 FROM public.{_TARGET} d "
                "JOIN unnest(%s::text[], %s::text[]) AS i(indikator, granularity) "
                "ON d.indikator=i.indikator AND d.granularity=i.granularity "
                "WHERE d.source IS DISTINCT FROM %s LIMIT 1",
                ([pair[0] for pair in batch], [pair[1] for pair in batch], source_id),
            )
            if cursor.fetchone() is not None:
                raise PostgresStoreError("Indicator and granularity are already used by another source")

    @staticmethod
    def _reject_populated_percentiles(source_id: str, cursor: Any,
                                      columns: Sequence[Mapping[str, Any]]) -> None:
        # The supplied target has an optional derived percentile.  Until its
        # refresh is defined, changing a group with populated percentiles could
        # leave *other* rows in that group stale as well.
        cursor.execute(
            "SELECT EXISTS(SELECT 1 FROM pg_attribute "
            "WHERE attrelid='public.dashboard_data_de'::regclass AND attname='wert_percentile' "
            "AND attnum>0 AND NOT attisdropped)"
        )
        if not cursor.fetchone()[0]:
            return
        cursor.execute(
            f"SELECT 1 FROM pipeline_meta.{_MAP} m JOIN public.{_TARGET} old ON old.id=m.target_id "
            "WHERE m.source_id=%s AND m.active AND "
            "(old.indikator IS NULL OR old.granularity IS NULL OR "
            "btrim(old.indikator)='' OR btrim(old.granularity)='') LIMIT 1",
            (source_id,),
        )
        if cursor.fetchone() is not None:
            raise PostgresStoreError("Owned record has an incomplete indicator identity")
        pairs = sorted({(item["indikator"], item["granularity"]) for item in columns})
        cursor.execute(
            "WITH affected(indikator,granularity) AS ("
            "SELECT * FROM unnest(%s::text[],%s::text[]) UNION "
            f"SELECT old.indikator,old.granularity FROM pipeline_meta.{_MAP} m "
            f"JOIN public.{_TARGET} old ON old.id=m.target_id "
            "WHERE m.source_id=%s AND m.active) "
            f"SELECT 1 FROM affected a JOIN public.{_TARGET} d "
            "ON d.indikator=a.indikator AND d.granularity=a.granularity "
            "WHERE d.wert_percentile IS NOT NULL LIMIT 1",
            ([pair[0] for pair in pairs], [pair[1] for pair in pairs], source_id),
        )
        if cursor.fetchone() is not None:
            raise PostgresStoreError("Affected indicator has populated percentiles; refresh policy is unresolved")

    def read_source(self, source_id: str) -> Sequence[Record]:
        source_id = self._require_source(source_id)
        cursor = self._connection.cursor()
        try:
            self._reject_unmapped_legacy_rows(source_id, cursor)
            cursor.execute(
                f"SELECT m.source_key, d.indikator, d.kennziffer, d.wert, d.zeitbezug, "
                f"d.granularity, d.source, d.data_type FROM pipeline_meta.{_MAP} m "
                f"JOIN public.{_TARGET} d ON d.id=m.target_id AND d.source=m.source_id "
                "WHERE m.source_id=%s AND m.active ORDER BY m.source_key", (source_id,)
            )
            rows = cursor.fetchall()
            return [Record(row[0], {"columns": {
                "indikator": row[1], "kennziffer": row[2], "wert": format(row[3], "f"),
                "zeitbezug": row[4], "granularity": row[5], "source": row[6], "data_type": row[7],
            }}) for row in rows]
        finally:
            cursor.close()

    def replace_source(self, source_id: str, records: Sequence[Record]) -> None:
        source_id = self._require_source(source_id)
        indexed: dict[str, dict[str, Any]] = {}
        target_identities: set[tuple[str, str, int, str, str]] = set()
        for record in records:
            columns = self._columns(record, source_id)
            if record.key in indexed:
                raise PostgresStoreError("Duplicate source key")
            identity = (columns["indikator"], columns["kennziffer"], columns["zeitbezug"],
                        columns["granularity"], columns["source"])
            if identity in target_identities:
                raise PostgresStoreError("Different source keys map to the same target identity")
            target_identities.add(identity)
            indexed[record.key] = columns
        cursor = self._connection.cursor()
        try:
            self._reject_unmapped_legacy_rows(source_id, cursor)
            self._reject_foreign_indicator_collisions(source_id, cursor, list(indexed.values()))
            self._reject_populated_percentiles(source_id, cursor, list(indexed.values()))
            cursor.execute(
                f"SELECT source_key, target_id, active FROM pipeline_meta.{_MAP} "
                "WHERE source_id=%s FOR UPDATE", (source_id,)
            )
            existing = {key: (target_id, active) for key, target_id, active in cursor.fetchall()}
            for key, cols in indexed.items():
                if key in existing and existing[key][1]:
                    target_id = existing[key][0]
                    cursor.execute(
                        f"SELECT indikator, kennziffer, wert, zeitbezug, granularity, source, data_type "
                        f"FROM public.{_TARGET} WHERE id=%s FOR UPDATE", (target_id,)
                    )
                    prior_row = cursor.fetchone()
                    if prior_row is None or prior_row[5] != source_id:
                        raise PostgresStoreError("Owned target row is missing or its source changed")
                    before = self._state(prior_row)
                    same = (
                        prior_row[0] == cols["indikator"] and prior_row[1] == cols["kennziffer"]
                        and format(prior_row[2], "f") == cols["wert"]
                        and prior_row[3] == cols["zeitbezug"] and prior_row[4] == cols["granularity"]
                        and prior_row[6] == cols.get("data_type")
                    )
                    if same:
                        continue
                    cursor.execute(
                        f"UPDATE public.{_TARGET} SET indikator=%s, kennziffer=%s, wert=%s, "
                        "zeitbezug=%s, granularity=%s, source=%s, data_type=%s WHERE id=%s AND source=%s",
                        (cols["indikator"], cols["kennziffer"], Decimal(cols["wert"]), cols["zeitbezug"],
                         cols["granularity"], cols["source"], cols.get("data_type"), target_id, source_id),
                    )
                    if cursor.rowcount != 1:
                        raise PostgresStoreError("Owned target row is missing or its source changed")
                    self._record_event(cursor, source_id, key, "change", target_id, before, cols)
                    cursor.execute(
                        f"UPDATE pipeline_meta.{_MAP} SET active=TRUE WHERE source_id=%s AND source_key=%s",
                        (source_id, key),
                    )
                else:
                    cursor.execute(
                        f"INSERT INTO public.{_TARGET}(indikator, kennziffer, wert, zeitbezug, "
                        "granularity, source, data_type) VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                        (cols["indikator"], cols["kennziffer"], Decimal(cols["wert"]), cols["zeitbezug"],
                         cols["granularity"], cols["source"], cols.get("data_type")),
                    )
                    row = cursor.fetchone()
                    if row is None:
                        raise PostgresStoreError("Target insert did not return an id")
                    target_id = row[0]
                    if key in existing:
                        cursor.execute(
                            f"UPDATE pipeline_meta.{_MAP} SET target_id=%s, active=TRUE WHERE source_id=%s AND source_key=%s",
                            (target_id, source_id, key),
                        )
                    else:
                        cursor.execute(
                            f"INSERT INTO pipeline_meta.{_MAP}(source_id, source_key, target_id, active) VALUES (%s,%s,%s,TRUE)",
                            (source_id, key, target_id),
                        )
                    self._record_event(cursor, source_id, key, "add", target_id, None, cols)
            for key, (target_id, active) in existing.items():
                if key in indexed or not active:
                    continue
                cursor.execute(
                    f"SELECT indikator, kennziffer, wert, zeitbezug, granularity, source, data_type "
                    f"FROM public.{_TARGET} WHERE id=%s FOR UPDATE", (target_id,)
                )
                row = cursor.fetchone()
                if row is None or row[5] != source_id:
                    raise PostgresStoreError("Owned target row is missing or its source changed")
                before = self._state(row)
                cursor.execute(
                    f"DELETE FROM public.{_TARGET} WHERE id=%s AND source=%s", (target_id, source_id)
                )
                if cursor.rowcount != 1:
                    raise PostgresStoreError("Target row could not be deleted safely")
                self._record_event(cursor, source_id, key, "delete", target_id, before, None)
                cursor.execute(
                    f"UPDATE pipeline_meta.{_MAP} SET target_id=NULL, active=FALSE WHERE source_id=%s AND source_key=%s",
                    (source_id, key),
                )
        finally:
            cursor.close()

    @staticmethod
    def _state(row: Sequence[Any]) -> dict[str, Any]:
        return {
            "indikator": row[0], "kennziffer": row[1], "wert": format(row[2], "f"),
            "zeitbezug": row[3], "granularity": row[4], "source": row[5], "data_type": row[6],
        }

    @staticmethod
    def _record_event(cursor: Any, source_id: str, key: str, operation: str,
                      target_id: int, before: Mapping[str, Any] | None,
                      after: Mapping[str, Any] | None) -> None:
        cursor.execute(
            f"INSERT INTO pipeline_meta.{_HISTORY}(source_id, source_key, operation, target_id, before_state, after_state) "
            "VALUES (%s,%s,%s,%s,%s::jsonb,%s::jsonb)",
            (source_id, key, operation, target_id,
             json.dumps(before, ensure_ascii=False, allow_nan=False) if before is not None else None,
             json.dumps(after, ensure_ascii=False, allow_nan=False) if after is not None else None),
        )
