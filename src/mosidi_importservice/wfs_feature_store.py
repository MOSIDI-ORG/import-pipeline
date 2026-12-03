"""Isolated PostGIS persistence for a fully prepared WFS snapshot.

The delegated ``PostgresStore`` owns mapped attribute rows and their history.
The municipality geometry path also inserts previously absent municipalities
into the existing MOSIDI table. It preserves existing shared geometries and
uses the same source-locked transaction as the namespaced observations.
"""
from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
import json
from pathlib import Path
import re
from typing import Any

from .engine import ImportFailure, Record, compare_records
from .postgres_store import PostgresStore, PostgresStoreError
from .wfs_preparation import PreparedWFSGeometryOnly, PreparedWFSImport
from .wfs_mapping import WFSMappingError, WFSMappingReport, iter_wfs_attributes
from .geometry_validation import GeometryReport, validate_wfs_geometries
from .staging import iter_stage_records

_FEATURES = "mosidi_wfs_features"
_HISTORY = "mosidi_wfs_change_history"
_MIGRATIONS = "mosidi_wfs_schema_migrations"


class WFSFeatureStoreError(ImportFailure):
    """A prepared snapshot or isolated WFS schema cannot be safely written."""


class WFSFeatureStore:
    """Persist prepared features plus mapped attributes in one source transaction.

    Provision explicitly before import. The supplied connection must target the
    intended PostgreSQL/PostGIS database and have autocommit disabled.
    """

    def __init__(self, connection: Any) -> None:
        if connection is None or not callable(getattr(connection, "cursor", None)):
            raise WFSFeatureStoreError("A PostgreSQL DB-API connection is required")
        self._connection = connection
        self._attributes = PostgresStore(connection)
        self._active_source: str | None = None

    def provision(self) -> None:
        """Provision WFS and attribute schemas in one transaction.

        First install requires the full WFS namespace to be free. A repeat
        requires all tables, the migration record and compatible schemas.
        Attribute provisioning is last because its commit also commits WFS DDL.
        """
        if getattr(self._connection, "autocommit", False):
            raise WFSFeatureStoreError("Autocommit must be disabled for provisioning")
        PostgresStore._require_idle(self._connection)
        cur = self._connection.cursor()
        try:
            self._attributes._prepare_namespace(cur)
            names = (_MIGRATIONS, _FEATURES, _HISTORY)
            cur.execute(
                "SELECT c.relname,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=%s AND c.relname = ANY(%s)", ("pipeline_meta", list(names)),
            )
            found = dict(cur.fetchall())
            if found and set(found) != set(names):
                raise WFSFeatureStoreError("Partial WFS namespace collision; refusing adoption")
            first_install = not found
            if not first_install and any(kind != "r" for kind in found.values()):
                raise WFSFeatureStoreError("WFS namespace contains a non-table collision")
            if first_install:
                cur.execute(
                    f"CREATE TABLE pipeline_meta.{_MIGRATIONS} (version integer PRIMARY KEY, "
                    "applied_at timestamptz NOT NULL DEFAULT now())"
                )
                cur.execute(
                    f"CREATE TABLE pipeline_meta.{_FEATURES} ("
                    "feature_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
                    "source_id text NOT NULL, feature_key text NOT NULL, feature_state jsonb NOT NULL, "
                    "geom geometry(Geometry,4326) NOT NULL, UNIQUE (source_id, feature_key), "
                    "CHECK (ST_IsValid(geom)))"
                )
                cur.execute(
                    f"CREATE TABLE pipeline_meta.{_HISTORY} ("
                    "history_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
                    "source_id text NOT NULL, feature_key text NOT NULL, "
                    "operation text NOT NULL CHECK (operation IN ('add','change','delete')), "
                    "feature_id bigint NOT NULL, before_state jsonb, after_state jsonb, "
                    "occurred_at timestamptz NOT NULL DEFAULT now(), "
                    "CHECK ((operation='add' AND before_state IS NULL AND after_state IS NOT NULL) OR "
                    "(operation='change' AND before_state IS NOT NULL AND after_state IS NOT NULL) OR "
                    "(operation='delete' AND before_state IS NOT NULL AND after_state IS NULL)))"
                )
                self._validate_relation(cur, _MIGRATIONS, [
                    ("version", "integer", "NO", "NO"),
                    ("applied_at", "timestamp with time zone", "NO", "NO"),
                ], min_checks=0)
            self._validate_relation(cur, _FEATURES, [
                ("feature_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"),
                ("feature_key", "text", "NO", "NO"), ("feature_state", "jsonb", "NO", "NO"),
                ("geom", "USER-DEFINED", "NO", "NO"),
            ], min_checks=1, min_unique=1)
            self._validate_relation(cur, _HISTORY, [
                ("history_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"),
                ("feature_key", "text", "NO", "NO"), ("operation", "text", "NO", "NO"),
                ("feature_id", "bigint", "NO", "NO"), ("before_state", "jsonb", "YES", "NO"),
                ("after_state", "jsonb", "YES", "NO"),
                ("occurred_at", "timestamp with time zone", "NO", "NO"),
            ], min_checks=2)
            cur.execute(f"SELECT version FROM pipeline_meta.{_MIGRATIONS} ORDER BY version")
            versions = [row[0] for row in cur.fetchall()]
            if first_install:
                cur.execute(f"INSERT INTO pipeline_meta.{_MIGRATIONS}(version) VALUES (%s)", (1,))
            elif versions != [1]:
                raise WFSFeatureStoreError("WFS schema lacks its expected migration ownership record")
            cur.close()
            # This transaction was started here on an idle connection. The
            # owned attribute provisioning commits both namespaces together.
            self._attributes._provision_owned_transaction()
        except Exception:
            self._connection.rollback()
            raise
        finally:
            if not getattr(cur, "closed", False):
                cur.close()

    @staticmethod
    def _validate_namespace_relations(cur: Any) -> None:
        WFSFeatureStore._validate_relation(cur, _MIGRATIONS, [
            ("version", "integer", "NO", "NO"),
            ("applied_at", "timestamp with time zone", "NO", "NO"),
        ], min_checks=0)
        WFSFeatureStore._validate_relation(cur, _FEATURES, [
            ("feature_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"),
            ("feature_key", "text", "NO", "NO"), ("feature_state", "jsonb", "NO", "NO"),
            ("geom", "USER-DEFINED", "NO", "NO"),
        ], min_checks=1, min_unique=1)
        WFSFeatureStore._validate_relation(cur, _HISTORY, [
            ("history_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"),
            ("feature_key", "text", "NO", "NO"), ("operation", "text", "NO", "NO"),
            ("feature_id", "bigint", "NO", "NO"), ("before_state", "jsonb", "YES", "NO"),
            ("after_state", "jsonb", "YES", "NO"), ("occurred_at", "timestamp with time zone", "NO", "NO"),
        ], min_checks=2)
        cur.execute(f"SELECT version FROM pipeline_meta.{_MIGRATIONS} ORDER BY version")
        if [row[0] for row in cur.fetchall()] != [1]:
            raise WFSFeatureStoreError("WFS schema lacks its expected migration ownership record")

    @staticmethod
    def _validate_relation(cur: Any, name: str, expected: list[tuple[str, str, str, str]],
                           min_checks: int, min_unique: int = 0) -> None:
        cur.execute(
            "SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=%s AND c.relname=%s", ("pipeline_meta", name),
        )
        kind = cur.fetchone()
        if kind is None or kind[0] != "r":
            raise WFSFeatureStoreError(f"Incompatible namespaced object: {name}")
        cur.execute(
            "SELECT column_name, data_type, is_nullable, is_identity FROM information_schema.columns "
            "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position", ("pipeline_meta", name),
        )
        columns = cur.fetchall()
        if name == _FEATURES and columns and columns[-1][0] == "geom" and columns[-1][1] == "USER-DEFINED":
            pass  # PostGIS geometry's concrete typmod is checked by its table DDL and usable below.
        if columns != expected:
            raise WFSFeatureStoreError(f"Incompatible table columns: {name}")
        cur.execute(
            "SELECT count(*) FILTER (WHERE contype='p'), count(*) FILTER (WHERE contype='c'), "
            "count(*) FILTER (WHERE contype='u'), "
            "array_agg(lower(pg_get_constraintdef(oid))) FILTER (WHERE contype='c') "
            f"FROM pg_constraint WHERE conrelid='pipeline_meta.{name}'::regclass"
        )
        constraints = cur.fetchone()
        if (constraints is None or constraints[0] != 1 or constraints[1] < min_checks or
                constraints[2] < min_unique):
            raise WFSFeatureStoreError(f"Incompatible table constraints: {name}")
        checks = " ".join(constraints[3] or [])
        if name == _FEATURES and ("st_isvalid" not in checks or "geom" not in checks):
            raise WFSFeatureStoreError("Feature table lacks its geometry-validity constraint")
        if name == _FEATURES:
            cur.execute(
                "SELECT ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY k(attnum,ord) "
                "JOIN pg_attribute a ON a.attrelid=con.conrelid AND a.attnum=k.attnum ORDER BY k.ord) "
                "FROM pg_constraint con WHERE con.conrelid='pipeline_meta.mosidi_wfs_features'::regclass "
                "AND con.contype='u'"
            )
            unique_columns = [tuple(value[0]) for value in cur.fetchall()]
            if not any(len(cols) == 2 and set(cols) == {"source_id", "feature_key"} for cols in unique_columns):
                raise WFSFeatureStoreError("Feature table lacks per-source stable-key uniqueness")
        if name == _HISTORY and not all(term in checks for term in ("operation", "before_state", "after_state")):
            raise WFSFeatureStoreError("Feature history lacks operation/state constraints")
        if name == _FEATURES:
            cur.execute(
                "SELECT format_type(a.atttypid,a.atttypmod) FROM pg_attribute a "
                "JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=%s AND c.relname=%s AND a.attname='geom' AND NOT a.attisdropped",
                ("pipeline_meta", name),
            )
            geometry_type = cur.fetchone()
            if geometry_type is None or geometry_type[0] != "geometry(Geometry,4326)":
                raise WFSFeatureStoreError("Feature geometry column must be geometry(Geometry,4326)")

    @contextmanager
    def transaction(self, source_id: str) -> Iterator[None]:
        self._check_source_id(source_id)
        if self._active_source is not None:
            raise WFSFeatureStoreError("Nested or concurrent use is unsupported")
        self._active_source = source_id
        try:
            with self._attributes.transaction(source_id):
                yield
        finally:
            self._active_source = None

    def read_source(self, source_id: str):
        return self._attributes.read_source(source_id)

    def replace_source(self, source_id: str, records: Any) -> None:
        raise WFSFeatureStoreError("WFS snapshots must be written with import_prepared")

    def import_municipality_geometries(self, source_id: str,
                                       prepared: PreparedWFSGeometryOnly) -> dict[str, int]:
        """Insert absent target municipalities and record observations together."""
        if self._active_source != source_id:
            raise WFSFeatureStoreError("Import requires its source transaction")
        from .wfs_municipality_preserve import apply_new_municipalities

        with self._connection.cursor() as cur:
            target = apply_new_municipalities(cur, prepared)
        if (not isinstance(target, Mapping) or set(target) != {"matched", "inserted"} or
                any(isinstance(target[name], bool) or not isinstance(target[name], int) or
                    target[name] < 0 for name in target)):
            raise WFSFeatureStoreError("Invalid municipality target counts")
        observed = self.import_geometry_observations(source_id, prepared)
        return {**observed, "target_matched": target["matched"],
                "target_inserted": target["inserted"]}

    def insert_missing_planungsraum_geometries(self, source_id: str,
                                                prepared: PreparedWFSImport) -> dict[str, int]:
        """Insert absent Berlin planning-area geometries inside the source transaction."""
        if self._active_source != source_id:
            raise WFSFeatureStoreError("Planning geometry import requires its source transaction")
        from .planning_geometry_target import apply_missing_planungsraum_geometries

        with self._connection.cursor() as cur:
            counts = apply_missing_planungsraum_geometries(cur, prepared)
        return {"target_geometries_matched": counts["matched"],
                "target_geometries_inserted": counts["inserted"]}

    def import_prepared(self, source_id: str, prepared: PreparedWFSImport) -> dict[str, int]:
        """Atomically replace source-owned features and mapped attributes."""
        if isinstance(source_id, str) and source_id.startswith("geometry-only:"):
            raise WFSFeatureStoreError("Geometry-only source IDs cannot use replacement import")
        if self._active_source != source_id:
            raise WFSFeatureStoreError("Import requires its source transaction")
        self._check_source_id(source_id)
        features, attributes, skipped_keys, geometry_skips = self._validate_prepared(source_id, prepared)
        cur = self._connection.cursor()
        try:
            cur.execute(
                f"SELECT feature_key, feature_id, feature_state FROM pipeline_meta.{_FEATURES} "
                "WHERE source_id=%s FOR UPDATE", (source_id,),
            )
            old = {key: (fid, state) for key, fid, state in cur.fetchall()}
            added = changed = deleted = 0
            geometry_deleted = source_absent_feature_deleted = 0
            for key, state in features.items():
                row = old.get(key)
                if row is None:
                    cur.execute(
                        f"INSERT INTO pipeline_meta.{_FEATURES}(source_id,feature_key,feature_state,geom) "
                        "VALUES (%s,%s,%s::jsonb,ST_SetSRID(ST_GeomFromGeoJSON(%s),4326)) RETURNING feature_id",
                        (source_id, key, self._json(state), self._json(state["geometry"])),
                    )
                    feature_id = cur.fetchone()[0]
                    self._event(cur, source_id, key, "add", feature_id, None, state)
                    added += 1
                elif row[1] != state:
                    feature_id = row[0]
                    cur.execute(
                        f"UPDATE pipeline_meta.{_FEATURES} SET feature_state=%s::jsonb, "
                        "geom=ST_SetSRID(ST_GeomFromGeoJSON(%s),4326) "
                        "WHERE source_id=%s AND feature_key=%s",
                        (self._json(state), self._json(state["geometry"]), source_id, key),
                    )
                    if cur.rowcount != 1:
                        raise WFSFeatureStoreError("Owned feature changed during update")
                    self._event(cur, source_id, key, "change", feature_id, row[1], state)
                    changed += 1
            for key, (feature_id, before) in old.items():
                if key in features:
                    continue
                cur.execute(
                    f"DELETE FROM pipeline_meta.{_FEATURES} WHERE source_id=%s AND feature_key=%s AND feature_id=%s",
                    (source_id, key, feature_id),
                )
                if cur.rowcount != 1:
                    raise WFSFeatureStoreError("Owned feature could not be deleted safely")
                self._event(cur, source_id, key, "delete", feature_id, before, None)
                deleted += 1
                if key in geometry_skips:
                    geometry_deleted += 1
                else:
                    source_absent_feature_deleted += 1
            previous_attributes = self._attributes.read_source(source_id)
            attributes, preserved_count, omitted_count = self._apply_skipped_value_policy(
                source_id, previous_attributes, attributes, skipped_keys,
                prepared.skipped_value_action)
            counts = compare_records(previous_attributes, attributes)
            current_keys = {item.key for item in attributes}
            geometry_attribute_deleted = 0
            for record in previous_attributes:
                if record.key in current_keys:
                    continue
                try:
                    components = json.loads(record.key)
                except (TypeError, json.JSONDecodeError) as exc:
                    raise WFSFeatureStoreError("Existing source attribute key is invalid") from exc
                if (isinstance(components, list) and len(components) >= 2 and
                        json.dumps(components[:-1], ensure_ascii=False, separators=(",", ":"))
                        in geometry_skips):
                    geometry_attribute_deleted += 1
            missing_count = counts.deleted - omitted_count - geometry_attribute_deleted
            if missing_count < 0:
                raise WFSFeatureStoreError("Skipped-value deletion count is inconsistent")
            self._attributes.replace_source(source_id, attributes)
            return {"features_added": added, "features_changed": changed, "features_deleted": deleted,
                    "features_geometry_skipped_deleted": geometry_deleted,
                    "features_source_absent_deleted": source_absent_feature_deleted,
                    "geometry_skipped_features": len(geometry_skips),
                    "attributes_added": counts.added, "attributes_changed": counts.changed,
                    "attributes_deleted": counts.deleted, "skipped_value_deleted": omitted_count,
                    "attributes_geometry_skipped_deleted": geometry_attribute_deleted,
                    "source_absent_deleted": missing_count, "skipped_value_action": prepared.skipped_value_action,
                    "attributes_preserved": preserved_count}
        finally:
            cur.close()

    def import_geometry_observations(self, source_id: str,
                                     prepared: PreparedWFSGeometryOnly) -> dict[str, int]:
        """Update source observations; remove absent ones only for a complete fetch."""
        if (not isinstance(source_id, str) or self._active_source != source_id
                or not isinstance(prepared, PreparedWFSGeometryOnly)
                or not source_id.startswith("geometry-only:") or prepared.source_id != source_id
                or type(prepared.scope_complete) is not bool or not prepared.geometry.complete
                or isinstance(prepared.unkeyed_skipped, bool) or
                not isinstance(prepared.unkeyed_skipped, int) or
                not 0 <= prepared.unkeyed_skipped <= prepared.geometry.skipped
                or type(prepared.absence_deletion_safe) is not bool
                or (prepared.unkeyed_skipped and prepared.absence_deletion_safe)
                or (prepared.unkeyed_skipped and prepared.key_fields != ("ags",))
                or prepared.stage_records < 0 or (prepared.stage_records == 0 and not prepared.scope_complete)
                or len(prepared.features) != prepared.geometry.valid + prepared.geometry.repaired
                or prepared.geometry.records_read != prepared.stage_records
                or prepared.geometry.valid + prepared.geometry.repaired + prepared.geometry.skipped != prepared.stage_records
                or (prepared.geometry.skipped and
                    (not isinstance(prepared.geometry.unusable_records, list) or
                     len(prepared.geometry.unusable_records) != prepared.geometry.skipped))
                or len({f.key for f in prepared.features if isinstance(f, Record)}) != len(prepared.features)
                or not isinstance(prepared.stage_sha256, str) or len(prepared.stage_sha256) != 64
                or any(c not in "0123456789abcdef" for c in prepared.stage_sha256.lower())):
            raise WFSFeatureStoreError("Only a bounded, validated geometry observation set may be written")
        self._check_source_id(source_id)
        skipped_keys = set()
        unkeyed_records = 0
        for record in prepared.geometry.unusable_records or ():
            properties = record.value.get("properties") if isinstance(record, Record) and isinstance(record.value, Mapping) else None
            ags = properties.get("ags") if isinstance(properties, Mapping) else None
            if (prepared.unkeyed_skipped and
                    (not isinstance(ags, str) or re.fullmatch(r"12[0-9]{6}", ags) is None)):
                unkeyed_records += 1
                continue
            try:
                key = self._json([str(properties[name]) for name in prepared.key_fields])
            except (AttributeError, KeyError, TypeError):
                raise WFSFeatureStoreError("Omitted geometry has no stable source key") from None
            skipped_keys.add(key)
        if (len(skipped_keys) + unkeyed_records != prepared.geometry.skipped or
                unkeyed_records != prepared.unkeyed_skipped or
                skipped_keys.intersection(feature.key for feature in prepared.features if isinstance(feature, Record))):
            raise WFSFeatureStoreError("Omitted geometry keys are inconsistent")
        if self._attributes.read_source(source_id):
            raise WFSFeatureStoreError("Geometry-only source collides with existing attribute ownership")
        cur = self._connection.cursor()
        try:
            cur.execute(f"SELECT feature_key,feature_id,feature_state FROM pipeline_meta.{_FEATURES} WHERE source_id=%s FOR UPDATE",
                        (source_id,))
            old = {key: (fid, state) for key, fid, state in cur.fetchall()}
            if any(not isinstance(state, Mapping) or state.get("source_kind") != "geometry-only"
                   for _fid, state in old.values()):
                raise WFSFeatureStoreError("Existing source features are not proven geometry-only owned")
            added = changed = 0
            for feature in prepared.features:
                if not isinstance(feature, Record) or not isinstance(feature.key, str) or not feature.key:
                    raise WFSFeatureStoreError("Invalid geometry observation key")
                raw = feature.value
                if not isinstance(raw, Mapping) or not isinstance(raw.get("properties"), Mapping) or not isinstance(raw.get("geometry"), Mapping):
                    raise WFSFeatureStoreError("Invalid geometry observation payload")
                try:
                    expected_key = self._json([str(raw["properties"][name]) for name in prepared.key_fields])
                except (KeyError, TypeError):
                    raise WFSFeatureStoreError("Geometry observation lacks its stable key fields") from None
                if feature.key != expected_key:
                    raise WFSFeatureStoreError("Geometry observation key does not match its properties")
                state = {"source_kind": "geometry-only", "properties": raw["properties"],
                         "geometry": raw["geometry"]}
                repair = raw.get("geometry_repair")
                if repair is not None:
                    if not isinstance(repair, Mapping):
                        raise WFSFeatureStoreError("Invalid geometry repair history")
                    state["geometry_repair"] = repair
                row = old.get(feature.key)
                if row is None:
                    cur.execute(f"INSERT INTO pipeline_meta.{_FEATURES}(source_id,feature_key,feature_state,geom) VALUES (%s,%s,%s::jsonb,ST_SetSRID(ST_GeomFromGeoJSON(%s),4326)) RETURNING feature_id",
                        (source_id, feature.key, self._json(state), self._json(state["geometry"])))
                    self._event(cur, source_id, feature.key, "add", cur.fetchone()[0], None, state)
                    added += 1
                elif row[1] != state:
                    cur.execute(f"UPDATE pipeline_meta.{_FEATURES} SET feature_state=%s::jsonb,geom=ST_SetSRID(ST_GeomFromGeoJSON(%s),4326) WHERE source_id=%s AND feature_key=%s AND feature_id=%s",
                        (self._json(state), self._json(state["geometry"]), source_id, feature.key, row[0]))
                    if cur.rowcount != 1:
                        raise WFSFeatureStoreError("Owned geometry observation changed during update")
                    self._event(cur, source_id, feature.key, "change", row[0], row[1], state)
                    changed += 1
            absent = set(old) - {f.key for f in prepared.features} - skipped_keys
            deleted = 0
            absence_deletion_allowed = prepared.scope_complete and prepared.absence_deletion_safe
            if absence_deletion_allowed:
                for key in sorted(absent):
                    feature_id, before = old[key]
                    cur.execute(f"DELETE FROM pipeline_meta.{_FEATURES} "
                                "WHERE source_id=%s AND feature_key=%s AND feature_id=%s",
                                (source_id, key, feature_id))
                    if cur.rowcount != 1:
                        raise WFSFeatureStoreError("Owned geometry observation could not be removed")
                    self._event(cur, source_id, key, "delete", feature_id, before, None)
                    deleted += 1
            return {"features_added": added, "features_changed": changed,
                    "features_retained_absent": 0 if absence_deletion_allowed else len(absent),
                    "features_deleted": deleted, "attributes_written": 0}
        finally:
            cur.close()

    @staticmethod
    def _apply_skipped_value_policy(source_id: str, previous: Any, current: tuple[Record, ...],
                                    skipped_keys: tuple[str, ...], action: str
                                    ) -> tuple[tuple[Record, ...], int, int]:
        if action not in ("omit", "preserve"):
            raise WFSFeatureStoreError("Invalid prepared skipped-value action")
        previous_by_key: dict[str, Record] = {}
        for record in previous:
            columns = record.value.get("columns") if isinstance(record, Record) and isinstance(record.value, Mapping) else None
            if (not isinstance(record, Record) or not isinstance(record.key, str) or record.key in previous_by_key or
                    not isinstance(columns, Mapping) or columns.get("source") != source_id):
                raise WFSFeatureStoreError("Existing source attributes have unclear ownership")
            previous_by_key[record.key] = record
        current_keys = {record.key for record in current}
        if len(current_keys) != len(current) or current_keys.intersection(skipped_keys) or len(set(skipped_keys)) != len(skipped_keys):
            raise WFSFeatureStoreError("A source key is duplicate or both mapped and skipped")
        retained = tuple(previous_by_key[key] for key in skipped_keys if key in previous_by_key)
        if action == "preserve":
            return (*current, *retained), len(retained), 0
        return current, 0, len(retained)

    @staticmethod
    def _validate_prepared(source_id: str, prepared: PreparedWFSImport) -> tuple[
            dict[str, dict[str, Any]], tuple[Record, ...], tuple[str, ...], dict[str, dict[str, Any]]]:
        if (not isinstance(prepared, PreparedWFSImport) or not prepared.geometry.complete or
                (prepared.geometry.skipped and prepared.unusable_geometry_action != "omit") or
                not prepared.mapping.complete):
            raise WFSFeatureStoreError("Only a fully validated WFS snapshot can be written")
        if (prepared.source_id != source_id or prepared.null_policy not in ("error", "skip") or
                prepared.skipped_value_action not in ("omit", "preserve")):
            raise WFSFeatureStoreError("Prepared WFS source or null policy does not match")
        if (not isinstance(prepared.key_fields, tuple) or not prepared.key_fields or
                any(not isinstance(name, str) or not name.strip() for name in prepared.key_fields) or
                len(set(prepared.key_fields)) != len(prepared.key_fields) or
                not isinstance(prepared.value_fields, tuple) or not prepared.value_fields or
                any(not isinstance(pair, tuple) or len(pair) != 2 or
                    any(not isinstance(part, str) or not part.strip() for part in pair)
                    for pair in prepared.value_fields) or
                not isinstance(prepared.sentinel_values, tuple) or
                any(not isinstance(pair, tuple) or len(pair) != 2 or
                    not isinstance(pair[0], str) or not isinstance(pair[1], tuple) or
                    any(not isinstance(value, str) for value in pair[1])
                    for pair in prepared.sentinel_values)):
            raise WFSFeatureStoreError("Prepared WFS mapping metadata is missing")
        if (not isinstance(prepared.granularity, str) or not prepared.granularity.strip() or
                not isinstance(prepared.geo_field, str) or not prepared.geo_field.strip() or
                not isinstance(prepared.year_field, str) or not prepared.year_field.strip() or
                prepared.time_format not in ("YYYY", "YYYYMM") or
                (prepared.data_type is not None and not isinstance(prepared.data_type, str))):
            raise WFSFeatureStoreError("Prepared WFS target mapping metadata is incomplete")
        features: dict[str, dict[str, Any]] = {}
        for record in prepared.features:
            if not isinstance(record, Record) or not isinstance(record.key, str) or not record.key:
                raise WFSFeatureStoreError("Invalid stable feature key")
            state = record.value
            if not isinstance(state, Mapping) or not isinstance(state.get("properties"), Mapping):
                raise WFSFeatureStoreError("Invalid prepared WFS feature")
            if not isinstance(state.get("geometry"), Mapping):
                raise WFSFeatureStoreError("Prepared feature has no validated geometry")
            if set(state) - {"properties", "geometry", "geometry_repair"}:
                raise WFSFeatureStoreError("Unexpected prepared feature fields")
            if record.key in features:
                raise WFSFeatureStoreError("Duplicate stable feature key")
            props = state["properties"]
            if any(name not in props for name in prepared.key_fields):
                raise WFSFeatureStoreError("Prepared feature lacks stable key properties")
            if any(isinstance(props[name], bool) or not isinstance(props[name], (str, int)) or
                   (isinstance(props[name], str) and not props[name].strip()) for name in prepared.key_fields):
                raise WFSFeatureStoreError("Prepared feature stable key is invalid")
            expected_feature_key = json.dumps([str(props[name]) for name in prepared.key_fields],
                                              ensure_ascii=False, separators=(",", ":"))
            if record.key != expected_feature_key:
                raise WFSFeatureStoreError("Prepared feature key does not match its properties")
            features[record.key] = dict(state)
            WFSFeatureStore._json(features[record.key])
        if not features:
            raise WFSFeatureStoreError("Empty feature snapshot cannot replace an existing source")
        geometry_skips: dict[str, dict[str, Any]] = {}
        if prepared.unusable_geometry_action not in ("error", "omit"):
            raise WFSFeatureStoreError("Invalid unusable-geometry action")
        for record in prepared.unusable_geometry_records:
            if (not isinstance(record, Record) or not isinstance(record.key, str) or
                    not isinstance(record.value, Mapping) or
                    not isinstance(record.value.get("properties"), Mapping) or
                    not isinstance(record.value.get("geometry"), Mapping)):
                raise WFSFeatureStoreError("Invalid omitted WFS feature snapshot")
            props = record.value["properties"]
            if any(name not in props for name in prepared.key_fields):
                raise WFSFeatureStoreError("Omitted WFS feature lacks stable key properties")
            if any(isinstance(props[name], bool) or not isinstance(props[name], (str, int)) or
                   (isinstance(props[name], str) and not props[name].strip()) for name in prepared.key_fields):
                raise WFSFeatureStoreError("Omitted WFS stable key is invalid")
            expected_key = json.dumps([str(props[name]) for name in prepared.key_fields],
                                      ensure_ascii=False, separators=(",", ":"))
            if (record.key != expected_key or expected_key in features or
                    expected_key in geometry_skips):
                raise WFSFeatureStoreError("Omitted WFS feature key is inconsistent or duplicated")
            geometry_skips[expected_key] = dict(record.value)
            WFSFeatureStore._json(geometry_skips[expected_key])
        if geometry_skips and prepared.unusable_geometry_action != "omit":
            raise WFSFeatureStoreError("Geometry omissions were not explicitly enabled")
        if ((geometry_skips and prepared.unusable_geometry_reason != "topology_unrepairable") or
                (not geometry_skips and prepared.unusable_geometry_reason is not None)):
            raise WFSFeatureStoreError("Prepared WFS geometry omission reason is invalid")
        skipped_entries = prepared.mapping.skipped_keys
        if (not isinstance(skipped_entries, list) or len(skipped_entries) != prepared.mapping.values_skipped or
                prepared.mapping.values_mapped != len(prepared.attributes) or
                prepared.mapping.values_mapped + prepared.mapping.values_skipped !=
                len(features) * len(prepared.value_fields) or
                prepared.geometry.records_read != len(features) + len(geometry_skips) or
                prepared.geometry.valid + prepared.geometry.repaired != len(features) or
                prepared.geometry.skipped != len(geometry_skips) or
                prepared.mapping.features_read != len(features)):
            raise WFSFeatureStoreError("Prepared WFS reports do not match their snapshot rows")
        if geometry_skips:
            WFSFeatureStore._verify_stage_membership(prepared, features, geometry_skips)
        attributes = tuple(prepared.attributes)
        if not attributes:
            raise WFSFeatureStoreError("Empty usable attribute snapshot cannot replace an existing source")
        seen_attribute_keys: set[str] = set()
        declared_values = dict(prepared.value_fields)
        if (len(declared_values) != len(prepared.value_fields) or
                len(set(declared_values.values())) != len(declared_values)):
            raise WFSFeatureStoreError("Prepared WFS value mapping is ambiguous")
        for record in attributes:
            columns = record.value.get("columns") if isinstance(record, Record) and isinstance(record.value, Mapping) else None
            if not isinstance(columns, Mapping) or columns.get("source") != source_id:
                raise WFSFeatureStoreError("Attribute source does not match the requested source")
            if not isinstance(record.key, str) or record.key in seen_attribute_keys:
                raise WFSFeatureStoreError("Invalid or duplicate prepared attribute key")
            seen_attribute_keys.add(record.key)
            try:
                components = json.loads(record.key)
            except (TypeError, json.JSONDecodeError) as exc:
                raise WFSFeatureStoreError("Prepared attribute key is not a stable feature key") from exc
            if not isinstance(components, list) or len(components) < 2:
                raise WFSFeatureStoreError("Prepared attribute key has no feature identity prefix")
            if components[-1] not in declared_values:
                raise WFSFeatureStoreError("Prepared attribute key names a foreign property")
            feature_key = json.dumps(components[:-1], ensure_ascii=False, separators=(",", ":"))
            if feature_key not in features:
                raise WFSFeatureStoreError("Prepared attribute does not belong to exactly one prepared feature")
            if columns.get("indikator") != declared_values[components[-1]]:
                raise WFSFeatureStoreError("Prepared attribute disagrees with configured target mapping")
        sentinel_map = dict(prepared.sentinel_values)
        if len(sentinel_map) != len(prepared.sentinel_values):
            raise WFSFeatureStoreError("Prepared WFS sentinel configuration is duplicated")
        value_names = {name for name, _ in prepared.value_fields}
        if len(value_names) != len(prepared.value_fields) or any(name not in value_names for name in sentinel_map):
            raise WFSFeatureStoreError("Prepared WFS sentinel mapping is ambiguous")
        skipped: list[str] = []
        seen_skips: set[str] = set()
        for entry in skipped_entries:
            if (not isinstance(entry, tuple) or len(entry) != 3 or
                    any(not isinstance(part, str) for part in entry)):
                raise WFSFeatureStoreError("Invalid skipped WFS key entry")
            key, feature_key, prop_name = entry
            if key in seen_skips or key in seen_attribute_keys or prop_name not in value_names:
                raise WFSFeatureStoreError("Duplicate, conflicting or foreign skipped WFS key")
            state = features.get(feature_key)
            if state is None:
                raise WFSFeatureStoreError("Skipped WFS key has no prepared feature")
            components = json.loads(feature_key)
            expected_key = json.dumps([*components, prop_name], ensure_ascii=False, separators=(",", ":"))
            if key != expected_key:
                raise WFSFeatureStoreError("Skipped WFS key does not match stable feature identity")
            raw = state["properties"].get(prop_name, object())
            valid_skip = raw is None
            if raw is None and prepared.null_policy != "skip":
                raise WFSFeatureStoreError("Null WFS value was skipped without explicit policy")
            if not valid_skip and prop_name in sentinel_map:
                try:
                    from decimal import Decimal
                    valid_skip = Decimal(str(raw)) in {Decimal(x) for x in sentinel_map[prop_name]}
                except Exception:
                    valid_skip = False
            if not valid_skip:
                raise WFSFeatureStoreError("Skipped WFS value is not null or explicitly configured sentinel")
            seen_skips.add(key)
            skipped.append(key)
        # Recompute the canonical mapping in streaming order and compare each
        # output row directly. This proves every persisted target column against
        # the immutable mapping snapshot and its exact source feature.
        mapping_config = {
            "source_id": source_id,
            "granularity": prepared.granularity,
            "geo_field": prepared.geo_field,
            "year_field": prepared.year_field,
            "key_fields": prepared.key_fields,
            "value_fields": dict(prepared.value_fields),
            "sentinel_values": {name: values for name, values in prepared.sentinel_values},
            "null_policy": prepared.null_policy,
            "skipped_value_action": prepared.skipped_value_action,
            "time_format": prepared.time_format,
            "data_type": prepared.data_type,
        }
        replay = WFSMappingReport()
        actual_rows = iter(attributes)
        try:
            for expected in iter_wfs_attributes(prepared.features, mapping_config, replay):
                actual = next(actual_rows, None)
                if actual != expected:
                    raise WFSFeatureStoreError("Prepared attribute columns disagree with feature mapping")
            if next(actual_rows, None) is not None:
                raise WFSFeatureStoreError("Prepared attributes contain unmapped rows")
        except WFSMappingError as exc:
            raise WFSFeatureStoreError("Prepared feature mapping cannot be reproduced") from exc
        if (not replay.complete or replay.features_read != prepared.mapping.features_read or
                replay.values_mapped != prepared.mapping.values_mapped or
                replay.values_skipped != prepared.mapping.values_skipped or
                replay.skipped_keys != skipped_entries):
            raise WFSFeatureStoreError("Prepared mapping report disagrees with replay")
        return features, attributes, tuple(skipped), tuple(geometry_skips)

    @staticmethod
    def _verify_stage_membership(prepared: PreparedWFSImport,
                                features: Mapping[str, Mapping[str, Any]],
                                skipped: Mapping[str, Mapping[str, Any]]) -> None:
        """Replay the complete marked stage and bind every omission to its source."""
        if (not isinstance(prepared.stage_path, str) or not prepared.stage_path or
                not isinstance(prepared.stage_sha256, str) or
                len(prepared.stage_sha256) != 64 or
                any(ch not in "0123456789abcdef" for ch in prepared.stage_sha256.lower()) or
                isinstance(prepared.stage_records, bool) or
                not isinstance(prepared.stage_records, int) or
                prepared.stage_records != prepared.geometry.records_read or
                isinstance(prepared.stage_compressed_bytes, bool) or
                not isinstance(prepared.stage_compressed_bytes, int) or
                not 0 <= prepared.stage_compressed_bytes <= 512 * 1024 * 1024 or
                isinstance(prepared.snapshot_max_bytes, bool) or
                not isinstance(prepared.snapshot_max_bytes, int) or
                not 0 < prepared.snapshot_max_bytes <= 512 * 1024 * 1024 or
                isinstance(prepared.snapshot_max_features, bool) or
                not isinstance(prepared.snapshot_max_features, int) or
                not 0 < prepared.snapshot_max_features <= 100_000):
            raise WFSFeatureStoreError("Geometry omissions lack a complete-stage proof")
        path = Path(prepared.stage_path)
        if not path.is_absolute():
            raise WFSFeatureStoreError("Geometry omission stage path is not absolute")
        marker_path = path.with_name(path.name + ".complete.json")
        try:
            marker_before = json.loads(marker_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise WFSFeatureStoreError("Geometry omission stage marker is unreadable") from exc
        if (not isinstance(marker_before, Mapping) or marker_before.get("sha256") != prepared.stage_sha256 or
                isinstance(marker_before.get("records"), bool) or
                not isinstance(marker_before.get("records"), int) or
                marker_before.get("records") != prepared.stage_records or
                isinstance(marker_before.get("compressed_bytes"), bool) or
                not isinstance(marker_before.get("compressed_bytes"), int) or
                not 0 <= marker_before["compressed_bytes"] <= 512 * 1024 * 1024 or
                marker_before.get("compressed_bytes") != prepared.stage_compressed_bytes or
                marker_before.get("complete") is not True):
            raise WFSFeatureStoreError("Geometry omission stage proof does not match its marker")
        seen: set[str] = set()
        accepted_seen: set[str] = set()
        skipped_seen: set[str] = set()
        total_bytes = 0

        def check_record(record: Record) -> None:
            nonlocal total_bytes
            if len(seen) >= prepared.snapshot_max_features:
                raise WFSFeatureStoreError("Geometry omission stage exceeds its feature limit")
            total_bytes += len(WFSFeatureStore._json(record.value).encode("utf-8"))
            if total_bytes > prepared.snapshot_max_bytes:
                raise WFSFeatureStoreError("Geometry omission stage exceeds its byte limit")
            props = record.value["properties"]
            if any(name not in props for name in prepared.key_fields):
                raise WFSFeatureStoreError("Stage feature lacks its configured stable key")
            if any(isinstance(props[name], bool) or not isinstance(props[name], (str, int)) or
                   (isinstance(props[name], str) and not props[name].strip()) for name in prepared.key_fields):
                raise WFSFeatureStoreError("Stage feature has an invalid stable key")
            key = json.dumps([str(props[name]) for name in prepared.key_fields],
                             ensure_ascii=False, separators=(",", ":"))
            if key in seen:
                raise WFSFeatureStoreError("Duplicate stable key in complete WFS stage")
            seen.add(key)

        report = GeometryReport()
        source = iter_stage_records(
            path, lambda: None,
            allow_wfs_metadata_exceptions=bool(prepared.wfs_metadata_exceptions),
            expected_wfs_metadata_exceptions=prepared.wfs_metadata_exceptions,
        )
        replay = validate_wfs_geometries(source, report,
                                         unusable_geometry_action="omit",
                                         on_record=check_record)
        try:
            for feature in replay:
                props = feature.value["properties"]
                key = json.dumps([str(props[name]) for name in prepared.key_fields],
                                 ensure_ascii=False, separators=(",", ":"))
                if key not in features or dict(features[key]) != feature.value:
                    raise WFSFeatureStoreError("Prepared feature is not the replayed stage feature")
                accepted_seen.add(key)
            actual_skips = report.unusable_records or []
            for record in actual_skips:
                props = record.value["properties"]
                key = json.dumps([str(props[name]) for name in prepared.key_fields],
                                 ensure_ascii=False, separators=(",", ":"))
                if key not in skipped or dict(skipped[key]) != record.value:
                    raise WFSFeatureStoreError("Omitted feature is not the replayed stage feature")
                skipped_seen.add(key)
            if not report.complete:
                raise WFSFeatureStoreError("WFS source replay did not complete")
        finally:
            replay.close()
            source.close()
        try:
            marker_after = json.loads(marker_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise WFSFeatureStoreError("Geometry omission stage marker changed during replay") from exc
        if (marker_after != marker_before or report.records_read != prepared.stage_records or
                seen != (set(features) | set(skipped)) or accepted_seen != set(features) or
                skipped_seen != set(skipped) or report.skipped != len(skipped) or
                report.valid + report.repaired != len(features)):
            raise WFSFeatureStoreError("Complete WFS source snapshot disagrees with prepared data")

    @staticmethod
    def _check_source_id(source_id: str) -> None:
        if not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 200 or "://" in source_id:
            raise WFSFeatureStoreError("Invalid or unsafe WFS source identifier")

    @staticmethod
    def _json(value: Any) -> str:
        try:
            return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise WFSFeatureStoreError("WFS snapshot is not JSON-safe") from exc

    @classmethod
    def _event(cls, cur: Any, source_id: str, key: str, operation: str, feature_id: int,
               before: Mapping[str, Any] | None, after: Mapping[str, Any] | None) -> None:
        cur.execute(
            f"INSERT INTO pipeline_meta.{_HISTORY}(source_id,feature_key,operation,feature_id,before_state,after_state) "
            "VALUES (%s,%s,%s,%s,%s::jsonb,%s::jsonb)",
            (source_id, key, operation, feature_id, cls._json(before) if before is not None else None,
             cls._json(after) if after is not None else None),
        )
