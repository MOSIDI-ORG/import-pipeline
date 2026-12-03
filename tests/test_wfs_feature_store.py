"""Opt-in integration tests for the private WFS/PostGIS feature store.

Set MOSIDI_WFS_TEST_DSN only for a fresh disposable local PostGIS database.
The tests never create or drop a database.
"""
from __future__ import annotations

import json
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from unittest.mock import patch

try:
    import psycopg2
    from psycopg2.extensions import parse_dsn
except ImportError:  # pragma: no cover
    psycopg2 = None
    parse_dsn = None

from mosidi_importservice.engine import PreparedSource, Record, SourcePlan, run_sources
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.wfs_feature_store import WFSFeatureStore, WFSFeatureStoreError
from mosidi_importservice.postgres_store import PostgresStoreError
from mosidi_importservice.wfs_mapping import WFSMappingError, WFSMappingReport, iter_wfs_attributes
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly, PreparedWFSImport
from mosidi_importservice.wfs_preparation import prepare_wfs_import
from mosidi_importservice.staging import stage_records


class _GeometryMemoryCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rows = []
        self.rowcount = 0
    def execute(self, sql, params=()):
        if sql.startswith("SELECT feature_key,feature_id,feature_state"):
            self.rows = [(k, fid, state) for (sid, k), (fid, state) in self.connection.features.items() if sid == params[0]]
        elif sql.startswith("INSERT INTO pipeline_meta.mosidi_wfs_features"):
            sid, key, state, _geom = params
            fid = self.connection.next_id
            self.connection.next_id += 1
            self.connection.features[(sid, key)] = (fid, json.loads(state))
            self.rows = [(fid,)]
        elif sql.startswith("UPDATE pipeline_meta.mosidi_wfs_features"):
            state, _geom, sid, key, fid = params
            self.connection.features[(sid, key)] = (fid, json.loads(state))
            self.rowcount = 1
        elif sql.startswith("DELETE FROM pipeline_meta.mosidi_wfs_features"):
            sid, key, fid = params
            old = self.connection.features.get((sid, key))
            self.rowcount = int(old is not None and old[0] == fid)
            if self.rowcount:
                del self.connection.features[(sid, key)]
        else:
            self.rows = []
    def fetchall(self): return self.rows
    def fetchone(self): return self.rows[0]
    def close(self): pass


class _GeometryMemoryConnection:
    def __init__(self):
        self.features = {}
        self.next_id = 1
    def cursor(self): return _GeometryMemoryCursor(self)


class WFSGeometryOnlyUnitTests(unittest.TestCase):
    def setUp(self):
        self.connection = _GeometryMemoryConnection()
        self.store = object.__new__(WFSFeatureStore)
        self.store._connection = self.connection
        self.store._active_source = "geometry-only:bb"
        self.store._attributes = type("Attributes", (), {"read_source": lambda _self, _source: []})()

    @staticmethod
    def prepared(rows, stage_sha="a" * 64):
        features = tuple(Record(json.dumps([r["ags"]]), {"properties": {k: v for k, v in r.items() if k != "x" and k != "repair"},
                              "geometry": {"type": "Point", "coordinates": [r.get("x", 13), 52]},
                              **({"geometry_repair": {"collapsed_lower_dimension_components": True}} if r.get("repair") else {})}) for r in rows)
        report = GeometryReport(records_read=len(features), valid=len(features), complete=True)
        return PreparedWFSGeometryOnly(features, report, ("ags",), "geometry-only:bb", "stage", stage_sha, len(features), 100)

    def test_first_repeat_change_missing_key_and_numeric_collision_guard(self):
        first = self.prepared([{"ags": "12051000", "name": "A"}, {"ags": "12052000", "name": "B"}])
        self.assertEqual(self.store.import_geometry_observations("geometry-only:bb", first),
                         {"features_added": 2, "features_changed": 0, "features_retained_absent": 0, "features_deleted": 0, "attributes_written": 0})
        self.assertEqual(self.store.import_geometry_observations("geometry-only:bb", first)["features_added"], 0)
        self.assertEqual(self.store.import_geometry_observations("geometry-only:bb", self.prepared(
            [{"ags": "12051000", "name": "A"}, {"ags": "12052000", "name": "B"}], "b" * 64))["features_changed"], 0)
        changed = self.prepared([{"ags": "12051000", "x": 14}])
        result = self.store.import_geometry_observations("geometry-only:bb", changed)
        self.assertEqual((result["features_changed"], result["features_retained_absent"], result["features_deleted"]), (1, 1, 0))
        self.assertEqual(len(self.connection.features), 2)
        with self.assertRaises(WFSFeatureStoreError):
            self.store.import_prepared("geometry-only:bb", None)
        with self.assertRaises(WFSFeatureStoreError):
            self.store.import_prepared(None, None)
        with self.assertRaises(WFSFeatureStoreError):
            self.store.import_prepared(42, None)
        invalid_prepared = PreparedWFSGeometryOnly((), GeometryReport(complete=True), (), None,
                                                   "stage", "a" * 64, 0, 0)
        self.store._active_source = None
        with self.assertRaises(WFSFeatureStoreError):
            self.store.import_geometry_observations(None, invalid_prepared)

    def test_only_geometry_owned_rows_can_be_updated_and_repair_state_is_historized(self):
        source, key = "geometry-only:bb", '["12051000"]'
        self.connection.features[(source, key)] = (1, {"properties": {"ags": "12051000"},
            "geometry": {"type": "Point", "coordinates": [13, 52]}})
        with self.assertRaisesRegex(WFSFeatureStoreError, "not proven geometry-only"):
            self.store.import_geometry_observations(source, self.prepared([{"ags": "12051000", "repair": True}]))
        self.connection.features.clear()
        result = self.store.import_geometry_observations(source, self.prepared([{"ags": "12051000", "repair": True}]))
        self.assertEqual(result["features_added"], 1)
        self.assertTrue(self.connection.features[(source, key)][1]["geometry_repair"]["collapsed_lower_dimension_components"])

    def test_geometry_source_refuses_existing_numeric_attribute_ownership(self):
        self.store._attributes = type("Attributes", (), {"read_source": lambda _self, _source: [object()]})()
        with self.assertRaisesRegex(WFSFeatureStoreError, "collides"):
            self.store.import_geometry_observations("geometry-only:bb", self.prepared([{"ags": "12051000"}]))

    def test_complete_source_reports_removed_observation(self):
        self.store.import_geometry_observations("geometry-only:bb", self.prepared(
            [{"ags": "12051000"}, {"ags": "12052000"}]))
        complete = replace(self.prepared([{"ags": "12051000"}]), scope_complete=True)
        result = self.store.import_geometry_observations("geometry-only:bb", complete)
        self.assertEqual((result["features_deleted"], result["features_retained_absent"]), (1, 0))
        self.assertEqual(len(self.connection.features), 1)
        empty = replace(self.prepared([]), scope_complete=True)
        result = self.store.import_geometry_observations("geometry-only:bb", empty)
        self.assertEqual((result["features_deleted"], len(self.connection.features)), (1, 0))

    def test_invalid_geometry_is_omitted_but_not_reported_as_absent_source_key(self):
        first = self.prepared([{"ags": "12051000"}, {"ags": "12052000"}])
        self.store.import_geometry_observations("geometry-only:bb", first)
        usable = self.prepared([{"ags": "12051000"}])
        invalid = first.features[1]
        report = GeometryReport(records_read=2, valid=1, skipped=1, complete=True,
                                unusable_records=[invalid])
        prepared = replace(usable, geometry=report, stage_records=2, scope_complete=True)
        result = self.store.import_geometry_observations("geometry-only:bb", prepared)
        self.assertEqual(result["features_deleted"], 0)
        self.assertEqual(len(self.connection.features), 2)

    def test_missing_app_gem_field_key_is_not_reported_as_absent(self):
        source = "geometry-only:brandenburg-gemeinden"
        self.store._active_source = source
        first = replace(self.prepared([{"ags": "12051000"}, {"ags": "12052000"}]),
                        source_id=source)
        self.store.import_geometry_observations(source, first)
        omitted = first.features[1]
        omitted.value["properties"].pop("gem_name", None)
        report = GeometryReport(records_read=2, valid=1, skipped=1, complete=True,
                                unusable_records=[omitted])
        candidate = replace(self.prepared([{"ags": "12051000"}]), source_id=source,
                            geometry=report, stage_records=2, scope_complete=True)
        result = self.store.import_geometry_observations(source, candidate)
        self.assertEqual((result["features_deleted"], result["features_retained_absent"]), (0, 0))
        self.assertEqual(len(self.connection.features), 2)

    def test_unkeyed_app_gem_feature_disables_all_absence_deletions(self):
        source = "geometry-only:brandenburg-gemeinden"
        self.store._active_source = source
        first = replace(self.prepared([{"ags": "12051000"}, {"ags": "12052000"}]),
                        source_id=source)
        self.store.import_geometry_observations(source, first)
        valid = self.prepared([{"ags": "12051000"}]).features[0]
        unkeyed = Record("unkeyed", {"properties": {}, "geometry": None})
        report = GeometryReport(records_read=2, valid=1, skipped=1, complete=True,
                                unusable_records=[unkeyed])
        candidate = replace(self.prepared([{"ags": "12051000"}]), source_id=source,
                            geometry=report, stage_records=2, scope_complete=True,
                            unkeyed_skipped=1, absence_deletion_safe=False)
        candidate = replace(candidate, features=(valid,))
        result = self.store.import_geometry_observations(source, candidate)
        self.assertTrue(candidate.scope_complete)
        self.assertEqual((result["features_deleted"], result["features_retained_absent"]), (0, 1))
        self.assertEqual(len(self.connection.features), 2)
        with self.assertRaises(WFSFeatureStoreError):
            self.store.import_geometry_observations(source, replace(candidate, absence_deletion_safe=True))

    def test_generic_geometry_omission_keeps_its_non_ags_key(self):
        source = "geometry-only:generic"
        self.store._active_source = source
        key = '["abc"]'
        self.connection.features[(source, key)] = (1, {
            "source_kind": "geometry-only", "properties": {"uuid": "abc"},
            "geometry": {"type": "Point", "coordinates": [13, 52]}})
        omitted = Record("source-id", {"properties": {"uuid": "abc"}, "geometry": None})
        report = GeometryReport(records_read=1, skipped=1, complete=True, unusable_records=[omitted])
        prepared = PreparedWFSGeometryOnly((), report, ("uuid",), source, "stage", "a" * 64,
                                           1, 100, scope_complete=True)
        result = self.store.import_geometry_observations(source, prepared)
        self.assertEqual(result["features_deleted"], 0)
        self.assertEqual(len(self.connection.features), 1)

DSN = os.environ.get("MOSIDI_WFS_TEST_DSN")
DB = parse_dsn(DSN) if DSN and parse_dsn else {}
SAFE = bool(DB and DB.get("host") in {"127.0.0.1", "localhost"}
            and DB.get("port") == "25436"
            and DB.get("dbname", "").startswith("mosidi_wfs_it_"))


@unittest.skipUnless(psycopg2 and SAFE, "requires explicit isolated local PostGIS DSN")
class WFSFeatureStoreIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.connection = psycopg2.connect(DSN)
        cls.connection.autocommit = False
        with cls.connection.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS postgis")
            cur.execute("SELECT current_database(), host(inet_server_addr()), inet_server_port(), PostGIS_Full_Version()")
            db, host, port, cls.postgis = cur.fetchone()
            if (db != DB["dbname"] or host not in {"127.0.0.1", "::1"} or port != 25436):
                raise RuntimeError("PostGIS integration endpoint failed isolation checks")
            cur.execute("CREATE TABLE IF NOT EXISTS public.dashboard_data_de ("
                        "id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, indikator text NOT NULL, "
                        "kennziffer text NOT NULL, wert numeric NOT NULL, zeitbezug integer NOT NULL, "
                        "granularity varchar(50) NOT NULL, source varchar(200) NOT NULL, data_type varchar(50))")
            cur.execute("CREATE TABLE IF NOT EXISTS public.wfs_test_shared_geom "
                        "(id integer PRIMARY KEY, geom geometry(Point,4326) NOT NULL)")
            cur.execute("INSERT INTO public.wfs_test_shared_geom VALUES "
                        "(1,ST_SetSRID(ST_MakePoint(13.4,52.5),4326)) ON CONFLICT DO NOTHING")
        cls.connection.commit()
        cls.store = WFSFeatureStore(cls.connection)
        cls.store.provision()

    @classmethod
    def tearDownClass(cls):
        cls.connection.close()

    def setUp(self):
        with self.connection.cursor() as cur:
            cur.execute("TRUNCATE public.dashboard_data_de RESTART IDENTITY CASCADE")
            cur.execute("DELETE FROM pipeline_meta.mosidi_import_record_map")
            cur.execute("TRUNCATE pipeline_meta.mosidi_import_change_history RESTART IDENTITY")
            cur.execute("TRUNCATE pipeline_meta.mosidi_wfs_features RESTART IDENTITY CASCADE")
            cur.execute("TRUNCATE pipeline_meta.mosidi_wfs_change_history RESTART IDENTITY")
        self.connection.commit()

    def test_all_private_relations_are_in_pipeline_meta_and_legacy_public_is_not_adopted(self):
        with self.connection.cursor() as cur:
            cur.execute("SELECT to_regclass('pipeline_meta.mosidi_wfs_features'), "
                        "to_regclass('public.mosidi_wfs_features')")
            self.assertEqual(cur.fetchone(), ("pipeline_meta.mosidi_wfs_features", None))
            cur.execute("CREATE TABLE public.mosidi_wfs_features(marker text)")
            cur.execute("INSERT INTO public.mosidi_wfs_features VALUES ('keep')")
        self.connection.commit()
        with self.assertRaises(PostgresStoreError):
            self.store.provision()
        self.connection.rollback()
        with self.connection.cursor() as cur:
            cur.execute("SELECT marker FROM public.mosidi_wfs_features")
            self.assertEqual(cur.fetchone(), ("keep",))
            cur.execute("DROP TABLE public.mosidi_wfs_features")
        self.connection.commit()

    @staticmethod
    def prepared(source="wfs:integration", *, count=2, changed=False, sentinel_indices=(), indices=None,
                 indicator="population", skipped_value_action="omit"):
        features = []
        indices = tuple(indices) if indices is not None else tuple(range(1, count + 1))
        for index in indices:
            uuid = f"feature-{index}"
            props = {"uuid": uuid, "ags": f"00{index:03d}", "year": 2025,
                     "value": (-9999 if index in sentinel_indices else
                               8.5 if changed and index == 1 else float(index)),
                     "label": f"{uuid}{'-changed' if changed and index == 1 else ''}"}
            value = {"properties": props, "geometry": {"type": "Point", "coordinates": [13.0 + index, 52.0]}}
            features.append(Record(json.dumps([uuid], separators=(",", ":")), value))
        config = {"source_id": source, "granularity": "Gemeinde", "geo_field": "ags", "year_field": "year",
                  "key_fields": ["uuid"], "value_fields": {"value": indicator},
                  "sentinel_values": {"value": [-9999]} if sentinel_indices else {},
                  "skipped_value_action": skipped_value_action}
        mapping = WFSMappingReport()
        attributes = tuple(iter_wfs_attributes(features, config, mapping))
        geometry = GeometryReport(records_read=len(features), valid=len(features), complete=True)
        sentinels = (("value", ("-9999",)),) if sentinel_indices else ()
        return PreparedWFSImport(tuple(features), attributes, geometry, mapping,
                                 ("uuid",), (("value", indicator),), sentinels, "error", source,
                                 "Gemeinde", "ags", "year", "YYYY", None, skipped_value_action)

    def _apply(self, source, prepared):
        with self.store.transaction(source):
            return self.store.import_prepared(source, prepared)

    @staticmethod
    def geometry_only_prepared(source, rows, stage_sha):
        features = tuple(Record(json.dumps([row["ags"]], separators=(",", ":")),
            {"properties": {"ags": row["ags"], "name": "Synthetic municipality",
                             "gem_aktualitaet": "2026-11-27", "source_number": 42.5},
             "geometry": {"type": "MultiPolygon", "coordinates": [[[[row.get("x", 13), 52], [row.get("x", 13) + 0.1, 52],
                           [row.get("x", 13) + 0.1, 52.1], [row.get("x", 13), 52.1], [row.get("x", 13), 52]]]]},
             **({"geometry_repair": {"collapsed_lower_dimension_components": True}} if row.get("repair") else {})})
            for row in rows)
        report = GeometryReport(records_read=len(features), valid=len(features), complete=True)
        return PreparedWFSGeometryOnly(features, report, ("ags",), source, "local-stage",
                                       stage_sha, len(features), 1234)

    def test_geometry_only_postgis_upsert_history_retain_and_stage_hash_stability(self):
        source = "geometry-only:postgis-integration"
        first = self.geometry_only_prepared(source, [{"ags": "12051000", "repair": True},
                                                       {"ags": "12052000"}], "a" * 64)
        with self.store.transaction(source):
            result = self.store.import_geometry_observations(source, first)
        self.assertEqual((result["features_added"], result["features_deleted"]), (2, 0))
        with self.store.transaction(source):
            repeat = self.store.import_geometry_observations(source,
                self.geometry_only_prepared(source, [{"ags": "12051000", "repair": True},
                                                       {"ags": "12052000"}], "b" * 64))
        self.assertEqual((repeat["features_added"], repeat["features_changed"]), (0, 0))
        with self.store.transaction(source):
            changed = self.store.import_geometry_observations(source,
                self.geometry_only_prepared(source, [{"ags": "12051000", "x": 13.2}], "c" * 64))
        self.assertEqual((changed["features_changed"], changed["features_retained_absent"],
                          changed["features_deleted"], changed["attributes_written"]), (1, 1, 0, 0))
        with self.connection.cursor() as cur:
            cur.execute("SELECT count(*), min(ST_SRID(geom)) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (source,))
            self.assertEqual(cur.fetchone(), (2, 4326))
            cur.execute("SELECT operation,after_state FROM pipeline_meta.mosidi_wfs_change_history WHERE source_id=%s ORDER BY history_id", (source,))
            events = cur.fetchall()
            cur.execute("SELECT feature_state->'properties' FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s AND feature_key=%s",
                        (source, '["12051000"]'))
            properties = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s", (source,))
            attribute_rows = cur.fetchone()[0]
        self.assertEqual([event[0] for event in events], ["add", "add", "change"])
        self.assertTrue(events[0][1]["geometry_repair"]["collapsed_lower_dimension_components"])
        self.assertEqual(properties["name"], "Synthetic municipality")
        self.assertEqual(properties["gem_aktualitaet"], "2026-11-27")
        self.assertEqual(properties["source_number"], 42.5)
        self.assertEqual(attribute_rows, 0)
        self.connection.commit()
        self.assertEqual(self.connection.get_transaction_status(), psycopg2.extensions.TRANSACTION_STATUS_IDLE)

    def test_geometry_only_refuses_unclassified_existing_feature_rows(self):
        source = "geometry-only:unclassified-row"
        with self.connection.cursor() as cur:
            cur.execute("INSERT INTO pipeline_meta.mosidi_wfs_features(source_id,feature_key,feature_state,geom) "
                        "VALUES (%s,%s,%s::jsonb,ST_GeomFromText('POINT(13 52)',4326))",
                        (source, '[\"12051000\"]', json.dumps({"properties": {"ags": "12051000"},
                             "geometry": {"type": "Point", "coordinates": [13, 52]}})))
        self.connection.commit()
        with self.assertRaisesRegex(WFSFeatureStoreError, "not proven geometry-only"):
            with self.store.transaction(source):
                self.store.import_geometry_observations(source,
                    self.geometry_only_prepared(source, [{"ags": "12051000"}], "d" * 64))

    def test_geometry_only_cli_first_repeat_and_fail_closed_existing_row(self):
        source = "geometry-only:cli-postgis"
        stage_root = Path(tempfile.mkdtemp(prefix="mosidi-wfs-cli-"))
        try:
            stage = stage_root / "bb-source.jsonl.gz"
            stage_records([
                Record("source-1", {"properties": {"ags": "12051000", "name": "Synthetic A",
                    "gem_aktualitaet": "2026-11-27", "source_number": 18.25},
                    "geometry": {"type": "MultiPolygon", "coordinates": [[[[13, 52], [13.1, 52],
                        [13.1, 52.1], [13, 52.1], [13, 52]]]]}}),
                Record("source-2", {"properties": {"ags": "12052000", "name": "Synthetic B",
                    "gem_aktualitaet": "2026-11-27", "source_number": 19.25},
                    "geometry": {"type": "MultiPolygon", "coordinates": [[[[13, 52], [13.1, 52],
                        [13.1, 52.1], [13, 52.1], [13, 52]]]]}}),
            ], stage, lambda: None, finalize=lambda: None)
            env = os.environ.copy()
            env["MOSIDI_DATABASE_DSN"] = DSN
            cli = [sys.executable, "-B", "-m", "mosidi_importservice.wfs_cli", "observe-geometry",
                   "--stage", str(stage), "--key-field", "ags"]
            def invoke(report_name, run_id, source_id=source):
                report = stage_root / report_name
                child = subprocess.run([*cli, "--source-id", source_id, "--report", str(report), "--run-id", run_id],
                    cwd=Path(__file__).resolve().parents[1], env=env, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, text=True, encoding="utf-8", timeout=45,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
                return child, report

            first, first_report = invoke("first.json", "first")
            self.assertEqual(first.returncode, 0, "CLI first run failed")
            first_result = json.loads(first_report.read_text(encoding="utf-8"))
            self.assertEqual((first_result["commit_status"], first_result["features_added"],
                              first_result["attributes_written"]), ("committed", 2, 0))
            repeat, repeat_report = invoke("repeat.json", "repeat")
            self.assertEqual(repeat.returncode, 0, "CLI repeat run failed")
            repeat_result = json.loads(repeat_report.read_text(encoding="utf-8"))
            self.assertEqual((repeat_result["features_added"], repeat_result["features_changed"],
                              repeat_result["features_deleted"]), (0, 0, 0))
            with self.connection.cursor() as cur:
                cur.execute("SELECT feature_state->'properties' FROM pipeline_meta.mosidi_wfs_features "
                            "WHERE source_id=%s AND feature_key=%s", (source, '[\"12051000\"]'))
                saved_properties = cur.fetchone()[0]
                cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s", (source,))
                self.assertEqual(cur.fetchone()[0], 0)
            self.assertEqual(saved_properties["name"], "Synthetic A")
            self.assertEqual(saved_properties["gem_aktualitaet"], "2026-11-27")
            self.assertEqual(saved_properties["source_number"], 18.25)
            self.connection.commit()

            failing_source = "geometry-only:cli-unclassified"
            with self.connection.cursor() as cur:
                cur.execute("INSERT INTO pipeline_meta.mosidi_wfs_features(source_id,feature_key,feature_state,geom) "
                    "VALUES (%s,%s,%s::jsonb,ST_GeomFromText('POINT(13 52)',4326))",
                    (failing_source, '[\"12051000\"]', json.dumps({"properties": {"ags": "12051000"}})))
            self.connection.commit()
            failed, failed_report = invoke("failed.json", "failed", failing_source)
            self.assertEqual(failed.returncode, 1, "CLI failure case did not fail safely")
            failed_result = json.loads(failed_report.read_text(encoding="utf-8"))
            self.assertEqual((failed_result["status"], failed_result["commit_status"]), ("error", "unknown"))
            self.assertEqual(failed_result["error"], "WFSFeatureStoreError")
            self.connection.rollback()
        finally:
            shutil.rmtree(stage_root)

    def test_wfs_provision_and_import_do_not_finish_caller_transaction(self):
        with self.connection.cursor() as cur:
            cur.execute("INSERT INTO public.dashboard_data_de(indikator,kennziffer,wert,zeitbezug,granularity,source) "
                        "VALUES ('caller.pending','00000000',1,2025,'Gemeinde','caller')")
        with self.assertRaisesRegex(PostgresStoreError, "idle"):
            self.store.provision()
        with self.assertRaisesRegex(PostgresStoreError, "idle"):
            with self.store.transaction("wfs:integration"):
                self.fail("must not enter caller transaction")
        self.assertEqual(self.connection.get_transaction_status(), psycopg2.extensions.TRANSACTION_STATUS_INTRANS)
        with self.connection.cursor() as cur:
            cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source='caller'")
            self.assertEqual(cur.fetchone()[0], 1)
        self.connection.rollback()

    def test_percentile_guard_rolls_back_feature_and_attribute_changes(self):
        source = "wfs:percentile"
        self._apply(source, self.prepared(source))
        with self.connection.cursor() as cur:
            cur.execute("ALTER TABLE public.dashboard_data_de ADD COLUMN wert_percentile double precision")
            cur.execute("UPDATE public.dashboard_data_de SET wert_percentile=0.5 WHERE source=%s", (source,))
        self.connection.commit()
        try:
            with self.assertRaisesRegex(PostgresStoreError, "percentiles"):
                self._apply(source, self.prepared(source, count=1, changed=True))
            with self.connection.cursor() as cur:
                cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (source,))
                self.assertEqual(cur.fetchone()[0], 2)
                cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_change_history WHERE source_id=%s", (source,))
                self.assertEqual(cur.fetchone()[0], 2)
                cur.execute("SELECT count(*),max(wert_percentile) FROM public.dashboard_data_de WHERE source=%s", (source,))
                self.assertEqual(cur.fetchone(), (2, 0.5))
        finally:
            self.connection.rollback()
            with self.connection.cursor() as cur:
                cur.execute("ALTER TABLE public.dashboard_data_de DROP COLUMN wert_percentile")
            self.connection.commit()

    def test_features_attributes_history_repeat_source_isolation_and_delete(self):
        source = "wfs:integration"
        first = self._apply(source, self.prepared(source))
        self.assertEqual((first["features_added"], first["attributes_added"]), (2, 2))
        self.assertEqual(self._apply(source, self.prepared(source)),
                         {"features_added": 0, "features_changed": 0, "features_deleted": 0,
                          "features_geometry_skipped_deleted": 0,
                          "features_source_absent_deleted": 0, "geometry_skipped_features": 0,
                          "attributes_added": 0, "attributes_changed": 0, "attributes_deleted": 0,
                          "skipped_value_deleted": 0, "attributes_geometry_skipped_deleted": 0,
                          "source_absent_deleted": 0,
                          "skipped_value_action": "omit",
                          "attributes_preserved": 0})
        changed = self._apply(source, self.prepared(source, count=1, changed=True))
        self.assertEqual((changed["features_changed"], changed["features_deleted"],
                          changed["attributes_changed"], changed["attributes_deleted"]), (1, 1, 1, 1))
        other = "wfs:other"
        self._apply(other, self.prepared(other, indicator="other.population"))
        with self.connection.cursor() as cur:
            cur.execute("SELECT operation,feature_key,before_state,after_state FROM pipeline_meta.mosidi_wfs_change_history "
                        "WHERE source_id=%s ORDER BY history_id", (source,))
            events = cur.fetchall()
            self.assertEqual([e[0] for e in events], ["add", "add", "change", "delete"])
            self.assertIsNone(events[0][2]); self.assertIsNotNone(events[0][3])
            self.assertIsNotNone(events[2][2]); self.assertIsNotNone(events[2][3])
            self.assertIsNone(events[3][3])
            cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (other,))
            self.assertEqual(cur.fetchone()[0], 2)
            cur.execute("SELECT kennziffer FROM public.dashboard_data_de WHERE source=%s ORDER BY kennziffer", (other,))
            self.assertEqual(len(cur.fetchall()), 2)
            cur.execute("SELECT ST_SRID(geom),ST_X(geom),ST_Y(geom) FROM public.wfs_test_shared_geom WHERE id=1")
            self.assertEqual(cur.fetchone(), (4326, 13.4, 52.5))

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_geometry_omit_real_stage_is_atomic_and_does_not_touch_other_sources(self):
        from osgeo import ogr

        source, other = "wfs:geometry-omit", "wfs:geometry-other"
        self._apply(source, self.prepared(source, count=3))
        self._apply(other, self.prepared(other, count=1, indicator="other.geometry"))
        original_factory = ogr.CreateGeometryFromJson

        records = []
        for index in (1, 2):
            props = {"uuid": f"feature-{index}", "ags": f"00{index:03d}", "year": 2025,
                     "value": float(index), "label": f"feature-{index}"}
            geometry = ({"type": "Point", "coordinates": [14.0, 52.0]} if index == 1 else
                        {"type": "Polygon", "coordinates": [[[15, 52], [15, 52], [15, 52], [15, 52]]]})
            records.append(Record(f"volatile-{index}", {"properties": props, "geometry": geometry}))
        config = {"source_id": source, "granularity": "Gemeinde", "geo_field": "ags", "year_field": "year",
                  "key_fields": ["uuid"], "value_fields": {"value": "population"},
                  "unusable_geometry_action": "omit"}
        temp_root = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
        with tempfile.TemporaryDirectory(prefix="mosidi-wfs-geometry-", dir=temp_root) as folder:
            stage = Path(folder) / "features.jsonl.gz"
            stage_records(records, stage, lambda: None, finalize=lambda: None)
            with patch.object(ogr, "CreateGeometryFromJson", wraps=original_factory):
                prepared = prepare_wfs_import(stage, config, lambda: None)
                self.assertEqual((prepared.geometry.records_read, prepared.geometry.skipped), (2, 1))
                # A failure after feature updates must roll the whole source back.
                with patch.object(self.store._attributes, "replace_source", side_effect=RuntimeError("forced")):
                    with self.assertRaisesRegex(RuntimeError, "forced"):
                        self._apply(source, prepared)
                with self.connection.cursor() as cur:
                    cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (source,))
                    self.assertEqual(cur.fetchone()[0], 3)
                    cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_change_history WHERE source_id=%s", (source,))
                    self.assertEqual(cur.fetchone()[0], 3)
                self.connection.rollback()
                marker = stage.with_name(stage.name + ".complete.json")
                original_marker = marker.read_bytes()
                marker_data = json.loads(original_marker)
                marker_data["sha256"] = "0" * 64
                marker.write_text(json.dumps(marker_data), encoding="utf-8")
                with self.assertRaises(WFSFeatureStoreError):
                    self._apply(source, prepared)
                marker.write_bytes(original_marker)
                result = self._apply(source, prepared)
                self.assertEqual((result["features_deleted"], result["features_geometry_skipped_deleted"],
                                  result["features_source_absent_deleted"]), (2, 1, 1))
                self.assertEqual((result["attributes_deleted"], result["attributes_geometry_skipped_deleted"],
                                  result["source_absent_deleted"]), (2, 1, 1))
                repeat = self._apply(source, prepared)
                self.assertEqual((repeat["features_deleted"], repeat["attributes_deleted"],
                                  repeat["geometry_skipped_features"]), (0, 0, 1))
        with self.connection.cursor() as cur:
            cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (other,))
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s", (other,))
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT ST_X(geom),ST_Y(geom) FROM public.wfs_test_shared_geom WHERE id=1")
            self.assertEqual(cur.fetchone(), (13.4, 52.5))
            cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_change_history "
                        "WHERE source_id=%s AND operation='delete'", (source,))
            self.assertEqual(cur.fetchone()[0], 2)

    def test_sentinel_default_omits_prior_attribute_and_reports_absence_separately(self):
        source = "wfs:sentinel"
        initial = self._apply(source, self.prepared(source, count=3))
        self.assertEqual((initial["attributes_added"], initial["attributes_preserved"]), (3, 0))
        sentinel = self.prepared(source, count=3, indices=(1, 2), sentinel_indices=(1,))
        omitted = self._apply(source, sentinel)
        self.assertEqual((omitted["attributes_deleted"], omitted["skipped_value_deleted"],
                          omitted["source_absent_deleted"], omitted["attributes_preserved"]), (2, 1, 1, 0))
        repeat = self._apply(source, sentinel)
        self.assertEqual((repeat["features_added"], repeat["features_changed"], repeat["features_deleted"],
                          repeat["attributes_added"], repeat["attributes_changed"],
                          repeat["attributes_deleted"], repeat["skipped_value_deleted"],
                          repeat["source_absent_deleted"], repeat["attributes_preserved"]),
                         (0, 0, 0, 0, 0, 0, 0, 0, 0))
        absent = self.prepared(source, indices=(2,))
        removed = self._apply(source, absent)
        self.assertEqual((removed["features_deleted"], removed["attributes_deleted"],
                          removed["skipped_value_deleted"], removed["source_absent_deleted"],
                          removed["attributes_preserved"]), (1, 0, 0, 0, 0))
        with self.connection.cursor() as cur:
            cur.execute("SELECT wert FROM public.dashboard_data_de WHERE source=%s", (source,))
            self.assertEqual([str(row[0]) for row in cur.fetchall()], ["2"])
            cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_import_change_history WHERE source_id=%s", (source,))
            self.assertEqual(cur.fetchone()[0], 5)
        self.connection.rollback()

        fresh_source = "wfs:sentinel-first"
        fresh = self._apply(fresh_source, self.prepared(fresh_source, sentinel_indices=(1,),
                                                        indicator="sentinel-first.population"))
        self.assertEqual((fresh["attributes_added"], fresh["attributes_preserved"]), (1, 0))

    def test_preserve_is_explicit_opt_in_and_does_not_touch_other_source(self):
        source, other = "wfs:preserve", "wfs:other-preserve"
        self._apply(source, self.prepared(source, count=2))
        self._apply(other, self.prepared(other, count=1, indicator="other.population"))
        result = self._apply(source, self.prepared(source, count=2, sentinel_indices=(1,),
                                                    skipped_value_action="preserve"))
        self.assertEqual((result["attributes_deleted"], result["skipped_value_deleted"],
                          result["source_absent_deleted"], result["attributes_preserved"],
                          result["skipped_value_action"]), (0, 0, 0, 1, "preserve"))
        with self.connection.cursor() as cur:
            cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s", (other,))
            self.assertEqual(cur.fetchone()[0], 1)

    def test_all_invalid_attributes_fail_before_any_snapshot_write(self):
        source = "wfs:all-invalid"
        self._apply(source, self.prepared(source, count=2))
        with self.assertRaisesRegex(WFSMappingError, "no mapped values"):
            self.prepared(source, count=2, sentinel_indices=(1, 2))
        original = self.prepared(source, count=2)
        skipped = [(f'["feature-{i}","value"]', f'["feature-{i}"]', "value") for i in (1, 2)]
        invalid = replace(original, attributes=(), mapping=WFSMappingReport(
            features_read=2, values_mapped=0, values_skipped=2, complete=True, skipped_keys=skipped))
        with self.assertRaisesRegex(WFSFeatureStoreError, "Empty usable attribute"):
            self._apply(source, invalid)
        with self.connection.cursor() as cur:
            cur.execute("SELECT (SELECT count(*) FROM public.dashboard_data_de WHERE source=%s), "
                        "(SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s), "
                        "(SELECT count(*) FROM pipeline_meta.mosidi_import_change_history WHERE source_id=%s)",
                        (source, source, source))
            self.assertEqual(cur.fetchone(), (2, 2, 2))
        self.connection.rollback()

    def test_attribute_history_error_rolls_back_features_attributes_and_events(self):
        source = "wfs:rollback"
        with self.connection.cursor() as cur:
            cur.execute("CREATE FUNCTION public.wfs_test_fail_history() RETURNS trigger LANGUAGE plpgsql AS $$ "
                        "BEGIN IF NEW.source_id='wfs:rollback' THEN RAISE EXCEPTION 'injected'; END IF; RETURN NEW; END $$")
            cur.execute("CREATE TRIGGER wfs_test_fail_history BEFORE INSERT ON pipeline_meta.mosidi_import_change_history "
                        "FOR EACH ROW EXECUTE FUNCTION public.wfs_test_fail_history()")
        self.connection.commit()
        with self.assertRaises(psycopg2.Error):
            self._apply(source, self.prepared(source))
        with self.connection.cursor() as cur:
            cur.execute("DROP TRIGGER wfs_test_fail_history ON pipeline_meta.mosidi_import_change_history")
            cur.execute("DROP FUNCTION public.wfs_test_fail_history()")
            cur.execute("SELECT (SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s), "
                        "(SELECT count(*) FROM pipeline_meta.mosidi_wfs_change_history WHERE source_id=%s), "
                        "(SELECT count(*) FROM public.dashboard_data_de WHERE source=%s), "
                        "(SELECT count(*) FROM pipeline_meta.mosidi_import_record_map WHERE source_id=%s)",
                        (source, source, source, source))
            self.assertEqual(cur.fetchone(), (0, 0, 0, 0))
        self.connection.commit()

    def test_mismatched_attribute_snapshot_and_source_store_path_fail_closed(self):
        source = "wfs:mismatch"
        prepared = self.prepared(source)
        wrong = Record('["not-a-feature","value"]', prepared.attributes[0].value)
        malformed = PreparedWFSImport(prepared.features, (wrong,), prepared.geometry, prepared.mapping)
        with self.assertRaises(WFSFeatureStoreError):
            with self.store.transaction(source):
                self.store.import_prepared(source, malformed)
        skipped_report = WFSMappingReport(features_read=2, values_mapped=2, values_skipped=1, complete=True)
        with self.assertRaises(WFSFeatureStoreError):
            with self.store.transaction(source):
                self.store.import_prepared(source, PreparedWFSImport(
                    prepared.features, prepared.attributes, prepared.geometry, skipped_report))
        report = run_sources([SourcePlan(source, lambda: PreparedSource(prepared.attributes))], self.store)
        self.assertEqual(report["sources"][0]["status"], "error")
        with self.connection.cursor() as cur:
            cur.execute("SELECT count(*) FROM pipeline_meta.mosidi_wfs_features WHERE source_id=%s", (source,))
            self.assertEqual(cur.fetchone()[0], 0)
            cur.execute("SELECT count(*) FROM public.dashboard_data_de WHERE source=%s", (source,))
            self.assertEqual(cur.fetchone()[0], 0)

    def test_incompatible_history_name_fails_closed(self):
        with self.connection.cursor() as cur:
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_change_history")
            cur.execute("CREATE VIEW pipeline_meta.mosidi_wfs_change_history AS SELECT 1 AS wrong")
        self.connection.commit()
        with self.assertRaises(WFSFeatureStoreError):
            self.store.provision()
        with self.connection.cursor() as cur:
            cur.execute("DROP VIEW pipeline_meta.mosidi_wfs_change_history")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_features")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_schema_migrations")
        self.connection.commit()
        self.store.provision()

    def test_z_partial_namespace_and_noncomposite_unique_fail_closed(self):
        # A partial first-install collision must not provision either WFS or
        # attribute tables, nor overwrite the unrelated sentinel table.
        with self.connection.cursor() as cur:
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_change_history")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_features")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_schema_migrations")
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_change_history")
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_record_map")
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_schema_migrations")
            cur.execute("CREATE TABLE pipeline_meta.mosidi_wfs_features (id integer PRIMARY KEY, marker text)")
            cur.execute("INSERT INTO pipeline_meta.mosidi_wfs_features VALUES (7,'keep')")
        self.connection.commit()
        with self.assertRaises(WFSFeatureStoreError):
            self.store.provision()
        with self.connection.cursor() as cur:
            cur.execute("SELECT marker FROM pipeline_meta.mosidi_wfs_features WHERE id=7")
            self.assertEqual(cur.fetchone()[0], "keep")
            cur.execute("SELECT to_regclass('pipeline_meta.mosidi_import_record_map'), "
                        "to_regclass('pipeline_meta.mosidi_wfs_change_history')")
            self.assertEqual(cur.fetchone(), (None, None))
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_features")
        self.connection.commit()
        self.store.provision()

        # A partial attribute namespace must stop provisioning before any WFS
        # DDL and must retain the incompatible sentinel object.
        with self.connection.cursor() as cur:
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_change_history")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_features")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_schema_migrations")
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_change_history")
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_record_map")
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_schema_migrations")
            cur.execute("CREATE TABLE pipeline_meta.mosidi_import_schema_migrations (marker text)")
            cur.execute("INSERT INTO pipeline_meta.mosidi_import_schema_migrations VALUES ('preserve')")
        self.connection.commit()
        with self.assertRaises(PostgresStoreError):
            self.store.provision()
        with self.connection.cursor() as cur:
            cur.execute("SELECT marker FROM pipeline_meta.mosidi_import_schema_migrations")
            self.assertEqual(cur.fetchone()[0], "preserve")
            cur.execute("SELECT to_regclass('pipeline_meta.mosidi_wfs_features'), "
                        "to_regclass('pipeline_meta.mosidi_wfs_schema_migrations'), "
                        "to_regclass('pipeline_meta.mosidi_wfs_change_history'), "
                        "to_regclass('pipeline_meta.mosidi_import_record_map'), "
                        "to_regclass('pipeline_meta.mosidi_import_change_history')")
            self.assertEqual(cur.fetchone(), (None, None, None, None, None))
            cur.execute("DROP TABLE pipeline_meta.mosidi_import_schema_migrations")
        self.connection.commit()
        self.store.provision()

        # Two independent single-column UNIQUE constraints do not prove the
        # required composite ownership key.
        with self.connection.cursor() as cur:
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_features")
            cur.execute("CREATE TABLE pipeline_meta.mosidi_wfs_features ("
                        "feature_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, source_id text NOT NULL, "
                        "feature_key text NOT NULL, feature_state jsonb NOT NULL, geom geometry(Geometry,4326) NOT NULL, "
                        "UNIQUE(source_id), UNIQUE(feature_key), CHECK(ST_IsValid(geom)))")
        self.connection.commit()
        with self.assertRaises(WFSFeatureStoreError):
            self.store.provision()
        with self.connection.cursor() as cur:
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_change_history")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_features")
            cur.execute("DROP TABLE pipeline_meta.mosidi_wfs_schema_migrations")
        self.connection.commit()
        self.store.provision()


class WFSValuePreservationUnitTests(unittest.TestCase):
    @staticmethod
    def snapshot():
        source = "wfs:verify"
        feature = Record('["f1"]', {"properties": {"uuid": "f1", "ags": "001", "year": 2025,
                                                      "value": "3.50"},
                                    "geometry": {"type": "Point", "coordinates": [13, 52]}})
        config = {"source_id": source, "granularity": "Gemeinde", "geo_field": "ags",
                  "year_field": "year", "key_fields": ["uuid"],
                  "value_fields": {"value": "population.total"}, "data_type": "observed"}
        mapping = WFSMappingReport()
        attributes = tuple(iter_wfs_attributes((feature,), config, mapping))
        geometry = GeometryReport(records_read=1, valid=1, complete=True)
        return PreparedWFSImport((feature,), attributes, geometry, mapping,
                                 ("uuid",), (("value", "population.total"),), (), "error", source,
                                 "Gemeinde", "ags", "year", "YYYY", "observed")

    def test_store_replays_every_target_column_against_feature_and_config(self):
        prepared = self.snapshot()
        self.assertEqual(WFSFeatureStore._validate_prepared("wfs:verify", prepared)[1], prepared.attributes)
        for column, value in (("wert", "999"), ("kennziffer", "999"),
                              ("zeitbezug", 2024), ("granularity", "Other"),
                              ("data_type", "derived")):
            with self.subTest(column=column):
                columns = dict(prepared.attributes[0].value["columns"])
                columns[column] = value
                tampered = Record(prepared.attributes[0].key, {"columns": columns})
                with self.assertRaises(WFSFeatureStoreError):
                    WFSFeatureStore._validate_prepared("wfs:verify", replace(prepared, attributes=(tampered,)))

    def test_contradictory_geo_or_time_mapping_fails_before_store_work(self):
        prepared = self.snapshot()
        for change in ({"geo_field": "uuid"}, {"year_field": "uuid"}, {"granularity": "Other"}):
            with self.subTest(change=change), self.assertRaises(WFSFeatureStoreError):
                WFSFeatureStore._validate_prepared("wfs:verify", replace(prepared, **change))

    def test_preserves_only_owned_skipped_values_and_counts_them(self):
        source = "wfs:berlin"
        old = Record('["r1","di_n"]', {"columns": {"source": source, "wert": "17"}})
        current = Record('["r1","ew"]', {"columns": {"source": source, "wert": "20"}})
        result, preserved, omitted = WFSFeatureStore._apply_skipped_value_policy(
            source, (old,), (current,), (old.key,), "preserve")
        self.assertEqual((result, preserved, omitted), ((current, old), 1, 0))
        result, preserved, omitted = WFSFeatureStore._apply_skipped_value_policy(
            source, (old,), (current,), (old.key,), "omit")
        self.assertEqual((result, preserved, omitted), ((current,), 0, 1))

    def test_first_seen_skip_is_omitted_and_real_absence_is_not_preserved(self):
        source = "wfs:berlin"
        old = Record('["gone","di_n"]', {"columns": {"source": source, "wert": "17"}})
        current = Record('["r1","ew"]', {"columns": {"source": source, "wert": "20"}})
        result, preserved, omitted = WFSFeatureStore._apply_skipped_value_policy(
            source, (old,), (current,), (), "omit")
        self.assertEqual((result, preserved, omitted), ((current,), 0, 0))

    def test_duplicate_foreign_and_conflicting_keys_fail_closed(self):
        source = "wfs:berlin"
        own = Record('["r1","di_n"]', {"columns": {"source": source, "wert": "17"}})
        foreign = Record('["r2","di_n"]', {"columns": {"source": "wfs:other", "wert": "18"}})
        current = Record(own.key, {"columns": {"source": source, "wert": "20"}})
        for previous, mapped, skipped in (((own,), (current,), (own.key,)),
                                          ((foreign,), (), (foreign.key,)),
                                          ((own, own), (), (own.key,))):
            with self.subTest(previous=previous, mapped=mapped), self.assertRaises(WFSFeatureStoreError):
                WFSFeatureStore._apply_skipped_value_policy(source, previous, mapped, skipped, "omit")

    def test_invalid_action_fails_closed(self):
        with self.assertRaises(WFSFeatureStoreError):
            WFSFeatureStore._apply_skipped_value_policy("wfs:x", (), (), (), "delete-everything")

    def test_store_replay_rejects_forged_skip_key_and_policy(self):
        prepared = self.snapshot()
        prepared.mapping.values_skipped = 1
        prepared.mapping.values_mapped = 0
        prepared.mapping.skipped_keys = [("[\"f1\",\"value\"]", "[\"f1\"]", "value")]
        with self.assertRaises(WFSFeatureStoreError):
            WFSFeatureStore._validate_prepared("wfs:verify", prepared)
        with self.assertRaises(WFSFeatureStoreError):
            WFSFeatureStore._validate_prepared("wfs:verify", replace(self.snapshot(),
                                                                        skipped_value_action="erase"))

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_geometry_omission_is_bound_to_complete_stage_and_tampering_fails(self):
        from osgeo import ogr

        class Geometry:
            def __init__(self, valid): self.valid = valid
            def IsValid(self): return self.valid
            def IsEmpty(self): return False
            def GetCoordinateDimension(self): return 2
            def MakeValid(self): return Empty()

        class Empty:
            def IsValid(self): return False
            def IsEmpty(self): return True
            def GetCoordinateDimension(self): return 2

        source = "wfs:geometry-omit"
        records = [
            Record("volatile-1", {"properties": {"uuid": "stable-1", "ags": "001", "year": 2025,
                                                    "value": "3.25"},
                                   "geometry": {"type": "Point", "coordinates": [13, 52]}}),
            Record("volatile-2", {"properties": {"uuid": "stable-2", "ags": "002", "year": 2025,
                                                    "value": "4.25"},
                                   "geometry": {"type": "Point", "coordinates": [14, 52]}}),
        ]
        config = {"source_id": source, "granularity": "Gemeinde", "geo_field": "ags",
                  "year_field": "year", "key_fields": ["uuid"],
                  "value_fields": {"value": "test.value"}, "unusable_geometry_action": "omit"}

        def create_geometry(payload):
            value = json.loads(payload)
            return Geometry(value["coordinates"][0] == 13)

        stage_path = Path(tempfile.gettempdir()) / "synthetic-wfs-stage.gz"
        marker = {"complete": True, "sha256": "0" * 64, "records": 2,
                  "compressed_bytes": 100}
        with patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (record for record in records)), \
             patch.object(Path, "read_text", return_value=json.dumps(marker)), \
             patch.object(ogr, "CreateGeometryFromJson", side_effect=create_geometry):
            prepared = prepare_wfs_import(stage_path, config, lambda: None)
            self.assertEqual([x.key for x in prepared.features], ['["stable-1"]'])
            self.assertEqual([x.key for x in prepared.unusable_geometry_records], ['["stable-2"]'])
            features = {x.key: x.value for x in prepared.features}
            skips = {x.key: x.value for x in prepared.unusable_geometry_records}
            with patch("mosidi_importservice.wfs_feature_store.iter_stage_records",
                       side_effect=lambda *_args, **_kwargs: (record for record in records)):
                WFSFeatureStore._verify_stage_membership(prepared, features, skips)
            altered = dict(skips['["stable-2"]'])
            altered["properties"] = dict(altered["properties"], uuid="forged")
            forged = replace(prepared, unusable_geometry_records=(Record('["stable-2"]', altered),))
            with patch("mosidi_importservice.wfs_feature_store.iter_stage_records",
                       side_effect=lambda *_args, **_kwargs: (record for record in records)):
                with self.assertRaises(WFSFeatureStoreError):
                    WFSFeatureStore._verify_stage_membership(forged, features,
                                                              {'["stable-2"]': altered})


if __name__ == "__main__":
    unittest.main()
