"""Offline safety tests for the importer-owned BORIS target adapter."""
from __future__ import annotations

import json
import os
from pathlib import Path
import unittest
import uuid
from unittest.mock import Mock

from mosidi_importservice.engine import Record
from mosidi_importservice.sources import boris_public_store as store
from mosidi_importservice.staging import stage_records


TESTS_DIR = Path(__file__).resolve().parent


def _feature(fact_id: str, area_id: str, gemeinde: object, value: int) -> Record:
    return Record(fact_id, {
        "type": "Feature",
        "id": fact_id,
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[13.0, 52.0], [13.1, 52.0],
                             [13.1, 52.1], [13.0, 52.0]]],
        },
        "properties": {
            "gehoertZu": {"href": f"urn:adv:oid:{area_id}"},
            "gemeinde": gemeinde,
            "bodenrichtwert": value,
            "stichtag": "2025-01-01",
            "nutzungsart": "Wohnen",
            "boris_area_id": area_id,
            "boris_area": {"id": area_id, "art": "Bodenrichtwertzone",
                           "quelle": "BORIS",
                           "boris_gml_identifier_metadata": [
                               {"text": "area-identifier", "codeSpace": "urn:example:codespace"},
                           ]},
        },
    })


class BorisPublicStoreOfflineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.stage_path = TESTS_DIR / f".boris-target-test-{uuid.uuid4().hex}.jsonl.gz"
        self.owned_paths = [
            self.stage_path,
            self.stage_path.with_name(self.stage_path.name + ".complete.json"),
            self.stage_path.with_name(self.stage_path.name + ".boris-source-report.json"),
        ]
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        for path in self.owned_paths:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass

    def _write_stage(self, *, features: tuple[Record, ...] | None = None):
        rows = features or (
            _feature("fact-1", "area-1", ["Gemeinde A", "Gemeinde B"], 275),
            _feature("fact-2", "area-2", "Gemeinde C", 310),
        )
        stage = stage_records(rows, self.stage_path, lambda: None, finalize=lambda: None)
        report = {
            "format": store.SOURCE_REPORT_FORMAT,
            "complete": True,
            "source": {
                "fact_type": "br:BR_Bodenrichtwert",
                "area_type": "br:BR_BodenrichtwertFlaeche",
                "fact_area_join": "BR_Bodenrichtwert.gehoertZu -> BR_BodenrichtwertFlaeche.id",
                "number_matched_facts": stage.records,
                "number_matched_areas": len({r.value["properties"]["boris_area_id"] for r in rows}) + 1,
                "number_referenced_areas": len({r.value["properties"]["boris_area_id"] for r in rows}),
                "number_unreferenced_areas": 1,
                "unreferenced_area_contents_loaded": False,
                "atomic_snapshot": False,
                "warnings": ["partitioned WFS retrieval is not atomic"],
            },
            "validation": {
                "facts_staged": stage.records,
                "geometry_records_read": stage.records,
                "geometry_complete": True,
                "unused_area_count": 0,
                "stage_sha256": stage.sha256,
            },
        }
        report_path = self.stage_path.with_name(self.stage_path.name + ".boris-source-report.json")
        report_path.write_text(json.dumps(report), encoding="utf-8")
        return stage, report

    def test_complete_stage_retains_facts_area_attributes_and_multi_municipality_values(self) -> None:
        stage, _ = self._write_stage()
        evidence = store._stage_evidence(self.stage_path, lambda: None)
        rows = list(store._validated_stage_rows(evidence, lambda: None))

        self.assertEqual(len(rows), 2)
        first = rows[0]
        self.assertEqual(first[0:2], ("fact-1", "area-1"))
        self.assertEqual(json.loads(first[2])["gemeinde"], ["Gemeinde A", "Gemeinde B"])
        self.assertEqual(json.loads(first[2])["bodenrichtwert"], 275)
        self.assertEqual(json.loads(first[3])["art"], "Bodenrichtwertzone")
        self.assertEqual(
            json.loads(first[3])["boris_gml_identifier_metadata"],
            [{"text": "area-identifier", "codeSpace": "urn:example:codespace"}],
        )
        self.assertEqual(json.loads(first[5])["type"], "Polygon")
        self.assertEqual(evidence.sha256, stage.sha256)
        self.assertFalse(store.BorisTargetResult(
            "boris:BR_Bodenrichtwert", store.TARGET_TABLE, 2, 2,
            0, 0, 0, evidence.sha256, False, (),
        ).atomic_snapshot)

    def test_consistently_replaced_stage_and_marker_are_caught_at_iterator_completion(self) -> None:
        self._write_stage()
        evidence = store._stage_evidence(self.stage_path, lambda: None)
        replacement = self.stage_path.with_name(self.stage_path.name + ".replacement")
        self.owned_paths.extend((
            replacement,
            replacement.with_name(replacement.name + ".complete.json"),
        ))
        stage_records(
            (_feature("replacement-1", "area-9", "Gemeinde Z", 999),),
            replacement, lambda: None, finalize=lambda: None,
        )
        self.stage_path.write_bytes(replacement.read_bytes())
        self.stage_path.with_name(self.stage_path.name + ".complete.json").write_bytes(
            replacement.with_name(replacement.name + ".complete.json").read_bytes()
        )

        with self.assertRaises(store.BorisTargetError):
            list(store._validated_stage_rows(evidence, lambda: None))

    def test_duplicate_fact_ids_and_inconsistent_shared_area_are_rejected(self) -> None:
        duplicated = (_feature("same", "area-1", "Gemeinde A", 1),
                      _feature("same", "area-2", "Gemeinde B", 2))
        self._write_stage(features=duplicated)
        evidence = store._stage_evidence(self.stage_path, lambda: None)
        with self.assertRaises(store.BorisTargetError):
            list(store._validated_stage_rows(evidence, lambda: None))

    def test_changed_stage_hash_and_incomplete_source_totals_are_rejected(self) -> None:
        self._write_stage()
        with self.stage_path.open("ab") as stream:
            stream.write(b"tamper")
        with self.assertRaises(store.BorisTargetError):
            list(store._validated_stage_rows(
                store._stage_evidence(self.stage_path, lambda: None), lambda: None,
            ))

    def test_existing_unowned_relation_is_not_adopted(self) -> None:
        cursor = Mock()
        cursor.fetchone.return_value = ("r", "other_role", None, "import_role")
        with self.assertRaises(store.BorisTargetError):
            store._verify_owned_table(cursor)

    def test_existing_unowned_relation_aborts_before_ddl(self) -> None:
        connection = Mock()
        connection.autocommit = False
        connection.info.transaction_status.name = "IDLE"
        cursor = connection.cursor.return_value
        cursor.fetchone.side_effect = [
            ("r",),
            ("r", "other_role", None, "import_role"),
        ]
        # A colliding relation with a different owner is never adopted or
        # changed, even when a complete local stage is available.
        self._write_stage()
        with self.assertRaises(store.BorisTargetError):
            store.import_boris_complete_stage(connection, self.stage_path, lambda: None)
        self.assertFalse(any("CREATE TABLE" in str(call) for call in cursor.execute.call_args_list))


@unittest.skipUnless(__import__("os").environ.get("MOSIDI_BORIS_TEST_DSN"),
                     "requires an explicitly configured isolated PostGIS test database")
class BorisPublicStorePostGISTests(unittest.TestCase):
    """Opt-in transaction test for a dedicated disposable PostGIS database."""

    def test_import_retains_geometry_and_rollback_preserves_previous_rows(self) -> None:
        from urllib.parse import urlparse
        import psycopg

        dsn = os.environ["MOSIDI_BORIS_TEST_DSN"]
        parsed = urlparse(dsn)
        dbname = parsed.path.lstrip("/")
        self.assertEqual(dbname, "mosidi_test_boris_public_store",
                         "opt-in tests require the dedicated disposable database")
        self.assertIn(parsed.scheme, ("postgres", "postgresql"))
        self.assertEqual(parsed.hostname, "127.0.0.1")
        self.assertEqual(parsed.port, 25436)
        stage_paths = [
            TESTS_DIR / f".boris-postgis-{uuid.uuid4().hex}.jsonl.gz",
        ]
        stage_paths.extend(stage_paths[0].with_name(stage_paths[0].name + suffix)
                           for suffix in (".complete.json", ".boris-source-report.json"))
        trigger_function = "mosidi_boris_test_reject_insert"
        trigger_name = "mosidi_boris_test_reject_insert_trigger"
        created_target = False
        with psycopg.connect(dsn) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), host(inet_server_addr()), inet_server_port()")
                self.assertEqual(cursor.fetchone(), (dbname, "127.0.0.1", 25436))
                cursor.execute(
                    "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname='public' AND c.relname=%s",
                    (store.TARGET_RELATION,),
                )
                self.assertIsNone(cursor.fetchone(), "dedicated test target must start absent")
            connection.commit()

            try:
                original_stage = stage_records(
                    (_feature("before-1", "area-1", ["A", "B"], 10),
                     _feature("before-2", "area-2", "C", 20)),
                    stage_paths[0], lambda: None, finalize=lambda: None,
                )
                report_path = stage_paths[2]
                report_path.write_text(json.dumps({
                    "format": store.SOURCE_REPORT_FORMAT,
                    "complete": True,
                    "source": {
                        "fact_type": "br:BR_Bodenrichtwert",
                        "area_type": "br:BR_BodenrichtwertFlaeche",
                        "fact_area_join": "BR_Bodenrichtwert.gehoertZu -> BR_BodenrichtwertFlaeche.id",
                        "number_matched_facts": 2, "number_matched_areas": 3,
                        "number_referenced_areas": 2, "number_unreferenced_areas": 1,
                        "unreferenced_area_contents_loaded": False,
                        "atomic_snapshot": False, "warnings": [],
                    },
                    "validation": {
                        "facts_staged": 2, "geometry_records_read": 2,
                        "geometry_complete": True, "unused_area_count": 0,
                        "stage_sha256": original_stage.sha256,
                    },
                }), encoding="utf-8")
                result = store.import_boris_complete_stage(connection, stage_paths[0], lambda: None)
                created_target = True
                self.assertEqual(result.facts_written, 2)
                self.assertEqual((result.added, result.changed, result.deleted), (2, 0, 0))
                repeated = store.import_boris_complete_stage(connection, stage_paths[0], lambda: None)
                self.assertEqual((repeated.added, repeated.changed, repeated.deleted), (0, 0, 0))
                with connection.cursor() as cursor:
                    cursor.execute(
                        f"SELECT fact_id, gemeinde_assignments, ST_SRID(geom), "
                        f"GeometryType(geom), ST_IsValid(geom), bodenrichtwert, stichtag FROM {store.TARGET_TABLE} "
                        "ORDER BY fact_id"
                    )
                    stored = cursor.fetchall()
                    self.assertEqual([row[0] for row in stored], ["before-1", "before-2"])
                    self.assertEqual(stored[0][1], ["A", "B"])
                    self.assertEqual(stored[0][2:], (4326, "POLYGON", True, 10, "2025-01-01"))
                    cursor.execute(
                        f"CREATE FUNCTION public.{trigger_function}() RETURNS trigger "
                        "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'intentional rollback test'; END $$"
                    )
                    cursor.execute(
                        f"CREATE TRIGGER {trigger_name} BEFORE INSERT ON {store.TARGET_TABLE} "
                        f"FOR EACH ROW EXECUTE FUNCTION public.{trigger_function}()"
                    )
                connection.commit()

                replacement = stage_paths[0].with_name(stage_paths[0].name + ".replacement")
                stage_paths.append(replacement)
                stage_paths.append(replacement.with_name(replacement.name + ".complete.json"))
                stage_paths.append(replacement.with_name(replacement.name + ".boris-source-report.json"))
                replaced = stage_records(
                    (_feature("after-1", "area-3", "D", 30),),
                    replacement, lambda: None, finalize=lambda: None,
                )
                stage_paths[5].write_text(json.dumps({
                    "format": store.SOURCE_REPORT_FORMAT, "complete": True,
                    "source": {
                        "fact_type": "br:BR_Bodenrichtwert",
                        "area_type": "br:BR_BodenrichtwertFlaeche",
                        "fact_area_join": "BR_Bodenrichtwert.gehoertZu -> BR_BodenrichtwertFlaeche.id",
                        "number_matched_facts": 1, "number_matched_areas": 2,
                        "number_referenced_areas": 1, "number_unreferenced_areas": 1,
                        "unreferenced_area_contents_loaded": False,
                        "atomic_snapshot": False, "warnings": [],
                    },
                    "validation": {
                        "facts_staged": 1, "geometry_records_read": 1,
                        "geometry_complete": True, "unused_area_count": 0,
                        "stage_sha256": replaced.sha256,
                    },
                }), encoding="utf-8")
                with self.assertRaises(store.BorisTargetError):
                    store.import_boris_complete_stage(connection, replacement, lambda: None)
                with connection.cursor() as cursor:
                    cursor.execute(f"SELECT fact_id FROM {store.TARGET_TABLE} ORDER BY fact_id")
                    self.assertEqual([row[0] for row in cursor.fetchall()], ["before-1", "before-2"])
            finally:
                if created_target:
                    connection.rollback()
                    with connection.cursor() as cursor:
                        cursor.execute(f"DROP TRIGGER IF EXISTS {trigger_name} ON {store.TARGET_TABLE}")
                        cursor.execute(f"DROP FUNCTION IF EXISTS public.{trigger_function}()")
                        cursor.execute(f"DROP TABLE {store.TARGET_TABLE}")
                    connection.commit()
                for path in stage_paths:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        pass


if __name__ == "__main__":
    unittest.main()
