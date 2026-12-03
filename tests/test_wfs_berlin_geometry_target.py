from contextlib import contextmanager
import json
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mosidi_importservice.engine import Record
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.planning_geometry_target import (
    PlanningGeometryTargetError, apply_missing_planungsraum_geometries,
)
from mosidi_importservice.wfs_pipeline import run_wfs_sources
from mosidi_importservice.wfs_preparation import PreparedWFSImport
from mosidi_importservice.wfs_mapping import WFSMappingReport


def _feature(code, x):
    return Record("source-" + code, {
        "properties": {"plr_id": code, "zeit": "202501", "ew": 12},
        "geometry": {"type": "Polygon", "coordinates": [[
            [x, 52.0], [x + 0.001, 52.0], [x + 0.001, 52.001],
            [x, 52.001], [x, 52.0],
        ]]},
    })


class _Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.rows = []
        self.one = None
        self.sql = ""

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, sql, params=None):
        self.sql = sql
        params = params or ()
        if sql.startswith("SELECT nationalco,id"):
            wanted = set(params[0])
            self.rows = ([self.connection.targets[code] for code in sorted(wanted)
                          if code in self.connection.targets] +
                         [row for row in self.connection.extra_rows if row[0] in wanted])
        elif sql.startswith('SELECT id,nationalco FROM public."Planungsräume"'):
            wanted = set(params[0])
            all_rows = list(self.connection.targets.values()) + self.connection.extra_rows
            self.rows = [(row[1], row[0]) for row in all_rows if row[1] in wanted]
        elif sql.startswith("INSERT INTO public.\"Planungsräume\""):
            target_id, code, _geometry = params
            row = (code, target_id, True, True, self.connection.insert_empty,
                   4326, 2, "ST_MultiPolygon")
            self.connection.targets[code] = row
            self.one = row
        else:
            self.rows = []

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.one


class _Connection:
    autocommit = False

    def __init__(self, targets=()):
        self.targets = {row[0]: row for row in targets}
        self.extra_rows = []
        self.insert_empty = False
        self.info = SimpleNamespace(transaction_status=SimpleNamespace(name="INTRANS"))

    def cursor(self):
        return _Cursor(self)

    @contextmanager
    def transaction(self):
        before = dict(self.targets)
        try:
            yield
        except Exception:
            self.targets = before
            raise


def _prepared():
    path = Path.cwd() / "berlin.jsonl.gz"
    raw_features = (_feature("11001001", 13.1), _feature("11001002", 13.2))
    features = tuple(Record(json.dumps([item.value["properties"]["plr_id"]], separators=(",", ":")),
                            item.value) for item in raw_features)
    return PreparedWFSImport(
        features, (), GeometryReport(records_read=2, valid=2, complete=True),
        WFSMappingReport(features_read=2, values_mapped=0, complete=True), ("plr_id",), (), (), "skip", "wfs:berlin:mss2025_indizes_542",
        "Planungsräume", "plr_id", "zeit", "YYYYMM", None, "omit", "error", (), None,
        str(path.resolve()), "a" * 64, 2, 128,
    )


class BerlinPlanningGeometryTests(unittest.TestCase):
    def setUp(self):
        def validate(records, report, **_kwargs):
            if report.unusable_records is None:
                report.unusable_records = []
            for record in records:
                report.records_read += 1
                if _kwargs.get("on_record") is not None:
                    _kwargs["on_record"](record)
                if record.value["properties"].get("omit_for_test"):
                    report.skipped += 1
                    report.unusable_records.append(record)
                    continue
                report.valid += 1
                yield record
            report.complete = True
        self.validation_patch = patch(
            "mosidi_importservice.planning_geometry_target.validate_wfs_geometries", validate)
        self.validation_patch.start()
        self.addCleanup(self.validation_patch.stop)
        raw_features = (_feature("11001001", 13.1), _feature("11001002", 13.2))
        def checked_stage(*_args, **_kwargs):
            def iterator():
                yield from raw_features
                return SimpleNamespace(sha256="a" * 64, records=2, compressed_bytes=128)
            return iterator()
        self.stage_patch = patch(
            "mosidi_importservice.planning_geometry_target.iter_stage_records", checked_stage)
        self.stage_patch.start()
        self.addCleanup(self.stage_patch.stop)

    def test_inserts_only_missing_rows_and_repeat_is_idempotent(self):
        existing = ("11001001", "legacy-existing-id", True, True, False, 4326, 2, "ST_MultiPolygon")
        connection = _Connection([existing])
        prepared = _prepared()
        first = apply_missing_planungsraum_geometries(connection.cursor(), prepared)
        self.assertEqual(first, {"matched": 1, "inserted": 1})
        self.assertEqual(connection.targets["11001001"], existing)
        second = apply_missing_planungsraum_geometries(connection.cursor(), prepared)
        self.assertEqual(second, {"matched": 2, "inserted": 0})

    def test_empty_insert_rolls_back(self):
        connection = _Connection()
        connection.insert_empty = True
        prepared = _prepared()
        with self.assertRaises(PlanningGeometryTargetError):
            with connection.transaction():
                apply_missing_planungsraum_geometries(connection.cursor(), prepared)
        self.assertEqual(connection.targets, {})

    def test_configured_unrepairable_feature_is_omitted_but_stage_count_is_complete(self):
        good, bad = _feature("11001001", 13.1), _feature("11001002", 13.2)
        bad.value["properties"]["omit_for_test"] = True
        good_prepared = Record(json.dumps(["11001001"], separators=(",", ":")), good.value)
        bad_prepared = Record(json.dumps(["11001002"], separators=(",", ":")), bad.value)
        path = Path.cwd() / "berlin.jsonl.gz"
        prepared = PreparedWFSImport(
            (good_prepared,), (), GeometryReport(records_read=2, valid=1, skipped=1,
                                                  complete=True, unusable_records=[bad]),
            WFSMappingReport(features_read=1, values_mapped=0, complete=True),
            ("plr_id",), (), (), "skip", "wfs:berlin:mss2025_indizes_542",
            "Planungsräume", "plr_id", "zeit", "YYYYMM", None, "omit", "omit",
            (bad_prepared,), "topology_unrepairable", str(path.resolve()), "a" * 64, 2, 128,
        )
        def complete_stage(*_args, **_kwargs):
            def iterator():
                yield good
                yield bad
                return SimpleNamespace(sha256="a" * 64, records=2, compressed_bytes=128)
            return iterator()
        with patch("mosidi_importservice.planning_geometry_target.iter_stage_records", complete_stage):
            connection = _Connection()
            counts = apply_missing_planungsraum_geometries(connection.cursor(), prepared)
        self.assertEqual(counts, {"matched": 0, "inserted": 1})
        self.assertEqual(set(connection.targets), {"11001001"})

    def test_duplicate_or_invalid_existing_reference_fails_closed(self):
        valid = ("11001001", "legacy-existing-id", True, True, False, 4326, 2, "ST_MultiPolygon")
        duplicate = _Connection([valid, valid])
        duplicate.extra_rows = [valid]
        invalid = _Connection([("11001001", "legacy-existing-id", True,
                                False, False, 4326, 2, "ST_MultiPolygon")])
        empty = _Connection([("11001001", "legacy-existing-id", True,
                              True, True, 4326, 2, "ST_MultiPolygon")])
        prepared = _prepared()
        for connection in (duplicate, invalid, empty):
            with self.subTest(connection=connection), self.assertRaises(PlanningGeometryTargetError):
                apply_missing_planungsraum_geometries(connection.cursor(), prepared)

    def test_id_collision_and_transaction_rollback(self):
        colliding = _Connection([("other-code", "a_lor_plr_2021.11001001", True,
                                  True, 4326, 2, "ST_MultiPolygon")])
        # A row with the requested ID but a different nationalco is found by
        # the collision query and is never adopted or modified.
        prepared = _prepared()
        with self.assertRaises(PlanningGeometryTargetError):
            apply_missing_planungsraum_geometries(colliding.cursor(), prepared)

        connection = _Connection()
        with self.assertRaisesRegex(RuntimeError, "later import failure"):
            with connection.transaction():
                apply_missing_planungsraum_geometries(connection.cursor(), prepared)
                raise RuntimeError("later import failure")
        self.assertEqual(connection.targets, {})

    def test_incomplete_stage_evidence_is_rejected_before_target_access(self):
        connection = _Connection()
        prepared = _prepared()
        def partial_stage(*_args, **_kwargs):
            def iterator():
                yield _feature("11001001", 13.1)
                yield _feature("11001002", 13.2)
                return SimpleNamespace(sha256="a" * 64, records=1, compressed_bytes=128)
            return iterator()
        with patch("mosidi_importservice.planning_geometry_target.iter_stage_records", partial_stage):
            with self.assertRaises(PlanningGeometryTargetError):
                apply_missing_planungsraum_geometries(connection.cursor(), prepared)
        self.assertEqual(connection.targets, {})

    def test_pipeline_inserts_before_reference_check_and_feature_import(self):
        events = []
        prepared = _prepared()

        class Store:
            @contextmanager
            def transaction(self, source_id):
                events.append("transaction")
                yield
            def insert_missing_planungsraum_geometries(self, source_id, source):
                events.append("geometry")
                return {"target_geometries_matched": 1, "target_geometries_inserted": 1}
            def import_prepared(self, source_id, source):
                events.append("features")
                return {"features_added": 0, "features_changed": 0, "features_deleted": 0,
                        "features_geometry_skipped_deleted": 0, "features_source_absent_deleted": 0,
                        "geometry_skipped_features": 0, "attributes_added": 1,
                        "attributes_changed": 0, "attributes_deleted": 0, "skipped_value_deleted": 0,
                        "attributes_geometry_skipped_deleted": 0, "source_absent_deleted": 0,
                        "skipped_value_action": "omit", "attributes_preserved": 0}

        plan = {"id": prepared.source_id,
                "source": {"url": "https://gdi.berlin.de/services/wfs/mss_2025",
                           "type_name": "mss_2025:mss2025_indizes_542", "srs_name": "EPSG:4326"},
                "mapping": {"source_id": prepared.source_id,
                            "insert_missing_planungsraum_geometries": True,
                            "granularity": "Planungsräume", "geo_field": "plr_id",
                            "key_fields": ["plr_id"]},
                "stage_path": Path.cwd() / "stage.gz"}
        staged = SimpleNamespace(destination=plan["stage_path"], records=2, metadata_exceptions=())
        with patch("mosidi_importservice.wfs_pipeline.stage_wfs_source", return_value=staged), \
             patch("mosidi_importservice.wfs_pipeline.prepare_wfs_import", return_value=prepared):
            report = run_wfs_sources([plan], Store(), lambda: None,
                                     reference_check=lambda _: events.append("references"))
        self.assertEqual(events, ["transaction", "geometry", "references", "features"])
        self.assertEqual(report["sources"][0]["target_geometries_matched"], 1)
        self.assertEqual(report["sources"][0]["target_geometries_inserted"], 1)


if __name__ == "__main__":
    unittest.main()
