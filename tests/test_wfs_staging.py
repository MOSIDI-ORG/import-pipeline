from pathlib import Path
import importlib.util
from itertools import repeat
import json
import tempfile
import unittest
from unittest.mock import patch

from mosidi_importservice.engine import ImportFailure, PreparedSource, Record
from mosidi_importservice.staging import StageError, iter_stage_records, stage_records
from mosidi_importservice.wfs_staging import stage_validated_wfs, stage_wfs_source, stage_wfs_attributes


class WFSStagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "features.jsonl.gz"

    def test_complete_features_preserve_all_attributes_and_geometry(self):
        record = Record("feature.1", {"properties": {"a": 1, "b": "x"},
                                      "geometry": {"type": "Point", "coordinates": [13, 52]}})
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report", return_value=(PreparedSource([record]), ())):
            result = stage_wfs_source({}, self.path, lambda: None)
        self.assertEqual(result.records, 1)
        self.assertEqual(list(iter_stage_records(self.path, lambda: None)), [record])

    def test_duplicate_feature_id_never_publishes_stage(self):
        record = Record("same", {"properties": {}, "geometry": None})
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report", return_value=(PreparedSource([record, record]), ())):
            with self.assertRaises(ImportFailure):
                stage_wfs_source({}, self.path, lambda: None)
        self.assertFalse(self.path.exists())
        self.assertFalse(self.path.with_name(self.path.name + ".complete.json").exists())

    def test_metadata_exception_cannot_publish_reusable_stage(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        exception = {"field": "numberReturned", "reported": 0, "parsed": 1}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report",
                   return_value=(PreparedSource([record]), (exception,))):
            with self.assertRaisesRegex(ImportFailure, "cannot be published to a reusable stage"):
                stage_wfs_source({}, self.path, lambda: None)
        self.assertFalse(self.path.exists())
        self.assertFalse(self.path.with_name(self.path.name + ".complete.json").exists())

    def test_exception_provenance_requires_exact_direct_reader_opt_in(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        exception = {"code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                     "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                     "field": "numberReturned", "reported": 0, "parsed": 1,
                     "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report",
                   return_value=(PreparedSource([record]), (exception,))):
            stage_wfs_source({}, self.path, lambda: None, allow_metadata_exceptions=True)
        marker = self.path.with_name(self.path.name + ".complete.json")
        self.assertEqual(json.loads(marker.read_text(encoding="utf-8"))["wfs_metadata_exceptions"], [exception])
        with self.assertRaisesRegex(StageError, "without an exact authorized reader"):
            list(iter_stage_records(self.path, lambda: None))
        self.assertEqual(list(iter_stage_records(
            self.path, lambda: None, allow_wfs_metadata_exceptions=True,
            expected_wfs_metadata_exceptions=(exception,))), [record])

    def test_manipulated_exception_marker_is_rejected(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        exception = {"code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                     "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                     "field": "numberReturned", "reported": 0, "parsed": 1,
                     "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report",
                   return_value=(PreparedSource([record]), (exception,))):
            stage_wfs_source({}, self.path, lambda: None, allow_metadata_exceptions=True)
        marker = self.path.with_name(self.path.name + ".complete.json")
        data = json.loads(marker.read_text(encoding="utf-8"))
        data["wfs_metadata_exceptions"][0]["parsed"] = 2
        marker.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaisesRegex(StageError, "without an exact authorized reader"):
            list(iter_stage_records(self.path, lambda: None, allow_wfs_metadata_exceptions=True,
                                    expected_wfs_metadata_exceptions=(exception,)))

    def test_completion_marker_must_remain_unchanged_through_full_read(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report",
                   return_value=(PreparedSource([record]), ())):
            stage_wfs_source({}, self.path, lambda: None)
        iterator = iter_stage_records(self.path, lambda: None)
        self.assertEqual(next(iterator), record)
        marker = self.path.with_name(self.path.name + ".complete.json")
        marker.write_text(marker.read_text(encoding="utf-8") + " ", encoding="utf-8")
        with self.assertRaisesRegex(StageError, "marker changed while it was being read"):
            next(iterator)

    def test_removing_or_downgrading_marker_provenance_cannot_hide_exception(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        exception = {"code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                     "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                     "field": "numberReturned", "reported": 0, "parsed": 1,
                     "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report",
                   return_value=(PreparedSource([record]), (exception,))):
            stage_wfs_source({}, self.path, lambda: None, allow_metadata_exceptions=True)
        marker = self.path.with_name(self.path.name + ".complete.json")
        data = json.loads(marker.read_text(encoding="utf-8"))
        del data["wfs_metadata_exceptions"]
        marker.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaisesRegex(StageError, "provenance is missing"):
            list(iter_stage_records(self.path, lambda: None))
        data["format"] = "mosidi-jsonl-gzip-stage-v1"
        marker.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaisesRegex(StageError, "record has an invalid shape"):
            list(iter_stage_records(self.path, lambda: None))

    def test_marker_exception_must_match_hashed_payload(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        exception = {"code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                     "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                     "field": "numberReturned", "reported": 0, "parsed": 1,
                     "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report",
                   return_value=(PreparedSource([record]), (exception,))):
            stage_wfs_source({}, self.path, lambda: None, allow_metadata_exceptions=True)
        marker = self.path.with_name(self.path.name + ".complete.json")
        data = json.loads(marker.read_text(encoding="utf-8"))
        changed = dict(exception, parsed=2)
        data["wfs_metadata_exceptions"] = [changed]
        marker.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaisesRegex(StageError, "payload does not match"):
            list(iter_stage_records(self.path, lambda: None, allow_wfs_metadata_exceptions=True,
                                    expected_wfs_metadata_exceptions=(changed,)))

    def test_unbounded_exception_iterables_are_rejected_before_publication_or_read(self):
        record = Record("feature.1", {"properties": {"ags": "12051000"}, "geometry": None})
        exception = {"code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                     "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                     "field": "numberReturned", "reported": 0, "parsed": 1,
                     "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        with self.assertRaisesRegex(StageError, "entry limit"):
            stage_records([record], self.path, lambda: None, finalize=lambda: None,
                          wfs_metadata_exceptions=repeat(exception))
        self.assertFalse(self.path.exists())
        self.assertFalse(self.path.with_name(self.path.name + ".complete.json").exists())
        stage_records([record], self.path, lambda: None, finalize=lambda: None)
        with self.assertRaisesRegex(StageError, "entry limit"):
            list(iter_stage_records(self.path, lambda: None, allow_wfs_metadata_exceptions=True,
                                    expected_wfs_metadata_exceptions=repeat(exception)))


    def test_attribute_stage_publishes_only_complete_mappings(self):
        record = Record("temporary-fid", {"properties": {"uuid": "2025-01234567", "ags": "01234567",
                                                         "year": 2025, "value": 1.5}, "geometry": None})
        config = {"source_id": "wfs:test", "granularity": "Gemeindeebene", "geo_field": "ags",
                  "year_field": "year", "key_fields": ["uuid"], "value_fields": {"value": "test.value"}}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report", return_value=(PreparedSource([record]), ())):
            stage_wfs_source({}, self.path, lambda: None)
        output = Path(self.temp.name) / "attributes.jsonl.gz"
        result = stage_wfs_attributes(self.path, output, config, lambda: None)
        self.assertTrue(result.mapping.complete)
        rows = list(iter_stage_records(output, lambda: None))
        self.assertEqual(rows[0].value["columns"]["kennziffer"], "01234567")
        self.assertEqual(rows[0].value["columns"]["wert"], "1.5")

    def test_failed_attribute_mapping_publishes_nothing(self):
        record = Record("temporary-fid", {"properties": {"uuid": "x", "ags": "1", "year": 2025,
                                                         "value": None}, "geometry": None})
        config = {"source_id": "wfs:test", "granularity": "Gemeindeebene", "geo_field": "ags",
                  "year_field": "year", "key_fields": ["uuid"], "value_fields": {"value": "test.value"}}
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report", return_value=(PreparedSource([record]), ())):
            stage_wfs_source({}, self.path, lambda: None)
        output = Path(self.temp.name) / "attributes.jsonl.gz"
        with self.assertRaises(ImportFailure):
            stage_wfs_attributes(self.path, output, config, lambda: None)
        self.assertFalse(output.exists())
        self.assertFalse(output.with_name(output.name + ".complete.json").exists())

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_complete_stage_repairs_invalid_geometry_before_publication(self):
        polygon = {"type": "Polygon", "coordinates": [[[13, 52], [14, 53], [13, 53], [14, 52], [13, 52]]]}
        record = Record("feature.1", {"properties": {"a": 1}, "geometry": polygon})
        with patch("mosidi_importservice.wfs_staging.prepare_wfs_with_report", return_value=(PreparedSource([record]), ())):
            stage_wfs_source({}, self.path, lambda: None)
        output = Path(self.temp.name) / "validated.jsonl.gz"
        result = stage_validated_wfs(self.path, output, lambda: None)
        self.assertTrue(result.geometry.complete)
        self.assertEqual((result.geometry.repaired, result.geometry.skipped), (1, 0))
        self.assertEqual(len(list(iter_stage_records(output, lambda: None))), 1)


if __name__ == "__main__":
    unittest.main()
