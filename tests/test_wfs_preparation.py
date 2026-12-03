import importlib.util
import json
import stat
import unittest
from unittest.mock import patch
from pathlib import Path
from types import SimpleNamespace

from mosidi_importservice.engine import ImportFailure, Record
from mosidi_importservice.wfs_preparation import prepare_wfs_geometry_only, prepare_wfs_import


@unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
class WFSPreparationTests(unittest.TestCase):
    def setUp(self):
        self.path = "synthetic-complete-stage.gz"
        self.records = []
        self.config = {"source_id": "wfs:test", "granularity": "Gemeindeebene", "geo_field": "ags",
                       "year_field": "year", "key_fields": ["uuid"],
                       "value_fields": {"value": "test.value"}}

    def feature(self, key, geometry, uuid="2025-001"):
        return Record(key, {"properties": {"uuid": uuid, "ags": "001", "year": 2025, "value": 1.5},
                            "geometry": geometry})

    def stage(self, records):
        self.records = list(records)

    def prepare(self, config=None, **kwargs):
        manifest = {"complete": True, "sha256": "0" * 64, "records": len(self.records),
                    "compressed_bytes": 100}
        with patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda _path, _guard, **_kwargs: (record for record in self.records)), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            return prepare_wfs_import(self.path, config or self.config, lambda: None, **kwargs)

    def test_snapshot_preserves_feature_and_maps_same_stable_identity(self):
        self.stage([self.feature("transient-fid", {"type": "Point", "coordinates": [13, 52]})])
        result = self.prepare()
        self.assertEqual(result.features[0].key, '["2025-001"]')
        self.assertEqual(result.attributes[0].key, '["2025-001","value"]')
        self.assertEqual(result.features[0].value["geometry"]["type"], "Point")
        self.assertEqual(result.attributes[0].value["columns"]["wert"], "1.5")
        self.assertTrue(result.geometry.complete and result.mapping.complete)

    def test_geometry_only_preparation_keeps_no_indicator_and_marks_scope_incomplete(self):
        record = self.feature("transient", {"type": "Point", "coordinates": [13, 52]})
        manifest = {"complete": True, "sha256": "0" * 64, "records": 1, "compressed_bytes": 100}
        def validate(records, report, *, on_record):
            values = list(records)
            for item in values:
                report.records_read += 1
                on_record(item)
            report.valid = len(values)
            report.complete = True
            yield from values
        with patch("mosidi_importservice.wfs_preparation.iter_stage_records", side_effect=lambda *_args, **_kwargs: (item for item in [record])), \
             patch("mosidi_importservice.wfs_preparation.validate_wfs_geometries", side_effect=validate), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            result = prepare_wfs_geometry_only(Path(self.path), source_id="geometry-only:bb", key_fields=("ags",), guard=lambda: None)
        self.assertEqual(len(result.features), 1)
        self.assertFalse(result.scope_complete)
        self.assertFalse(hasattr(result, "attributes"))
        self.assertEqual(result.features[0].value["properties"], record.value["properties"])

    def test_geometry_only_omits_unrepairable_topology_and_preserves_its_key(self):
        valid = self.feature("valid", {"type": "Point", "coordinates": [13, 52]})
        invalid = self.feature("invalid", {"type": "Point", "coordinates": [13, 52]})
        invalid.value["properties"]["ags"] = "002"
        manifest = {"complete": True, "sha256": "0" * 64, "records": 2, "compressed_bytes": 100}

        def validate(records, report, *, on_record, unusable_geometry_action):
            self.assertEqual(unusable_geometry_action, "omit")
            values = list(records)
            for item in values:
                report.records_read += 1
                on_record(item)
            report.valid, report.skipped, report.complete = 1, 1, True
            report.unusable_records = [values[1]]
            yield values[0]

        with patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (item for item in [valid, invalid])), \
             patch("mosidi_importservice.wfs_preparation.validate_wfs_geometries", side_effect=validate), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            result = prepare_wfs_geometry_only(Path(self.path), source_id="geometry-only:bb", key_fields=("ags",),
                guard=lambda: None, source_scope_complete=True, unusable_geometry_action="omit")
        self.assertEqual((len(result.features), result.geometry.skipped, result.scope_complete), (1, 1, True))
        self.assertEqual(result.geometry.unusable_records[0].value["properties"]["ags"], "002")

    def test_geometry_only_explicitly_carries_known_stage_exception(self):
        record = self.feature("transient", {"type": "Point", "coordinates": [13, 52]})
        exception = {
            "code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
            "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
            "field": "numberReturned", "reported": 0, "parsed": 1,
            "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1,
        }
        manifest = {"format": "mosidi-jsonl-gzip-stage-v2-wfs-provenance", "complete": True,
                    "sha256": "0" * 64, "records": 1, "compressed_bytes": 100,
                    "wfs_metadata_exceptions": [exception]}

        def validate(records, report, *, on_record):
            values = list(records)
            for item in values:
                report.records_read += 1
                on_record(item)
            report.valid = len(values)
            report.complete = True
            yield from values

        with patch("mosidi_importservice.wfs_preparation.preview_marker",
                   return_value=SimpleNamespace(exists=lambda: False, is_symlink=lambda: False)), \
             patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (item for item in (record,))) as read_stage, \
             patch("mosidi_importservice.wfs_preparation.validate_wfs_geometries", side_effect=validate), \
             patch.object(Path, "lstat", return_value=SimpleNamespace(st_mode=stat.S_IFREG | 0o600,
                                                                        st_size=500)), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            prepared = prepare_wfs_geometry_only(
                Path(self.path), source_id="geometry-only:bb", key_fields=("ags",), guard=lambda: None,
                allow_wfs_metadata_exceptions=True)
        kwargs = read_stage.call_args.kwargs
        self.assertTrue(kwargs["allow_wfs_metadata_exceptions"])
        self.assertEqual(kwargs["expected_wfs_metadata_exceptions"], (exception,))
        self.assertEqual(prepared.wfs_metadata_exceptions, (exception,))

    def test_geometry_only_keeps_v1_stage_compatible_without_exception_permission(self):
        record = self.feature("transient", {"type": "Point", "coordinates": [13, 52]})
        manifest = {"format": "mosidi-jsonl-gzip-stage-v1", "complete": True,
                    "sha256": "0" * 64, "records": 1, "compressed_bytes": 100}

        def validate(records, report, *, on_record):
            values = list(records)
            for item in values:
                report.records_read += 1
                on_record(item)
            report.valid = len(values)
            report.complete = True
            yield from values

        with patch("mosidi_importservice.wfs_preparation.preview_marker",
                   return_value=SimpleNamespace(exists=lambda: False, is_symlink=lambda: False)), \
             patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (item for item in (record,))) as read_stage, \
             patch("mosidi_importservice.wfs_preparation.validate_wfs_geometries", side_effect=validate), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            prepared = prepare_wfs_geometry_only(
                Path(self.path), source_id="geometry-only:bb", key_fields=("ags",), guard=lambda: None)
        kwargs = read_stage.call_args.kwargs
        self.assertFalse(kwargs["allow_wfs_metadata_exceptions"])
        self.assertEqual(kwargs["expected_wfs_metadata_exceptions"], ())
        self.assertEqual(prepared.wfs_metadata_exceptions, ())

    def test_geometry_only_rejects_declared_oversize_before_stage_read(self):
        manifest = {"format": "mosidi-jsonl-gzip-stage-v1", "complete": True,
                    "sha256": "0" * 64, "records": 6, "compressed_bytes": 100}
        with patch("mosidi_importservice.wfs_preparation.preview_marker",
                   return_value=SimpleNamespace(exists=lambda: False, is_symlink=lambda: False)), \
             patch("mosidi_importservice.wfs_preparation.iter_stage_records") as read_stage, \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            with self.assertRaisesRegex(ImportFailure, "stage marker is invalid"):
                prepare_wfs_geometry_only(Path(self.path), source_id="geometry-only:bb",
                                          key_fields=("ags",), guard=lambda: None, max_features=5)
            read_stage.assert_not_called()

    def test_geometry_only_rejects_boris_preview_marker_and_record_field(self):
        with patch("mosidi_importservice.wfs_preparation.preview_marker",
                   return_value=SimpleNamespace(exists=lambda: True, is_symlink=lambda: False)):
            with self.assertRaisesRegex(ImportFailure, "BORIS preview"):
                prepare_wfs_geometry_only(Path(self.path), source_id="geometry-only:bb",
                                          key_fields=("ags",), guard=lambda: None)
        record = self.feature("transient", {"type": "Point", "coordinates": [13, 52]})
        record.value["_boris_preview_only"] = True
        manifest = {"complete": True, "sha256": "0" * 64, "records": 1, "compressed_bytes": 100}
        with patch("mosidi_importservice.wfs_preparation.preview_marker",
                   return_value=SimpleNamespace(exists=lambda: False, is_symlink=lambda: False)), \
             patch("mosidi_importservice.wfs_preparation.iter_stage_records", side_effect=lambda *_args, **_kwargs: (item for item in [record])), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            with self.assertRaisesRegex(ImportFailure, "BORIS preview"):
                prepare_wfs_geometry_only(Path(self.path), source_id="geometry-only:bb",
                                          key_fields=("ags",), guard=lambda: None)

    def test_geometry_only_bounds_repaired_serialized_size(self):
        record = self.feature("transient", {"type": "Point", "coordinates": [13, 52]})
        manifest = {"complete": True, "sha256": "0" * 64, "records": 1, "compressed_bytes": 100}
        def validate(records, report, *, on_record):
            values = list(records)
            for item in values:
                report.records_read += 1
                on_record(item)
            values[0].value["geometry_repair"] = {"large": "x" * 500}
            report.valid = len(values)
            report.complete = True
            yield from values
        with patch("mosidi_importservice.wfs_preparation.preview_marker",
                   return_value=SimpleNamespace(exists=lambda: False, is_symlink=lambda: False)), \
             patch("mosidi_importservice.wfs_preparation.iter_stage_records", side_effect=lambda *_args, **_kwargs: (item for item in [record])), \
             patch("mosidi_importservice.wfs_preparation.validate_wfs_geometries", side_effect=validate), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            with self.assertRaisesRegex(ImportFailure, "Repaired geometry-only"):
                prepare_wfs_geometry_only(Path(self.path), source_id="geometry-only:bb",
                    key_fields=("ags",), guard=lambda: None, max_feature_bytes=250)

    def test_unusable_geometry_aborts_the_whole_snapshot(self):
        good = self.feature("one", {"type": "Point", "coordinates": [13, 52]})
        bad = self.feature("two", None, uuid="2025-002")
        self.stage([good, bad])
        with self.assertRaises(ImportFailure):
            self.prepare()

    def test_omit_policy_does_not_omit_structurally_missing_geometry(self):
        self.stage([self.feature("bad", None)])
        with self.assertRaises(ImportFailure):
            self.prepare({**self.config, "unusable_geometry_action": "omit"})

    def test_duplicate_stable_keys_are_rejected_before_any_omission(self):
        point = {"type": "Point", "coordinates": [13, 52]}
        self.stage([self.feature("one", point), self.feature("two", point)])
        with self.assertRaises(ImportFailure):
            self.prepare({**self.config, "unusable_geometry_action": "omit"})

    def test_whitespace_key_cannot_authorize_a_geometry_omission(self):
        collapsed = {"type": "Polygon", "coordinates": [[[13, 52], [13, 52], [13, 52], [13, 52]]]}
        self.stage([self.feature("one", collapsed, uuid="  ")])
        with self.assertRaises(ImportFailure):
            self.prepare({**self.config, "unusable_geometry_action": "omit"})

    def test_size_and_feature_limits_abort(self):
        self.stage([self.feature("one", {"type": "Point", "coordinates": [13, 52]})])
        with self.assertRaises(ImportFailure):
            self.prepare(max_feature_bytes=10)
        with self.assertRaises(ImportFailure):
            self.prepare(max_features=0)

    def test_null_and_configured_sentinel_keep_stable_skip_keys(self):
        record = self.feature("one", {"type": "Point", "coordinates": [13, 52]})
        record.value["properties"]["other"] = -9999
        record.value["properties"]["nullable"] = None
        self.stage([record])
        config = {**self.config, "value_fields": {"value": "test.value", "other": "test.other",
                                                   "nullable": "test.nullable"},
                  "sentinel_values": {"other": [-9999]}, "null_policy": "skip"}
        prepared = self.prepare(config)
        self.assertEqual(len(prepared.attributes), 1)
        self.assertEqual(prepared.mapping.values_skipped, 2)
        self.assertEqual(prepared.mapping.skipped_keys,
                         [( '["2025-001","other"]', '["2025-001"]', "other"),
                          ('["2025-001","nullable"]', '["2025-001"]', "nullable")])

    def test_unconfigured_sentinel_remains_a_numeric_value(self):
        record = self.feature("one", {"type": "Point", "coordinates": [13, 52]})
        record.value["properties"]["value"] = -9999
        self.stage([record])
        prepared = self.prepare()
        self.assertEqual(prepared.attributes[0].value["columns"]["wert"], "-9999")

    def test_skipped_value_action_is_validated_and_snapshotted(self):
        self.stage([self.feature("one", {"type": "Point", "coordinates": [13, 52]})])
        prepared = self.prepare({**self.config, "skipped_value_action": "preserve"})
        self.assertEqual(prepared.skipped_value_action, "preserve")
        for action in ("delete", "", None):
            with self.subTest(action=action), self.assertRaises(ImportFailure):
                self.prepare({**self.config, "skipped_value_action": action})

    def test_all_invalid_values_fail_closed(self):
        record = self.feature("one", {"type": "Point", "coordinates": [13, 52]})
        record.value["properties"]["value"] = -9999
        self.stage([record])
        config = {**self.config, "sentinel_values": {"value": [-9999]}}
        with self.assertRaises(ImportFailure):
            self.prepare(config)


class BrandenburgAppGemOmissionTests(unittest.TestCase):
    @staticmethod
    def feature(ags, geometry, *, ars="120725204053", name="Dahme/Mark"):
        return Record("source-fid", {"type": "Feature", "properties": {
            "ags": ags, "ars": ars, "gem_name": name}, "geometry": geometry})

    def prepare(self, records, validator=None):
        manifest = {"complete": True, "sha256": "a" * 64, "records": len(records),
                    "compressed_bytes": 100}

        def validate(source, report, *, unusable_geometry_action, on_record):
            self.assertEqual(unusable_geometry_action, "omit")
            report.unusable_records = []
            for record in source:
                report.records_read += 1
                on_record(record)
                report.valid += 1
                yield record
            report.complete = True

        validate = validator or validate
        with patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (record for record in records)), \
             patch("mosidi_importservice.wfs_preparation.validate_wfs_geometries", side_effect=validate), \
             patch("mosidi_importservice.wfs_preparation.preview_marker", return_value=Path("absent-preview")), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            return prepare_wfs_geometry_only(
                Path("stage.jsonl.gz"), source_id="geometry-only:brandenburg-gemeinden",
                key_fields=("ags",), guard=lambda: None, source_scope_complete=True,
                unusable_geometry_action="omit", omit_brandenburg_app_gem_feature_issues=True)

    def test_missing_geometry_and_required_fields_are_omitted_with_keys_retained(self):
        polygon = {"type": "MultiPolygon", "coordinates": [[[[13, 52], [13.1, 52],
                     [13.1, 52.1], [13, 52.1], [13, 52]]]]}
        rows = [self.feature("12072053", polygon),
                self.feature("12072054", None),
                self.feature("12072055", polygon, ars=None),
                self.feature("12072056", polygon, name="  ")]
        result = self.prepare(rows)
        self.assertEqual([row.value["properties"]["ags"] for row in result.features], ["12072053"])
        self.assertEqual(result.geometry.skipped, 3)
        self.assertEqual({row.value["properties"]["ags"] for row in result.geometry.unusable_records},
                         {"12072054", "12072055", "12072056"})
        self.assertEqual(result.geometry.records_read, 4)
        self.assertTrue(result.scope_complete)

    def test_bad_ags_is_unkeyed_and_blocks_absence_deletion_but_duplicates_fail(self):
        no_properties = Record("no-properties", {"type": "Feature", "geometry": None})
        result = self.prepare([self.feature("not-ags", None), no_properties])
        self.assertEqual((result.unkeyed_skipped, result.absence_deletion_safe,
                          result.geometry.records_read, result.scope_complete),
                         (2, False, 2, True))
        self.assertEqual(result.features, ())
        duplicate = [self.feature("12072053", None), self.feature("12072053", None)]
        with self.assertRaises(ImportFailure):
            self.prepare(duplicate)

    def test_missing_required_field_is_omitted_without_writing_the_feature(self):
        polygon = {"type": "MultiPolygon", "coordinates": [[[[13, 52], [13.1, 52],
                    [13.1, 52.1], [13, 52.1], [13, 52]]]]}
        feature = self.feature("12072053", polygon, ars=None)
        prepared = self.prepare([feature])
        self.assertEqual(prepared.features, ())
        self.assertEqual((prepared.geometry.records_read, prepared.geometry.skipped), (1, 1))

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_missing_field_omits_feature_even_if_its_geometry_is_also_bad(self):
        feature = self.feature("12072053", {"type": "MultiPolygon", "coordinates": [[[190, 52]]]}, ars=None)
        manifest = {"complete": True, "sha256": "a" * 64, "records": 1,
                    "compressed_bytes": 100}
        with patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (record for record in [feature])), \
             patch("mosidi_importservice.wfs_preparation.preview_marker", return_value=Path("absent-preview")), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            prepared = prepare_wfs_geometry_only(
                Path("stage.jsonl.gz"), source_id="geometry-only:brandenburg-gemeinden",
                key_fields=("ags",), guard=lambda: None, source_scope_complete=True,
                unusable_geometry_action="omit", omit_brandenburg_app_gem_feature_issues=True)
        self.assertEqual(prepared.features, ())
        self.assertEqual(prepared.geometry.skipped, 1)

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_real_geometry_validation_counts_repairs_and_omissions(self):
        valid = {"type": "Polygon", "coordinates": [[[13, 52], [13.1, 52],
                  [13.1, 52.1], [13, 52.1], [13, 52]]]}
        bowtie = {"type": "Polygon", "coordinates": [[[13, 52], [13.1, 52.1],
                   [13.1, 52], [13, 52.1], [13, 52]]]}
        records = [self.feature("12072053", valid), self.feature("12072054", bowtie),
                   self.feature("12072055", valid, ars=None),
                   self.feature("12072056", None)]
        manifest = {"complete": True, "sha256": "a" * 64, "records": len(records),
                    "compressed_bytes": 100}
        with patch("mosidi_importservice.wfs_preparation.iter_stage_records",
                   side_effect=lambda *_args, **_kwargs: (record for record in records)), \
             patch("mosidi_importservice.wfs_preparation.preview_marker", return_value=Path("absent-preview")), \
             patch.object(Path, "read_text", return_value=json.dumps(manifest)):
            prepared = prepare_wfs_geometry_only(
                Path("stage.jsonl.gz"), source_id="geometry-only:brandenburg-gemeinden",
                key_fields=("ags",), guard=lambda: None, source_scope_complete=True,
                unusable_geometry_action="omit", omit_brandenburg_app_gem_feature_issues=True)
        self.assertEqual((prepared.geometry.valid, prepared.geometry.repaired,
                          prepared.geometry.skipped, prepared.geometry.records_read), (1, 1, 2, 4))
        self.assertEqual(len(prepared.features), 2)
        self.assertEqual(len(prepared.geometry.unusable_records), 2)


if __name__ == "__main__":
    unittest.main()
