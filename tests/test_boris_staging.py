from pathlib import Path
import importlib.util
import tempfile
import unittest

from mosidi_importservice.engine import ImportFailure, Record
from mosidi_importservice.sources.boris_staging import stage_boris_joined
from mosidi_importservice.staging import iter_stage_records, stage_records
from mosidi_importservice.wfs_preparation import prepare_wfs_import
from mosidi_importservice.wfs_mapping import WFSMappingError, WFSMappingReport, iter_wfs_attributes


@unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
class BorisStageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / "joined.jsonl.gz"
        self.destination = self.root / "wfs-features.jsonl.gz"
        self.guard = lambda: None

    def record(self, *, area_ref="urn:adv:oid:AREA-1"):
        return Record("FACT-1", {
            "type": "Feature", "id": "FACT-1",
            "geometry": {"type": "Polygon", "coordinates":[[[13,52],[14,52],[14,53],[13,53],[13,52]]]},
            "properties": {"gehoertZu": area_ref, "boris_area_id": "AREA-1", "bodenrichtwert": 42},
        })

    def write_source(self, record=None):
        stage_records([record or self.record()], self.source, self.guard, finalize=lambda: None)

    def test_completed_join_stage_becomes_wfs_feature_stage(self):
        self.write_source()
        result, geometry = stage_boris_joined(self.source, self.destination, self.guard)
        self.assertEqual(result.records, 1)
        self.assertTrue(geometry.complete)
        staged = list(iter_stage_records(self.destination, self.guard))
        self.assertEqual(staged[0].key, "FACT-1")
        self.assertEqual(staged[0].value["properties"]["boris_area_id"], "AREA-1")
        self.assertTrue(staged[0].value["_boris_preview_only"])
        preview = self.destination.with_name(self.destination.name + ".boris-preview-only.json")
        self.assertTrue(preview.is_file())
        with self.assertRaisesRegex(ImportFailure, "preview"):
            prepare_wfs_import(self.destination, {}, self.guard)
        preview.unlink()
        config = {"source_id": "preview", "granularity": "Gemeindeebene", "geo_field": "ags",
                  "year_field": "year", "key_fields": ["boris_area_id"],
                  "value_fields": {"bodenrichtwert": "boris.value"}}
        with self.assertRaisesRegex(ImportFailure, "preview"):
            prepare_wfs_import(self.destination, config, self.guard)
        with self.assertRaisesRegex(WFSMappingError, "preview"):
            list(iter_wfs_attributes(staged, config, WFSMappingReport()))

    def test_inconsistent_fact_area_reference_publishes_nothing(self):
        self.write_source(self.record(area_ref="urn:adv:oid:AREA-2"))
        with self.assertRaises(ImportFailure):
            stage_boris_joined(self.source, self.destination, self.guard)
        self.assertFalse(self.destination.exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".complete.json").exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".boris-preview-only.json").exists())

    def test_duplicate_fact_ids_do_not_publish_a_stage(self):
        stage_records([self.record(), self.record()], self.source, self.guard, finalize=lambda: None)
        with self.assertRaises(ImportFailure):
            stage_boris_joined(self.source, self.destination, self.guard)
        self.assertFalse(self.destination.exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".complete.json").exists())

    def test_href_mapping_is_accepted_when_it_matches_the_area(self):
        item = self.record()
        item.value["properties"]["gehoertZu"] = {"href": "urn:adv:oid:AREA-1"}
        self.write_source(item)
        result, _ = stage_boris_joined(self.source, self.destination, self.guard)
        self.assertEqual(result.records, 1)

    def test_plain_identifier_is_accepted_when_it_matches_the_area(self):
        self.write_source(self.record(area_ref="AREA-1"))
        result, _ = stage_boris_joined(self.source, self.destination, self.guard)
        self.assertEqual(result.records, 1)

    def test_source_cannot_be_its_own_destination(self):
        self.write_source()
        with self.assertRaises(ImportFailure):
            stage_boris_joined(self.source, self.source, self.guard)

    def test_existing_destination_is_not_marked_or_changed(self):
        self.write_source()
        stage_records([self.record()], self.destination, self.guard, finalize=lambda: None)
        before = self.destination.read_bytes()
        marker = self.destination.with_name(self.destination.name + ".complete.json")
        marker_before = marker.read_bytes()
        with self.assertRaises(ImportFailure):
            stage_boris_joined(self.source, self.destination, self.guard)
        self.assertEqual(self.destination.read_bytes(), before)
        self.assertEqual(marker.read_bytes(), marker_before)
        self.assertFalse(self.destination.with_name(self.destination.name + ".boris-preview-only.json").exists())


if __name__ == "__main__":
    unittest.main()
