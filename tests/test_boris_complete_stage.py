"""Focused tests for complete BORIS source-stage publication."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
import uuid
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from mosidi_importservice.engine import ImportFailure, Record
from mosidi_importservice.sources.boris import BorisJoinResult
from mosidi_importservice.sources.boris_complete_stage import stage_boris_complete
from mosidi_importservice.sources.boris_partition import BorisPartitionResult
from mosidi_importservice.staging import iter_stage_records


def _validated_records(records, report, *, unusable_geometry_action):
    """Use deterministic geometry-valid records without requiring GDAL in tests."""
    if unusable_geometry_action != "error":
        raise AssertionError("complete BORIS staging must fail closed on geometry")

    def generate():
        for record in records:
            report.records_read += 1
            report.valid += 1
            yield record
        report.complete = True

    return generate()


class BorisCompleteStageTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(__file__).resolve().parent
        self.destination = self.root / f".boris-complete-test-{uuid.uuid4().hex}.jsonl.gz"
        self.guard = lambda: None
        self.addCleanup(self._cleanup_artifacts)

    def _cleanup_artifacts(self):
        for path in (
            self.destination,
            self.destination.with_name(self.destination.name + ".complete.json"),
            self.destination.with_name(self.destination.name + ".boris-source-report.json"),
        ):
            path.unlink(missing_ok=True)

    def feature(self, fact_id, area_id, *, municipality_codes=None):
        assignments = municipality_codes or ["12054000"]
        return {
            "type": "Feature",
            "id": fact_id,
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[13.0, 52.0], [13.1, 52.0], [13.1, 52.1],
                                 [13.0, 52.1], [13.0, 52.0]]],
            },
            "properties": {
                "bodenrichtwert": 145.0,
                "art": {"href": "https://registry.example/codelist/wohn"},
                "gehoertZu": {"href": f"urn:adv:oid:{area_id}"},
                "gemeinde": [
                    {"gemeindekennzeichen": code} for code in assignments
                ],
                "boris_area_id": area_id,
                "boris_area": {
                    "nutzungsart": "Wohnen", "gebiet": "Beispiel",
                    "boris_gml_identifier_metadata": [
                        {"text": "area-identifier", "codeSpace": "urn:example:codespace"},
                    ],
                },
            },
        }

    def result(self, features=None, *, fact_count=2, area_count=2, global_area_count=None,
               unused=(), atomic_snapshot=False, warnings=None):
        rows = tuple(features if features is not None else (
            self.feature("DEBB001z", "DEBB001f", municipality_codes=["12054000", "12054001"]),
            self.feature("DEBB002z", "DEBB002f"),
        ))
        join = BorisJoinResult(rows, fact_count, area_count, tuple(unused))
        global_area_count = area_count if global_area_count is None else global_area_count
        return BorisPartitionResult(join, fact_count, global_area_count, area_count, atomic_snapshot,
                                    tuple(warnings or ("Mehrteiliger WFS-Abruf; kein atomarer Snapshot.",)))

    def test_publishes_all_fact_attributes_geometry_and_join_report(self):
        with patch("mosidi_importservice.sources.boris_complete_stage.validate_wfs_geometries",
                   side_effect=_validated_records):
            outcome = stage_boris_complete(self.result(global_area_count=3), self.destination, self.guard)

        records = list(iter_stage_records(self.destination, self.guard))
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0].value["geometry"]["type"], "Polygon")
        self.assertEqual(records[0].value["properties"]["bodenrichtwert"], 145.0)
        self.assertEqual(
            records[0].value["properties"]["gemeinde"],
            [{"gemeindekennzeichen": "12054000"},
             {"gemeindekennzeichen": "12054001"}],
        )
        self.assertEqual(records[0].value["properties"]["boris_area"]["nutzungsart"], "Wohnen")
        self.assertEqual(
            records[0].value["properties"]["boris_area"]["boris_gml_identifier_metadata"],
            [{"text": "area-identifier", "codeSpace": "urn:example:codespace"}],
        )
        self.assertNotIn("_boris_preview_only", records[0].value["properties"])
        report = json.loads(outcome.source_report.read_text(encoding="utf-8"))
        self.assertTrue(report["complete"])
        self.assertFalse(report["source"]["atomic_snapshot"])
        self.assertEqual(report["source"]["number_matched_areas"], 3)
        self.assertEqual(report["source"]["number_referenced_areas"], 2)
        self.assertEqual(report["source"]["number_unreferenced_areas"], 1)
        self.assertFalse(report["source"]["unreferenced_area_contents_loaded"])
        self.assertEqual(report["source"]["fact_type"], "br:BR_Bodenrichtwert")
        self.assertEqual(report["source"]["area_type"], "br:BR_BodenrichtwertFlaeche")
        self.assertEqual(report["validation"]["facts_staged"], 2)
        self.assertEqual(report["validation"]["stage_sha256"], outcome.stage.sha256)
        self.assertEqual(report["preservation"]["aggregation"], "none")

    def test_rejects_join_reference_mismatch_without_publishing(self):
        rows = (self.feature("DEBB001z", "DEBB001f"), self.feature("DEBB002z", "DEBB002f"))
        rows[0]["properties"]["boris_area_id"] = "OTHER"
        with patch("mosidi_importservice.sources.boris_complete_stage.validate_wfs_geometries",
                   side_effect=_validated_records):
            with self.assertRaisesRegex(ImportFailure, "join metadata"):
                stage_boris_complete(self.result(rows), self.destination, self.guard)
        self.assertFalse(self.destination.exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".complete.json").exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".boris-source-report.json").exists())

    def test_rejects_partial_totals_and_unused_areas(self):
        with patch("mosidi_importservice.sources.boris_complete_stage.validate_wfs_geometries",
                   side_effect=_validated_records):
            with self.assertRaisesRegex(ImportFailure, "count"):
                stage_boris_complete(self.result(fact_count=3), self.destination, self.guard)
            with self.assertRaisesRegex(ImportFailure, "unjoined area"):
                stage_boris_complete(self.result(area_count=3, unused=("DEBB003f",)),
                                     self.destination, self.guard)
        self.assertFalse(self.destination.exists())

    def test_rejects_atomic_or_non_partition_result(self):
        with patch("mosidi_importservice.sources.boris_complete_stage.validate_wfs_geometries",
                   side_effect=_validated_records):
            with self.assertRaisesRegex(ImportFailure, "non-atomic"):
                stage_boris_complete(self.result(atomic_snapshot=True), self.destination, self.guard)
            with self.assertRaisesRegex(ImportFailure, "partition result"):
                stage_boris_complete(object(), self.destination, self.guard)

    def test_discards_partial_geometry_validation_and_report(self):
        def partial(records, report, *, unusable_geometry_action):
            if unusable_geometry_action != "error":
                raise AssertionError
            yield next(iter(records))
            raise RuntimeError("synthetic geometry-stage interruption")

        with patch("mosidi_importservice.sources.boris_complete_stage.validate_wfs_geometries",
                   side_effect=partial):
            with self.assertRaisesRegex(RuntimeError, "interruption"):
                stage_boris_complete(self.result(), self.destination, self.guard)
        self.assertFalse(self.destination.exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".complete.json").exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".boris-source-report.json").exists())

    def test_rejects_source_report_write_failure_and_removes_owned_stage(self):
        with patch("mosidi_importservice.sources.boris_complete_stage.validate_wfs_geometries",
                   side_effect=_validated_records), patch(
                       "mosidi_importservice.sources.boris_complete_stage._write_report",
                       side_effect=ImportFailure("synthetic report failure")):
            with self.assertRaisesRegex(ImportFailure, "synthetic report failure"):
                stage_boris_complete(self.result(), self.destination, self.guard)
        self.assertFalse(self.destination.exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".complete.json").exists())
        self.assertFalse(self.destination.with_name(self.destination.name + ".boris-source-report.json").exists())


if __name__ == "__main__":
    unittest.main()
