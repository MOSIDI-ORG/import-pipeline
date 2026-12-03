import tempfile
import unittest
import zipfile
from pathlib import Path

from mosidi_importservice.regional_mapping import RegionalMappingError
from mosidi_importservice.regional_staging import stage_regional_archive
from mosidi_importservice.staging import iter_stage_records


class RegionalStagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = self.root / "source.zip"
        self.stage = self.root / "stage.jsonl.gz"
        self.mapping = {
            "source_id": "regional:test", "granularity": "Gemeindeebene",
            "geo_field": "geo", "time_field": "time", "value_field": "value",
            "indicator_fields": ["metric", "dimension"],
            "key_fields": ["metric", "dimension", "geo", "time", "level"],
            "filters": {"level": ["GEMEIN"]},
        }

    def write_archive(self, body):
        with zipfile.ZipFile(self.archive, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", body)

    def test_complete_archive_is_staged_with_warning_counts(self):
        self.write_archive("metric;dimension;geo;time;value;level\n"
                           "pop;A;01234567;2025-12-31;1,5;GEMEIN\n"
                           "pop;B;01234567;2025-12-31;-;GEMEIN\n")
        result = stage_regional_archive({"path": self.archive, "zip_member": "data.csv", "delimiter": ";"},
                                        self.mapping, self.stage, lambda: None)
        self.assertTrue(result.mapping.complete)
        self.assertEqual((result.mapping.rows_mapped, result.mapping.rows_skipped), (1, 1))
        records = list(iter_stage_records(self.stage, lambda: None))
        self.assertEqual(records[0].value["columns"]["kennziffer"], "01234567")

    def test_duplicate_source_never_publishes_complete_stage(self):
        line = "pop;A;01234567;2025-12-31;1,5;GEMEIN\n"
        self.write_archive("metric;dimension;geo;time;value;level\n" + line + line)
        with self.assertRaises(RegionalMappingError):
            stage_regional_archive({"path": self.archive, "zip_member": "data.csv", "delimiter": ";"},
                                   self.mapping, self.stage, lambda: None)
        self.assertFalse(self.stage.exists())
        self.assertFalse(self.stage.with_name(self.stage.name + ".complete.json").exists())


if __name__ == "__main__":
    unittest.main()
