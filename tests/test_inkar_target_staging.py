import json
from pathlib import Path
import tempfile
import unittest

from mosidi_importservice.engine import ImportFailure, Record
from mosidi_importservice.inkar_target_staging import stage_inkar_attributes
from mosidi_importservice.sources.inkar import KEY_COLUMNS
from mosidi_importservice.staging import iter_stage_records, stage_records


def raw(value="1,50"):
    row = {"Bereich": "DE", "ID": "10", "Kuerzel": "alo", "Indikator": "Arbeitslose",
           "Raumbezug": "Gemeinden", "Kennziffer": "01001000", "Name": "Flensburg",
           "Zeitbezug": "2023", "Wert": value}
    key = json.dumps([row[x] for x in KEY_COLUMNS], ensure_ascii=False, separators=(",", ":"))
    return Record(key, row)


class INKARTargetStagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / "source.gz"
        self.target = self.root / "target.gz"
        self.config = {"source_id": "INKAR", "granularity": "Gemeindeebene", "indicator_fields": ["Indikator"]}

    def test_verified_input_yields_complete_mapped_stage(self):
        stage_records([raw()], self.source, lambda: None, finalize=lambda: None)
        result = stage_inkar_attributes(self.source, self.target, self.config, lambda: None)
        self.assertTrue(result.mapping.complete)
        self.assertEqual(list(iter_stage_records(self.target, lambda: None))[0].value["columns"]["wert"], "1.5")

    def test_invalid_input_does_not_publish_mapped_stage(self):
        stage_records([raw("-")], self.source, lambda: None, finalize=lambda: None)
        with self.assertRaises(ImportFailure):
            stage_inkar_attributes(self.source, self.target, self.config, lambda: None)
        self.assertFalse(self.target.exists())
        self.assertFalse(self.target.with_name(self.target.name + ".complete.json").exists())
