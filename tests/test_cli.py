import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mosidi_importservice.cli import check_sources


class CLITests(unittest.TestCase):
    def setUp(self):
        self.project = Path(__file__).resolve().parents[1]
        self.temp = tempfile.TemporaryDirectory(dir=self.project)
        self.folder = Path(self.temp.name)
        self.csv = self.folder / "source.csv"
        self.csv.write_text("id,value\na,1\n", encoding="utf-8")
        self.config = self.folder / "config.json"

    def tearDown(self):
        self.temp.cleanup()

    def run_config(self, sources):
        self.config.write_text(json.dumps({"sources": sources}), encoding="utf-8")
        return check_sources(str(self.config))

    def test_local_csv_and_mocked_wfs(self):
        sources = [
            {"id": "csv", "kind": "csv", "config": {"source": {"path": str(self.csv)}, "key_fields": ["id"]}},
            {"id": "wfs", "kind": "wfs", "config": {"url": "https://example.invalid/wfs", "type_name": "sample"}},
        ]
        with patch("mosidi_importservice.cli.prepare_wfs") as prepare:
            from mosidi_importservice.engine import PreparedSource, Record
            prepare.return_value = PreparedSource([Record("f1", {"properties": {}, "geometry": None})])
            result, code = self.run_config(sources)
        self.assertEqual(code, 0)
        self.assertEqual([x["record_count"] for x in result["sources"]], [1, 1])
        self.assertFalse(result["scope"]["geometry_checked"])

    def test_invalid_later_parameters_prevent_all_fetches(self):
        cases = [
            {"id": "wfs", "kind": "wfs", "config": {"url": "https://example.invalid"}},
            {"id": "csv", "kind": "csv", "config": {"source": {"path": str(self.csv)}}},
        ]
        for invalid in cases:
            sources = [
                {"id": "first", "kind": "csv", "config": {"source": {"path": str(self.csv)}, "key_fields": ["id"]}},
                invalid,
            ]
            with self.subTest(invalid=invalid["kind"]), \
                 patch("mosidi_importservice.cli.prepare_csv") as csv_prepare, \
                 patch("mosidi_importservice.cli.prepare_wfs") as wfs_prepare:
                result, code = self.run_config(sources)
                self.assertNotEqual(code, 0)
                self.assertEqual(result["error"], "invalid_configuration")
                csv_prepare.assert_not_called()
                wfs_prepare.assert_not_called()

    def test_empty_sources_is_invalid(self):
        result, code = self.run_config([])
        self.assertNotEqual(code, 0)
        self.assertEqual(result["error"], "invalid_configuration")


if __name__ == "__main__":
    unittest.main()
