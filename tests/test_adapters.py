from contextlib import contextmanager
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

from mosidi_importservice.adapters import prepare_csv, prepare_wfs
from mosidi_importservice.engine import ImportFailure
from mosidi_importservice.sources.wfs import WFSFetchError


@contextmanager
def project_tempdir():
    root = Path(tempfile.gettempdir()) / f"mosidi_adapters_{uuid4().hex}"
    root.mkdir()
    try:
        yield root
    finally:
        for child in root.iterdir():
            if child.is_file() or child.is_symlink():
                child.unlink()
        root.rmdir()


class AdapterTests(unittest.TestCase):
    def test_csv_mehrteilige_schluessel_kollidieren_nicht(self):
        with project_tempdir() as folder:
            path = Path(folder) / "daten.csv"
            path.write_text('a,b,wert\n"1|2",3,alt\n1,"2|3",neu\n', encoding="utf-8")
            prepared = prepare_csv({"source": {"path": str(path)}, "key_fields": ["a", "b"]})
            self.assertEqual(len(prepared.records), 2)
            self.assertNotEqual(prepared.records[0].key, prepared.records[1].key)

    def test_csv_ohne_schluessel_wird_abgelehnt(self):
        with project_tempdir() as folder:
            path = Path(folder) / "daten.csv"
            path.write_text("id,wert\n,2\n", encoding="utf-8")
            with self.assertRaises(ImportFailure):
                prepare_csv({"source": {"path": str(path)}, "key_fields": ["id"]})

    def test_wfs_uebernimmt_id_attribute_und_geometrie(self):
        feature = {"type": "Feature", "id": "f1", "properties": {"wert": 4},
                   "geometry": {"type": "Point", "coordinates": [13, 52]}}
        with patch("mosidi_importservice.adapters.fetch_wfs", return_value=[feature]):
            result = prepare_wfs({"url": "https://example.invalid", "type_name": "x"})
        self.assertEqual(result.records[0].key, "f1")
        self.assertEqual(result.records[0].value["properties"]["wert"], 4)
        self.assertEqual(result.records[0].value["geometry"]["type"], "Point")

    def test_legacy_prepare_wfs_fails_closed_when_reported_exception_is_required(self):
        with patch("mosidi_importservice.adapters.fetch_wfs",
                   side_effect=WFSFetchError("requires fetch_wfs_with_report")):
            with self.assertRaises(ImportFailure):
                prepare_wfs({"url": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem"})



if __name__ == "__main__":
    unittest.main()
