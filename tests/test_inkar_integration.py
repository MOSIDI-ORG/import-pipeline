"""Integration der anhand der offiziellen 2025er Stichprobe belegten Felder."""

import json
from pathlib import Path
import tempfile
import unittest

from mosidi_importservice.sources.csv_stream import CSVStreamError, iter_csv_member
from mosidi_importservice.sources.inkar import normalize_inkar_rows
from test_csv_stream import _write_zip64


HEADER = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"


class INKARIntegrationTests(unittest.TestCase):
    def test_zip64_zeilen_und_mehrteiliger_schluessel(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            path = Path(folder) / "probe.zip"
            payload = (HEADER + "EU;18668;q_alo;Arbeitslosenquote;EU27;EU27;"
                       "Europäische Union - 27 Länder;2021;7,00\n").encode("utf-8")
            _write_zip64(path, payload)
            rows = iter_csv_member({"path": path, "zip_member": "inkar_2025.csv",
                                    "delimiter": ";"})
            records = list(normalize_inkar_rows(rows))
        self.assertEqual(len(records), 1)
        self.assertEqual(json.loads(records[0].key),
                         ["EU27", "EU", "q_alo", "Arbeitslosenquote", "2021"])
        self.assertEqual(records[0].value["Wert"], "7,00")

    def test_crc_fehler_bei_vollem_durchlauf_wird_weitergereicht(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            path = Path(folder) / "defekt.zip"
            rows = "".join(f"DE;1;x;A;Gemeinden;{i};Ort;2021;1,00\n" for i in range(1000))
            _write_zip64(path, (HEADER + rows).encode("utf-8"), bad_crc=True)
            source = iter_csv_member({"path": path, "zip_member": "inkar_2025.csv",
                                      "delimiter": ";"})
            with self.assertRaises(CSVStreamError):
                list(normalize_inkar_rows(source))


if __name__ == "__main__":
    unittest.main()
