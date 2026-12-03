from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mosidi_importservice.inkar_workflow import stage_inkar_from_https
from mosidi_importservice.staging import iter_stage_records
from test_csv_stream import _write_zip64


class Response:
    status = 200

    def __init__(self, data):
        self.data = data
        self.headers = {"Content-Length": str(len(data))}

    def read(self, n):
        data, self.data = self.data[:n], self.data[n:]
        return data

    def close(self):
        pass


class Opener:
    def __init__(self, data):
        self.data = data

    def open(self, request, timeout):
        return Response(self.data)


class INKARWorkflowTests(unittest.TestCase):
    def test_abruf_bis_zum_geprueften_zwischenstand(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            root = Path(folder)
            source = root / "fixture.zip"
            header = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"
            row = "EU;18668;q_alo;Arbeitslosenquote;EU27;EU27;Europäische Union;2021;7,00\n"
            _write_zip64(source, (header + row).encode("utf-8"))
            archive = root / "archive.zip"
            with patch("mosidi_importservice.download.build_opener", return_value=Opener(source.read_bytes())):
                result = stage_inkar_from_https(
                    "https://example.invalid/inkar.zip", archive, "inkar_2025.csv",
                    root / "stage.jsonl.gz", root / "keys.sqlite",
                    max_archive_bytes=100_000, download_guard=lambda size: None,
                    stage_guard=lambda: None, index_reserve_bytes=0,
                )
            records = list(iter_stage_records(result.stage.destination, lambda: None))
            self.assertEqual(result.archive_bytes, source.stat().st_size)
            self.assertEqual(result.stage.records, 1)
            self.assertEqual(records[0].value["Wert"], "7,00")


if __name__ == "__main__":
    unittest.main()
