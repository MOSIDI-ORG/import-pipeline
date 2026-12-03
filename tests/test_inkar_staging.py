import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mosidi_importservice.inkar_staging import INKARStagingError, stage_inkar_archive
from mosidi_importservice.sources.csv_stream import CSVStreamError
from mosidi_importservice.sources.inkar import INKARSourceError
from mosidi_importservice.staging import iter_stage_records
from test_csv_stream import _write_zip64


HEADER = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"


class INKARStagingTests(unittest.TestCase):
    def test_archiv_bis_gepruefter_stage_ohne_zieldatenbank(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            root = Path(folder)
            archive = root / "source.zip"
            payload = (HEADER + "EU;18668;q_alo;Arbeitslosenquote;EU27;EU27;"
                       "Europäische Union;2021;7,00\n").encode("utf-8")
            _write_zip64(archive, payload)
            stage = root / "source.jsonl.gz"
            index = root / "keys.sqlite"
            with archive.open("rb") as stream:
                archive_stat = os.fstat(stream.fileno())
            publication_checks = []

            def publication_guard():
                publication_checks.append((stage.exists(), stage.with_name(stage.name + ".complete.json").exists()))

            result = stage_inkar_archive(
                {"path": archive, "zip_member": "inkar_2025.csv", "delimiter": ";"},
                stage, index, lambda: None, index_reserve_bytes=0,
                expected_archive_signature=(
                    archive_stat.st_dev, archive_stat.st_ino, archive_stat.st_size,
                    archive_stat.st_mtime_ns, archive_stat.st_ctime_ns,
                ),
                publication_guard=publication_guard,
            )
            records = list(iter_stage_records(stage, lambda: None))
            self.assertEqual(result.records, 1)
            self.assertEqual(json.loads(records[0].key),
                             ["EU27", "EU", "q_alo", "Arbeitslosenquote", "2021"])
            self.assertEqual(records[0].value["Wert"], "7,00")
            self.assertTrue(archive.exists())
            self.assertEqual(publication_checks, [(False, False)])

    def test_dublette_und_indexfehler_verhindern_fertigen_stage(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            root = Path(folder)
            row = "DE;1;x;A;Gemeinden;123;Ort;2021;1,00\n"
            for suffix, data, failure in (("dup", row + row, INKARSourceError),
                                          ("commit", row, RuntimeError)):
                with self.subTest(case=suffix):
                    archive = root / f"{suffix}.zip"
                    stage = root / f"{suffix}.jsonl.gz"
                    _write_zip64(archive, (HEADER + data).encode("utf-8"))
                    source = {"path": archive, "zip_member": "inkar_2025.csv", "delimiter": ";"}
                    if suffix == "commit":
                        patcher = patch("mosidi_importservice.inkar_staging.KeyIndex.finish",
                                        side_effect=RuntimeError("simulierter Indexfehler"))
                    else:
                        from contextlib import nullcontext
                        patcher = nullcontext()
                    with patcher, self.assertRaises(failure):
                        stage_inkar_archive(source, stage, root / f"{suffix}.sqlite",
                                            lambda: None, index_reserve_bytes=0)
                    self.assertFalse(stage.exists())
                    self.assertFalse(stage.with_name(stage.name + ".complete.json").exists())

    def test_crc_fehler_hinterlaesst_keine_fertige_stage(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            root = Path(folder)
            archive = root / "source.zip"
            rows = "".join(f"DE;1;x;A;Gemeinden;{i};Ort;2021;1,00\n" for i in range(1000))
            _write_zip64(archive, (HEADER + rows).encode("utf-8"), bad_crc=True)
            stage = root / "source.jsonl.gz"
            with self.assertRaises(CSVStreamError):
                stage_inkar_archive(
                    {"path": archive, "zip_member": "inkar_2025.csv", "delimiter": ";"},
                    stage, root / "keys.sqlite", lambda: None, index_reserve_bytes=0,
                )
            self.assertFalse(stage.exists())
            self.assertFalse(stage.with_name(stage.name + ".complete.json").exists())
            self.assertTrue(archive.exists())

    def test_veraltete_erwartete_archivsignatur_stoppt_vor_indexanlage(self):
        project = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(dir=project) as folder:
            root = Path(folder)
            archive = root / "source.zip"
            _write_zip64(archive, (HEADER + "DE;1;x;A;Gemeinden;123;Ort;2021;1,00\n").encode("utf-8"))
            with archive.open("rb") as stream:
                info = os.fstat(stream.fileno())
            expected = (info.st_dev, info.st_ino, info.st_size - 1,
                        info.st_mtime_ns, info.st_ctime_ns)
            stage, index = root / "source.jsonl.gz", root / "keys.sqlite"
            with self.assertRaises(INKARStagingError):
                stage_inkar_archive(
                    {"path": archive, "zip_member": "inkar_2025.csv", "delimiter": ";"},
                    stage, index, lambda: None, index_reserve_bytes=0,
                    expected_archive_signature=expected,
                )
            self.assertFalse(index.exists())
            self.assertFalse(stage.exists())
            self.assertFalse(stage.with_name(stage.name + ".complete.json").exists())


if __name__ == "__main__":
    unittest.main()
