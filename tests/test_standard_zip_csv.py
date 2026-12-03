import tempfile
import unittest
import warnings
import zipfile
from pathlib import Path

from mosidi_importservice.sources.standard_zip_csv import StandardZipCSVError, iter_standard_zip_csv


class StandardZipCSVTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.archive = Path(self.temp.name) / "source.zip"

    def write(self, data, compression=zipfile.ZIP_DEFLATED):
        with zipfile.ZipFile(self.archive, "w", compression=compression) as archive:
            archive.writestr("source.csv", data)

    def config(self, **extra):
        return {"path": self.archive, "zip_member": "source.csv", "delimiter": ";", **extra}

    def test_streams_deflate_and_stored_preserving_text(self):
        for compression in (zipfile.ZIP_DEFLATED, zipfile.ZIP_STORED):
            with self.subTest(compression=compression):
                self.write("\ufeffags;wert\n07131072;1,25\n", compression)
                self.assertEqual(list(iter_standard_zip_csv(self.config(required_columns=["ags", "wert"]))),
                                 [{"ags": "07131072", "wert": "1,25"}])

    def test_rejects_missing_or_ambiguous_members(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            with zipfile.ZipFile(self.archive, "w") as archive:
                archive.writestr("source.csv", "a;b\n1;2\n")
                archive.writestr("source.csv", "a;b\n3;4\n")
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config()))
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config(zip_member="missing.csv")))

    def test_rejects_oversize_and_invalid_structure(self):
        self.write("a;b\n1;2\n")
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config(max_uncompressed_bytes=3)))
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config(required_columns=["missing"])))
        self.write("a;a\n1;2\n")
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config()))
        self.write("a;b\n1;2;3\n")
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config()))

    def test_corrupt_member_does_not_complete(self):
        self.write("a;b\n1;2\n", zipfile.ZIP_STORED)
        content = bytearray(self.archive.read_bytes())
        at = content.index(b"1;2")
        content[at] = ord("9")
        self.archive.write_bytes(content)
        with self.assertRaises(StandardZipCSVError):
            list(iter_standard_zip_csv(self.config()))


if __name__ == "__main__":
    unittest.main()
