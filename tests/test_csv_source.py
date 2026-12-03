from __future__ import annotations

import sys
import tempfile
import unittest
import zipfile
from email.message import Message
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mosidi_importservice.sources.csv_source import CSVSourceError, read_csv_source


class Response:
    def __init__(self, data: bytes, length: str | None = None, final_url: str = "https://example.test/data.csv"):
        self.data = data
        self.status = 200
        self.url = final_url
        self.headers = Message()
        if length is not None:
            self.headers["Content-Length"] = length

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def geturl(self):
        return self.url

    def read(self, size=-1):
        return self.data[:size]


class CSVSourceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def write(self, name: str, data: bytes) -> Path:
        path = self.root / name
        path.write_bytes(data)
        return path

    def test_local_csv_preserves_field_strings(self):
        path = self.write("data.csv", "id;value\r\n001; 7,20 \r\n".encode("utf-8"))
        rows = read_csv_source({"path": path, "delimiter": ";", "required_columns": ["id", "value"]})
        self.assertEqual(rows, [{"id": "001", "value": " 7,20 "}])

    def test_missing_required_column_fails(self):
        path = self.write("missing.csv", b"id\n1\n")
        with self.assertRaisesRegex(CSVSourceError, "required"):
            read_csv_source({"path": path, "required_columns": ["value"]})

    def test_short_and_extra_rows_fail(self):
        for name, body in (("short.csv", b"a,b\n1\n"), ("extra.csv", b"a,b\n1,2,3\n")):
            with self.subTest(name=name):
                path = self.write(name, body)
                with self.assertRaisesRegex(CSVSourceError, "row"):
                    read_csv_source({"path": path})

    def test_invalid_encoding_fails(self):
        path = self.write("bad.csv", b"name\n\xff\n")
        with self.assertRaises(CSVSourceError):
            read_csv_source({"path": path, "encoding": "utf-8"})

    def test_zip_reads_only_configured_member(self):
        path = self.root / "archive.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("folder/data.csv", "id\nA\n")
            archive.writestr("other.csv", "id\nB\n")
        self.assertEqual(read_csv_source({"path": path, "zip_member": "folder/data.csv"}), [{"id": "A"}])

    def test_duplicate_exact_zip_member_is_ambiguous(self):
        path = self.root / "duplicate.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data.csv", "id\nA\n")
            archive.writestr("data.csv", "id\nB\n")
        with self.assertRaisesRegex(CSVSourceError, "ambiguous"):
            read_csv_source({"path": path, "zip_member": "data.csv"})

    def test_zip_member_requires_exact_name(self):
        path = self.root / "archive.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data.csv", "id\nA\n")
        with self.assertRaises(CSVSourceError):
            read_csv_source({"path": path, "zip_member": "missing.csv"})

    def test_zip_uncompressed_size_is_bounded(self):
        path = self.root / "large_member.zip"
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", "x" * 400 + "\n")
        with self.assertRaisesRegex(CSVSourceError, "max_bytes"):
            read_csv_source({"path": path, "zip_member": "data.csv", "max_bytes": 256})

    def test_https_validates_content_length(self):
        body = b"id\n001\n"
        with patch("urllib.request.urlopen", return_value=Response(body, str(len(body)))):
            self.assertEqual(read_csv_source({"url": "https://example.test/data.csv"}), [{"id": "001"}])
        with patch("urllib.request.urlopen", return_value=Response(body, str(len(body) + 1))):
            with self.assertRaisesRegex(CSVSourceError, "Content-Length"):
                read_csv_source({"url": "https://example.test/data.csv"})

    def test_https_downgrade_redirect_is_rejected(self):
        response = Response(b"id\n1\n", "5", "http://example.test/data.csv")
        with patch("urllib.request.urlopen", return_value=response):
            with self.assertRaisesRegex(CSVSourceError, "non-HTTPS"):
                read_csv_source({"url": "https://example.test/data.csv"})

    def test_transport_error_does_not_echo_url_or_secrets(self):
        url = "https://example.test/data.csv?token=secret"
        with patch("urllib.request.urlopen", side_effect=OSError("failed " + url)):
            with self.assertRaises(CSVSourceError) as caught:
                read_csv_source({"url": url})
        self.assertNotIn("secret", str(caught.exception))

    def test_size_limit_applies_to_local_file_and_zip_content(self):
        path = self.write("large.csv", b"id\n123456\n")
        with self.assertRaisesRegex(CSVSourceError, "max_bytes"):
            read_csv_source({"path": path, "max_bytes": 4})


if __name__ == "__main__":
    unittest.main()
