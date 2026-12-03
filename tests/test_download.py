import hashlib
from io import BytesIO
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from mosidi_importservice.download import DownloadError, _NoRedirect, download_https_archive


class Response:
    def __init__(self, body, length=None, status=200):
        self.body = BytesIO(body)
        self.headers = {} if length is None else {"Content-Length": str(length)}
        self.status = status
        self.closed = False

    def read(self, size=-1):
        return self.body.read(size)

    def close(self):
        self.closed = True


class Opener:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error

    def open(self, request, timeout=None):
        if self.error:
            raise self.error
        return self.response


class DownloadTests(unittest.TestCase):
    def setUp(self):
        self.project = Path(__file__).resolve().parents[1]
        self.temp = tempfile.TemporaryDirectory(dir=self.project)
        self.folder = Path(self.temp.name)
        self.target = self.folder / "archive.zip"
        self.guards = []

    def tearDown(self):
        self.temp.cleanup()

    def guard(self, size):
        self.guards.append(size)

    def run_download(self, response, **kwargs):
        with patch("mosidi_importservice.download.build_opener", return_value=Opener(response)):
            return download_https_archive(
                "https://example.invalid/archive.zip", self.target,
                max_bytes=100, guard=self.guard, chunk_size=3, **kwargs,
            )

    def test_success_streams_multiple_chunks_and_checks_digest(self):
        payload = b"archive-data"
        count = self.run_download(Response(payload, len(payload)), expected_sha256=hashlib.sha256(payload).hexdigest())
        self.assertEqual(count, len(payload))
        self.assertEqual(self.target.read_bytes(), payload)
        self.assertGreaterEqual(len(self.guards), 5)
        self.assertTrue(all(size == len(payload) for size in self.guards[1:]))

    def test_unknown_and_incorrect_lengths_fail_without_publishing(self):
        for response in (Response(b"data"), Response(b"data", 5)):
            with self.subTest(response=response):
                with self.assertRaises(DownloadError):
                    self.run_download(response)
                self.assertFalse(self.target.exists())

    def test_partial_content_status_is_rejected(self):
        with self.assertRaises(DownloadError):
            self.run_download(Response(b"data", 4, status=206))
        self.assertFalse(self.target.exists())

    def test_conflicting_content_lengths_are_rejected(self):
        class MultiHeaders:
            def get_all(self, _name):
                return ["4", "5"]
        response = Response(b"data", 4)
        response.headers = MultiHeaders()
        with self.assertRaises(DownloadError):
            self.run_download(response)
        self.assertFalse(self.target.exists())

    def test_guard_failure_stops_before_network(self):
        def fail(_size):
            raise RuntimeError("private detail")
        with patch("mosidi_importservice.download.build_opener") as builder:
            with self.assertRaises(DownloadError) as caught:
                download_https_archive("https://example.invalid/a", self.target, max_bytes=10, guard=fail)
        self.assertNotIn("private detail", str(caught.exception))
        builder.assert_not_called()

    def test_safe_https_redirect_runs_guard_and_unsafe_redirects_fail(self):
        from urllib.request import Request
        request = Request("https://example.invalid/a")
        handler = _NoRedirect(self.guard, 100)
        redirected = handler.redirect_request(request, None, 302, "Found", {}, "https://other.invalid/b")
        self.assertTrue(redirected.full_url.startswith("https://"))
        self.assertEqual(self.guards, [100])
        with self.assertRaises(DownloadError):
            handler.redirect_request(request, None, 302, "Found", {}, "http://other.invalid/b")
        for unsafe in ("https://user:pass@other.invalid/b", "https://other.invalid/b?token=x"):
            with self.subTest(url=unsafe), self.assertRaises(DownloadError):
                handler.redirect_request(request, None, 302, "Found", {}, unsafe)

    def test_windows_target_must_resolve_to_d_or_e(self):
        import os
        if os.name != "nt":
            self.skipTest("Windows-Laufwerksregel")
        with patch("mosidi_importservice.download.build_opener") as builder:
            with self.assertRaises(DownloadError):
                download_https_archive("https://example.invalid/a", "C:/not-allowed/archive.zip", max_bytes=10, guard=self.guard)
        builder.assert_not_called()

    def test_relative_target_and_query_url_are_rejected(self):
        with patch("mosidi_importservice.download.build_opener") as builder:
            with self.assertRaises(DownloadError):
                download_https_archive("https://example.invalid/a", "relative.zip", max_bytes=10, guard=self.guard)
            with self.assertRaises(DownloadError) as caught:
                download_https_archive("https://example.invalid/a?token=secret", self.target, max_bytes=10, guard=self.guard)
        self.assertNotIn("secret", str(caught.exception))
        builder.assert_not_called()

    def test_existing_destination_is_never_overwritten(self):
        self.target.write_bytes(b"keep")
        with patch("mosidi_importservice.download.build_opener") as builder:
            with self.assertRaises(DownloadError):
                download_https_archive("https://example.invalid/a", self.target, max_bytes=10, guard=self.guard)
        builder.assert_not_called()
        self.assertEqual(self.target.read_bytes(), b"keep")


if __name__ == "__main__":
    unittest.main()
