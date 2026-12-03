import sqlite3
import sys
import os
import tempfile
from uuid import uuid4
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from mosidi_importservice.key_index import KeyIndex, KeyIndexError, _path_is_allowed

PROJECT = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())

class KeyIndexTests(unittest.TestCase):
    def setUp(self):
        self.directory = PROJECT / f"key-index-test-{uuid4().hex}"
        self.directory.mkdir()

        def cleanup():
            if self.directory.is_symlink() or self.directory.resolve().parent != PROJECT.resolve():
                raise RuntimeError("Test directory no longer has its original parent")
            for child in self.directory.iterdir():
                if child.is_file() or child.is_symlink():
                    child.unlink()
            self.directory.rmdir()

        self.addCleanup(cleanup)

    def test_path_policy_is_platform_appropriate(self):
        self.assertTrue(_path_is_allowed('D:\\project\\work\\keys.sqlite', "nt"))
        self.assertTrue(_path_is_allowed('E:\\project\\work\\keys.sqlite', "nt"))
        self.assertFalse(_path_is_allowed('C:\\project\\work\\keys.sqlite', "nt"))
        self.assertTrue(_path_is_allowed("/srv/project-work/keys.sqlite", "posix"))
        self.assertFalse(_path_is_allowed("relative/keys.sqlite", "posix"))

    def test_batches_detect_duplicates_before_and_after_commit_and_finish(self):
        path = self.directory / "keys.sqlite"
        index = KeyIndex(path, reserve_bytes=0, cache_kib=1, check_every=50, batch_size=10)
        self.assertTrue(index.add("id-0"))
        self.assertFalse(index.add("id-0"))  # duplicate still in current batch
        for value in range(1, 5000):
            self.assertTrue(index.add(f"id-{value}"))
        self.assertFalse(index.finished)
        self.assertFalse(index.add("id-20"))  # duplicate in an already committed batch
        index.finish()
        self.assertTrue(index.finished)
        with self.assertRaisesRegex(KeyIndexError, "already finished"):
            index.add("anything")
        index.close()
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(db.execute("SELECT value FROM meta WHERE name='complete'").fetchone()[0], "1")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM keys").fetchone()[0], 5000)

    def test_existing_file_is_not_modified(self):
        path = self.directory / "existing.sqlite"
        path.write_bytes(b"owned-by-someone-else")
        with self.assertRaisesRegex(KeyIndexError, "Refusing to overwrite"):
            KeyIndex(path, reserve_bytes=0)
        self.assertEqual(path.read_bytes(), b"owned-by-someone-else")

    def test_low_disk_space_fails_without_creating_index(self):
        path = self.directory / "low-space.sqlite"
        usage = type("Usage", (), {"free": 10})()
        with patch("mosidi_importservice.key_index.shutil.disk_usage", return_value=usage):
            with self.assertRaisesRegex(KeyIndexError, "below configured reserve"):
                KeyIndex(path, reserve_bytes=11)
        self.assertFalse(path.exists())

    def test_batch_commit_failure_rolls_back_and_never_finishes(self):
        path = self.directory / "rollback.sqlite"
        index = KeyIndex(path, reserve_bytes=0, batch_size=2)
        self.assertTrue(index.add("one"))
        with patch.object(KeyIndex, "_commit", side_effect=sqlite3.OperationalError("simulated disk error")):
            with self.assertRaisesRegex(KeyIndexError, "Could not commit key batch"):
                index.add("two")
        self.assertFalse(index.finished)
        with self.assertRaisesRegex(KeyIndexError, "poisoned"):
            index.finish()
        with self.assertRaisesRegex(KeyIndexError, "incomplete"):
            index.close()
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM keys").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT value FROM meta WHERE name='complete'").fetchone()[0], "0")

    def test_context_exception_is_not_masked_and_index_is_incomplete(self):
        path = self.directory / "aborted.sqlite"
        with self.assertRaisesRegex(ValueError, "original failure"):
            with KeyIndex(path, reserve_bytes=0) as index:
                index.add("partial")
                raise ValueError("original failure")
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(db.execute("SELECT value FROM meta WHERE name='complete'").fetchone()[0], "0")
            self.assertEqual(db.execute("SELECT COUNT(*) FROM keys").fetchone()[0], 0)

if __name__ == "__main__":
    unittest.main()
