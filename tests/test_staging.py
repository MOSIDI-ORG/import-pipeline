from __future__ import annotations

import gzip
import json
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from mosidi_importservice.engine import Record
from mosidi_importservice.staging import (
    StageError,
    _platform_path_allowed,
    _require_same_regular_path,
    iter_stage_records,
    stage_records,
)


class StagingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.target = self.root / "source.jsonl.gz"
        self.guard_calls = 0

    def guard(self) -> None:
        self.guard_calls += 1

    def finalize(self) -> None:
        pass

    def test_stages_and_reads_records_after_integrity_validation(self) -> None:
        source = [Record("a", {"n": 1}), Record("b", {"n": 2})]
        observed: list[bool] = []

        def finalize() -> None:
            observed.append(not self.target.exists())
            self.assertFalse(Path(str(self.target) + ".complete.json").exists())

        result = stage_records(iter(source), self.target, self.guard, finalize=finalize)

        self.assertEqual(result.records, 2)
        self.assertEqual(observed, [True])
        self.assertTrue(result.marker.is_file())
        self.assertEqual(list(iter_stage_records(self.target, self.guard)), source)
        metadata = json.loads(result.marker.read_text(encoding="utf-8"))
        self.assertTrue(metadata["complete"])
        self.assertEqual(metadata["sha256"], result.sha256)

        # Only a fully consumed, finally checked stream returns stage evidence.
        stream = iter_stage_records(self.target, self.guard)
        self.assertEqual(next(stream), source[0])
        self.assertEqual(next(stream), source[1])
        with self.assertRaises(StopIteration) as finished:
            next(stream)
        self.assertEqual(finished.exception.value, result)

    def test_late_iterator_error_removes_data_and_never_marks_complete(self) -> None:
        def source():
            yield Record("a", {"n": 1})
            raise RuntimeError("sensitive upstream detail")

        with self.assertRaisesRegex(RuntimeError, "sensitive upstream detail"):
            stage_records(source(), self.target, self.guard,
                          finalize=self.finalize, guard_every_records=1)
        self.assertFalse(self.target.exists())
        self.assertFalse(Path(str(self.target) + ".complete.json").exists())

    def test_space_guard_failure_during_writing_removes_partial_stage(self) -> None:
        def low_space() -> None:
            self.guard_calls += 1
            if self.guard_calls == 3:
                raise OSError("space reserve breached")

        source = (Record(str(i), {"n": i}) for i in range(5))
        with self.assertRaisesRegex(OSError, "space reserve breached"):
            stage_records(source, self.target, low_space,
                          finalize=self.finalize, guard_every_records=1)
        self.assertFalse(self.target.exists())
        self.assertFalse(Path(str(self.target) + ".complete.json").exists())

    def test_finalize_failure_propagates_and_leaves_no_published_stage(self) -> None:
        class IndexCommitError(RuntimeError):
            pass

        failure = IndexCommitError("index transaction failed")

        def finalize() -> None:
            raise failure

        with self.assertRaises(IndexCommitError) as raised:
            stage_records([Record("a", {})], self.target, self.guard, finalize=finalize)
        self.assertIs(raised.exception, failure)
        self.assertFalse(self.target.exists())
        self.assertFalse(Path(str(self.target) + ".complete.json").exists())

    def test_existing_target_is_never_overwritten(self) -> None:
        self.target.write_bytes(b"keep original")
        with self.assertRaises(StageError):
            stage_records([Record("new", {})], self.target, self.guard,
                          finalize=self.finalize)
        self.assertEqual(self.target.read_bytes(), b"keep original")

    def test_empty_input_is_rejected_unless_explicitly_allowed(self) -> None:
        with self.assertRaises(StageError):
            stage_records([], self.target, self.guard, finalize=self.finalize)
        self.assertFalse(self.target.exists())

        result = stage_records([], self.target, self.guard,
                               finalize=self.finalize, allow_empty=True)
        self.assertEqual(result.records, 0)
        self.assertEqual(list(iter_stage_records(self.target, self.guard)), [])

    def test_corrupt_completed_stage_fails_integrity_check(self) -> None:
        stage_records([Record("a", {"n": 1})], self.target, self.guard,
                      finalize=self.finalize)
        with self.target.open("r+b") as stream:
            stream.seek(-8, 2)
            byte = stream.read(1)
            stream.seek(-1, 1)
            stream.write(bytes([byte[0] ^ 0xFF]))
        with self.assertRaises(StageError):
            list(iter_stage_records(self.target, self.guard))

    def test_change_after_iteration_begins_is_detected_before_completion(self) -> None:
        stage_records([Record("a", {"n": 1}), Record("b", {"n": 2})], self.target,
                      self.guard, finalize=self.finalize)
        records = iter_stage_records(self.target, self.guard)
        self.assertEqual(next(records).key, "a")
        with self.target.open("ab") as stream:
            stream.write(b"\x00")  # A trailing zero is accepted by gzip but changes the file.
        with self.assertRaises(StageError):
            list(records)

    @unittest.skipUnless(os.name == "posix", "open-file path replacement is POSIX-specific")
    def test_path_replacement_during_stream_is_rejected(self) -> None:
        stage_records([Record("a", {"n": 1}), Record("b", {"n": 2})], self.target,
                      self.guard, finalize=self.finalize)
        records = iter_stage_records(self.target, self.guard)
        self.assertEqual(next(records).key, "a")
        replacement = self.root / "replacement.gz"
        replacement.write_bytes(self.target.read_bytes() + b"\x00")
        os.replace(replacement, self.target)
        with self.assertRaisesRegex(StageError, "path changed while it was being read"):
            list(records)

    def test_explicit_generator_close_releases_open_stage(self) -> None:
        stage_records([Record("a", {"n": 1}), Record("b", {"n": 2})], self.target,
                      self.guard, finalize=self.finalize)
        real_fdopen = os.fdopen
        streams = []

        def capture(fd, *args, **kwargs):
            stream = real_fdopen(fd, *args, **kwargs)
            streams.append(stream)
            return stream

        with patch("mosidi_importservice.staging.os.fdopen", side_effect=capture):
            records = iter_stage_records(self.target, self.guard)
            self.assertEqual(next(records).key, "a")
            self.assertFalse(streams[0].closed)
            records.close()
            self.assertTrue(streams[0].closed)

    def test_path_identity_ignores_platform_specific_change_time(self) -> None:
        opened = SimpleNamespace(st_mode=stat.S_IFREG, st_dev=12, st_ino=34, st_ctime_ns=1)
        same = SimpleNamespace(st_mode=stat.S_IFREG, st_dev=12, st_ino=34, st_ctime_ns=2)
        other = SimpleNamespace(st_mode=stat.S_IFREG, st_dev=12, st_ino=35, st_ctime_ns=1)
        with patch.object(Path, "lstat", return_value=same):
            _require_same_regular_path(self.target, opened)
        with patch.object(Path, "lstat", return_value=other):
            with self.assertRaisesRegex(StageError, "path changed"):
                _require_same_regular_path(self.target, opened)

    def test_unmarked_crash_remnant_is_unusable(self) -> None:
        with gzip.open(self.target, "wb") as stream:
            stream.write(b'{"key":"a","value":{}}\n')
        with self.assertRaises(StageError):
            list(iter_stage_records(self.target, self.guard))

    def test_path_rules_are_platform_specific(self) -> None:
        self.assertTrue(_platform_path_allowed(PureWindowsPath("D:\\project\\stage.gz"), "nt"))
        self.assertTrue(_platform_path_allowed(PureWindowsPath("E:\\project\\stage.gz"), "nt"))
        self.assertFalse(_platform_path_allowed(PureWindowsPath("C:\\temp\\stage.gz"), "nt"))
        self.assertTrue(_platform_path_allowed(PurePosixPath("/var/lib/mosidi/stage.gz"), "posix"))
        self.assertFalse(_platform_path_allowed(PurePosixPath("relative/stage.gz"), "posix"))


if __name__ == "__main__":
    unittest.main()
