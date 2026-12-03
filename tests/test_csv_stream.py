from __future__ import annotations

import os
from pathlib import Path
import struct
import tempfile
import unittest
from unittest import mock
import zlib

from inflate64 import Deflater

from mosidi_importservice.sources import csv_stream
from mosidi_importservice.sources.csv_stream import CSVStreamError, iter_csv_member


MEMBER = "inkar_2025.csv"


def _write_zip64(
    path: Path,
    payload: bytes,
    *,
    bad_crc: bool = False,
    truncated: bool = False,
    data_descriptor: bool = False,
) -> None:
    """Build a tiny ZIP64 archive whose member uses Deflate64 (method 9)."""
    compressor = Deflater()
    compressed = compressor.deflate(payload[: max(1, len(payload) // 2)])
    compressed += compressor.deflate(payload[max(1, len(payload) // 2):])
    compressed += compressor.flush()
    if truncated:
        compressed = compressed[:-1]
    checksum = zlib.crc32(payload) & 0xFFFFFFFF
    if bad_crc:
        checksum ^= 1

    name = MEMBER.encode("utf-8")
    local_offset = 0
    local_extra = struct.pack(
        "<HHQQ", 0x0001, 16,
        0 if data_descriptor else len(payload),
        0 if data_descriptor else len(compressed),
    )
    local = struct.pack(
        "<IHHHHHIIIHH", 0x04034B50, 45, 0x0008 if data_descriptor else 0, 9,
        0, 0, 0 if data_descriptor else checksum,
        0xFFFFFFFF, 0xFFFFFFFF, len(name), len(local_extra),
    ) + name + local_extra
    data_offset = len(local)
    descriptor = struct.pack("<IQQ", checksum, len(compressed), len(payload)) if data_descriptor else b""
    central_offset = data_offset + len(compressed) + len(descriptor)
    central_extra_body = struct.pack("<QQQ", len(payload), len(compressed), local_offset)
    central_extra = struct.pack("<HH", 0x0001, len(central_extra_body)) + central_extra_body
    central = struct.pack(
        "<IHHHHHHIIIHHHHHII", 0x02014B50, 45, 45,
        0x0008 if data_descriptor else 0, 9, 0, 0,
        checksum, 0xFFFFFFFF, 0xFFFFFFFF, len(name), len(central_extra), 0,
        0, 0, 0, 0xFFFFFFFF,
    ) + name + central_extra
    central_size = len(central)
    zip64_eocd_offset = central_offset + central_size
    zip64_eocd = struct.pack(
        "<IQHHIIQQQQ", 0x06064B50, 44, 45, 45, 0, 0, 1, 1,
        central_size, central_offset,
    )
    locator = struct.pack("<IIQI", 0x07064B50, 0, zip64_eocd_offset, 1)
    eocd = struct.pack("<IHHHHIIH", 0x06054B50, 0, 0, 0xFFFF, 0xFFFF,
                       0xFFFFFFFF, 0xFFFFFFFF, 0)
    path.write_bytes(local + compressed + descriptor + central + zip64_eocd + locator + eocd)


class CSVStreamTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def _archive(
        self,
        *,
        bad_crc: bool = False,
        truncated: bool = False,
        payload: bytes | None = None,
        data_descriptor: bool = False,
    ) -> Path:
        path = self.root / "sample.zip"
        if payload is None:
            payload = b"id;value\n001;alpha\n002;beta\n"
        _write_zip64(path, payload, bad_crc=bad_crc, truncated=truncated,
                     data_descriptor=data_descriptor)
        return path

    def _config(self, path: Path) -> dict[str, object]:
        return {
            "path": path,
            "zip_member": MEMBER,
            "encoding": "utf-8",
            "delimiter": ";",
            "required_columns": ["id", "value"],
        }

    def test_streams_method9_zip64_member_row_by_row(self) -> None:
        rows = list(iter_csv_member(self._config(self._archive())))
        self.assertEqual(rows, [
            {"id": "001", "value": "alpha"},
            {"id": "002", "value": "beta"},
        ])

    def test_validates_zip64_data_descriptor(self) -> None:
        rows = list(iter_csv_member(self._config(self._archive(data_descriptor=True))))
        self.assertEqual(len(rows), 2)

    def test_crc_mismatch_fails_after_rows_but_before_normal_completion(self) -> None:
        payload = b"id;value\n" + b"001;alpha\n" * 20_000
        iterator = iter_csv_member(self._config(self._archive(bad_crc=True, payload=payload)))
        self.assertEqual(next(iterator)["id"], "001")
        with self.assertRaises(CSVStreamError):
            list(iterator)

    def test_truncated_deflate64_stream_is_not_a_successful_import(self) -> None:
        iterator = iter_csv_member(self._config(self._archive(truncated=True)))
        with self.assertRaises(CSVStreamError):
            list(iterator)

    def test_early_close_releases_archive_and_file(self) -> None:
        path = self._archive()
        real_open_file = csv_stream._open_file
        real_open_archive = csv_stream._open_archive
        handles: list[object] = []

        def tracked_file(target: Path):
            handle = real_open_file(target)
            handles.append(handle)
            return handle

        def tracked_archive(handle, archive_encoding: str):
            archive = real_open_archive(handle, archive_encoding)
            handles.append(archive)
            return archive

        with mock.patch.object(csv_stream, "_open_file", side_effect=tracked_file), \
             mock.patch.object(csv_stream, "_open_archive", side_effect=tracked_archive):
            iterator = iter_csv_member(self._config(path))
            self.assertEqual(next(iterator)["id"], "001")
            iterator.close()

        self.assertTrue(handles[0].closed)  # type: ignore[attr-defined]
        self.assertIsNone(handles[1].fp)  # type: ignore[attr-defined]

    def test_member_must_match_exact_name(self) -> None:
        config = self._config(self._archive())
        config["zip_member"] = "INKAR_2025.csv"
        with self.assertRaises(CSVStreamError):
            list(iter_csv_member(config))

    def test_expected_signature_rejects_different_file_returned_at_open(self) -> None:
        expected_path = self._archive(payload=b"id;value\n001;expected\n")
        swapped_path = self.root / "swapped.zip"
        _write_zip64(swapped_path, b"id;value\n001;swapped\n")
        with expected_path.open("rb") as stream:
            info = os.fstat(stream.fileno())
        config = self._config(expected_path)
        config["expected_file_signature"] = (
            info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
        )
        real_open = csv_stream._open_file

        # Model the pathname being replaced at the instant open() resolves it:
        # the caller receives a valid but different archive descriptor while the
        # configured pathname has already been restored to the expected file.
        with mock.patch.object(csv_stream, "_open_file",
                               side_effect=lambda _path: real_open(swapped_path)):
            rows = iter_csv_member(config)
            with self.assertRaises(CSVStreamError):
                next(rows)

    def test_expected_signature_rechecks_bound_path_after_read(self) -> None:
        path = self._archive(payload=b"id;value\n001;expected\n")
        with path.open("rb") as stream:
            info = os.fstat(stream.fileno())
        expected = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        config = self._config(path)
        config["expected_file_signature"] = expected
        initial_path_signature = csv_stream._path_signature(path)
        changed_path_signature = (initial_path_signature[0], initial_path_signature[1] + 1,
                                  *initial_path_signature[2:])
        with mock.patch.object(csv_stream, "_path_signature",
                               side_effect=(initial_path_signature, changed_path_signature)):
            with self.assertRaises(CSVStreamError):
                list(iter_csv_member(config))

    def test_required_columns_are_checked_before_yield(self) -> None:
        config = self._config(self._archive())
        config["required_columns"] = ["missing"]
        iterator = iter_csv_member(config)
        with self.assertRaises(CSVStreamError):
            next(iterator)


if __name__ == "__main__":
    unittest.main()
