"""Stream one exact CSV member from a local ZIP/ZIP64 Deflate64 archive.

The iterator validates the ZIP member's compressed stream, declared sizes and
CRC before it ends normally. Rows may be yielded before that final validation;
consumers MUST stage them and must not modify destination data until iteration
completes without an exception. Closing the iterator early means the import is
incomplete and must be discarded. No archive member is extracted to disk.

Deflate64 decoding uses the optional ``inflate64`` package (LGPL-2.1-or-later).
"""
from __future__ import annotations

import codecs
import csv
import io
import os
from pathlib import Path
import struct
from collections.abc import Iterator, Mapping
from typing import Any
import zipfile
import zlib


class CSVStreamError(RuntimeError):
    """A local CSV archive was invalid, incomplete, or could not be read."""


_LOCAL_HEADER = struct.Struct("<IHHHHHIIIHH")
_LOCAL_SIGNATURE = 0x04034B50
_DEFLATE64 = 9
_UTF8_FLAG = 0x0800
_ENCRYPTED_FLAGS = 0x0001 | 0x0040 | 0x2000
_DATA_DESCRIPTOR_FLAG = 0x0008
_ZIP64_SENTINEL = 0xFFFFFFFF
_COMPRESSED_CHUNK = 1024
_ARCHIVE_FSTAT_INTERVAL = 8 * 1024 * 1024
_READ_BUFFER = 64 * 1024


def _configuration(config: Mapping[str, Any]) -> tuple[
    Path, str, str, str, tuple[str, ...], str, tuple[int, int, int, int, int] | None,
]:
    try:
        path = Path(os.fspath(config["path"]))
        member = config["zip_member"]
        encoding = config.get("encoding", "utf-8")
        delimiter = config.get("delimiter", ",")
        required = config.get("required_columns", ())
        archive_encoding = config.get("archive_encoding", "cp437")
        expected_file_signature = config.get("expected_file_signature")
    except (AttributeError, KeyError, TypeError, ValueError):
        raise CSVStreamError("Invalid local CSV archive configuration") from None

    if not isinstance(member, str) or not member or "\x00" in member:
        raise CSVStreamError("zip_member must be an exact member name")
    for codec in (encoding, archive_encoding):
        if not isinstance(codec, str) or not codec:
            raise CSVStreamError("Encoding must be a non-empty codec name")
        try:
            codecs.lookup(codec)
        except LookupError:
            raise CSVStreamError("Unknown encoding") from None
    if not isinstance(delimiter, str) or len(delimiter) != 1 or delimiter in "\r\n\x00":
        raise CSVStreamError("CSV delimiter must be one non-newline character")
    if isinstance(required, (str, bytes)) or not isinstance(required, (list, tuple, set, frozenset)):
        raise CSVStreamError("required_columns must be a sequence of column names")
    if any(not isinstance(name, str) or not name for name in required) or len(set(required)) != len(required):
        raise CSVStreamError("required_columns must contain unique non-empty names")
    if expected_file_signature is not None:
        if (isinstance(expected_file_signature, (str, bytes)) or
                not isinstance(expected_file_signature, (tuple, list)) or
                len(expected_file_signature) != 5 or
                any(isinstance(value, bool) or not isinstance(value, int) or value < 0
                    for value in expected_file_signature)):
            raise CSVStreamError("expected_file_signature must contain five non-negative integers")
        expected_file_signature = tuple(expected_file_signature)
    return path, member, encoding, delimiter, tuple(required), archive_encoding, expected_file_signature


def _stat_signature(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _path_signature(path: Path) -> tuple[int, int, int, int, int]:
    try:
        return _stat_signature(path.stat())
    except Exception:
        raise CSVStreamError("ZIP archive path changed or became unavailable") from None


def _same_file_identity(left: tuple[int, int, int, int, int],
                        right: tuple[int, int, int, int, int]) -> bool:
    # Windows path.stat() and fstat() expose different ctime semantics. Compare
    # their shared identity fields; each interface's full signature is checked
    # against itself before and after the read.
    return left[:4] == right[:4]


def _assert_expected_descriptor(stream: io.BufferedIOBase,
                                expected: tuple[int, int, int, int, int]) -> None:
    try:
        actual = _stat_signature(os.fstat(stream.fileno()))
    except Exception:
        raise CSVStreamError("ZIP archive handle became unavailable") from None
    if actual != expected:
        raise CSVStreamError("Opened ZIP archive does not match the expected file signature")


def _open_file(path: Path):
    return path.open("rb")


def _open_archive(stream: io.BufferedIOBase, archive_encoding: str) -> zipfile.ZipFile:
    # ZipFile handles ZIP64 EOCD records and per-member ZIP64 extra fields.
    try:
        return zipfile.ZipFile(stream, mode="r", metadata_encoding=archive_encoding)
    except TypeError:
        # metadata_encoding was added in Python 3.11; older runtimes use ZIP's
        # standard CP437 fallback, which is also this API's default.
        if archive_encoding.lower().replace("-", "") not in {"cp437", "437"}:
            raise CSVStreamError("Configured ZIP filename encoding is unsupported by this Python runtime") from None
        return zipfile.ZipFile(stream, mode="r")


def _zip64_sizes(extra: bytes) -> tuple[int | None, int | None]:
    """Read the optional uncompressed/compressed sizes from local ZIP64 extra."""
    offset = 0
    while offset + 4 <= len(extra):
        kind, size = struct.unpack_from("<HH", extra, offset)
        offset += 4
        if offset + size > len(extra):
            raise CSVStreamError("ZIP local extra data is malformed")
        if kind == 0x0001:
            if size < 16:
                raise CSVStreamError("ZIP64 local sizes are incomplete")
            uncompressed, compressed = struct.unpack_from("<QQ", extra, offset)
            return uncompressed, compressed
        offset += size
    return None, None


def _member_data_offset(
    stream: io.BufferedIOBase,
    info: zipfile.ZipInfo,
    expected_name: str,
    archive_encoding: str,
    data_boundary: int,
) -> tuple[int, bool]:
    if info.header_offset < 0:
        raise CSVStreamError("ZIP member offset is invalid")
    stream.seek(info.header_offset)
    header = stream.read(_LOCAL_HEADER.size)
    if len(header) != _LOCAL_HEADER.size:
        raise CSVStreamError("ZIP local header is incomplete")
    (signature, _needed, flags, method, _time, _date, local_crc,
     local_compressed, local_uncompressed, name_length, extra_length) = _LOCAL_HEADER.unpack(header)
    if signature != _LOCAL_SIGNATURE or method != info.compress_type or flags != info.flag_bits:
        raise CSVStreamError("ZIP local header does not match its directory entry")
    raw_name = stream.read(name_length)
    extra = stream.read(extra_length)
    if len(raw_name) != name_length or len(extra) != extra_length:
        raise CSVStreamError("ZIP local header is incomplete")
    name_encoding = "utf-8" if flags & _UTF8_FLAG else archive_encoding
    try:
        local_name = raw_name.decode(name_encoding, errors="strict")
    except UnicodeError:
        raise CSVStreamError("ZIP local member name is malformed") from None
    if local_name != expected_name or info.filename != expected_name:
        raise CSVStreamError("ZIP local member name does not match configuration")

    if not flags & _DATA_DESCRIPTOR_FLAG:
        zip64_uncompressed, zip64_compressed = _zip64_sizes(extra)
        uncompressed = zip64_uncompressed if local_uncompressed == _ZIP64_SENTINEL else local_uncompressed
        compressed = zip64_compressed if local_compressed == _ZIP64_SENTINEL else local_compressed
        if uncompressed != info.file_size or compressed != info.compress_size or local_crc != info.CRC:
            raise CSVStreamError("ZIP local sizes or checksum do not match the directory entry")
    elif local_crc not in (0, info.CRC):
        raise CSVStreamError("ZIP local checksum does not match the directory entry")

    data_offset = info.header_offset + _LOCAL_HEADER.size + name_length + extra_length
    if data_offset + info.compress_size > data_boundary:
        raise CSVStreamError("ZIP member data is incomplete")
    stream.seek(data_offset)
    return data_offset, local_compressed == _ZIP64_SENTINEL or local_uncompressed == _ZIP64_SENTINEL


def _verify_data_descriptor(
    stream: io.BufferedIOBase,
    info: zipfile.ZipInfo,
    zip64_sizes: bool,
) -> None:
    if not info.flag_bits & _DATA_DESCRIPTOR_FLAG:
        return
    width = 8 if zip64_sizes or info.file_size > _ZIP64_SENTINEL or info.compress_size > _ZIP64_SENTINEL else 4
    size_format = "Q" if width == 8 else "I"
    raw = stream.read(24)
    candidates = [raw]
    if len(raw) >= 4 and raw[:4] == b"PK\x07\x08":
        candidates.insert(0, raw[4:])
    descriptor_size = 4 + width * 2
    for candidate in candidates:
        if len(candidate) < descriptor_size:
            continue
        crc, compressed, uncompressed = struct.unpack_from(f"<I{size_format}{size_format}", candidate)
        if (crc, compressed, uncompressed) == (info.CRC, info.compress_size, info.file_size):
            return
    raise CSVStreamError("ZIP data descriptor does not match its directory entry")


class _Deflate64Reader(io.RawIOBase):
    """Bounded-input Deflate64 decoder with size and CRC verification."""

    def __init__(self, source: io.BufferedIOBase, compressed_size: int, uncompressed_size: int, crc: int,
                 archive_guard=None):
        super().__init__()
        try:
            from inflate64 import Inflater
        except ImportError:
            raise CSVStreamError("Deflate64 decoder dependency is unavailable") from None
        self._source = source
        self._remaining = compressed_size
        self._expected_size = uncompressed_size
        self._expected_crc = crc
        self._decoder = Inflater()
        self._pending = memoryview(b"")
        self._pending_offset = 0
        self._size = 0
        self._crc = 0
        self._archive_guard = archive_guard
        self._archive_guard_bytes = 0
        self.verified = False

    def readable(self) -> bool:
        return True

    def _next_output(self) -> bool:
        if (self._archive_guard is not None and
                self._archive_guard_bytes >= _ARCHIVE_FSTAT_INTERVAL):
            self._archive_guard()
            self._archive_guard_bytes = 0
        if self._remaining:
            # Feed the final bounded suffix one byte at a time. The decoder
            # exposes EOF but not unused input; this lets us reject full bytes
            # trailing after the Deflate64 end marker without slowing the main
            # stream to one-byte reads.
            chunk_size = 1 if self._remaining <= _COMPRESSED_CHUNK else _COMPRESSED_CHUNK
            compressed = self._source.read(min(chunk_size, self._remaining))
            if not compressed:
                raise CSVStreamError("ZIP compressed member is incomplete")
            self._archive_guard_bytes += len(compressed)
            if (self._archive_guard is not None and
                    self._archive_guard_bytes >= _ARCHIVE_FSTAT_INTERVAL):
                self._archive_guard()
                self._archive_guard_bytes = 0
            self._remaining -= len(compressed)
            try:
                decoded = self._decoder.inflate(compressed)
            except Exception:
                raise CSVStreamError("Deflate64 member is invalid or incomplete") from None
            if len(decoded) > self._expected_size - self._size:
                raise CSVStreamError("ZIP member exceeds its declared uncompressed size")
            self._size += len(decoded)
            self._crc = zlib.crc32(decoded, self._crc)
            self._pending = memoryview(decoded)
            self._pending_offset = 0
            if self._decoder.eof and self._remaining:
                raise CSVStreamError("ZIP member has unexpected compressed data")
            # The decoder may consume input without producing output yet.
            # Continue reading rather than presenting a false EOF to the CSV
            # layer; the next call either yields data or validates completion.
            return True

        if self._archive_guard is not None:
            self._archive_guard()
            self._archive_guard_bytes = 0
        if not self._decoder.eof:
            raise CSVStreamError("Deflate64 member ended before its end marker")
        if self._size != self._expected_size or self._crc & 0xFFFFFFFF != self._expected_crc:
            raise CSVStreamError("ZIP member size or CRC does not match its directory entry")
        self.verified = True
        return False

    def readinto(self, buffer) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed CSV stream")
        view = memoryview(buffer).cast("B")
        written = 0
        while written < len(view):
            available = len(self._pending) - self._pending_offset
            if available:
                count = min(available, len(view) - written)
                view[written:written + count] = self._pending[self._pending_offset:self._pending_offset + count]
                written += count
                self._pending_offset += count
                if written == len(view):
                    break
                continue
            if not self._next_output():
                break
        return written


def iter_csv_member(config: Mapping[str, Any]) -> Iterator[dict[str, str]]:
    """Yield validated CSV rows from one exact local ZIP/ZIP64 Deflate64 member.

    Required config: ``path``, ``zip_member``. Optional: ``encoding`` (UTF-8),
    ``delimiter`` (comma), ``required_columns`` (empty sequence), and
    ``archive_encoding`` (CP437 for legacy ZIP names). Exact-name duplicates,
    encryption and compression methods other than Deflate64 are rejected.

    Rows can be observed before end-of-stream verification. Buffer or stage all
    rows away from live destination data, iterate to normal completion, and only
    then make the staged result eligible for commit. On parse, truncation, CRC,
    size or cancellation errors, discard the stage. The generator owns and closes
    its file handles, including when its caller invokes ``close()`` early.
    """
    path, member, encoding, delimiter, required, archive_encoding, expected_file_signature = _configuration(config)
    try:
        with _open_file(path) as stream:
            initial_stat = os.fstat(stream.fileno())
            initial_signature = _stat_signature(initial_stat)
            initial_path_signature = None
            if expected_file_signature is not None:
                _assert_expected_descriptor(stream, expected_file_signature)
                initial_path_signature = _path_signature(path)
                if not _same_file_identity(initial_path_signature, expected_file_signature):
                    raise CSVStreamError("ZIP archive path does not match the expected file signature")

            def archive_guard() -> None:
                if expected_file_signature is not None:
                    _assert_expected_descriptor(stream, expected_file_signature)

            with _open_archive(stream, archive_encoding) as archive:
                matches = [info for info in archive.infolist() if info.filename == member]
                if len(matches) != 1:
                    raise CSVStreamError("Configured ZIP member is missing or ambiguous")
                info = matches[0]
                if (info.is_dir() or info.compress_type != _DEFLATE64 or
                        info.flag_bits & _ENCRYPTED_FLAGS or info.volume != 0 or
                        info.file_size < 0 or info.compress_size <= 0):
                    raise CSVStreamError("Configured ZIP member is not a supported Deflate64 file")
                data_offset, zip64_sizes = _member_data_offset(
                    stream, info, member, archive_encoding, archive.start_dir,
                )
                raw = _Deflate64Reader(
                    stream, info.compress_size, info.file_size, info.CRC,
                    archive_guard if expected_file_signature is not None else None,
                )
                with io.BufferedReader(raw, buffer_size=_READ_BUFFER) as buffered:
                    with io.TextIOWrapper(buffered, encoding=encoding, errors="strict", newline="") as text:
                        reader = csv.DictReader(text, delimiter=delimiter, strict=True)
                        headers = reader.fieldnames
                        if not headers:
                            raise CSVStreamError("CSV member has no header row")
                        if any(name is None or name == "" for name in headers) or len(headers) != len(set(headers)):
                            raise CSVStreamError("CSV header contains an empty or duplicate column")
                        if set(required).difference(headers):
                            raise CSVStreamError("CSV member is missing required columns")
                        for row in reader:
                            if None in row or any(value is None for value in row.values()):
                                raise CSVStreamError(f"CSV row {reader.line_num} has a missing or extra field")
                            yield row
                if not raw.verified:
                    raise CSVStreamError("CSV member was not read to verified completion")
                stream.seek(data_offset + info.compress_size)
                _verify_data_descriptor(stream, info, zip64_sizes)
            final_stat = os.fstat(stream.fileno())
            final_signature = _stat_signature(final_stat)
            if expected_file_signature is not None:
                final_path_signature = _path_signature(path)
                if (final_signature != expected_file_signature or initial_path_signature is None or
                        final_path_signature != initial_path_signature or
                        not _same_file_identity(final_path_signature, expected_file_signature)):
                    raise CSVStreamError("ZIP archive or path changed while it was being read")
            elif (initial_stat.st_size, initial_stat.st_mtime_ns) != (final_stat.st_size, final_stat.st_mtime_ns):
                raise CSVStreamError("ZIP archive changed while it was being read")
    except CSVStreamError:
        raise
    except Exception:
        raise CSVStreamError("Local ZIP/CSV source is invalid or incomplete") from None
