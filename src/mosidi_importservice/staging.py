"""Crash-safe, bounded-memory staging for complete source iterators.

Stages records as gzip-compressed JSON Lines at an explicit project path. A
separate ``.complete.json`` marker is written only after the input iterator ends
normally, the gzip file closes, its hash is calculated, and the payload is read
back through gzip/JSON validation. Files without a valid marker are unusable.

On Windows, destinations must be on D:/E:. Linux/Unix accepts an explicit
absolute project-work path. This module never chooses a temporary directory.
Rows are streamed and no complete list is retained in memory.
"""
from __future__ import annotations

from collections.abc import Callable, Generator, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
from typing import Any

from .engine import Record


class StageError(RuntimeError):
    """A staged source is incomplete, invalid, or could not be safely stored."""


_FORMAT = "mosidi-jsonl-gzip-stage-v1"
_WFS_PROVENANCE_FORMAT = "mosidi-jsonl-gzip-stage-v2-wfs-provenance"
_COPY_SIZE = 1024 * 1024
_DEFAULT_GUARD_RECORDS = 500
_DEFAULT_GUARD_BYTES = 64 * 1024 * 1024
_DEFAULT_MAX_RECORD_BYTES = 16 * 1024 * 1024
_WFS_EXCEPTION_KEY = "wfs_metadata_exceptions"


def _validated_wfs_exceptions(value: Any) -> list[dict[str, Any]]:
    """Accept only the narrowly documented Brandenburg WFS metadata exception."""
    if not isinstance(value, list) or not 1 <= len(value) <= 5000 or any(not isinstance(item, dict) for item in value):
        raise StageError("Completion marker has invalid WFS exception provenance")
    expected_keys = {"code", "format", "endpoint", "type_name", "field", "reported", "parsed", "policy", "occurrences"}
    validated = []
    seen_page_sizes = set()
    for item in value:
        if (set(item) != expected_keys or item.get("code") != "known_wfs_feature_number_returned_mismatch" or
                item.get("format") != "GML" or item.get("endpoint") != "https://isk.geobasis-bb.de/ows/vg_wfs" or
                item.get("type_name") != "app:gem" or item.get("field") != "numberReturned" or
                item.get("reported") != 0 or isinstance(item.get("reported"), bool) or
                isinstance(item.get("parsed"), bool) or not isinstance(item.get("parsed"), int) or
                not 0 < item["parsed"] <= 5000 or item.get("policy") != "explicit_known_brandenburg_app_gem_zero" or
                isinstance(item.get("occurrences"), bool) or not isinstance(item.get("occurrences"), int) or
                not 1 <= item["occurrences"] <= 1_000_000 or item["parsed"] in seen_page_sizes):
            raise StageError("Completion marker has invalid WFS exception provenance")
        seen_page_sizes.add(item["parsed"])
        validated.append(dict(item))
    return validated


def _bounded_wfs_exceptions(value: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Consume at most one more than the maximum number of provenance entries."""
    if isinstance(value, (str, bytes, Mapping)):
        raise StageError("WFS exception provenance must be an explicit sequence")
    try:
        entries = list(islice(iter(value), 5001))
    except Exception:
        raise StageError("WFS exception provenance must be an explicit sequence") from None
    if len(entries) > 5000:
        raise StageError("WFS exception provenance exceeds the entry limit")
    return _validated_wfs_exceptions(entries) if entries else []


@dataclass(frozen=True)
class StageResult:
    destination: Path
    marker: Path
    records: int
    compressed_bytes: int
    sha256: str


def _marker_path(destination: Path) -> Path:
    return destination.with_name(destination.name + ".complete.json")


def _platform_path_allowed(path: Any, platform_name: str) -> bool:
    if platform_name == "nt":
        return path.drive.upper() in {"D:", "E:"}
    return path.is_absolute()


def _destination(path: Path) -> Path:
    try:
        target = Path(path)
        if not target.is_absolute() or not target.name or not target.parent.is_dir():
            raise StageError("Stage destination must be an absolute path in an existing project directory")
        parent = target.parent.resolve(strict=True)
        resolved = parent / target.name
        if not _platform_path_allowed(resolved, os.name):
            raise StageError("Stage destination must use an allowed project-work path")
        return resolved
    except StageError:
        raise
    except Exception:
        raise StageError("Stage destination is invalid") from None


def _guard(guard: Callable[[], None]) -> None:
    guard()


def _record_json(record: Record, max_record_bytes: int) -> bytes:
    if not isinstance(record, Record):
        raise StageError("Source iterator yielded an invalid record")
    if not isinstance(record.key, str) or not record.key.strip() or not isinstance(record.value, Mapping):
        raise StageError("Source iterator yielded an invalid record")
    try:
        line = json.dumps(
            {"key": record.key, "value": dict(record.value)},
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8") + b"\n"
    except Exception:
        raise StageError("Source record is not valid JSON data") from None
    if len(line) > max_record_bytes:
        raise StageError("Source record exceeds the configured staging limit")
    return line


def _decode_line(line: bytes, max_record_bytes: int) -> Record:
    if not line or len(line) > max_record_bytes or not line.endswith(b"\n"):
        raise StageError("Staged record is incomplete or exceeds its limit")
    try:
        value = json.loads(line)
    except Exception:
        raise StageError("Staged JSON Lines data is malformed") from None
    if (not isinstance(value, dict) or set(value) != {"key", "value"} or
            not isinstance(value["key"], str) or not value["key"].strip() or
            not isinstance(value["value"], dict)):
        raise StageError("Staged JSON Lines record has an invalid shape")
    return Record(value["key"], value["value"])


def _wfs_provenance_line(exceptions: list[dict[str, Any]], max_record_bytes: int) -> bytes:
    """Bind exception provenance into the hashed payload, before any records."""
    encoded = (json.dumps({_WFS_EXCEPTION_KEY: exceptions}, ensure_ascii=False,
                          allow_nan=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    if len(encoded) > max_record_bytes:
        raise StageError("WFS provenance exceeds the configured staging limit")
    return encoded


def _check_wfs_provenance_line(line: bytes, exceptions: list[dict[str, Any]], max_record_bytes: int) -> None:
    if line != _wfs_provenance_line(exceptions, max_record_bytes):
        raise StageError("Stage payload does not match its WFS exception provenance")


def _sha256_file(path: Path, guard: Callable[[], None]) -> tuple[str, int]:
    _guard(guard)
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while True:
            block = stream.read(_COPY_SIZE)
            if not block:
                break
            digest.update(block)
            size += len(block)
            _guard(guard)
    return digest.hexdigest(), size


def _sha256_stream(stream: Any, guard: Callable[[], None]) -> tuple[str, int]:
    """Hash the already-open stage descriptor without reopening its path."""
    _guard(guard)
    stream.seek(0)
    digest = hashlib.sha256()
    size = 0
    while True:
        block = stream.read(_COPY_SIZE)
        if not block:
            break
        digest.update(block)
        size += len(block)
        _guard(guard)
    return digest.hexdigest(), size


def _file_signature(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (info.st_dev, info.st_ino, info.st_size,
            getattr(info, "st_mtime_ns", int(info.st_mtime * 1_000_000_000)),
            getattr(info, "st_ctime_ns", int(info.st_ctime * 1_000_000_000)))


def _require_same_regular_path(path: Path, opened_info: os.stat_result) -> None:
    try:
        path_info = path.lstat()
    except OSError:
        raise StageError("Stage path changed while it was being read") from None
    # Windows may expose different change-time values through fstat() and
    # lstat() for the same file. Compare object identity here; compare the
    # descriptor's own complete signature before/after the read separately.
    if (not stat.S_ISREG(path_info.st_mode) or not opened_info.st_ino or not path_info.st_ino or
            (path_info.st_dev, path_info.st_ino) != (opened_info.st_dev, opened_info.st_ino)):
        raise StageError("Stage path changed while it was being read")


def _validate_payload(
    path: Path,
    expected_records: int,
    max_record_bytes: int,
    guard: Callable[[], None],
    wfs_exceptions: list[dict[str, Any]] | None = None,
) -> None:
    _guard(guard)
    count = 0
    with gzip.open(path, "rb") as stream:
        if wfs_exceptions is not None:
            _check_wfs_provenance_line(stream.readline(max_record_bytes + 1), wfs_exceptions, max_record_bytes)
        while True:
            line = stream.readline(max_record_bytes + 1)
            if not line:
                break
            _decode_line(line, max_record_bytes)
            count += 1
            if count % _DEFAULT_GUARD_RECORDS == 0:
                _guard(guard)
    # gzip validates its trailer CRC and size when EOF is reached.
    if count != expected_records:
        raise StageError("Staged record count does not match its completion metadata")


def _validate_payload_stream(
    stream: Any,
    expected_records: int,
    max_record_bytes: int,
    guard: Callable[[], None],
    wfs_exceptions: list[dict[str, Any]] | None = None,
) -> None:
    """Validate gzip/JSONL using the caller's already-open stage descriptor."""
    _guard(guard)
    stream.seek(0)
    count = 0
    with gzip.GzipFile(fileobj=stream, mode="rb") as payload:
        if wfs_exceptions is not None:
            _check_wfs_provenance_line(
                payload.readline(max_record_bytes + 1), wfs_exceptions, max_record_bytes,
            )
        while True:
            line = payload.readline(max_record_bytes + 1)
            if not line:
                break
            _decode_line(line, max_record_bytes)
            count += 1
            if count % _DEFAULT_GUARD_RECORDS == 0:
                _guard(guard)
    if count != expected_records:
        raise StageError("Staged record count does not match its completion metadata")


def stage_records(
    records: Iterable[Record],
    destination: Path,
    guard: Callable[[], None],
    *,
    finalize: Callable[[], None],
    allow_empty: bool = False,
    guard_every_records: int = _DEFAULT_GUARD_RECORDS,
    guard_every_bytes: int = _DEFAULT_GUARD_BYTES,
    max_record_bytes: int = _DEFAULT_MAX_RECORD_BYTES,
    wfs_metadata_exceptions: Iterable[Mapping[str, Any]] = (),
) -> StageResult:
    """Write and verify a new staged stream; never replace an existing path.

    The completion marker is the only indication that this stage may be read.
    The caller must stage records away from live destination data and must not
    commit a database change until the source iterator and this function both
    complete normally. ``finalize`` runs after payload integrity checks and
    before the final data path or complete marker is published. If it fails,
    owned stage files are removed and its original exception propagates.
    ``guard`` is called before writing and at bounded
    record/byte intervals; it should raise when the required disk-space reserve
    is no longer available.
    """
    target = _destination(destination)
    if not callable(guard):
        raise StageError("A staging guard callback is required")
    if not callable(finalize):
        raise StageError("A finalization callback is required")
    if isinstance(guard_every_records, bool) or not isinstance(guard_every_records, int) or guard_every_records < 1:
        raise StageError("guard_every_records must be a positive integer")
    if isinstance(guard_every_bytes, bool) or not isinstance(guard_every_bytes, int) or guard_every_bytes < 1:
        raise StageError("guard_every_bytes must be a positive integer")
    if isinstance(max_record_bytes, bool) or not isinstance(max_record_bytes, int) or max_record_bytes < 1:
        raise StageError("max_record_bytes must be a positive integer")
    exceptions = _bounded_wfs_exceptions(wfs_metadata_exceptions)
    provenance_line = _wfs_provenance_line(exceptions, max_record_bytes) if exceptions else None
    marker = _marker_path(target)
    if target.exists() or marker.exists():
        raise StageError("Stage destination or completion marker already exists")

    owns_data = False
    owns_temp = False
    owns_marker = False
    complete = False
    count = 0
    uncompressed_since_guard = 0
    temporary: Path | None = None
    try:
        _guard(guard)
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".partial", dir=target.parent,
        )
        temporary = Path(temporary_name)
        owns_temp = True
        with os.fdopen(fd, "wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", filename="", mtime=0, compresslevel=6) as compressed:
                if provenance_line is not None:
                    compressed.write(provenance_line)
                for record in records:
                    if count % guard_every_records == 0 or uncompressed_since_guard >= guard_every_bytes:
                        _guard(guard)
                        uncompressed_since_guard = 0
                    line = _record_json(record, max_record_bytes)
                    compressed.write(line)
                    count += 1
                    uncompressed_since_guard += len(line)
            raw.flush()
            os.fsync(raw.fileno())

        if count == 0 and not allow_empty:
            raise StageError("Empty source rejected; existing data must be preserved")
        digest, compressed_bytes = _sha256_file(temporary, guard)
        _validate_payload(temporary, count, max_record_bytes, guard, exceptions or None)
        _guard(guard)
        result = StageResult(target, marker, count, compressed_bytes, digest)
        finalize()
        # Same-directory publication refuses existing targets on both hosts.
        if os.name == "nt":
            os.rename(temporary, target)
            owns_data = True
            owns_temp = False
        else:
            os.link(temporary, target)
            owns_data = True
            temporary.unlink()
            owns_temp = False

        marker_data = {
            "format": _WFS_PROVENANCE_FORMAT if exceptions else _FORMAT,
            "complete": True,
            "records": count,
            "compressed_bytes": compressed_bytes,
            "sha256": digest,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        }
        if exceptions:
            marker_data[_WFS_EXCEPTION_KEY] = exceptions
        encoded = (json.dumps(marker_data, ensure_ascii=False, allow_nan=False, sort_keys=True) + "\n").encode("utf-8")
        with marker.open("xb") as stream:
            owns_marker = True
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        complete = True
        return result
    finally:
        if not complete:
            primary_error = sys.exc_info()[1]
            for owned_path, owned in ((marker, owns_marker), (target, owns_data), (temporary, owns_temp)):
                if owned:
                    try:
                        assert owned_path is not None
                        owned_path.unlink(missing_ok=True)
                    except OSError:
                        if primary_error is not None and hasattr(primary_error, "add_note"):
                            primary_error.add_note("An incomplete stage file could not be removed; no valid completion marker is available.")
                        elif primary_error is None:
                            raise StageError("Incomplete stage cleanup failed") from None


def iter_stage_records(
    destination: Path,
    guard: Callable[[], None],
    *,
    max_record_bytes: int = _DEFAULT_MAX_RECORD_BYTES,
    allow_wfs_metadata_exceptions: bool = False,
    expected_wfs_metadata_exceptions: Iterable[Mapping[str, Any]] | None = None,
) -> Generator[Record, None, StageResult]:
    """Verify a completed stage, then stream records from it.

    It performs a bounded hash and gzip/JSONL pass before yielding any records.
    Callers should still use a rollback-capable target transaction and commit
    only after this iterator ends normally, so a read failure cannot partially
    change destination data.
    """
    target = _destination(destination)
    marker = _marker_path(target)
    if not callable(guard):
        raise StageError("A staging guard callback is required")
    if not isinstance(allow_wfs_metadata_exceptions, bool):
        raise StageError("WFS exception reader opt-in must be a boolean")
    expected = (None if expected_wfs_metadata_exceptions is None else
                _bounded_wfs_exceptions(expected_wfs_metadata_exceptions))
    try:
        _guard(guard)
        try:
            marker_bytes = marker.read_bytes()
            metadata = json.loads(marker_bytes.decode("utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            raise StageError("Stage has no readable completion marker") from None
        if (not isinstance(metadata, dict) or metadata.get("format") not in (_FORMAT, _WFS_PROVENANCE_FORMAT) or
                metadata.get("complete") is not True):
            raise StageError("Stage has no valid completion marker")
        has_wfs_provenance = metadata["format"] == _WFS_PROVENANCE_FORMAT
        if has_wfs_provenance:
            if _WFS_EXCEPTION_KEY not in metadata:
                raise StageError("Stage WFS exception provenance is missing")
            validated = _validated_wfs_exceptions(metadata[_WFS_EXCEPTION_KEY])
            if not allow_wfs_metadata_exceptions or expected != validated:
                raise StageError("Stage has WFS exception provenance without an exact authorized reader")
        elif _WFS_EXCEPTION_KEY in metadata:
            raise StageError("Stage has unbound WFS exception provenance")
        elif expected:
            raise StageError("Stage WFS exception provenance is missing")
        expected_records = metadata.get("records")
        if isinstance(expected_records, bool) or not isinstance(expected_records, int) or expected_records < 0:
            raise StageError("Completion marker has an invalid record count")
        try:
            flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
            descriptor = os.open(target, flags)
        except OSError:
            raise StageError("Stage file is unavailable or unsafe") from None
        with os.fdopen(descriptor, "rb") as file_stream:
            opened_info = os.fstat(file_stream.fileno())
            if not stat.S_ISREG(opened_info.st_mode):
                raise StageError("Stage file is not a regular file")
            _require_same_regular_path(target, opened_info)
            digest, compressed_bytes = _sha256_stream(file_stream, guard)
            if digest != metadata.get("sha256") or compressed_bytes != metadata.get("compressed_bytes"):
                raise StageError("Stage file does not match its completion marker")
            _validate_payload_stream(
                file_stream, expected_records, max_record_bytes, guard,
                validated if has_wfs_provenance else None,
            )

            count = 0
            file_stream.seek(0)
            with gzip.GzipFile(fileobj=file_stream, mode="rb") as payload:
                if has_wfs_provenance:
                    _check_wfs_provenance_line(
                        payload.readline(max_record_bytes + 1), validated, max_record_bytes,
                    )
                while True:
                    line = payload.readline(max_record_bytes + 1)
                    if not line:
                        break
                    row = _decode_line(line, max_record_bytes)
                    count += 1
                    yield row
                    if count % _DEFAULT_GUARD_RECORDS == 0:
                        _guard(guard)
            if count != expected_records:
                raise StageError("Stage changed while it was being read")
            final_digest, final_size = _sha256_stream(file_stream, guard)
            final_info = os.fstat(file_stream.fileno())
            _require_same_regular_path(target, final_info)
            if (_file_signature(final_info) != _file_signature(opened_info) or
                    final_digest != digest or final_size != compressed_bytes):
                raise StageError("Stage changed while it was being read")
        try:
            final_marker_bytes = marker.read_bytes()
        except OSError:
            raise StageError("Stage completion marker changed while it was being read") from None
        if final_marker_bytes != marker_bytes:
            raise StageError("Stage completion marker changed while it was being read")
        # Return evidence only after the stage and marker have passed all final
        # checks. Ordinary iterator consumers may safely ignore the return value.
        return StageResult(target, marker, count, compressed_bytes, digest)
    except StageError:
        raise
