"""Read a complete CSV source from a local file, HTTPS, or an exact ZIP member.

Configuration keys:
    ``path`` or ``url`` (exactly one); optional ``encoding`` (default ``utf-8``),
    ``delimiter`` (default ``,``), ``required_columns`` (default empty),
    ``zip_member`` (exact archive member name), ``max_bytes`` (default 8 MiB,
    hard ceiling 32 MiB), and ``timeout`` (HTTPS only, default 30 seconds).

Values in returned row dictionaries are the CSV parser's original strings.
No INKAR-specific metadata or spatial-reference interpretation is performed.
"""
from __future__ import annotations

import codecs
import csv
from io import BytesIO, StringIO
import os
from pathlib import Path
import re
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Mapping
from typing import Any


class CSVSourceError(RuntimeError):
    """A CSV source was invalid, incomplete, or could not be read safely."""


_DEFAULT_MAX_BYTES = 8 * 1024 * 1024
_HARD_MAX_BYTES = 32 * 1024 * 1024


def _config(config: Mapping[str, Any]) -> tuple[str, Any, str, str, tuple[str, ...], str | None, int, float]:
    try:
        path = config.get("path")
        url = config.get("url")
        if (path is None) == (url is None):
            raise CSVSourceError("Configure exactly one CSV source path or HTTPS URL")
        source_kind, source = ("url", url) if url is not None else ("path", path)
        encoding = config.get("encoding", "utf-8")
        delimiter = config.get("delimiter", ",")
        required = config.get("required_columns", ())
        member = config.get("zip_member")
        max_bytes = config.get("max_bytes", _DEFAULT_MAX_BYTES)
        timeout = config.get("timeout", 30.0)
    except (AttributeError, TypeError):
        raise CSVSourceError("Invalid CSV source configuration") from None

    if not isinstance(encoding, str) or not encoding:
        raise CSVSourceError("CSV encoding must be a non-empty codec name")
    try:
        codecs.lookup(encoding)
    except LookupError:
        raise CSVSourceError("Unknown CSV encoding") from None
    if not isinstance(delimiter, str) or len(delimiter) != 1 or delimiter in "\r\n\x00":
        raise CSVSourceError("CSV delimiter must be one non-newline character")
    if isinstance(required, (str, bytes)) or not isinstance(required, (list, tuple, set, frozenset)):
        raise CSVSourceError("required_columns must be a sequence of column names")
    if any(not isinstance(name, str) or not name for name in required) or len(set(required)) != len(required):
        raise CSVSourceError("required_columns must contain unique non-empty names")
    if member is not None and (not isinstance(member, str) or not member or "\x00" in member):
        raise CSVSourceError("zip_member must be an exact non-empty member name")
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or not 1 <= max_bytes <= _HARD_MAX_BYTES:
        raise CSVSourceError("max_bytes must be between 1 byte and 32 MiB")
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise CSVSourceError("timeout must be a positive number")
    return source_kind, source, encoding, delimiter, tuple(required), member, max_bytes, float(timeout)


def _read_source(kind: str, source: Any, limit: int, timeout: float) -> bytes:
    if kind == "path":
        try:
            with Path(os.fspath(source)).open("rb") as stream:
                before = os.fstat(stream.fileno()).st_size
                data = stream.read(limit + 1)
                after = os.fstat(stream.fileno()).st_size
        except (OSError, TypeError, ValueError):
            raise CSVSourceError("Local CSV source is unavailable") from None
        if len(data) > limit:
            raise CSVSourceError("CSV source exceeds max_bytes")
        if before != after or len(data) != after:
            raise CSVSourceError("Local CSV source changed or was read incompletely")
        return data

    if not isinstance(source, str):
        raise CSVSourceError("HTTPS URL must be a string")
    try:
        parsed = urllib.parse.urlsplit(source)
        if parsed.scheme.lower() != "https" or not parsed.hostname or parsed.username is not None or parsed.password is not None:
            raise CSVSourceError("CSV URL must use HTTPS and contain no embedded credentials")
        request = urllib.request.Request(source, headers={"Accept": "text/csv, application/zip"})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            if response.status != 200:
                raise CSVSourceError("HTTPS CSV source did not return status 200")
            final = urllib.parse.urlsplit(response.geturl())
            if final.scheme.lower() != "https":
                raise CSVSourceError("HTTPS CSV source redirected to a non-HTTPS URL")
            lengths = response.headers.get_all("Content-Length", [])
            declared: int | None = None
            if lengths:
                if any(not re.fullmatch(r"\d+", value.strip()) for value in lengths):
                    raise CSVSourceError("HTTPS source has an invalid Content-Length")
                parsed_lengths = {int(value.strip()) for value in lengths}
                if len(parsed_lengths) != 1:
                    raise CSVSourceError("HTTPS source has inconsistent Content-Length headers")
                declared = parsed_lengths.pop()
                if declared > limit:
                    raise CSVSourceError("HTTPS source exceeds max_bytes")
            data = response.read(limit + 1)
            if len(data) > limit:
                raise CSVSourceError("HTTPS source exceeds max_bytes")
            if declared is not None and len(data) != declared:
                raise CSVSourceError("HTTPS source length does not match Content-Length")
            return data
    except CSVSourceError:
        raise
    except Exception:
        # Do not include transport exception text: it may expose URL credentials.
        raise CSVSourceError("HTTPS CSV source is unreachable or incomplete") from None


def _zip_member(data: bytes, member: str | None, limit: int) -> bytes:
    looks_like_zip = data.startswith((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08"))
    if member is None:
        if looks_like_zip:
            raise CSVSourceError("ZIP source requires an exact zip_member")
        return data
    try:
        with zipfile.ZipFile(BytesIO(data)) as archive:
            matches = [item for item in archive.infolist() if item.filename == member]
            if len(matches) != 1:
                raise CSVSourceError("Configured ZIP member is missing or ambiguous")
            info = matches[0]
            if info.is_dir() or info.flag_bits & 0x1:
                raise CSVSourceError("Configured ZIP member is not a readable file")
            if info.file_size > limit or info.compress_size > limit:
                raise CSVSourceError("Configured ZIP member exceeds max_bytes")
            with archive.open(info) as stream:
                content = stream.read(limit + 1)
            if len(content) > limit or len(content) != info.file_size:
                raise CSVSourceError("ZIP member is oversized or incomplete")
            return content
    except CSVSourceError:
        raise
    except Exception:
        raise CSVSourceError("ZIP source is invalid or incomplete") from None


def read_csv_source(config: Mapping[str, Any]) -> list[dict[str, str]]:
    """Read and validate every CSV row; fail instead of returning partial data.

    HTTPS retrieval is limited by ``timeout`` and ``max_bytes``. For ZIP input,
    ``zip_member`` must identify exactly one member and both archive and member
    are bounded by ``max_bytes``. Blank CSV records are ignored by ``csv``.
    A row with absent or extra fields is rejected. Required/header names match
    exactly. No INKAR-specific key, metadata, or Raumbezug rules are assumed.
    """
    kind, source, encoding, delimiter, required, member, limit, timeout = _config(config)
    raw = _read_source(kind, source, limit, timeout)
    raw = _zip_member(raw, member, limit)
    try:
        text = raw.decode(encoding, errors="strict")
        reader = csv.DictReader(StringIO(text, newline=""), delimiter=delimiter, strict=True)
        headers = reader.fieldnames
        if not headers:
            raise CSVSourceError("CSV source has no header row")
        if any(name is None or name == "" for name in headers) or len(headers) != len(set(headers)):
            raise CSVSourceError("CSV header contains an empty or duplicate column")
        missing = set(required).difference(headers)
        if missing:
            raise CSVSourceError("CSV is missing required columns")
        rows: list[dict[str, str]] = []
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise CSVSourceError(f"CSV row {reader.line_num} has a missing or extra field")
            rows.append(row)
        return rows
    except CSVSourceError:
        raise
    except (UnicodeError, csv.Error, OSError):
        raise CSVSourceError("CSV text is malformed or uses an invalid encoding") from None
