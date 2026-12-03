"""Stream a CSV member from an ordinary ZIP without extracting it.

Rows are provisional until the iterator finishes normally: ``zipfile`` verifies
the member's CRC only when its stream is exhausted.  A caller must stage all
rows and must not change a target database after an incomplete iteration.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
import codecs
import csv
import io
import os
from pathlib import Path
from typing import Any
import zipfile


class StandardZipCSVError(RuntimeError):
    """An ordinary ZIP/CSV source is invalid or was not read completely."""


_DEFAULT_UNCOMPRESSED_LIMIT = 256 * 1024 * 1024
_HARD_UNCOMPRESSED_LIMIT = 1024 * 1024 * 1024


def iter_standard_zip_csv(config: Mapping[str, Any]) -> Iterator[dict[str, str]]:
    """Yield rows from one exact stored or Deflate ZIP member.

    Required configuration keys are ``path`` and ``zip_member``.  The caller
    can set ``encoding``, ``delimiter``, ``required_columns`` and
    ``max_uncompressed_bytes``.  No ZIP paths are extracted to the filesystem.
    Deflate64 remains supported by the separate INKAR stream reader.
    """
    try:
        path = Path(os.fspath(config["path"]))
        member = config["zip_member"]
        encoding = config.get("encoding", "utf-8-sig")
        delimiter = config.get("delimiter", ",")
        required = config.get("required_columns", ())
        limit = config.get("max_uncompressed_bytes", _DEFAULT_UNCOMPRESSED_LIMIT)
        if not isinstance(member, str) or not member or "\x00" in member:
            raise ValueError
        if not isinstance(encoding, str) or not encoding:
            raise ValueError
        codecs.lookup(encoding)
        if not isinstance(delimiter, str) or len(delimiter) != 1 or delimiter in "\r\n\x00":
            raise ValueError
        if not isinstance(required, (list, tuple)) or any(not isinstance(c, str) or not c for c in required):
            raise ValueError
        if len(set(required)) != len(required):
            raise ValueError
        if isinstance(limit, bool) or not isinstance(limit, int) or not 0 < limit <= _HARD_UNCOMPRESSED_LIMIT:
            raise ValueError
    except (KeyError, TypeError, ValueError, LookupError, AttributeError):
        raise StandardZipCSVError("Invalid ZIP/CSV source configuration") from None

    try:
        with path.open("rb") as source:
            initial = os.fstat(source.fileno())
            with zipfile.ZipFile(source) as archive:
                matches = [entry for entry in archive.infolist() if entry.filename == member]
                if len(matches) != 1:
                    raise StandardZipCSVError("ZIP member is missing or ambiguous")
                entry = matches[0]
                if (entry.is_dir() or entry.flag_bits & 1 or entry.volume != 0 or
                        entry.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED) or
                        entry.file_size > limit):
                    raise StandardZipCSVError("ZIP member is unsupported or exceeds its configured limit")
                with archive.open(entry) as binary:
                    with io.TextIOWrapper(binary, encoding=encoding, errors="strict", newline="") as text:
                        reader = csv.DictReader(text, delimiter=delimiter, strict=True)
                        headers = reader.fieldnames
                        if (not headers or any(not h for h in headers) or
                                len(headers) != len(set(headers)) or set(required).difference(headers)):
                            raise StandardZipCSVError("CSV header is missing, duplicated or incomplete")
                        for row in reader:
                            if None in row or any(value is None for value in row.values()):
                                raise StandardZipCSVError(f"CSV row {reader.line_num} has missing or extra fields")
                            yield row
            final = os.fstat(source.fileno())
            if (initial.st_size, initial.st_mtime_ns) != (final.st_size, final.st_mtime_ns):
                raise StandardZipCSVError("ZIP archive changed while it was being read")
    except StandardZipCSVError:
        raise
    except (OSError, EOFError, zipfile.BadZipFile, csv.Error, UnicodeError, RuntimeError):
        raise StandardZipCSVError("ZIP/CSV source is invalid or incomplete") from None
