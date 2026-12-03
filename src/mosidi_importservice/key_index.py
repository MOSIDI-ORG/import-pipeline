"""Bounded-memory SQLite key index for large import streams."""
from __future__ import annotations

import os
import shutil
import sqlite3
from pathlib import Path, PurePosixPath, PureWindowsPath


class KeyIndexError(RuntimeError):
    """The key index could not safely record or finalize a key stream."""


def _path_is_allowed(value: str | os.PathLike[str], platform_name: str) -> bool:
    """Use TOM/HOME storage policy on Windows, native absolute paths in containers."""
    if platform_name == "nt":
        path = PureWindowsPath(value)
        return path.is_absolute() and path.drive.upper() in ("D:", "E:")
    return PurePosixPath(value).is_absolute()


class KeyIndex:
    """Disk-backed de-duplication index. Call ``finish()`` to certify completion.

    Supply an absolute path to a new database in the calling project's own work
    directory. Windows agents must choose D:/E:; Linux containers may choose any
    explicit absolute project-work path. Existing files are never opened or
    truncated. ``add`` checks uniqueness immediately against both committed and
    current-batch rows; its boolean describes that key only and is provisional
    until ``finish()`` succeeds. Fixed-size batches bound pending memory and
    transaction state. ``finish`` commits remaining keys and the durable
    completion marker atomically. ``close`` without ``finish`` aborts and reports
    an incomplete index. Errors poison the instance; partial indexes are never
    certified complete.

    ``reserve_bytes`` is checked at startup, every ``check_every`` additions,
    before each batch commit, and at finish. Default reserve is 1 GiB. ``cache_kib``
    caps SQLite's page cache (default 8 MiB). On TOM, callers must separately
    enforce the central C: reserve guard before large starts (at least 11 GiB
    free) and monitor it during work; this D:-index cannot enforce a system C:
    guard. Linux runtime has no C: assumption.
    """

    def __init__(self, path: str | os.PathLike[str], *, reserve_bytes: int = 1_073_741_824,
                 check_every: int = 100, cache_kib: int = 8192,
                 batch_size: int = 1000) -> None:
        if not _path_is_allowed(path, os.name):
            raise KeyIndexError("Index path must be absolute and on D:/E: on Windows")
        candidate = Path(path)
        if candidate.exists() or candidate.is_symlink():
            raise KeyIndexError("Refusing to overwrite or use an existing index path")
        self.path = candidate.resolve(strict=False)
        if os.name == "nt" and self.path.drive.upper() not in ("D:", "E:"):
            raise KeyIndexError("Resolved index path must be on D: or E:")
        if not self.path.parent.is_dir():
            raise KeyIndexError("Index parent directory must already exist")
        if reserve_bytes < 0 or check_every < 1 or cache_kib < 1 or batch_size < 1:
            raise KeyIndexError("Invalid disk reserve, SQLite memory limit, or batch size")
        self.reserve_bytes = int(reserve_bytes)
        self.check_every = int(check_every)
        self.batch_size = int(batch_size)
        self._calls = 0
        self._pending = 0
        self._closed = False
        self._finished = False
        self._failed: str | None = None
        try:
            self._check_space()
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
            self._db = sqlite3.connect(str(self.path), isolation_level="DEFERRED")
            self._db.execute(f"PRAGMA cache_size = -{int(cache_kib)}")
            self._db.execute("PRAGMA temp_store = MEMORY")
            self._db.execute("PRAGMA journal_mode = WAL")
            self._db.execute("PRAGMA synchronous = FULL")
            self._db.execute("CREATE TABLE keys (key TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID")
            self._db.execute("CREATE TABLE meta (name TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL) WITHOUT ROWID")
            self._db.execute("INSERT INTO meta(name, value) VALUES ('complete', '0')")
            self._commit()
        except FileExistsError as exc:
            raise KeyIndexError("Refusing to overwrite an existing index file") from exc
        except (OSError, sqlite3.Error) as exc:
            if hasattr(self, "_db"):
                try:
                    self._db.close()
                except sqlite3.Error:
                    pass
            raise KeyIndexError(f"Could not initialize key index: {exc}") from exc

    @property
    def finished(self) -> bool:
        """Whether finish() committed the complete marker successfully."""
        return self._finished

    def _commit(self) -> None:
        self._db.commit()

    def _check_space(self) -> None:
        try:
            free = shutil.disk_usage(self.path.parent).free
        except OSError as exc:
            raise KeyIndexError(f"Could not verify free space: {exc}") from exc
        if free < self.reserve_bytes:
            raise KeyIndexError(f"Free space {free} is below configured reserve {self.reserve_bytes} bytes")

    def _poison(self, exc: BaseException) -> None:
        try:
            self._db.rollback()
        except sqlite3.Error:
            pass
        self._pending = 0
        self._failed = str(exc)

    def add(self, key: str | int) -> bool:
        """Return True for a new key, False for a duplicate in committed/current batch.

        True is provisional until finish() succeeds for the whole stream.
        """
        if self._closed:
            raise KeyIndexError("Key index is closed")
        if self._finished:
            raise KeyIndexError("Key index is already finished")
        if self._failed is not None:
            raise KeyIndexError(f"Key index is unusable after an earlier error: {self._failed}")
        if isinstance(key, bool) or not isinstance(key, (str, int)) or not str(key):
            raise KeyIndexError("Key must be a non-empty string or integer")
        key_text = str(key)
        if len(key_text) > 4096:
            raise KeyIndexError("Key exceeds the 4096-character safety limit")
        self._calls += 1
        try:
            if self._calls == 1 or self._calls % self.check_every == 0:
                self._check_space()
            cursor = self._db.execute("INSERT OR IGNORE INTO keys(key) VALUES (?)", (key_text,))
            inserted = cursor.rowcount == 1
            if inserted:
                self._pending += 1
            if self._pending >= self.batch_size:
                self._check_space()
                self._commit()
                self._pending = 0
            return inserted
        except (OSError, sqlite3.Error, KeyIndexError) as exc:
            self._poison(exc)
            if isinstance(exc, KeyIndexError):
                raise
            raise KeyIndexError(f"Could not commit key batch: {exc}") from exc

    def finish(self) -> None:
        """Commit remaining keys and atomically mark this index complete."""
        if self._closed:
            raise KeyIndexError("Key index is closed")
        if self._finished:
            return
        if self._failed is not None:
            raise KeyIndexError(f"Cannot finish poisoned key index: {self._failed}")
        try:
            self._check_space()
            self._db.execute("UPDATE meta SET value='1' WHERE name='complete'")
            self._commit()
            self._pending = 0
            self._finished = True
        except (OSError, sqlite3.Error, KeyIndexError) as exc:
            self._poison(exc)
            if isinstance(exc, KeyIndexError):
                raise
            raise KeyIndexError(f"Could not finalize key index: {exc}") from exc

    def _abort_and_close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._db.rollback()
        except sqlite3.Error:
            pass
        try:
            self._db.close()
        except sqlite3.Error:
            pass

    def close(self) -> None:
        """Close a finished index, or abort and report an unfinished one."""
        if self._closed:
            return
        if not self._finished:
            self._abort_and_close()
            raise KeyIndexError("Key index closed without finish(); index is incomplete")
        self._closed = True
        try:
            self._db.close()
        except sqlite3.Error as exc:
            self._failed = str(exc)
            raise KeyIndexError(f"Could not close key index cleanly: {exc}") from exc

    def __enter__(self) -> "KeyIndex":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> bool:
        if exc_type is not None:
            self._abort_and_close()  # Preserve the original exception.
            return False
        try:
            self.finish()
            self.close()
        except Exception:
            self._abort_and_close()
            raise
        return False
