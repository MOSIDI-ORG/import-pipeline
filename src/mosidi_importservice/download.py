"""Guarded, streaming HTTPS file download with atomic no-clobber publication."""
from __future__ import annotations

import hashlib
import hmac
import os
from pathlib import Path
import re
import tempfile
from collections.abc import Callable
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class DownloadError(Exception):
    """Sanitized download failure; never includes URL, path, or transport detail."""


def _validate_https_url(url: str) -> None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise DownloadError("Es ist nur HTTPS ohne eingebettete Zugangsdaten zulässig.")
    if parsed.query:
        raise DownloadError("Query-Parameter werden pauschal abgelehnt, da sie Zugangsdaten enthalten können.")


class _NoRedirect(HTTPRedirectHandler):
    def __init__(self, guard: Callable[[int], None], budget: int) -> None:
        super().__init__()
        self.guard = guard
        self.budget = budget

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        try:
            _validate_https_url(newurl)
            self.guard(self.budget)
        except DownloadError:
            raise
        except Exception as exc:
            raise DownloadError("Budgetprüfung für HTTPS-Weiterleitung fehlgeschlagen.") from exc
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _content_length(headers) -> int:
    values = headers.get_all("Content-Length") if hasattr(headers, "get_all") else None
    if values is None:
        single = headers.get("Content-Length")
        values = [] if single is None else [single]
    parsed = []
    for value in values:
        for part in str(value).split(","):
            part = part.strip()
            if not re.fullmatch(r"[0-9]+", part):
                raise DownloadError("Die HTTPS-Antwort hat keine gültige Content-Length.")
            parsed.append(int(part))
    if not parsed or any(value != parsed[0] for value in parsed[1:]):
        raise DownloadError("Die HTTPS-Antwort hat fehlende oder widersprüchliche Content-Length-Werte.")
    return parsed[0]


def download_https_archive(
    url: str,
    destination: str | os.PathLike[str],
    *,
    max_bytes: int,
    guard: Callable[[int], None],
    expected_sha256: str | None = None,
    chunk_size: int = 1024 * 1024,
) -> int:
    """Download to a new file, returning verified bytes written.

    ``guard(required_bytes)`` is mandatory and called before networking with
    the configured cap, after headers with Content-Length, and before every
    bounded body read with the full Content-Length. The caller's policy should
    reserve that full amount plus its local safety margin. Destination parent
    must already exist. The destination must be absolute; Windows permits only
    resolved D:/E: paths. Query parameters are rejected because they cannot be
    reliably distinguished from credentials. Publication is atomic and no-clobber, including a
    destination race (Windows no-replace rename; POSIX hard-link creation).
    """
    if not callable(guard):
        raise DownloadError("Ein Platz-/Budget-Guard ist erforderlich.")
    if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes < 1:
        raise DownloadError("Die maximale Dateigröße ist ungültig.")
    if not isinstance(chunk_size, int) or isinstance(chunk_size, bool) or not 1 <= chunk_size <= 8 * 1024 * 1024:
        raise DownloadError("Die Chunk-Größe ist ungültig.")
    if expected_sha256 is not None and not re.fullmatch(r"[0-9a-fA-F]{64}", expected_sha256):
        raise DownloadError("Der SHA-256-Prüfwert ist ungültig.")
    try:
        _validate_https_url(url)
        target = Path(destination)
        if not target.is_absolute():
            raise DownloadError("Der Zielpfad muss absolut angegeben werden.")
        target = target.resolve(strict=False)
        if os.name == "nt" and target.drive.upper() not in ("D:", "E:"):
            raise DownloadError("Auf Windows sind ausschließlich aufgelöste D:- oder E:-Ziele zulässig.")
        if not target.parent.is_dir() or target.exists():
            raise DownloadError("Der freigegebene Zielpfad ist nicht verfügbar.")
        guard(max_bytes)
    except DownloadError:
        raise
    except Exception as exc:
        raise DownloadError("Eingabe oder Budgetprüfung fehlgeschlagen.") from exc

    temp_path: str | None = None
    response = None
    try:
        opener = build_opener(_NoRedirect(guard, max_bytes))
        response = opener.open(Request(url, headers={"User-Agent": "mosidi-importservice/1"}), timeout=60)
        status = getattr(response, "status", None)
        if status is None and hasattr(response, "getcode"):
            status = response.getcode()
        if status != 200:
            raise DownloadError("Die HTTPS-Antwort hatte nicht den erforderlichen Status 200.")
        content_length = _content_length(response.headers)
        if content_length < 1 or content_length > max_bytes:
            raise DownloadError("Die Antwortgröße liegt außerhalb des erlaubten Limits.")
        guard(content_length)
        fd, temp_path = tempfile.mkstemp(prefix=".mosidi-download-", suffix=".part", dir=target.parent)
        digest = hashlib.sha256()
        received = 0
        with os.fdopen(fd, "wb") as output:
            while received < content_length:
                guard(content_length)
                block = response.read(min(chunk_size, content_length - received))
                if not block:
                    raise DownloadError("Die HTTPS-Übertragung endete vorzeitig.")
                received += len(block)
                if received > content_length:
                    raise DownloadError("Die HTTPS-Antwort überschritt ihre deklarierte Länge.")
                output.write(block)
                digest.update(block)
            guard(content_length)
            if response.read(1):
                raise DownloadError("Die HTTPS-Antwort überschritt ihre deklarierte Länge.")
            output.flush()
            os.fsync(output.fileno())
        if expected_sha256 and not hmac.compare_digest(digest.hexdigest().lower(), expected_sha256.lower()):
            raise DownloadError("Die SHA-256-Prüfung ist fehlgeschlagen.")
        if os.name == "nt":
            os.rename(temp_path, target)
        else:
            os.link(temp_path, target)
            os.unlink(temp_path)
        temp_path = None
        return received
    except DownloadError:
        raise
    except Exception as exc:
        # Network libraries may include the full URL or credentials in errors.
        raise DownloadError("HTTPS-Download oder atomare Bereitstellung fehlgeschlagen.") from exc
    finally:
        if response is not None:
            try:
                response.close()
            except Exception:
                pass
        if temp_path is not None:
            try:
                os.unlink(temp_path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
