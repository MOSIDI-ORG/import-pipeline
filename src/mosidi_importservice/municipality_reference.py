"""Guard imports against missing or ambiguous existing municipality geometry."""
from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
import re
from typing import Any

from .engine import ImportFailure, Record, SourceStore


class MunicipalityReferenceError(ImportFailure):
    """The configured municipality references cannot be used safely."""


class MunicipalityCheckedStore:
    """Add a GIS-reference guard to a PostgreSQL source store.

    The target model must contain the delivered ``Gemeindeebene`` table. BKG's
    GF=4 selects its land geometries; a second GF=2 record can describe the
    water portion of the same municipality. The check deliberately rejects
    other spatial levels until their mappings are separately implemented.
    The SHARE table lock lasts for the source transaction and can delay other
    writers; it prevents inserts or changes invalidating the check mid-import.
    """

    def __init__(self, store: SourceStore, connection: Any) -> None:
        if not callable(getattr(connection, "cursor", None)):
            raise MunicipalityReferenceError("A PostgreSQL connection is required")
        self._store = store
        self._connection = connection
        self._active: str | None = None

    @contextmanager
    def transaction(self, source_id: str) -> Iterator[None]:
        if self._active is not None:
            raise MunicipalityReferenceError("Nested source transactions are unsupported")
        with self._store.transaction(source_id):
            self._active = source_id
            try:
                yield
            finally:
                self._active = None

    def read_source(self, source_id: str) -> Sequence[Record]:
        if self._active != source_id:
            raise MunicipalityReferenceError("The matching source transaction is required")
        return self._store.read_source(source_id)

    def replace_source(self, source_id: str, records: Sequence[Record]) -> None:
        if self._active != source_id:
            raise MunicipalityReferenceError("The matching source transaction is required")
        check_municipality_references(self._connection, records)
        self._store.replace_source(source_id, records)


class CSVGeographyCheckedStore(MunicipalityCheckedStore):
    """Dispatch regional CSV references to their explicit geography table.

    A source must contain one supported, homogeneous granularity. The existing
    municipality guard remains the implementation for Gemeindeebene; county
    and Berlin district checks use their explicitly configured reference tables.
    """

    def replace_source(self, source_id: str, records: Sequence[Record]) -> None:
        if self._active != source_id:
            raise MunicipalityReferenceError("The matching source transaction is required")
        check_csv_geography_references(self._connection, records)
        self._store.replace_source(source_id, records)


def check_municipality_references(connection: Any, records: Sequence[Record]) -> None:
    """Lock and verify all municipality land references in the caller's transaction."""
    if getattr(connection, "autocommit", False):
        raise MunicipalityReferenceError("Autocommit is incompatible with reference locking")
    codes: set[str] = set()
    for record in records:
        try:
            columns = record.value["columns"]
            code = columns["kennziffer"]
            level = columns["granularity"]
        except (AttributeError, TypeError, KeyError):
            raise MunicipalityReferenceError("A mapped municipality record is invalid") from None
        if level != "Gemeindeebene" or not isinstance(code, str) or not re.fullmatch(r"[0-9]{8}", code):
            raise MunicipalityReferenceError("Only eight-digit municipality keys are supported by this guard")
        codes.add(code)
    if not codes or len(codes) > 100_000:
        raise MunicipalityReferenceError("The municipality key set is empty or exceeds its limit")

    cursor = connection.cursor()
    try:
        cursor.execute('LOCK TABLE public."Gemeindeebene" IN SHARE MODE')
        cursor.execute(
            'SELECT ags, COUNT(*), BOOL_AND(COALESCE(geom IS NOT NULL AND '
            'NOT public.ST_IsEmpty(geom) AND public.ST_IsValid(geom) AND '
            'public.ST_SRID(geom)=4326, FALSE)) '
            'FROM public."Gemeindeebene" WHERE gf=4 AND ags=ANY(%s::text[]) GROUP BY ags',
            (sorted(codes),),
        )
        rows = cursor.fetchall()
    finally:
        cursor.close()
    found: dict[str, tuple[int, bool]] = {}
    for code, count, valid in rows:
        if code not in codes or code in found:
            raise MunicipalityReferenceError("The municipality query returned an unexpected key")
        found[code] = (count, valid)
    missing = len(codes - found.keys())
    ambiguous = sum(count != 1 for count, _ in found.values())
    invalid = sum(valid is not True for _, valid in found.values())
    if missing or ambiguous or invalid:
        raise MunicipalityReferenceError(
            f"Municipality land geometries are unsafe: missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
        )


def check_csv_geography_references(connection: Any, records: Sequence[Record]) -> None:
    """Validate one explicit regional geography level before source writes."""
    if not records:
        raise MunicipalityReferenceError("The geography reference set is empty")
    levels: set[str] = set()
    for record in records:
        try:
            level = record.value["columns"]["granularity"]
        except (AttributeError, TypeError, KeyError):
            raise MunicipalityReferenceError("A mapped geography record is invalid") from None
        if not isinstance(level, str):
            raise MunicipalityReferenceError("The mapped geography level is invalid")
        levels.add(level)
    if len(levels) != 1:
        raise MunicipalityReferenceError("Mixed geography levels are unsupported")
    level = next(iter(levels))
    if level == "Gemeindeebene":
        check_municipality_references(connection, records)
        return
    if level not in {"Landkreise", "Bezirke"}:
        raise MunicipalityReferenceError("Only explicit Gemeindeebene, Landkreise or Bezirke references are supported")
    if getattr(connection, "autocommit", False):
        raise MunicipalityReferenceError("Autocommit is incompatible with reference locking")
    if level == "Landkreise":
        table, key_column, prefix, pattern = 'public."Landkreise"', "ags", "gf=4 AND ", r"[0-9]{5}"
        allowed_codes = None
    else:
        table, key_column, prefix, pattern = 'public."Bezirke"', "nationalco", "", r"(?:0[1-9]|1[0-2])"
        allowed_codes = {f"{number:02d}" for number in range(1, 13)}
    codes: set[str] = set()
    for record in records:
        try:
            columns = record.value["columns"]
            code = columns["kennziffer"]
        except (AttributeError, TypeError, KeyError):
            raise MunicipalityReferenceError("A mapped geography record is invalid") from None
        if (not isinstance(code, str) or not re.fullmatch(pattern, code) or
                (allowed_codes is not None and code not in allowed_codes)):
            if level == "Landkreise":
                raise MunicipalityReferenceError("Only exact five-digit Landkreis keys are supported")
            raise MunicipalityReferenceError("Only exact Berlin district keys 01 through 12 are supported")
        codes.add(code)
    if not codes or (level == "Landkreise" and len(codes) > 100_000):
        raise MunicipalityReferenceError("The geography key set is empty or exceeds its limit")

    cursor = connection.cursor()
    try:
        cursor.execute(f"LOCK TABLE {table} IN SHARE MODE")
        cursor.execute(
            f'SELECT {key_column}, COUNT(*), BOOL_AND(COALESCE(geom IS NOT NULL AND '
            'NOT public.ST_IsEmpty(geom) AND public.ST_IsValid(geom) AND '
            'public.ST_SRID(geom)=4326, FALSE)) '
            f'FROM {table} WHERE {prefix}{key_column}=ANY(%s::text[]) GROUP BY {key_column}',
            (sorted(codes),),
        )
        rows = cursor.fetchall()
    finally:
        cursor.close()
    found: dict[str, tuple[int, bool]] = {}
    for code, count, valid in rows:
        if code not in codes or code in found:
            raise MunicipalityReferenceError("The Landkreis query returned an unexpected key")
        found[code] = (count, valid)
    missing = len(codes - found.keys())
    ambiguous = sum(count != 1 for count, _ in found.values())
    invalid = sum(valid is not True for _, valid in found.values())
    if missing or ambiguous or invalid:
        raise MunicipalityReferenceError(
            f"{level} geometries are unsafe: missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
        )
