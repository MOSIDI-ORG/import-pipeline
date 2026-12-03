"""Guard Berlin planning-area references against the supplied target model."""
from __future__ import annotations

from collections.abc import Sequence
import re
from typing import Any

from .engine import ImportFailure, Record


class PlanningReferenceError(ImportFailure):
    """A planning-area reference cannot be safely used in the target model."""


def check_planning_references(connection: Any, records: Sequence[Record]) -> None:
    """Lock and check each Berlin planning-area geometry in the caller's transaction.

    The supplied schema uses ``Planungsräume.nationalco`` for the eight-digit
    planning-area code. This verifies identity and topology, not equivalence of
    the source and existing boundaries or their historical validity.
    """
    if getattr(connection, "autocommit", False):
        raise PlanningReferenceError("Autocommit is incompatible with reference locking")
    codes: set[str] = set()
    for record in records:
        try:
            columns = record.value["columns"]
            code, level = columns["kennziffer"], columns["granularity"]
        except (AttributeError, TypeError, KeyError):
            raise PlanningReferenceError("A mapped planning-area record is invalid") from None
        if level != "Planungsräume" or not isinstance(code, str) or not re.fullmatch(r"[0-9]{8}", code):
            raise PlanningReferenceError("Only eight-digit planning-area keys are supported")
        codes.add(code)
    if not codes or len(codes) > 100_000:
        raise PlanningReferenceError("The planning-area key set is empty or exceeds its limit")
    cursor = connection.cursor()
    try:
        cursor.execute('LOCK TABLE public."Planungsräume" IN SHARE MODE')
        cursor.execute(
            'SELECT nationalco, COUNT(*), BOOL_AND(COALESCE(geom IS NOT NULL AND '
            'NOT public.ST_IsEmpty(geom) AND public.ST_IsValid(geom) AND '
            'public.ST_SRID(geom)=4326, FALSE)) '
            'FROM public."Planungsräume" WHERE nationalco=ANY(%s::text[]) GROUP BY nationalco',
            (sorted(codes),),
        )
        rows = cursor.fetchall()
    finally:
        cursor.close()
    found: dict[str, tuple[int, bool]] = {}
    for code, count, valid in rows:
        if code not in codes or code in found:
            raise PlanningReferenceError("The planning-area query returned an unexpected key")
        found[code] = (count, valid)
    missing = len(codes - found.keys())
    ambiguous = sum(count != 1 for count, _ in found.values())
    invalid = sum(valid is not True for _, valid in found.values())
    if missing or ambiguous or invalid:
        raise PlanningReferenceError(
            f"Planning-area geometries are unsafe: missing={missing}, ambiguous={ambiguous}, invalid={invalid}"
        )
