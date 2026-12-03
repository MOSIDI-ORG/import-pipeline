from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
import unittest

from mosidi_importservice.engine import Record
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.wfs_municipality_preserve import (
    MunicipalityPreserveError,
    apply_new_municipalities,
)
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly


def feature(ags: str, ars: str, name: str, x: float = 13.0) -> Record:
    value = {
        "properties": {
            "ags": ags,
            "ars": ars,
            "gem_name": name,
            "gem_aktualitaet": "2025-01-01",
            "gem_art": "Gemeinde",
            "gml_id": "urn:feature",
        },
        "geometry": {
            "type": "MultiPolygon",
            "coordinates": [[[[x, 52.0], [x + 0.01, 52.0],
                              [x + 0.01, 52.01], [x, 52.01], [x, 52.0]]]],
        },
    }
    return Record(json.dumps([ags], separators=(",", ":")), value)


def prepared(*records: Record) -> PreparedWFSGeometryOnly:
    return PreparedWFSGeometryOnly(
        tuple(records), GeometryReport(records_read=len(records), valid=len(records), complete=True),
        ("ags",), "geometry-only:brandenburg-gemeinden", "D:/stage.jsonl.gz",
        "a" * 64, len(records), 100, False,
    )


class _Transaction:
    def __init__(self):
        self.autocommit = False
        self.info = SimpleNamespace(transaction_status=SimpleNamespace(name="INTRANS"))


class FakeCursor:
    def __init__(self, existing=()):
        self.connection = _Transaction()
        self.existing = list(existing)
        self.calls = []
        self.inserted = []
        self.last = None

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        if sql.startswith("SELECT id,ags,gf"):
            codes = params[0]
            self.result = [row for row in self.existing if row[1] in codes]
        elif sql.startswith('INSERT INTO public."Gemeindeebene"'):
            ags, ars, name, _geometry = params
            self.last = (100 + len(self.inserted), ags, 4, ars, name,
                         True, True, 4326, 2, "ST_MultiPolygon")
            self.inserted.append(self.last)
        else:
            self.result = []

    def fetchall(self):
        return getattr(self, "result", [])

    def fetchone(self):
        return self.last


class MunicipalityPreserveTests(unittest.TestCase):
    def test_complete_empty_source_leaves_target_unchanged(self):
        cursor = FakeCursor()
        self.assertEqual(apply_new_municipalities(cursor, replace(prepared(), scope_complete=True)),
                         {"matched": 0, "inserted": 0})
        self.assertEqual(cursor.calls, [])

    def test_unrepairable_feature_is_omitted_from_target_changes(self):
        valid = feature("12072053", "120725204053", "Dahme/Mark")
        invalid = feature("12072055", "120725204055", "Dahmetal")
        report = GeometryReport(records_read=2, valid=1, skipped=1, complete=True,
                                unusable_records=[invalid])
        candidate = replace(prepared(valid), geometry=report, stage_records=2, scope_complete=True)
        cursor = FakeCursor()
        self.assertEqual(apply_new_municipalities(cursor, candidate), {"matched": 0, "inserted": 1})
        self.assertEqual(cursor.inserted[0][1], "12072053")

    def test_matches_existing_and_inserts_only_absent_land_row(self):
        existing = (1, "12072053", 4, "120725204053", "Dahme/Mark",
                    True, True, 4326, 2, "ST_MultiPolygon")
        other_granularity = (2, "12072055", 2, "120725204055", "Dahmetal",
                             True, True, 4326, 2, "ST_MultiPolygon")
        cursor = FakeCursor([existing, other_granularity])

        result = apply_new_municipalities(cursor, prepared(
            feature("12072053", "120725204053", "Dahme/Mark"),
            feature("12072055", "120725204055", "Dahmetal", 13.1),
        ))

        self.assertEqual(result, {"matched": 1, "inserted": 1})
        self.assertEqual(cursor.inserted[0][1:5],
                         ("12072055", 4, "120725204055", "Dahmetal"))
        statements = [statement.upper().lstrip() for statement, _ in cursor.calls]
        self.assertFalse(any(statement.startswith("UPDATE ") or statement.startswith("DELETE ")
                             for statement in statements))
        self.assertEqual(sum("INSERT INTO" in statement.upper() for statement, _ in cursor.calls), 1)

    def test_duplicate_existing_land_rows_fail_before_any_insert(self):
        row = (1, "12072053", 4, "120725204053", "Dahme/Mark",
               True, True, 4326, 2, "ST_MultiPolygon")
        cursor = FakeCursor([row, (2, *row[1:])])
        with self.assertRaises(MunicipalityPreserveError):
            apply_new_municipalities(cursor, prepared(
                feature("12072053", "120725204053", "Dahme/Mark")))
        self.assertEqual(cursor.inserted, [])

    def test_existing_name_difference_is_preserved(self):
        row = (1, "12072053", 4, "120725204053", "Anderer Name",
               True, True, 4326, 2, "ST_MultiPolygon")
        cursor = FakeCursor([row])
        result = apply_new_municipalities(cursor, prepared(
            feature("12072053", "120725204053", "Dahme/Mark")))
        self.assertEqual(result, {"matched": 1, "inserted": 0})
        self.assertEqual(cursor.inserted, [])
        self.assertFalse(any("UPDATE " in sql.upper() or "DELETE " in sql.upper()
                             for sql, _ in cursor.calls))

    def test_source_field_alias_conflict_is_rejected(self):
        item = feature("12072053", "120725204053", "Dahme/Mark")
        item.value["properties"]["gen"] = "Andere Gemeinde"
        cursor = FakeCursor()
        with self.assertRaises(MunicipalityPreserveError):
            apply_new_municipalities(cursor, prepared(item))
        self.assertEqual(cursor.calls, [])

    def test_requires_callers_active_transaction(self):
        cursor = FakeCursor()
        cursor.connection.info.transaction_status.name = "IDLE"
        with self.assertRaises(MunicipalityPreserveError):
            apply_new_municipalities(cursor, prepared(
                feature("12072053", "120725204053", "Dahme/Mark")))
        self.assertEqual(cursor.calls, [])


if __name__ == "__main__":
    unittest.main()
