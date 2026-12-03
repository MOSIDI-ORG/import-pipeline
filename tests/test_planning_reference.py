import unittest

from mosidi_importservice.engine import Record
from mosidi_importservice.planning_reference import PlanningReferenceError, check_planning_references


class Connection:
    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    def cursor(self):
        return self

    def execute(self, sql, params=None):
        self.queries.append((sql, params))

    def fetchall(self):
        return self.rows

    def close(self):
        pass


def record(code="01100101", level="Planungsräume"):
    return Record("one", {"columns": {"kennziffer": code, "granularity": level}})


class PlanningReferenceTests(unittest.TestCase):
    def test_unique_valid_reference_is_accepted(self):
        db = Connection([("01100101", 1, True)])
        check_planning_references(db, [record()])
        self.assertIn('"Planungsräume" IN SHARE MODE', db.queries[0][0])
        self.assertIn("nationalco", db.queries[1][0])

    def test_missing_duplicate_or_invalid_geometry_is_rejected(self):
        for rows in ([], [("01100101", 2, True)], [("01100101", 1, False)]):
            with self.subTest(rows=rows), self.assertRaises(PlanningReferenceError):
                check_planning_references(Connection(rows), [record()])

    def test_wrong_level_or_key_is_rejected_before_query(self):
        for row in (record(code="x"), record(level="Gemeindeebene")):
            db = Connection([])
            with self.subTest(row=row), self.assertRaises(PlanningReferenceError):
                check_planning_references(db, [row])
            self.assertFalse(db.queries)
