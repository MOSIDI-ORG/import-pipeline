from contextlib import contextmanager
import unittest

from mosidi_importservice.engine import Record
from mosidi_importservice.municipality_reference import MunicipalityCheckedStore, MunicipalityReferenceError


class BaseStore:
    def __init__(self):
        self.written = False

    @contextmanager
    def transaction(self, source_id):
        yield

    def read_source(self, source_id):
        return []

    def replace_source(self, source_id, records):
        self.written = True


class Connection:
    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    def cursor(self):
        return self

    def execute(self, query, params=None):
        self.queries.append((query, params))

    def fetchall(self):
        return self.rows

    def close(self):
        pass


def feature(code="01234567", granularity="Gemeindeebene"):
    return Record("x", {"columns": {"kennziffer": code, "granularity": granularity}})


class MunicipalityReferenceTests(unittest.TestCase):
    def test_matching_land_geometry_allows_source_replace(self):
        base = BaseStore()
        connection = Connection([("01234567", 1, True)])
        store = MunicipalityCheckedStore(base, connection)
        with store.transaction("demo"):
            store.replace_source("demo", [feature()])
        self.assertTrue(base.written)
        self.assertIn("SHARE MODE", connection.queries[0][0])
        self.assertIn("gf=4", connection.queries[1][0])

    def test_missing_ambiguous_or_invalid_geometry_never_writes(self):
        for rows in ([], [("01234567", 2, True)], [("01234567", 1, False)]):
            base = BaseStore()
            store = MunicipalityCheckedStore(base, Connection(rows))
            with self.subTest(rows=rows), store.transaction("demo"), self.assertRaises(MunicipalityReferenceError):
                store.replace_source("demo", [feature()])
            self.assertFalse(base.written)

    def test_unknown_level_and_invalid_keys_fail_before_database_access(self):
        for record in (feature("F1206252020"), feature(granularity="Landkreise")):
            connection = Connection([])
            store = MunicipalityCheckedStore(BaseStore(), connection)
            with self.subTest(record=record), store.transaction("demo"), self.assertRaises(MunicipalityReferenceError):
                store.replace_source("demo", [record])
            self.assertEqual(connection.queries, [])

    def test_requires_matching_transaction(self):
        store = MunicipalityCheckedStore(BaseStore(), Connection([]))
        with self.assertRaises(MunicipalityReferenceError):
            store.replace_source("demo", [feature()])
        with store.transaction("demo"), self.assertRaises(MunicipalityReferenceError):
            store.replace_source("other", [feature()])


if __name__ == "__main__":
    unittest.main()
