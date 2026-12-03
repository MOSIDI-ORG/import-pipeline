from contextlib import contextmanager
import unittest

from mosidi_importservice.engine import Record
from mosidi_importservice.municipality_reference import (
    CSVGeographyCheckedStore,
    MunicipalityReferenceError,
)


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
    autocommit = False

    def __init__(self, rows=()):
        self.rows = list(rows)
        self.queries = []

    def cursor(self):
        return self

    def execute(self, query, params=None):
        self.queries.append((query, params))

    def fetchall(self):
        return self.rows

    def close(self):
        pass


def record(code, level):
    return Record("key-" + code, {"columns": {"kennziffer": code, "granularity": level}})


class CSVGeographyReferenceTests(unittest.TestCase):
    def test_dispatches_exact_municipality_level_to_unchanged_guard(self):
        conn, base = Connection([("01234567", 1, True)]), BaseStore()
        store = CSVGeographyCheckedStore(base, conn)
        with store.transaction("csv"):
            store.replace_source("csv", [record("01234567", "Gemeindeebene")])
        self.assertTrue(base.written)
        self.assertIn('public."Gemeindeebene"', conn.queries[1][0])

    def test_dispatches_landkreise_with_lock_and_exact_five_digit_key(self):
        conn, base = Connection([("05315", 1, True)]), BaseStore()
        store = CSVGeographyCheckedStore(base, conn)
        with store.transaction("csv"):
            store.replace_source("csv", [record("05315", "Landkreise")])
        self.assertTrue(base.written)
        self.assertIn('LOCK TABLE public."Landkreise" IN SHARE MODE', conn.queries[0][0])
        self.assertIn('FROM public."Landkreise" WHERE gf=4', conn.queries[1][0])
        self.assertEqual(conn.queries[1][1], (["05315"],))

    def test_dispatches_bezirke_to_nationalco_without_normalizing(self):
        conn, base = Connection([("01", 1, True)]), BaseStore()
        store = CSVGeographyCheckedStore(base, conn)
        with store.transaction("csv"):
            store.replace_source("csv", [record("01", "Bezirke")])
        self.assertTrue(base.written)
        self.assertIn('LOCK TABLE public."Bezirke" IN SHARE MODE', conn.queries[0][0])
        self.assertIn('nationalco=ANY(%s::text[])', conn.queries[1][0])
        self.assertNotIn("gf=4", conn.queries[1][0])
        self.assertEqual(conn.queries[1][1], (["01"],))

    def test_unsafe_rows_or_keys_never_write(self):
        cases = [
            ([], [record("05315", "Landkreise")]),
            ([("05315", 2, True)], [record("05315", "Landkreise")]),
            ([("05315", 1, False)], [record("05315", "Landkreise")]),
            ([], [record("01", "Bezirke")]),
            ([("01", 2, True)], [record("01", "Bezirke")]),
            ([("01", 1, False)], [record("01", "Bezirke")]),
        ]
        for rows, records in cases:
            base = BaseStore()
            store = CSVGeographyCheckedStore(base, Connection(rows))
            with self.subTest(rows=rows), store.transaction("csv"), self.assertRaises(MunicipalityReferenceError):
                store.replace_source("csv", records)
            self.assertFalse(base.written)

    def test_mixed_unknown_and_noncanonical_levels_fail_before_query(self):
        cases = [
            [record("05315", "Landkreise"), record("00000001", "Gemeindeebene")],
            [record("05315", "Landkreis")],
            [record("0005315", "Landkreise")],
            [record("13", "Bezirke")],
            [record("11001001", "Bezirke")],
        ]
        for records in cases:
            conn, base = Connection([("05315", 1, True)]), BaseStore()
            store = CSVGeographyCheckedStore(base, conn)
            with self.subTest(records=records), store.transaction("csv"), self.assertRaises(MunicipalityReferenceError):
                store.replace_source("csv", records)
            self.assertEqual(conn.queries, [])
            self.assertFalse(base.written)

    def test_landkreis_requires_locked_transaction_and_disables_autocommit(self):
        conn, base = Connection([("05315", 1, True)]), BaseStore()
        store = CSVGeographyCheckedStore(base, conn)
        with self.assertRaises(MunicipalityReferenceError):
            store.replace_source("csv", [record("05315", "Landkreise")])
        conn.autocommit = True
        with store.transaction("csv"), self.assertRaises(MunicipalityReferenceError):
            store.replace_source("csv", [record("05315", "Landkreise")])
        self.assertFalse(base.written)


if __name__ == "__main__":
    unittest.main()
