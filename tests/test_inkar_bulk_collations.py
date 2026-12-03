import unittest

from mosidi_importservice.inkar_bulk import (
    INKARBulkError,
    _COLLATION_LOOKUP_SQL,
    _STAGE_TABLE,
    _TEMP_UNIQUE_COLLATION_PEERS,
    _verify_temp_unique_collations,
)


class FakeCatalogCursor:
    def __init__(self, values):
        self.values = values
        self.calls = []
        self.rows = []

    def execute(self, query, params):
        self.calls.append((query, params))
        self.rows = [(self.values[tuple(params)],)] if tuple(params) in self.values else []

    def fetchall(self):
        return self.rows


def matching_catalog():
    temp = {
        "source_key", "source", "indikator", "kennziffer", "granularity",
    }
    values = {
        (f"pg_temp.{_STAGE_TABLE}", col): 100 for col in temp
    }
    values.update({(relation, column): 100
                   for _temp, relation, column in _TEMP_UNIQUE_COLLATION_PEERS})
    return values


class INKARBulkCollationTests(unittest.TestCase):
    def test_compares_real_postgresql_collation_oids_for_unique_peers(self):
        cursor = FakeCatalogCursor(matching_catalog())
        _verify_temp_unique_collations(cursor)
        self.assertEqual(len(cursor.calls), 5 + len(_TEMP_UNIQUE_COLLATION_PEERS))
        self.assertTrue(all(query == _COLLATION_LOOKUP_SQL for query, _ in cursor.calls))
        self.assertTrue(all("pg_catalog.pg_attribute" in query for query, _ in cursor.calls))

    def test_collation_mismatch_fails_closed(self):
        catalog = matching_catalog()
        catalog[("public.dashboard_data_de", "kennziffer")] = 101
        cursor = FakeCatalogCursor(catalog)
        with self.assertRaisesRegex(INKARBulkError, "collation mismatch"):
            _verify_temp_unique_collations(cursor)

    def test_missing_or_malformed_catalog_rows_fail_closed(self):
        with self.assertRaisesRegex(INKARBulkError, "Unable to verify"):
            _verify_temp_unique_collations(FakeCatalogCursor({}))

        class BoolOidCursor(FakeCatalogCursor):
            def execute(self, query, params):
                self.calls.append((query, params))
                self.rows = [(True,)]

        with self.assertRaisesRegex(INKARBulkError, "Unable to verify"):
            _verify_temp_unique_collations(BoolOidCursor(matching_catalog()))


if __name__ == "__main__":
    unittest.main()
