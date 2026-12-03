"""Database-free checks for fixed-scope INKAR ownership protections."""
from __future__ import annotations

import unittest

from mosidi_importservice.inkar_bulk import INKARBulkError
from mosidi_importservice.inkar_bulk_apply import (
    _APPLY_GRANULARITY,
    _validate_stage_ownership_scope,
)


class _Cursor:
    def __init__(self, results):
        self.results = iter(results)
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append((sql, params))

    def fetchone(self):
        return next(self.results)


class INKARGranularityScopeTests(unittest.TestCase):
    def test_apply_scope_is_explicitly_municipality_only(self):
        self.assertEqual(_APPLY_GRANULARITY, "Gemeindeebene")

    def test_active_foreign_granularity_for_same_staged_key_is_rejected(self):
        cursor = _Cursor([(1,)])
        with self.assertRaisesRegex(INKARBulkError, "already owned at another granularity"):
            _validate_stage_ownership_scope(cursor, "source")
        sql, params = cursor.statements[0]
        self.assertIn("JOIN pg_temp.mosidi_inkar_bulk_stage s ON s.source_key=m.source_key", sql)
        self.assertIn("d.granularity IS DISTINCT FROM %s", sql)
        self.assertEqual(params, ("source", "Gemeindeebene"))

    def test_other_active_keys_and_proven_municipality_tombstones_are_allowed(self):
        cursor = _Cursor([None, None])
        _validate_stage_ownership_scope(cursor, "source")
        self.assertEqual(len(cursor.statements), 2)
        sql, params = cursor.statements[1]
        self.assertIn("LEFT JOIN LATERAL", sql)
        self.assertIn("ORDER BY h.event_id DESC LIMIT 1", sql)
        self.assertIn("latest.operation IS DISTINCT FROM 'delete'", sql)
        self.assertIn("latest.before_state->>'granularity' IS DISTINCT FROM %s", sql)
        self.assertEqual(params, ("source", "Gemeindeebene"))

    def test_unproven_or_other_granularity_tombstone_is_rejected(self):
        cursor = _Cursor([None, (1,)])
        with self.assertRaisesRegex(INKARBulkError, "no proven municipality deletion history"):
            _validate_stage_ownership_scope(cursor, "source")


if __name__ == "__main__":
    unittest.main()
