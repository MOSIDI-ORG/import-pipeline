import unittest

from mosidi_importservice.target_inventory import inspect_target


class _Info:
    transaction_status = 0


class _Connection:
    def __init__(self, *, read_only="on", target=True, ledger=True, fail_at=None, close_ok=True,
                 ownership_total=3, target_char_varying=False, source_type_override=None):
        self.info = _Info()
        self.autocommit = False
        self.closed = False
        self.read_only = read_only
        self.target = target
        self.ledger = ledger
        self.fail_at = fail_at
        self.close_ok = close_ok
        self.ownership_total = ownership_total
        self.target_char_varying = target_char_varying
        self.source_type_override = source_type_override
        self.statements = []
        self._rows = []

    def cursor(self):
        return _Cursor(self)

    def close(self):
        self.closed = self.close_ok


class _Cursor:
    def __init__(self, connection):
        self.connection = connection

    def execute(self, sql, params=None):
        c = self.connection
        c.statements.append((sql, params))
        if c.fail_at and c.fail_at in sql:
            raise RuntimeError("postgres://secret must not escape")
        if sql.startswith("BEGIN"):
            c.info.transaction_status = 2
            self._rows = []
        elif sql.startswith("SET LOCAL "):
            self._rows = []
        elif sql.startswith("SELECT current_database()"):
            self._rows = [("isolated_test_db", "16421")]
        elif sql == "SHOW transaction_read_only":
            self._rows = [(c.read_only,)]
        elif "to_regclass" in sql and params[0] == "public.dashboard_data_de":
            self._rows = [("public.dashboard_data_de" if c.target else None,)]
        elif "to_regclass" in sql and params[0] == "pipeline_meta.mosidi_import_record_map":
            self._rows = [("pipeline_meta.mosidi_import_record_map" if c.ledger else None,)]
        elif "FROM information_schema.columns" in sql and params == ("public", "dashboard_data_de"):
            names = ["id", "source", "granularity", "indikator", "kennziffer", "zeitbezug", "wert_percentile"]
            self._rows = []
            for name in names:
                if name == "id":
                    self._rows.append((name, "integer", "int4"))
                elif name == "wert_percentile":
                    self._rows.append((name, "numeric", "numeric"))
                elif name in {"source", "granularity"} and c.source_type_override and name == "source":
                    self._rows.append((name, *c.source_type_override))
                elif name in {"source", "granularity"} and c.target_char_varying:
                    self._rows.append((name, "character varying", "varchar"))
                else:
                    self._rows.append((name, "text", "text"))
        elif "FROM information_schema.columns" in sql and params == ("pipeline_meta", "mosidi_import_record_map"):
            self._rows = [
                ("source_id", "text", "NO", "NO"), ("source_key", "text", "NO", "NO"),
                ("target_id", "integer", "YES", "NO"), ("active", "boolean", "NO", "NO"),
            ]
        elif "FROM pg_constraint" in sql:
            self._rows = [
                ("c", "CHECK (((active AND (target_id IS NOT NULL)) OR ((NOT active) AND (target_id IS NULL))))", "map_check"),
                ("p", "PRIMARY KEY (source_id, source_key)", "map_pk"),
                ("u", "UNIQUE (target_id)", "map_uq"),
            ]
        elif sql.startswith("SELECT granularity, count(*)"):
            self._rows = [("AGS", 3, 2, "0.1", "0.9")]
        elif "count(*) FILTER (WHERE m.active)" in sql:
            self._rows = [(2, 1, 0, 0)]
        elif "LEFT JOIN pipeline_meta.mosidi_import_record_map" in sql:
            self._rows = [("AGS", c.ownership_total, 1, 1, c.ownership_total - 2)]
        elif sql == "ROLLBACK":
            c.info.transaction_status = 0
            self._rows = []
        else:
            raise AssertionError(f"unexpected SQL: {sql}")

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def close(self):
        pass


class TargetInventoryTests(unittest.TestCase):
    def run_inspect(self, *, statement_timeout_ms=900_000, **kwargs):
        conn = _Connection(**kwargs)
        result, code = inspect_target("INKAR", lambda: conn, statement_timeout_ms)
        return result, code, conn

    def test_inventory_is_explicitly_read_only_and_reports_counts(self):
        result, code, conn = self.run_inspect()
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "read_only_complete")
        self.assertEqual(result["source_rows_by_granularity"][0]["rows"], 3)
        self.assertEqual(result["source_rows_by_granularity"][0]["wert_percentile"]["present_rows"], 2)
        self.assertEqual(result["database_identity"], {"name": "isolated_test_db", "oid": "16421"})
        self.assertIn("not a claim that this is the customer target", result["database_identity_scope"])
        self.assertEqual(result["ownership_ledger"]["source_target_rows_by_ownership_and_granularity"], [{
            "granularity": "AGS", "target_rows": 3, "owned_by_requested_source": 1,
            "owned_by_other_source": 1, "without_active_owner": 1,
        }])
        self.assertIn("SET LOCAL statement_timeout = '900000ms'", [sql for sql, _ in conn.statements])
        self.assertTrue(any(sql.startswith("BEGIN") and "READ ONLY" in sql for sql, _ in conn.statements))
        self.assertIn("SET LOCAL statement_timeout = '900000ms'", [sql for sql, _ in conn.statements])
        self.assertIn("SET LOCAL lock_timeout = '2000ms'", [sql for sql, _ in conn.statements])
        self.assertIn("ROLLBACK", [sql for sql, _ in conn.statements])
        self.assertFalse(any(any(word in sql.upper() for word in ("INSERT", "UPDATE", "DELETE", "CREATE", "COMMIT"))
                             for sql, _ in conn.statements))
        self.assertTrue(conn.closed)

    def test_missing_ledger_is_incomplete_not_success(self):
        result, code, _ = self.run_inspect(ledger=False)
        self.assertEqual(code, 4)
        self.assertEqual(result["status"], "read_only_incomplete")
        self.assertEqual(result["ownership_ledger"]["status"], "not_present")

    def test_operator_timeout_is_bounded_and_invalid_value_never_connects(self):
        result, code, conn = self.run_inspect(statement_timeout_ms=1_800_000)
        self.assertEqual(code, 0)
        self.assertEqual(result["statement_timeout_ms"], 1_800_000)
        self.assertIn("SET LOCAL statement_timeout = '1800000ms'", [sql for sql, _ in conn.statements])
        called = False
        def unexpected_connection():
            nonlocal called
            called = True
            raise AssertionError("must not connect for an invalid timeout")
        result, code = inspect_target("INKAR", unexpected_connection, 3_600_001)
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "statement_timeout_out_of_range")
        self.assertFalse(called)

    def test_ownership_group_must_reconcile_to_target_group(self):
        result, code, _ = self.run_inspect(ownership_total=4)
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "ownership_inventory_count_mismatch")

    def test_missing_target_and_unconfirmed_read_only_are_failures(self):
        result, code, _ = self.run_inspect(target=False)
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "target_table_missing")
        result, code, _ = self.run_inspect(read_only="off")
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "read_only_transaction_not_confirmed")

    def test_timeout_or_permission_error_is_safe_failure(self):
        result, code, conn = self.run_inspect(fail_at="SELECT granularity")
        self.assertEqual(code, 2)
        self.assertNotEqual(result["status"], "read_only_complete")
        self.assertNotIn("secret", str(result))
        self.assertIn("ROLLBACK", [sql for sql, _ in conn.statements])

    def test_unverified_close_cannot_report_success(self):
        result, code, _ = self.run_inspect(close_ok=False)
        self.assertEqual(code, 2)
        self.assertEqual(result["status"], "read_failed")
        self.assertEqual(result["transaction_end"], "unverified")

    def test_unknown_percentile_type_and_nonidle_connection_fail_closed(self):
        conn = _Connection()
        original_cursor = conn.cursor
        def cursor_with_bad_type():
            cursor = original_cursor()
            execute = cursor.execute
            def wrapped(sql, params=None):
                execute(sql, params)
                if "FROM information_schema.columns" in sql and params == ("public", "dashboard_data_de"):
                    cursor._rows[-1] = ("wert_percentile", "text", "text")
            cursor.execute = wrapped
            return cursor
        conn.cursor = cursor_with_bad_type
        result, code = inspect_target("INKAR", lambda: conn)
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "percentile_column_type_incompatible")
        result, code, _ = self.run_inspect()
        # Idle is checked before any SQL; simulate an owned connection already in a transaction.
        bad = _Connection()
        bad.info.transaction_status = 2
        result, code = inspect_target("INKAR", lambda: bad)
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "database_connection_not_idle")

    def test_dump_character_varying_types_are_supported_but_incompatible_type_is_rejected(self):
        result, code, _ = self.run_inspect(target_char_varying=True)
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "read_only_complete")
        result, code, _ = self.run_inspect(source_type_override=("jsonb", "jsonb"))
        self.assertEqual(code, 2)
        self.assertEqual(result["error_class"], "target_key_columns_incompatible")


if __name__ == "__main__":
    unittest.main()
