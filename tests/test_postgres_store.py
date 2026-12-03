from copy import deepcopy
from decimal import Decimal
import json
import unittest

from mosidi_importservice.engine import PreparedSource, Record, SourcePlan, run_sources
from mosidi_importservice.postgres_store import PostgresStore, PostgresStoreError


class FakeConnection:
    """Narrow DB-API fake that checks SQL bindings and models atomic rollback."""
    def __init__(self):
        self.rows = {}
        self.mapping = {}
        self.history = []
        self.next_id = 1
        self.commits = 0
        self.rollbacks = 0
        self.calls = []
        self.fail_insert = False
        self.fail_history = False
        self.legacy_public = False
        self.pipeline_objects = []
        self.versions = [1, 2]
        self.transaction_status = 0

    def get_transaction_status(self):
        return self.transaction_status

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1
        self.snapshot = deepcopy((self.rows, self.mapping, self.next_id, self.history))

    def rollback(self):
        self.rollbacks += 1
        self.rows, self.mapping, self.next_id, self.history = self.snapshot


class FakeCursor:
    def __init__(self, db):
        self.db = db
        self.result = []
        self.rowcount = -1

    def execute(self, sql, params=None):
        params = params or ()
        self.db.calls.append((sql, params))
        if "%s" in sql and sql.count("%s") != len(params):
            raise AssertionError("all SQL values must use bound parameters")
        self.rowcount = 0
        if "pg_advisory_xact_lock" in sql or sql.startswith("LOCK TABLE") or "CREATE TABLE" in sql or sql.startswith("CREATE SCHEMA") or "INSERT INTO pipeline_meta.mosidi_import_schema_migrations" in sql:
            return
        if "WHERE n.nspname='public'" in sql:
            self.result = [("mosidi_import_record_map",)] if self.db.legacy_public else []
            return
        if "SELECT 1 FROM pg_namespace" in sql:
            self.result = [(1,)] if self.db.pipeline_objects else []
            return
        if "WHERE n.nspname=%s AND c.relkind IN" in sql:
            self.result = list(self.db.pipeline_objects)
            return
        if "SELECT c.relname, c.relkind FROM pg_class" in sql or "SELECT c.relname,c.relkind FROM pg_class" in sql:
            self.result = list(self.db.pipeline_objects) if "c.relname = ANY(%s)" in sql else []
            return
        if "SELECT column_name, data_type, is_nullable, is_identity FROM information_schema.columns" in sql:
            table = params[1]
            schemas = {
                "mosidi_import_schema_migrations": [("version", "integer", "NO", "NO"), ("applied_at", "timestamp with time zone", "NO", "NO")],
                "mosidi_import_record_map": [("source_id", "text", "NO", "NO"), ("source_key", "text", "NO", "NO"), ("target_id", "integer", "YES", "NO"), ("active", "boolean", "NO", "NO")],
                "mosidi_import_change_history": [("event_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"), ("source_key", "text", "NO", "NO"), ("operation", "text", "NO", "NO"), ("target_id", "integer", "NO", "NO"), ("before_state", "jsonb", "YES", "NO"), ("after_state", "jsonb", "YES", "NO"), ("occurred_at", "timestamp with time zone", "NO", "NO")],
            }
            self.result = schemas[table]
            return
        if "pg_get_constraintdef" in sql:
            table = params[0].split(".")[1]
            constraints = {
                "mosidi_import_schema_migrations": [("p", "PRIMARY KEY (version)", "pk")],
                "mosidi_import_record_map": [("c", "CHECK (((active AND (target_id IS NOT NULL)) OR ((NOT active) AND (target_id IS NULL))))", "ck"), ("p", "PRIMARY KEY (source_id, source_key)", "pk"), ("u", "UNIQUE (target_id)", "uq")],
                "mosidi_import_change_history": [("p", "PRIMARY KEY (event_id)", "pk"), ("c", "CHECK (operation IN ('add', 'change', 'delete'))", "ck1"), ("c", "CHECK (valid state)", "ck2")],
            }
            self.result = constraints[table]
            return
        if "SELECT version FROM pipeline_meta.mosidi_import_schema_migrations" in sql:
            self.result = [(version,) for version in self.db.versions]
            return
        if "SELECT c.relkind FROM pg_class" in sql:
            self.result = [("r",)]
            return
        elif "SELECT column_name, data_type, is_nullable, is_identity FROM information_schema.columns" in sql:
            self.result = [("event_id", "bigint", "NO", "YES"), ("source_id", "text", "NO", "NO"),
                           ("source_key", "text", "NO", "NO"), ("operation", "text", "NO", "NO"),
                           ("target_id", "integer", "NO", "NO"), ("before_state", "jsonb", "YES", "NO"),
                           ("after_state", "jsonb", "YES", "NO"), ("occurred_at", "timestamp with time zone", "NO", "NO")]
            return
        elif "SELECT count(*) FILTER (WHERE contype='p')" in sql:
            self.result = [(1, 2)]
            return
        if "SELECT EXISTS(SELECT 1 FROM pg_attribute" in sql:
            self.result = [(False,)]
        elif "JOIN unnest(" in sql:
            indicators, granularities, src = params
            pairs = set(zip(indicators, granularities))
            self.result = [(1,) for row in self.db.rows.values()
                           if row["source"] != src and (row["indikator"], row["granularity"]) in pairs][:1]
        elif "SELECT d.id FROM public.dashboard_data_de" in sql:
            src = params[0]
            mapped_ids = {row["target_id"] for (owner, _), row in self.db.mapping.items()
                          if owner == src and row["active"]}
            self.result = [(row_id,) for row_id, row in self.db.rows.items()
                           if row["source"] == src and row_id not in mapped_ids][:1]
        elif "SELECT source_key, target_id, active" in sql:
            self.result = [(key, value["target_id"], value["active"])
                           for (src, key), value in self.db.mapping.items() if src == params[0]]
        elif "SELECT m.source_key, d.indikator" in sql:
            src = params[0]
            self.result = []
            for (owner, key), maprow in self.db.mapping.items():
                if owner == src and maprow["active"]:
                    row = self.db.rows[maprow["target_id"]]
                    self.result.append((key, row["indikator"], row["kennziffer"], row["wert"],
                                        row["zeitbezug"], row["granularity"], row["source"], row["data_type"]))
        elif sql.startswith("UPDATE public.dashboard_data_de SET"):
            indikator, kennziffer, wert, zeit, granularity, source, data_type, row_id, expected = params
            row = self.db.rows.get(row_id)
            if row is not None and row["source"] == expected:
                row.update(indikator=indikator, kennziffer=kennziffer, wert=wert,
                           zeitbezug=zeit, granularity=granularity, source=source, data_type=data_type)
                self.rowcount = 1
        elif sql.startswith("INSERT INTO public.dashboard_data_de"):
            if self.db.fail_insert:
                raise RuntimeError("simulated insert failure")
            names = ("indikator", "kennziffer", "wert", "zeitbezug", "granularity", "source", "data_type")
            self.db.rows[self.db.next_id] = dict(zip(names, params))
            self.result = [(self.db.next_id,)]
            self.db.next_id += 1
        elif sql.startswith("INSERT INTO pipeline_meta.mosidi_import_record_map"):
            src, key, row_id = params
            self.db.mapping[(src, key)] = {"target_id": row_id, "active": True}
        elif sql.startswith("UPDATE pipeline_meta.mosidi_import_record_map SET target_id=NULL"):
            src, key = params
            self.db.mapping[(src, key)] = {"target_id": None, "active": False}
        elif sql.startswith("UPDATE pipeline_meta.mosidi_import_record_map SET target_id="):
            row_id, src, key = params
            self.db.mapping[(src, key)] = {"target_id": row_id, "active": True}
        elif sql.startswith("UPDATE pipeline_meta.mosidi_import_record_map SET active=TRUE"):
            src, key = params
            self.db.mapping[(src, key)]["active"] = True
        elif "SELECT indikator, kennziffer, wert, zeitbezug, granularity, source, data_type" in sql:
            row = self.db.rows.get(params[0])
            self.result = [tuple(row[name] for name in ("indikator", "kennziffer", "wert", "zeitbezug", "granularity", "source", "data_type"))] if row else []
        elif "INSERT INTO pipeline_meta.mosidi_import_change_history" in sql:
            if self.db.fail_history:
                raise RuntimeError("simulated history failure")
            src, key, operation, target_id, before, after = params
            self.db.history.append((src, key, operation, target_id, before, after))
        elif "SELECT source FROM public.dashboard_data_de" in sql:
            row = self.db.rows.get(params[0])
            self.result = [(row["source"],)] if row else []
        elif sql.startswith("DELETE FROM public.dashboard_data_de"):
            row_id, src = params
            row = self.db.rows.get(row_id)
            if row is not None and row["source"] == src:
                del self.db.rows[row_id]
                self.rowcount = 1
        else:
            raise AssertionError(f"unexpected SQL: {sql}")

    def fetchone(self):
        return self.result.pop(0) if self.result else None

    def fetchall(self):
        rows, self.result = self.result, []
        return rows

    def close(self):
        pass


def rec(key="k1", *, source="inkar-2025", kennziffer="00123", wert="7.00", indikator="A"):
    return Record(key, {"columns": {"indikator": indikator, "kennziffer": kennziffer,
                                     "wert": wert, "zeitbezug": 2025, "granularity": "Gemeinden",
                                     "source": source, "data_type": "rate"}})


class PostgresStoreTests(unittest.TestCase):
    def setUp(self):
        self.db = FakeConnection()
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        self.store = PostgresStore(self.db)

    def test_existing_caller_transaction_is_neither_committed_nor_rolled_back(self):
        self.db.transaction_status = 2
        with self.assertRaisesRegex(PostgresStoreError, "idle"):
            with self.store.transaction("inkar-2025"):
                self.fail("caller transaction must not be entered")
        with self.assertRaisesRegex(PostgresStoreError, "idle"):
            self.store.provision()
        self.assertEqual((self.db.commits, self.db.rollbacks), (0, 0))

    def test_source_isolation_decimal_and_leading_zero_key_survive_repeat(self):
        with self.store.transaction("inkar-2025"):
            self.assertEqual(self.store.read_source("inkar-2025"), [])
            self.store.replace_source("inkar-2025", [rec()])
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        with self.store.transaction("another-source"):
            self.store.replace_source("another-source", [rec("other", source="another-source", indikator="B")])
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        with self.store.transaction("inkar-2025"):
            prior = self.store.read_source("inkar-2025")
            self.assertEqual(prior[0].value["columns"]["kennziffer"], "00123")
            self.assertEqual(prior[0].value["columns"]["wert"], "7.00")
            self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual(len(self.db.rows), 2)
        self.assertEqual(self.db.rows[1]["wert"], Decimal("7.00"))
        self.assertEqual(self.db.rows[1]["kennziffer"], "00123")
        self.assertEqual([event[2] for event in self.db.history], ["add", "add"])

    def test_unmapped_existing_source_rows_fail_closed(self):
        self.db.rows[9] = {"source": "inkar-2025"}
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        with self.assertRaises(PostgresStoreError):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual(self.db.rollbacks, 1)

    def test_foreign_indicator_and_level_collision_rolls_back(self):
        with self.store.transaction("foreign"):
            self.store.replace_source("foreign", [rec("f", source="foreign")])
        with self.assertRaises(PostgresStoreError):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual(len(self.db.rows), 1)
        self.assertEqual(next(iter(self.db.rows.values()))["source"], "foreign")
        self.assertEqual([event[2] for event in self.db.history], ["add"])
        self.assertTrue(any(sql.startswith("LOCK TABLE public.dashboard_data_de") for sql, _ in self.db.calls))

    def test_same_indicator_in_other_level_does_not_collide(self):
        other = rec("f", source="foreign")
        other.value["columns"]["granularity"] = "Kreise"
        with self.store.transaction("foreign"):
            self.store.replace_source("foreign", [other])
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual(len(self.db.rows), 2)

    def test_changed_or_missing_owned_target_row_fails_closed(self):
        self.db.rows[4] = {"indikator": "A", "kennziffer": "00123", "wert": Decimal("7.00"),
                           "zeitbezug": 2025, "granularity": "Gemeinden", "source": "changed-source",
                           "data_type": "rate"}
        self.db.mapping[("inkar-2025", "k1")] = {"target_id": 4, "active": True}
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        with self.assertRaises(PostgresStoreError):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec()])
        self.assertIn(4, self.db.rows)
        self.assertEqual(self.db.rows[4]["source"], "changed-source")

    def test_mismatched_source_rejected_before_target_write(self):
        with self.assertRaises(PostgresStoreError):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec(source="other")])
        self.assertFalse(any("INSERT INTO public.dashboard_data_de" in sql for sql, _ in self.db.calls))

    def test_delete_only_mapped_source_rows_and_keep_tombstone(self):
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [rec(), rec("k2", kennziffer="00008")])
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual(set(self.db.rows), {1})
        self.assertEqual(self.db.mapping[("inkar-2025", "k2")], {"target_id": None, "active": False})
        self.assertEqual([event[2] for event in self.db.history], ["add", "add", "delete"])

    def test_database_failure_rolls_back_target_and_map(self):
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        self.db.fail_insert = True
        with self.assertRaises(RuntimeError):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual(self.db.rows, {})
        self.assertEqual(self.db.mapping, {})
        self.assertEqual(self.db.history, [])
        self.assertEqual(self.db.rollbacks, 1)

    def test_history_captures_add_change_delete_and_noop_only_once(self):
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [rec()])
        added = self.db.history[-1]
        self.assertEqual((added[2], added[4], json.loads(added[5])["kennziffer"]), ("add", None, "00123"))
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [rec(wert="8.00")])
        changed = self.db.history[-1]
        self.assertEqual((changed[2], json.loads(changed[4])["wert"], json.loads(changed[5])["wert"]), ("change", "7.00", "8.00"))
        history_len = len(self.db.history)
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [rec(wert="8.00")])
        self.assertEqual(len(self.db.history), history_len)
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [])
        deleted = self.db.history[-1]
        self.assertEqual((deleted[2], json.loads(deleted[4])["wert"], deleted[5]), ("delete", "8.00", None))

    def test_history_failure_rolls_back_prior_target_and_mapping_writes(self):
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        self.db.fail_history = True
        with self.assertRaises(RuntimeError):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec()])
        self.assertEqual((self.db.rows, self.db.mapping, self.db.history), ({}, {}, []))
        self.assertEqual(self.db.rollbacks, 1)

    def test_decimal_comma_and_noninteger_year_rejected(self):
        for record in (rec(wert="7,00"), Record("bad-year", {"columns": {**rec().value["columns"], "zeitbezug": "2025"}})):
            with self.assertRaises(PostgresStoreError):
                with self.store.transaction("inkar-2025"):
                    self.store.replace_source("inkar-2025", [record])

    def test_whitespace_only_target_identity_is_rejected(self):
        for field in ("indikator", "kennziffer", "granularity"):
            columns = dict(rec().value["columns"])
            columns[field] = "  \t "
            with self.subTest(field=field), self.assertRaises(PostgresStoreError):
                with self.store.transaction("inkar-2025"):
                    self.store.replace_source("inkar-2025", [Record("invalid", {"columns": columns})])
        self.assertEqual(self.db.rows, {})

    def test_different_source_keys_cannot_share_target_identity(self):
        with self.assertRaisesRegex(PostgresStoreError, "same target identity"):
            with self.store.transaction("inkar-2025"):
                self.store.replace_source("inkar-2025", [rec("first"), rec("second")])
        self.assertEqual((self.db.rows, self.db.mapping, self.db.history), ({}, {}, []))

    def test_optional_data_type_normalizes_for_stable_comparison(self):
        columns = dict(rec().value["columns"])
        del columns["data_type"]
        record = Record("optional", {"columns": columns})
        with self.store.transaction("inkar-2025"):
            self.store.replace_source("inkar-2025", [record])
        self.db.snapshot = deepcopy((self.db.rows, self.db.mapping, self.db.next_id, self.db.history))
        with self.store.transaction("inkar-2025"):
            self.assertEqual(self.store.read_source("inkar-2025")[0].value["columns"]["data_type"], None)
            self.store.replace_source("inkar-2025", [record])
        self.assertEqual(len(self.db.rows), 1)

    def test_engine_contract_accepts_numeric_text_on_repeat(self):
        plan = SourcePlan("inkar-2025", lambda: PreparedSource([rec()]))
        first = run_sources([plan], self.store)
        second = run_sources([plan], self.store)
        self.assertEqual(first["sources"][0]["status"], "success")
        self.assertEqual((second["sources"][0]["added"], second["sources"][0]["changed"],
                          second["sources"][0]["deleted"]), (0, 0, 0))

    def test_provision_only_creates_namespaced_tables(self):
        self.store.provision()
        ddl = [sql for sql, _ in self.db.calls if sql.startswith("CREATE TABLE")]
        self.assertEqual(len(ddl), 3)
        self.assertTrue(all("mosidi_import_" in sql for sql in ddl))
        self.assertTrue(all(sql.startswith("CREATE TABLE pipeline_meta.") for sql in ddl))
        self.assertTrue(any(sql.startswith("CREATE SCHEMA pipeline_meta") for sql, _ in self.db.calls))
        self.assertFalse(any("CREATE TABLE public.dashboard_data_de" in sql for sql in ddl))

    def test_provision_refuses_legacy_public_namespace_without_adopting_it(self):
        self.db.legacy_public = True
        with self.assertRaises(PostgresStoreError):
            self.store.provision()
        self.assertFalse(any(sql.startswith("CREATE SCHEMA pipeline_meta") for sql, _ in self.db.calls))
        self.assertEqual(self.db.commits, 0)

    def test_provision_refuses_partial_pipeline_meta_group(self):
        self.db.pipeline_objects = [("mosidi_import_record_map", "r")]
        with self.assertRaises(PostgresStoreError):
            self.store.provision()
        self.assertFalse(any(sql.startswith("CREATE TABLE") for sql, _ in self.db.calls))
        self.assertEqual(self.db.commits, 0)

    def test_namespace_accepts_only_structurally_valid_v1_for_explicit_upgrade(self):
        self.db.pipeline_objects = [("mosidi_import_record_map", "r"),
                                    ("mosidi_import_schema_migrations", "r")]
        self.db.versions = [1]
        PostgresStore._prepare_namespace(FakeCursor(self.db))
        self.db.versions = [2]
        with self.assertRaises(PostgresStoreError):
            PostgresStore._prepare_namespace(FakeCursor(self.db))


if __name__ == "__main__":
    unittest.main()
