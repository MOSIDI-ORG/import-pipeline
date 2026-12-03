import sys
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from mosidi_importservice.wfs_municipality_insert_test import (
    CANDIDATE_MANIFEST_SHA256,
    CANDIDATE_STAGE_SHA256,
    CONFIRMATION,
    MunicipalityInsertTestError,
    _PROPERTY_TYPES,
    _check_exact_schema,
    _validate_feature_rows,
    apply_missing_municipalities_test,
)


def feature(index):
    ags = ("07", "09", "13", "16")[index % 4] + f"{index:06d}"
    ars = ags[:5] + f"{index:04d}" + ags[-3:]
    props = {key: "x" for key in _PROPERTY_TYPES}
    props.update({
        "objid": f"obj-{index}", "beginn": "2020/01/01 00:00:00", "ade": 4, "gf": 4,
        "bsg": 1, "ars": ars, "ags": ags, "sdv_ars": ars, "gen": f"Gemeinde {index}",
        "ibz": 1, "lkz": None, "nationalco": None, "wsk": "2023/01/01 00:00:00",
    })
    return {"properties": props, "geometry": {"type": "MultiPolygon", "coordinates": []}}


def candidates():
    return {feature(i)["properties"]["ags"]: feature(i) for i in range(32)}


class Cursor:
    def __init__(self, schema):
        self.schema = schema
        self.result = []

    def execute(self, sql, params=None):
        if "information_schema.columns" in sql:
            self.result = self.schema
        elif "pg_get_serial_sequence" in sql:
            self.result = [('public."VG250_GEM_id_seq"',)]
        elif "geometry_columns" in sql:
            self.result = [("MULTIPOLYGON", 4326, 2)]
        elif "pg_constraint" in sql:
            self.result = [("p", "primary key (id)")]
        elif "pg_index" in sql:
            self.result = [(True,)]
        elif "pg_class c" in sql:
            self.result = [("r", False, False, False, False, False)]
        else:
            raise AssertionError("Unexpected SQL in schema-only test")

    def fetchall(self):
        return self.result

    def fetchone(self):
        return self.result[0] if self.result else None


class SchemaConnection:
    def __init__(self, schema): self._cursor = Cursor(schema)
    def cursor(self): return self._cursor


def expected_schema():
    schema = [("id", "integer", "NO", "NO", "NEVER", None,
               'nextval(\'public."VG250_GEM_id_seq"\'::regclass)'),
              ("geom", "USER-DEFINED", "YES", "NO", "NEVER", None, None)]
    schema.extend((name, typ, "YES", "NO", "NEVER", length, None)
                  for name, (typ, length) in _PROPERTY_TYPES.items())
    return schema


class WriteCursor:
    def __init__(self, connection):
        self.connection = connection
        self.result = []

    def __enter__(self): return self
    def __exit__(self, *_): return False

    def execute(self, sql, params=None):
        if "information_schema.columns" in sql:
            self.result = expected_schema()
        elif "pg_get_serial_sequence" in sql:
            self.result = [('public."VG250_GEM_id_seq"',)]
        elif "geometry_columns" in sql:
            self.result = [("MULTIPOLYGON", 4326, 2)]
        elif "pg_constraint" in sql:
            self.result = [("p", "primary key (id)")]
        elif "pg_index" in sql:
            self.result = [(True,)]
        elif "pg_class c" in sql:
            self.result = [("r", False, False, False, False, False)]
        elif "WHERE ags=ANY" in sql:
            self.result = self.connection.existing
        elif "WITH candidate AS" in sql:
            self.result = [(17,)]
        elif sql.startswith("INSERT INTO"):
            self.connection.insert_calls += 1
            if self.connection.fail_on_insert == self.connection.insert_calls:
                raise RuntimeError("synthetic insert failure")
            props = dict(zip(_PROPERTY_TYPES, params[:-1]))
            self.result = [(self.connection.insert_calls, props["ags"], props["ars"],
                            props["gen"], props["gf"], True, 4326, "ST_MultiPolygon")]
        else:
            self.result = []

    def fetchall(self): return self.result
    def fetchone(self): return self.result[0] if self.result else None


class WriteConnection:
    autocommit = False
    info = SimpleNamespace(transaction_status=SimpleNamespace(name="IDLE"))

    def __init__(self, *, existing=(), fail_on_insert=None):
        self.existing = list(existing)
        self.fail_on_insert = fail_on_insert
        self.insert_calls = 0
        self.committed = False
        self.rolled_back = False

    def cursor(self): return WriteCursor(self)

    @contextmanager
    def transaction(self):
        try:
            yield
        except Exception:
            self.rolled_back = True
            raise
        else:
            self.committed = True


class TestGuard:
    _config = SimpleNamespace(project="mosidi-test-123456abcdef")

    def check(self, _connection):
        return SimpleNamespace(identity=SimpleNamespace(compose_project=self._config.project))


def apply_with_mocks(connection):
    stage = Path("D:/mosidi-test/review_stage_20261201_32_missing_ags/features.jsonl.gz")
    with patch("mosidi_importservice.wfs_municipality_insert_test._require_live_docker_guard"), \
         patch("mosidi_importservice.wfs_municipality_insert_test._load_candidate",
               return_value=(_validate_feature_rows(candidates(), confirmation=CONFIRMATION),
                             CANDIDATE_STAGE_SHA256, CANDIDATE_MANIFEST_SHA256, 32)), \
         patch("mosidi_importservice.wfs_municipality_insert_test._validate_manifest",
               return_value=CANDIDATE_MANIFEST_SHA256):
        return apply_missing_municipalities_test(
            connection, stage, TestGuard(), confirmation=CONFIRMATION,
        )


class MunicipalityInsertTest(unittest.TestCase):
    def test_exact_32_candidate_rows_are_normalized(self):
        rows = _validate_feature_rows(candidates(), confirmation=CONFIRMATION)
        self.assertEqual(len(rows), 32)
        self.assertEqual(rows[0][1]["beginn"].isoformat(), "2020-01-01")
        self.assertIsNone(rows[0][1]["lkz"])
        self.assertEqual(rows[0][0], "07000000")

    def test_requires_explicit_confirmation_and_exact_property_allowlist(self):
        with self.assertRaises(MunicipalityInsertTestError):
            _validate_feature_rows(candidates(), confirmation="")
        mutated = candidates()
        mutated["07000000"]["properties"]["unapproved"] = "value"
        with self.assertRaises(MunicipalityInsertTestError):
            _validate_feature_rows(mutated, confirmation=CONFIRMATION)

    def test_rejects_duplicate_ars_and_unresolved_null_substitution(self):
        mutated = candidates()
        mutated["09000001"]["properties"]["ars"] = mutated["07000000"]["properties"]["ars"]
        with self.assertRaises(MunicipalityInsertTestError):
            _validate_feature_rows(mutated, confirmation=CONFIRMATION)
        mutated = candidates()
        mutated["07000000"]["properties"]["nationalco"] = "invented"
        with self.assertRaises(MunicipalityInsertTestError):
            _validate_feature_rows(mutated, confirmation=CONFIRMATION)

    def test_rejects_non_multipolygon_geometry(self):
        mutated = candidates()
        mutated["07000000"]["geometry"]["type"] = "Polygon"
        with self.assertRaises(MunicipalityInsertTestError):
            _validate_feature_rows(mutated, confirmation=CONFIRMATION)

    def test_exact_target_schema_accepts_dump_shape_and_rejects_extra_column(self):
        from mosidi_importservice.wfs_municipality_insert_test import _PROPERTY_TYPES
        schema = [("id", "integer", "NO", "NO", "NEVER", None,
                   'nextval(\'public."VG250_GEM_id_seq"\'::regclass)'),
                  ("geom", "USER-DEFINED", "YES", "NO", "NEVER", None, None)]
        schema.extend((name, typ, "YES", "NO", "NEVER", length, None)
                      for name, (typ, length) in _PROPERTY_TYPES.items())
        # PostgreSQL's information_schema is ordered by table ordinal; this test
        # intentionally supplies an arbitrary order to verify name-based checks.
        with patch("mosidi_importservice.wfs_municipality_insert_test._plain_table"):
            _check_exact_schema(Cursor(schema))
            with self.assertRaises(MunicipalityInsertTestError):
                _check_exact_schema(Cursor(schema + [("unexpected", "text", "YES", "NO", "NEVER", None, None)]))

    def test_unpinned_guard_fails_before_database_transaction(self):
        class NoDatabase:
            autocommit = False
            info = SimpleNamespace(transaction_status=SimpleNamespace(name="IDLE"))
            def cursor(self): raise AssertionError("database must not be touched")
            def transaction(self): raise AssertionError("database must not be touched")

        stage = Path("Z:/not-accessed/features.jsonl.gz")
        with self.assertRaises(MunicipalityInsertTestError), patch(
            "mosidi_importservice.wfs_municipality_insert_test._require_live_docker_guard",
            side_effect=RuntimeError("not pinned"),
        ):
            apply_missing_municipalities_test(
                NoDatabase(), stage, object(), confirmation=CONFIRMATION,
            )

    def test_mocked_success_runs_full_control_flow_and_reports_commit(self):
        connection = WriteConnection()
        result = apply_with_mocks(connection)
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["commit_status"], "committed")
        self.assertEqual(result["rows_inserted"], 32)
        self.assertEqual(result["overlap_features"], 17)
        self.assertEqual(connection.insert_calls, 32)
        self.assertTrue(connection.committed)
        self.assertFalse(connection.rolled_back)

    def test_existing_ags_aborts_before_any_insert(self):
        connection = WriteConnection(existing=[("07000000",)])
        with self.assertRaises(MunicipalityInsertTestError) as caught:
            apply_with_mocks(connection)
        self.assertEqual(caught.exception.commit_status, "not_started")
        self.assertEqual(connection.insert_calls, 0)
        self.assertFalse(connection.committed)
        self.assertTrue(connection.rolled_back)

    def test_error_after_write_start_requires_reconciliation(self):
        connection = WriteConnection(fail_on_insert=3)
        with self.assertRaises(MunicipalityInsertTestError) as caught:
            apply_with_mocks(connection)
        self.assertEqual(caught.exception.commit_status, "unknown")
        self.assertIn("reconciliation", str(caught.exception))
        self.assertEqual(connection.insert_calls, 3)
        self.assertFalse(connection.committed)
        self.assertTrue(connection.rolled_back)


if __name__ == "__main__":
    unittest.main()
