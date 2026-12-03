from contextlib import AbstractContextManager
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mosidi_importservice.engine import Record
from mosidi_importservice.inkar_bulk import (
    INKARBulkError,
    _validate_stage_evidence,
    apply_inkar_bulk_import,
)
from mosidi_importservice.staging import StageResult


class FakeTransaction(AbstractContextManager):
    def __init__(self):
        self.exc_type = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.exc_type = exc_type
        return False


class FakeCopy(AbstractContextManager):
    def __init__(self, cursor):
        self.cursor = cursor

    def __enter__(self):
        return self.cursor.writer

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeWriter:
    def __init__(self):
        self.rows = []

    def write_row(self, row):
        self.rows.append(row)


class FakeCursor:
    def __init__(self):
        self.statements = []
        self.writer = FakeWriter()

    def execute(self, query, params=None):
        self.statements.append(query)

    def copy(self, _query):
        return FakeCopy(self)

    def fetchone(self):
        return None

    def close(self):
        pass


class FakeConnection:
    def __init__(self):
        self.autocommit = False
        self.info = SimpleNamespace(transaction_status=SimpleNamespace(name="IDLE", value=0))
        self.transactions = []
        self.cursors = []

    def transaction(self):
        context = FakeTransaction()
        self.transactions.append(context)
        return context

    def cursor(self):
        cursor = FakeCursor()
        self.cursors.append(cursor)
        return cursor


class INKARStagePinTests(unittest.TestCase):
    def test_equal_count_replacement_is_rejected_before_persistent_apply(self):
        connection = FakeConnection()
        record = Record("synthetic-key", {"columns": {
            "indikator": "synthetic", "kennziffer": "12001001", "wert": "1.0",
            "zeitbezug": 2025, "granularity": "Gemeindeebene", "source": "INKAR:test",
        }})
        replacement_evidence = StageResult(
            Path("D:/stage/inkar.gz"), Path("D:/stage/inkar.gz.complete.json"),
            1, 200, "b" * 64,
        )

        def replacement_stream(*_args, **_kwargs):
            yield record
            return replacement_evidence

        persistent_apply_calls = []
        with patch("mosidi_importservice.inkar_bulk._require_idle_psycopg3_connection"), \
             patch("mosidi_importservice.inkar_bulk._validate_target_schema"), \
             patch("mosidi_importservice.inkar_bulk._validate_destination_state"), \
             patch("mosidi_importservice.inkar_bulk._verify_temp_unique_collations"), \
             patch("mosidi_importservice.inkar_bulk.iter_stage_records",
                   side_effect=replacement_stream), \
             patch("mosidi_importservice.inkar_bulk_apply.apply_prepared_inkar_stage",
                   side_effect=lambda *a, **k: persistent_apply_calls.append(True)):
            with self.assertRaisesRegex(INKARBulkError, "changed after its initial verification"):
                apply_inkar_bulk_import(
                    connection, replacement_evidence.destination, "INKAR:test",
                    lambda item: item, lambda: None,
                    expected_stage_sha256="a" * 64,
                )

        self.assertEqual(len(connection.transactions), 2)
        self.assertIsNotNone(connection.transactions[1].exc_type)
        self.assertEqual(len(connection.cursors[1].writer.rows), 1)
        self.assertFalse(any("LOCK TABLE" in sql for sql in connection.cursors[1].statements))
        self.assertEqual(persistent_apply_calls, [])

    def test_stage_result_count_and_hash_are_both_required(self):
        result = StageResult(Path("D:/stage/a.gz"), Path("D:/stage/a.gz.complete.json"),
                             2, 200, "a" * 64)
        _validate_stage_evidence(result, 2, "a" * 64)
        with self.assertRaisesRegex(INKARBulkError, "evidence.*inconsistent"):
            _validate_stage_evidence(result, 1, "a" * 64)
        with self.assertRaisesRegex(INKARBulkError, "changed after its initial verification"):
            _validate_stage_evidence(result, 2, "b" * 64)


if __name__ == "__main__":
    unittest.main()
