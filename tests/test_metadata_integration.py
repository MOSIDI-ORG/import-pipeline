import unittest

from mosidi_importservice.metadata_integration import (
    MetadataIntegrationError, ensure_inkar_metadata, prepare_inkar_metadata_rows,
    insert_inkar_metadata, sync_inkar_catalog_from_stage,
)
from mosidi_importservice.inkar_bulk import INKARBulkError
from mosidi_importservice.inkar_bulk_apply import apply_prepared_inkar_stage
from mosidi_importservice.inkar_bulk import INKARBulkError
from mosidi_importservice.inkar_bulk_apply import apply_prepared_inkar_stage


class _Cursor:
    def __init__(self, results=()):
        self.results = list(results or ())
        self.calls = []
        self.closed = False
        self.connection = None
        self.rowcount = 0

    def execute(self, sql, params=None):
        self.calls.append((sql, params))

    def fetchone(self):
        return self.results.pop(0) if self.results else None

    def close(self):
        self.closed = True


class _Connection:
    autocommit = False

    def __init__(self, existing=None, status=2):
        self.info = type("Info", (), {"transaction_status": status})()
        self.test_cursor = _Cursor(existing)

    def cursor(self):
        self.test_cursor.connection = self
        return self.test_cursor


def valid_metadata():
    return {
        "table_name": "Arbeitslosenquote",
        "dcatde_politicalgeocodingleveluri": "Gemeindeebene",
        "dct_catalog_publisher": "INKAR",
        "dcat_ap_id": "Arbeitslosenquote_Gemeindeebene_INKAR",
    }


class MetadataIntegrationTests(unittest.TestCase):
    def test_inserts_explicit_metadata_and_optional_view_refresh(self):
        connection = _Connection()
        insert_inkar_metadata(connection, valid_metadata(), refresh_source_granularities=True)
        self.assertEqual(len(connection.test_cursor.calls), 3)
        self.assertIn("INSERT INTO public.table_metadata", connection.test_cursor.calls[1][0])
        self.assertEqual(connection.test_cursor.calls[2][0],
                         "REFRESH MATERIALIZED VIEW public.source_granularities")
        self.assertTrue(connection.test_cursor.closed)

    def test_refuses_existing_identity_without_mutation(self):
        connection = _Connection()
        connection.test_cursor.results = [(1,)]
        with self.assertRaisesRegex(MetadataIntegrationError, "already exists"):
            insert_inkar_metadata(connection, valid_metadata())
        self.assertEqual(len(connection.test_cursor.calls), 1)

    def test_requires_active_transaction_and_explicit_source(self):
        with self.assertRaisesRegex(MetadataIntegrationError, "active"):
            insert_inkar_metadata(_Connection(status=0), valid_metadata())
        metadata = valid_metadata()
        metadata["dct_catalog_publisher"] = "other"
        with self.assertRaisesRegex(MetadataIntegrationError, "Publisher"):
            insert_inkar_metadata(_Connection(), metadata)

    def test_rejects_geometry_columns_and_non_source_specific_ids(self):
        metadata = valid_metadata()
        metadata["dct_bbox"] = "not SQL geometry"
        with self.assertRaisesRegex(MetadataIntegrationError, "column"):
            insert_inkar_metadata(_Connection(), metadata)
        metadata = valid_metadata()
        metadata["dcat_ap_id"] = "indicator"
        with self.assertRaisesRegex(MetadataIntegrationError, "source-specific"):
            insert_inkar_metadata(_Connection(), metadata)
        metadata["dcat_ap_id"] = "another_Gemeindeebene_INKAR"
        with self.assertRaisesRegex(MetadataIntegrationError, "source-specific"):
            insert_inkar_metadata(_Connection(), metadata)

    def test_existing_metadata_is_idempotent_only_when_typed_values_match(self):
        connection = _Connection()
        cursor = connection.cursor()
        cursor.results = [(1,), (1,)]
        ensure_inkar_metadata(cursor, valid_metadata())
        self.assertEqual(len([call for call in cursor.calls if "INSERT INTO" in call[0]]), 0)
        comparison_sql = cursor.calls[1][0]
        self.assertIn('"dct_catalog_publisher" IS NOT DISTINCT FROM %s', comparison_sql)

        conflict = _Connection()
        conflict_cursor = conflict.cursor()
        conflict_cursor.results = [(1,), None]
        with self.assertRaisesRegex(MetadataIntegrationError, "conflicts"):
            ensure_inkar_metadata(conflict_cursor, valid_metadata())
        self.assertEqual(len(conflict_cursor.calls), 2)

    def test_insert_then_readback_and_view_refresh_are_caller_transactional(self):
        connection = _Connection()
        cursor = connection.cursor()
        cursor.results = [None, (1,)]
        ensure_inkar_metadata(cursor, valid_metadata())
        self.assertIn("ON CONFLICT (table_name, dcatde_politicalgeocodingleveluri) DO NOTHING",
                      cursor.calls[1][0])
        self.assertEqual(cursor.calls[2][1], ("Arbeitslosenquote", "Gemeindeebene",
                                               "Arbeitslosenquote", "Gemeindeebene",
                                               "INKAR", "Arbeitslosenquote_Gemeindeebene_INKAR"))

    def test_refresh_requires_explicit_rows_and_source_id_is_fixed(self):
        with self.assertRaisesRegex(MetadataIntegrationError, "requires explicit"):
            prepare_inkar_metadata_rows("INKAR", None, refresh_source_granularities=True)
        with self.assertRaisesRegex(MetadataIntegrationError, "restricted"):
            prepare_inkar_metadata_rows("other", [valid_metadata()])
        rows = prepare_inkar_metadata_rows("INKAR", [valid_metadata()],
                                           refresh_source_granularities=True)
        self.assertEqual(len(rows), 1)

    def test_automatic_catalog_sync_derives_rows_and_refreshes_in_same_transaction(self):
        connection = _Connection()
        cursor = connection.cursor()
        cursor.results = [None, None, None]
        counts = sync_inkar_catalog_from_stage(
            cursor, source_id="INKAR", replace_source_scope=True,
        )
        sql = [call[0] for call in cursor.calls]
        self.assertIn("LOCK TABLE public.table_metadata IN SHARE ROW EXCLUSIVE MODE", sql[0])
        self.assertIn("GROUP BY indikator,granularity", sql[1])
        self.assertIn("min(zeitbezug)", sql[1])
        self.assertIn("max(zeitbezug)", sql[1])
        self.assertIn("year_start < 1 OR year_end > 294276", sql[2])
        self.assertIn("make_date(d.year_start,1,1)::timestamp", sql[5])
        self.assertIn("UPDATE public.table_metadata m SET dcat_ap_id=", sql[5])
        self.assertNotIn("dct_title", sql[5])
        self.assertIn("|| '_' || d.granularity || '_INKAR'", sql[6])
        self.assertIn("make_date(d.year_start,1,1)::timestamp", sql[6])
        self.assertIn("dct_catalog_publisher='INKAR'", sql[7])
        self.assertEqual(sql[-1], "REFRESH MATERIALIZED VIEW public.source_granularities")
        self.assertEqual(counts, {"inserted": 0, "updated": 0, "deleted": 0})

    def test_automatic_catalog_sync_preserves_existing_title(self):
        connection = _Connection()
        cursor = connection.cursor()
        cursor.results = [None, None, None]
        sync_inkar_catalog_from_stage(
            cursor, source_id="INKAR", replace_source_scope=False,
        )
        update_sql = cursor.calls[5][0]
        self.assertIn("dct_temporal_startdata=make_date(d.year_start,1,1)::timestamp", update_sql)
        self.assertNotIn("SET dct_title", update_sql)
        self.assertIn("ROW(m.dcat_ap_id,m.dct_temporal_startdata,m.dct_temporal_enddate)",
                      update_sql)
        self.assertIn("'indikator',d.indikator", cursor.calls[6][0])

    def test_automatic_catalog_sync_conflict_fails_before_mutation(self):
        connection = _Connection()
        cursor = connection.cursor()
        cursor.results = [None, None, (1,)]
        with self.assertRaisesRegex(MetadataIntegrationError, "foreign or non-indicator"):
            sync_inkar_catalog_from_stage(
                cursor, source_id="INKAR", replace_source_scope=True,
            )
        self.assertEqual(len(cursor.calls), 5)
        self.assertNotIn("UPDATE public.table_metadata", cursor.calls[-1][0])
        self.assertNotIn("DELETE FROM public.table_metadata", cursor.calls[-1][0])

    def test_automatic_catalog_sync_rejects_unclassified_old_inkar_rows(self):
        connection = _Connection()
        cursor = connection.cursor()
        cursor.results = [None, (1,)]
        with self.assertRaisesRegex(MetadataIntegrationError, "unresolved type"):
            sync_inkar_catalog_from_stage(
                cursor, source_id="INKAR", replace_source_scope=True,
            )
        self.assertEqual(len(cursor.calls), 4)

    def test_automatic_catalog_sync_requires_inkar_and_active_transaction(self):
        with self.assertRaisesRegex(MetadataIntegrationError, "restricted"):
            sync_inkar_catalog_from_stage(_Connection().cursor(),
                                          source_id="other", replace_source_scope=True)
        with self.assertRaisesRegex(MetadataIntegrationError, "active"):
            sync_inkar_catalog_from_stage(_Connection(status=0).cursor(),
                                          source_id="INKAR", replace_source_scope=True)

    def test_explicit_metadata_and_automatic_sync_are_rejected_before_stage_access(self):
        with self.assertRaisesRegex(INKARBulkError, "cannot be combined"):
            apply_prepared_inkar_stage(
                object(), "INKAR", 1, lambda: None,
                metadata_rows=[valid_metadata()], sync_inkar_catalog=True,
            )

    def test_explicit_metadata_and_automatic_sync_are_rejected_before_stage_access(self):
        with self.assertRaisesRegex(INKARBulkError, "cannot be combined"):
            apply_prepared_inkar_stage(
                object(), "INKAR", 1, lambda: None,
                metadata_rows=[valid_metadata()], sync_inkar_catalog=True,
            )


if __name__ == "__main__":
    unittest.main()
