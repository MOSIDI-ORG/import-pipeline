import unittest
from unittest.mock import patch

from mosidi_importservice.engine import ImportFailure, Record
from mosidi_importservice.inkar_bulk_adapter import _prepared_target_record, run_inkar_bulk_source
from mosidi_importservice.postgres_store import PostgresStore


class INKARBulkAdapterTests(unittest.TestCase):
    def test_adapter_passes_explicit_bkg_input_and_replacement_scope_for_inkar_only(self):
        from types import SimpleNamespace
        plan = {"id": "INKAR", "stage_path": "D:/stages/target.gz",
                "mapping": {"source_id": "INKAR", "indicator_fields": ["Indikator"],
                            "expected_stage_sha256": "a" * 64,
                            "bkg_geopackage_path": "/data/input/bkg_vg250_2023.gpkg",
                            "replace_source_scope": True, "sync_inkar_catalog": True}}
        result = SimpleNamespace(source_id="INKAR", records=1, source_records=1,
            accepted_records=1, added=1, changed=0, deleted=0, status="applied",
            omitted_geography_records=0, omitted_geography_deleted=0, omitted_geography_codes=(),
            source_absent_deleted=0, unreferenced_geography_records=0,
            unreferenced_geography_codes=(), bkg_geometries_inserted=2,
            unmanaged_replaced_deleted=3)
        with patch("mosidi_importservice.inkar_bulk_adapter.apply_inkar_bulk_import",
                   return_value=result) as apply:
            row = run_inkar_bulk_source(object(), plan, lambda: None)
        self.assertEqual(apply.call_args.kwargs["bkg_geopackage_path"],
                         "/data/input/bkg_vg250_2023.gpkg")
        self.assertTrue(apply.call_args.kwargs["replace_source_scope"])
        self.assertTrue(apply.call_args.kwargs["sync_inkar_catalog"])
        self.assertEqual((row["bkg_geometries_inserted"],
                          row["unmanaged_replaced_deleted"], row["replace_source_scope"]),
                         (2, 3, True))

    def test_source_scope_replacement_is_rejected_for_non_inkar_id(self):
        plan = {"id": "inkar:other", "stage_path": "D:/stages/target.gz",
                "mapping": {"source_id": "inkar:other", "indicator_fields": ["Indikator"],
                            "expected_stage_sha256": "a" * 64,
                            "replace_source_scope": True}}
        with patch("mosidi_importservice.inkar_bulk_adapter.apply_inkar_bulk_import") as apply:
            with self.assertRaisesRegex(ImportFailure, "limited to source_id INKAR"):
                run_inkar_bulk_source(object(), plan, lambda: None)
        apply.assert_not_called()

    def test_adapter_passes_pinned_stage_and_explicit_mapper_to_atomic_importer(self):
        plan = {"id": "inkar:existing", "stage_path": "D:/stages/target.gz",
                "mapping": {"source_id": "inkar:existing", "indicator_fields": ["Indikator"],
                            "expected_stage_sha256": "a" * 64,
                            "missing_geography": "retain_with_warning",
                            "allowed_missing_geography_codes": ["12000000"],
                            "_prepared_metadata_rows": ({"table_name": "demo"},),
                            "refresh_source_granularities": True}}
        expected = object()
        with patch("mosidi_importservice.inkar_bulk_adapter.apply_inkar_bulk_import",
                   return_value=expected) as apply:
            # The result shape is intentionally represented by a minimal object here;
            # the underlying importer's result contract is covered by its own tests.
            from types import SimpleNamespace
            apply.return_value = SimpleNamespace(source_id="inkar:existing", records=3,
                source_records=3, accepted_records=3, added=2, changed=1, deleted=0,
                status="applied", omitted_geography_records=0, omitted_geography_deleted=0,
                omitted_geography_codes=(), source_absent_deleted=0,
                unreferenced_geography_records=0, unreferenced_geography_codes=())
            row = run_inkar_bulk_source(object(), plan, lambda: None)
        self.assertEqual(row["added"], 2)
        args, kwargs = apply.call_args
        self.assertEqual(args[1:3], ("D:/stages/target.gz", "inkar:existing"))
        self.assertIs(args[3], _prepared_target_record)
        self.assertEqual(kwargs["expected_stage_sha256"], "a" * 64)
        self.assertEqual(kwargs["missing_geography"], "retain_with_warning")
        self.assertEqual(kwargs["allowed_missing_geography_codes"], ["12000000"])
        self.assertEqual(kwargs["metadata_rows"], ({"table_name": "demo"},))
        self.assertTrue(kwargs["refresh_source_granularities"])
        self.assertEqual(row["missing_geography_policy"], "retain_with_warning")
        self.assertEqual(row["allowed_missing_geography_codes"], ["12000000"])
        self.assertEqual(row["metadata_rows_verified"], 1)
        self.assertTrue(row["source_granularities_refreshed"])
        self.assertTrue(any("Bereich und Kürzel" in warning for warning in row["warnings"]))

    def test_unmapped_or_wrong_granularity_target_stage_is_rejected(self):
        raw = {"columns": {"indikator": "energy.use", "kennziffer": "12000000",
                            "wert": 1, "zeitbezug": 2025, "granularity": "Kreisebene",
                            "source": "inkar:source", "data_type": None}}
        with self.assertRaises(ImportFailure):
            _prepared_target_record(Record("key", raw))
        with self.assertRaises(ImportFailure):
            _prepared_target_record(Record("key", {"Indikator": "not already mapped"}))

    def test_prepared_target_columns_keep_the_store_contract(self):
        columns = {"indikator": "Bereich:Wirtschaft;Indikator:Energie", "kennziffer": "12000000",
                   "wert": "1.25", "zeitbezug": 2025, "granularity": "Gemeindeebene",
                   "source": "inkar:existing", "data_type": None}
        record = _prepared_target_record(Record("key", {"columns": columns}))
        self.assertEqual(PostgresStore._columns(record, "inkar:existing"), columns)

    def test_strict_default_does_not_pass_an_empty_allowlist(self):
        from types import SimpleNamespace
        plan = {"id": "inkar:strict", "stage_path": "D:/stages/target.gz",
                "mapping": {"source_id": "inkar:strict", "indicator_fields": ["Indikator"],
                            "expected_stage_sha256": "a" * 64}}
        result = SimpleNamespace(source_id="inkar:strict", records=1, source_records=1,
            accepted_records=1, added=1, changed=0, deleted=0, status="applied",
            omitted_geography_records=0, omitted_geography_deleted=0, omitted_geography_codes=(),
            source_absent_deleted=0, unreferenced_geography_records=0, unreferenced_geography_codes=())
        with patch("mosidi_importservice.inkar_bulk_adapter.apply_inkar_bulk_import", return_value=result) as apply:
            row = run_inkar_bulk_source(object(), plan, lambda: None)
        self.assertEqual(apply.call_args.kwargs["missing_geography"], "error")
        self.assertIsNone(apply.call_args.kwargs["allowed_missing_geography_codes"])
        self.assertNotIn("metadata_rows", apply.call_args.kwargs)
        self.assertNotIn("refresh_source_granularities", apply.call_args.kwargs)
        self.assertEqual(row["allowed_missing_geography_codes"], [])


if __name__ == "__main__":
    unittest.main()
