from contextlib import contextmanager
import json
import os
import tempfile
from pathlib import Path
import unittest
from uuid import uuid4
from unittest.mock import patch

from mosidi_importservice.combined_pipeline import _normalize_result, run_combined_sources
from mosidi_importservice.engine import ImportFailure, ReportWriteFailure


@contextmanager
def project_tempdir():
    base = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or tempfile.gettempdir())
    root = base / f"combined_pipeline_{uuid4().hex}"
    root.mkdir()
    try:
        yield root
    finally:
        for child in root.iterdir():
            if child.is_file() or child.is_symlink():
                child.unlink()
        root.rmdir()


def plan(kind, source_id, stage):
    return {"type": kind, "id": source_id,
            "source": {"url": "https://service.invalid/?token=private"},
            "mapping": {"source_id": source_id}, "stage_path": stage}


class CombinedPipelineTests(unittest.TestCase):
    def setUp(self):
        self.csv_store = object()
        self.wfs_store = object()
        self.stores = {"csv": self.csv_store, "wfs": self.wfs_store}
        self.guard = lambda: None
        self.reference_check = lambda records: None

    def test_wfs_geometry_counts_and_scope_reach_combined_report(self):
        row = {"source_id": "geometry-only:brandenburg", "status": "success",
               "added": 2, "changed": 1, "deleted": 0, "warnings": [], "error": None,
               "target_matched": 2, "target_inserted": 1,
               "target_geometries_matched": 9, "target_geometries_inserted": 2,
               "source_scope_complete": False}
        result = _normalize_result("wfs", row["source_id"], row, 0.1)
        self.assertEqual((result["target_matched"], result["target_inserted"],
                          result["target_geometries_matched"], result["target_geometries_inserted"],
                          result["source_scope_complete"]), (2, 1, 9, 2, False))
        with self.assertRaisesRegex(ImportFailure, "target counts"):
            _normalize_result("wfs", row["source_id"], dict(row, target_geometries_inserted=-1), 0.1)

    def test_inkar_bkg_insert_and_source_replacement_counts_reach_report(self):
        row = {"source_id": "INKAR", "status": "success", "added": 1,
               "changed": 0, "deleted": 3, "warnings": [], "error": None,
               "bkg_geometries_inserted": 2, "unmanaged_replaced_deleted": 3,
               "replace_source_scope": True, "source_absent_deleted": 0,
               "skipped_value_deleted": 0}
        result = _normalize_result("inkar", "INKAR", row, 0.1)
        self.assertEqual((result["bkg_geometries_inserted"],
                          result["unmanaged_replaced_deleted"], result["replace_source_scope"]),
                         (2, 3, True))
        with self.assertRaisesRegex(ImportFailure, "deletion reasons"):
            _normalize_result("inkar", "INKAR", dict(row, deleted=2), 0.1)
        with self.assertRaisesRegex(ImportFailure, "replacement count"):
            _normalize_result("inkar", "INKAR", dict(row, bkg_geometries_inserted=-1), 0.1)

    def test_combined_result_passes_optional_delete_details_without_inventing(self):
        minimal = {"source_id": "csv", "status": "success", "added": 0, "changed": 0,
                   "deleted": 0, "warnings": [], "error": None}
        result = _normalize_result("csv", "csv", minimal, 0.1)
        self.assertNotIn("skipped_value_action", result)
        self.assertNotIn("skipped_value_deleted", result)
        self.assertNotIn("source_absent_deleted", result)
        with_details = dict(minimal, deleted=3, skipped_value_action="omit", skipped_value_deleted=1,
                            source_absent_deleted=2)
        result = _normalize_result("wfs", "csv", with_details, 0.1)
        self.assertEqual((result["skipped_value_action"], result["skipped_value_deleted"],
                          result["source_absent_deleted"]), ("omit", 1, 2))
        with self.assertRaisesRegex(ImportFailure, "deletion reasons"):
            _normalize_result("csv", "csv", dict(with_details, deleted=2), 0.1)
        with self.assertRaisesRegex(ImportFailure, "Preserve policy"):
            _normalize_result("csv", "csv", dict(with_details, skipped_value_action="preserve"), 0.1)

    def test_runs_in_declared_order_and_writes_one_combined_report(self):
        with project_tempdir() as root:
            plans = [plan("csv", "csv:first", root / "one.gz"),
                     plan("wfs", "wfs:second", root / "two.gz"),
                     plan("csv", "csv:last", root / "three.gz")]
            report_path = root / "combined.json"
            calls = []

            def regional(single, store, guard):
                source_id = single[0]["id"]
                calls.append(("csv", source_id, store))
                if source_id == "csv:first":
                    return {"sources": [{"source_id": source_id, "status": "error", "duration_seconds": 0.1,
                                         "added": None, "changed": None, "deleted": None,
                                         "warnings": [], "error": "RegionalMappingError"}]}
                return {"sources": [{"source_id": source_id, "status": "success", "duration_seconds": 0.2,
                                     "added": 2, "changed": 1, "deleted": 3, "preserved": 1,
                                     "skipped_value_action": "omit", "skipped_value_deleted": 1,
                                     "source_absent_deleted": 2,
                                     "warnings": ["ok"], "error": None, "input_rows": 4}]}

            def wfs(single, store, guard, *, reference_check=None):
                source_id = single[0]["id"]
                calls.append(("wfs", source_id, store))
                self.assertIs(reference_check, self.reference_check)
                return {"sources": [{"source_id": source_id, "status": "success", "duration_seconds": 0.3,
                                     "attributes_added": 5, "attributes_changed": 2, "attributes_deleted": 1,
                                     "attributes_preserved": 3, "input_features": 7,
                                     "features_added": 4, "features_changed": 2, "features_deleted": 1,
                                     "mapped_attributes": 6, "skipped_attributes": 1,
                                     "skipped_value_action": "preserve", "skipped_value_deleted": 0,
                                     "source_absent_deleted": 1,
                                     "warnings": ["WFS warning"], "metadata_exceptions": [{
                                         "code": "known_wfs_feature_number_returned_mismatch", "format": "GML",
                                         "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs", "type_name": "app:gem",
                                         "field": "numberReturned", "reported": 0, "parsed": 413,
                                         "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1,
                                     }], "error": None}]}

            with patch("mosidi_importservice.combined_pipeline.run_regional_sources", side_effect=regional), \
                 patch("mosidi_importservice.combined_pipeline.run_wfs_sources", side_effect=wfs):
                report = run_combined_sources(plans, self.stores, self.guard,
                                              report_destination=report_path,
                                              reference_check=self.reference_check)
            self.assertEqual([entry[:2] for entry in calls],
                             [("csv", "csv:first"), ("wfs", "wfs:second"), ("csv", "csv:last")])
            self.assertEqual([entry[2] for entry in calls],
                             [self.csv_store, self.wfs_store, self.csv_store])
            self.assertEqual([row["status"] for row in report["sources"]], ["error", "success", "success"])
            self.assertEqual(report["sources"][0]["commit_state"], "unknown")
            wfs_row = report["sources"][1]
            self.assertEqual((wfs_row["added"], wfs_row["changed"], wfs_row["deleted"]), (5, 2, 1))
            self.assertEqual((wfs_row["features_added"], wfs_row["features_changed"],
                              wfs_row["features_deleted"]), (4, 2, 1))
            csv_row = report["sources"][2]
            self.assertEqual((csv_row["skipped_value_action"], csv_row["skipped_value_deleted"],
                              csv_row["source_absent_deleted"]), ("omit", 1, 2))
            self.assertEqual((wfs_row["skipped_value_action"], wfs_row["skipped_value_deleted"],
                              wfs_row["source_absent_deleted"]), ("preserve", 0, 1))
            self.assertEqual(wfs_row["metadata_exceptions"][0]["parsed"], 413)
            self.assertEqual(json.loads(report_path.read_text(encoding="utf-8")), report)
            self.assertNotIn("private", report_path.read_text(encoding="utf-8"))

    def test_preflight_rejects_duplicates_missing_wfs_guard_and_existing_report_before_runner(self):
        with project_tempdir() as root:
            duplicate = [plan("csv", "csv:one", root / "same.gz"),
                         plan("wfs", "wfs:two", root / "same.gz")]
            report_path = root / "combined.json"
            report_path.write_text("keep", encoding="utf-8")
            with patch("mosidi_importservice.combined_pipeline.run_regional_sources") as regional, \
                 patch("mosidi_importservice.combined_pipeline.run_wfs_sources") as wfs:
                with self.assertRaises(ImportFailure):
                    run_combined_sources(duplicate, self.stores, self.guard,
                                         report_destination=root / "another.json",
                                         reference_check=self.reference_check)
                with self.assertRaises(ImportFailure):
                    run_combined_sources([plan("wfs", "wfs:only", root / "wfs.gz")],
                                         self.stores, self.guard,
                                         report_destination=root / "other.json")
                with self.assertRaises(ImportFailure):
                    run_combined_sources([plan("csv", "csv:only", root / "fresh.gz")],
                                         self.stores, self.guard, report_destination=report_path)
                regional.assert_not_called()
                wfs.assert_not_called()
            self.assertEqual(report_path.read_text(encoding="utf-8"), "keep")

    def test_report_write_failure_carries_results_after_source_completion(self):
        with project_tempdir() as root:
            plans = [plan("csv", "csv:one", root / "one.gz")]
            result = {"sources": [{"source_id": "csv:one", "status": "success", "added": 2,
                                   "changed": 0, "deleted": 0, "warnings": [], "error": None}]}
            with patch("mosidi_importservice.combined_pipeline.run_regional_sources", return_value=result), \
                 patch("mosidi_importservice.combined_pipeline.write_report", side_effect=OSError("disk")):
                with self.assertRaises(ReportWriteFailure) as caught:
                    run_combined_sources(plans, self.stores, self.guard,
                                         report_destination=root / "combined.json")
            self.assertEqual(caught.exception.report["sources"][0]["added"], 2)
            self.assertEqual(caught.exception.report["sources"][0]["status"], "success")

    def test_runner_exception_is_isolated_and_sensitive_text_hidden(self):
        with project_tempdir() as root:
            plans = [plan("csv", "csv:bad", root / "bad.gz"),
                     plan("csv", "csv:good", root / "good.gz")]
            success = {"sources": [{"source_id": "csv:good", "status": "success", "added": 1,
                                    "changed": 0, "deleted": 0, "warnings": [], "error": None}]}
            with patch("mosidi_importservice.combined_pipeline.run_regional_sources",
                       side_effect=[RuntimeError("https://secret.invalid/?token=abc"), success]):
                report = run_combined_sources(plans, self.stores, self.guard,
                                              report_destination=root / "combined.json")
            self.assertEqual([row["status"] for row in report["sources"]], ["error", "success"])
            self.assertEqual(report["sources"][0]["error"], "RuntimeError")
            self.assertEqual(report["sources"][0]["commit_state"], "unknown")
            self.assertNotIn("secret", json.dumps(report))

    def test_malformed_success_does_not_claim_commit_outcome(self):
        with project_tempdir() as root:
            plans = [plan("csv", "csv:one", root / "one.gz")]
            malformed = {"sources": [{"source_id": "csv:one", "status": "success",
                                       "added": None, "changed": 0, "deleted": 0}]}
            with patch("mosidi_importservice.combined_pipeline.run_regional_sources", return_value=malformed):
                result = run_combined_sources(plans, self.stores, self.guard,
                                              report_destination=root / "report.json")
            self.assertEqual((result["sources"][0]["status"], result["sources"][0]["commit_state"]),
                             ("error", "unknown"))

    def test_prepared_inkar_stage_dispatches_to_bulk_adapter_and_reports_mapping(self):
        with project_tempdir() as root:
            stage = root / "inkar-target.gz"
            marker = stage.with_name(stage.name + ".complete.json")
            bkg_geopackage = root / "bkg_vg250_2023.gpkg"
            stage.write_bytes(b"stage")
            marker.write_text("{}", encoding="utf-8")
            bkg_geopackage.write_bytes(b"pinned local input placeholder")
            plan = {"type": "inkar", "id": "INKAR", "stage_path": stage,
                    "source": {}, "mapping": {"source_id": "INKAR",
                        "indicator_fields": ["Bereich", "Indikator"],
                        "expected_stage_sha256": "a" * 64,
                        "bkg_geopackage_path": bkg_geopackage,
                        "replace_source_scope": True}}
            imported = {"source_id": "INKAR", "status": "success", "added": 4,
                        "changed": 1, "deleted": 0, "warnings": [], "error": None,
                        "input_rows": 5, "source_rows": 5, "accepted_rows": 5,
                        "bulk_status": "applied", "indicator_fields": ["Bereich", "Indikator"],
                        "bkg_geometries_inserted": 3, "unmanaged_replaced_deleted": 0,
                        "replace_source_scope": True}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       return_value=imported) as bulk:
                result = run_combined_sources([plan], {"inkar": object()}, self.guard,
                                              report_destination=root / "report.json")
            bulk.assert_called_once()
            self.assertEqual(result["sources"][0]["source_type"], "inkar")
            self.assertEqual(result["sources"][0]["added"], 4)
            self.assertEqual(result["sources"][0]["bkg_geometries_inserted"], 3)
            self.assertTrue(result["sources"][0]["replace_source_scope"])
            self.assertTrue(bulk.call_args.args[1]["mapping"]["sync_inkar_catalog"])
            self.assertTrue(bulk.call_args.args[1]["mapping"]["sync_inkar_catalog"])
            self.assertEqual(result["sources"][0]["indicator_fields"], ["Bereich", "Indikator"])
            self.assertEqual(json.loads((root / "report.json").read_text(encoding="utf-8")), result)

    def test_inkar_without_explicit_metadata_defaults_to_stage_catalog_sync(self):
        with project_tempdir() as root:
            stage = root / "inkar.gz"
            stage.write_bytes(b"complete stage")
            stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
            plan = {"type": "inkar", "id": "INKAR", "stage_path": stage, "source": {},
                    "mapping": {"source_id": "INKAR", "indicator_fields": ["Indikator"],
                                "expected_stage_sha256": "d" * 64}}
            result = {"source_id": "INKAR", "status": "success", "added": 1,
                      "changed": 0, "deleted": 0, "warnings": [], "error": None,
                      "catalog_inserted": 1, "catalog_updated": 0, "catalog_deleted": 0,
                      "source_granularities_refreshed": True, "sync_inkar_catalog": True}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       return_value=result) as bulk:
                report = run_combined_sources([plan], {"inkar": object()}, self.guard,
                                               report_destination=root / "report.json")
            mapping = bulk.call_args.args[1]["mapping"]
            self.assertTrue(mapping["sync_inkar_catalog"])
            self.assertIsNone(mapping["_prepared_metadata_rows"])
            self.assertEqual(report["sources"][0]["catalog_inserted"], 1)

    def test_inkar_bulk_failure_isolated_and_next_source_runs(self):
        with project_tempdir() as root:
            stages = []
            plans = []
            for name in ("bad", "good"):
                stage = root / f"{name}.gz"
                stage.write_bytes(b"stage")
                stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
                stages.append(stage)
                plans.append({"type": "inkar", "id": f"inkar:{name}", "stage_path": stage,
                              "source": {}, "mapping": {"source_id": f"inkar:{name}",
                                  "indicator_fields": ["Indikator"], "expected_stage_sha256": "b" * 64}})
            successful = {"source_id": "inkar:good", "status": "success", "added": 0,
                          "changed": 0, "deleted": 0, "warnings": [], "error": None}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       side_effect=[RuntimeError("failure"), successful]) as bulk:
                report = run_combined_sources(plans, {"inkar": object()}, self.guard,
                                               report_destination=root / "report.json")
            self.assertEqual(bulk.call_count, 2)
            self.assertEqual([row["status"] for row in report["sources"]], ["error", "success"])

    def test_inkar_preflight_requires_existing_stage_and_explicit_hash(self):
        with project_tempdir() as root:
            stage = root / "missing.gz"
            plan = {"type": "inkar", "id": "inkar:one", "stage_path": stage,
                    "source": {}, "mapping": {"source_id": "inkar:one",
                        "indicator_fields": ["Indikator"], "expected_stage_sha256": "c" * 64}}
            imported = {"source_id": "INKAR", "status": "success", "added": 0,
                        "changed": 0, "deleted": 0, "warnings": [], "error": None}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       return_value=imported) as bulk:
                with self.assertRaises(ImportFailure):
                    run_combined_sources([plan], {"inkar": object()}, self.guard,
                                          report_destination=root / "report.json")
            bulk.assert_not_called()

    def test_metadata_is_prepared_before_dispatch_and_passed_with_refresh_flag(self):
        with project_tempdir() as root:
            stage = root / "inkar.gz"
            stage.write_bytes(b"stage")
            stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
            metadata = {"table_name": "demo", "dcatde_politicalgeocodingleveluri": "Gemeindeebene",
                        "dct_catalog_publisher": "INKAR", "dcat_ap_id": "demo_Gemeindeebene_INKAR",
                        "dct_title": "Demo"}
            plan = {"type": "inkar", "id": "INKAR", "stage_path": stage, "source": {},
                    "mapping": {"source_id": "INKAR", "indicator_fields": ["Indikator"],
                                "expected_stage_sha256": "e" * 64,
                                "metadata_rows": [metadata], "refresh_source_granularities": True}}
            result = {"source_id": "INKAR", "status": "success", "added": 1,
                      "changed": 0, "deleted": 0, "warnings": [], "error": None}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       return_value=result) as bulk:
                report = run_combined_sources([plan], {"inkar": object()}, self.guard,
                                               report_destination=root / "report.json")
            mapped_plan = bulk.call_args.args[1]
            self.assertEqual(mapped_plan["mapping"]["_prepared_metadata_rows"], (metadata,))
            self.assertTrue(mapped_plan["mapping"]["refresh_source_granularities"])
            self.assertFalse(mapped_plan["mapping"]["sync_inkar_catalog"])
            self.assertEqual(report["sources"][0]["status"], "success")

    def test_invalid_metadata_blocks_before_source_dispatch(self):
        with project_tempdir() as root:
            stage = root / "inkar.gz"
            stage.write_bytes(b"stage")
            stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
            plan = {"type": "inkar", "id": "INKAR", "stage_path": stage, "source": {},
                    "mapping": {"source_id": "INKAR", "indicator_fields": ["Indikator"],
                                "expected_stage_sha256": "f" * 64,
                                "metadata_rows": [{"table_name": "ambiguous"}],
                                "refresh_source_granularities": True}}
            imported = {"source_id": "INKAR", "status": "success", "added": 0,
                        "changed": 0, "deleted": 0, "warnings": [], "error": None}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       return_value=imported) as bulk:
                with self.assertRaises(ImportFailure):
                    run_combined_sources([plan], {"inkar": object()}, self.guard,
                                          report_destination=root / "report.json")
            bulk.assert_not_called()

    def test_explicit_metadata_keeps_legacy_mode_and_rejects_mixed_auto_sync(self):
        with project_tempdir() as root:
            stage = root / "inkar.gz"
            stage.write_bytes(b"stage")
            stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
            metadata = {"table_name": "demo", "dcatde_politicalgeocodingleveluri": "Gemeindeebene",
                        "dct_catalog_publisher": "INKAR", "dcat_ap_id": "demo_Gemeindeebene_INKAR"}
            plan = {"type": "inkar", "id": "INKAR", "stage_path": stage, "source": {},
                    "mapping": {"source_id": "INKAR", "indicator_fields": ["Indikator"],
                                "expected_stage_sha256": "a" * 64, "metadata_rows": [metadata]}}
            imported = {"source_id": "INKAR", "status": "success", "added": 0,
                        "changed": 0, "deleted": 0, "warnings": [], "error": None}
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source",
                       return_value=imported) as bulk:
                result = run_combined_sources([plan], {"inkar": object()}, self.guard,
                                              report_destination=root / "legacy-report.json")
            self.assertFalse(bulk.call_args.args[1]["mapping"]["sync_inkar_catalog"])
            self.assertEqual(result["sources"][0]["status"], "success")

            plan["mapping"]["sync_inkar_catalog"] = True
            with patch("mosidi_importservice.combined_pipeline.run_inkar_bulk_source") as bulk:
                with self.assertRaisesRegex(ImportFailure, "cannot be combined"):
                    run_combined_sources([plan], {"inkar": object()}, self.guard,
                                         report_destination=root / "mixed-report.json")
            bulk.assert_not_called()

if __name__ == "__main__":
    unittest.main()
