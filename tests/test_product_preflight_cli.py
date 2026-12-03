from __future__ import annotations

from argparse import Namespace
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from mosidi_importservice import product_preflight_cli as cli
from mosidi_importservice import combined_cli
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.engine import Record
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly
from mosidi_importservice.wfs_municipality_target import MunicipalityTargetConfig
from mosidi_importservice.staging import StageResult


def arguments(**overrides):
    values = {
        "wfs_stage": Path("/project/wfs.stage.gz"),
        "wfs_source_id": "geometry-only:brandenburg-test",
        "wfs_ags_prefix": "12",
        "wfs_max_features": 5000,
        "allow_initial_replace": False,
        "allow_known_brandenburg_numberreturned_zero": True,
        "inkar_stage": Path("/project/inkar.stage.gz"),
        "inkar_source_id": "inkar:test",
        "inkar_metadata_json": None,
        "refresh_source_granularities": False,
        "allow_missing_ags": [],
        "wfs_report": Path("/project/wfs-report.json"),
        "inkar_report": Path("/project/inkar-report.json"),
        "report": Path("/project/report.json"),
    }
    values.update(overrides)
    return Namespace(**values)


class ProductPreflightTests(unittest.TestCase):
    def setUp(self):
        self.config = MunicipalityTargetConfig(
            "geometry-only:brandenburg-test", "12", False, 5000,
        )
        ags = "12001001"
        properties = {
            "ags": ags,
            "ars": "120010010001",
            "gem_name": "Testgemeinde",
        }
        self.prepared = PreparedWFSGeometryOnly(
            features=(Record(
                '["12001001"]',
                {"properties": properties,
                 "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 0]]] }},
            ),),
            geometry=GeometryReport(records_read=1, valid=1, complete=True),
            key_fields=("ags",),
            source_id="geometry-only:brandenburg-test",
            stage_path="/project/wfs.stage.gz",
            stage_sha256="a" * 64,
            stage_records=1,
            stage_compressed_bytes=123,
            wfs_metadata_exceptions=(),
        )

    def test_valid_local_inputs_are_reported_without_claiming_product_block(self):
        self.assertNotIn("gf", self.prepared.features[0].value["properties"])
        # The function does not consult a test guard factory or any DB API.
        with patch.object(cli.staged, "_stage_pair", side_effect=lambda p, label: p.with_name(p.name + ".complete.json")), \
             patch.object(cli, "_validate_config", return_value=self.config), \
             patch.object(cli.staged, "_validate_missing_codes", return_value=()), \
             patch.object(cli.staged, "_validate_report_paths", return_value=(Path("/project/wfs-report.json"), Path("/project/inkar-report.json"), Path("/project/report.json"))), \
             patch.object(cli, "prepare_municipality_stage", return_value=self.prepared), \
             patch.object(cli.staged, "_verify_inkar_stage_evidence", return_value=StageResult(
                 Path("/project/inkar.stage.gz"), Path("/project/inkar.stage.gz.complete.json"),
                 7, 100, "b" * 64)), \
             patch.object(cli.staged, "_read_inkar_metadata", return_value=()), \
             patch("mosidi_importservice.regional_cli._connection", side_effect=AssertionError("DB access")), \
             patch("mosidi_importservice.docker_test_guard_config.build_test_guard_factory", side_effect=AssertionError("guard access")):
            result = cli._validate(arguments())
        self.assertEqual(result["schema"], "mosidi-local-input-preflight-v1")
        self.assertEqual(result["operation"], "local-input-preflight")
        self.assertEqual(result["status"], "inputs_valid")
        self.assertFalse(result["database_connection_opened"])
        self.assertNotIn("database_guard", result)
        self.assertNotIn("approvals", result)
        self.assertEqual(result["wfs"]["wfs_exception_provenance_status"], "none_in_stage")
        self.assertEqual(result["wfs"]["stage_records"], 1)
        self.assertFalse(result["wfs"]["source_scope_complete"])
        self.assertEqual(result["inkar"]["stage_records"], 7)
        self.assertEqual(result["inkar"]["stage_sha256"], "b" * 64)
        self.assertEqual(result["inkar"]["stage_hash_status"], "verified_at_preflight")

    def test_brandenburg_exception_is_limited_to_prefix_12(self):
        with patch.object(cli.staged, "_stage_pair", side_effect=lambda p, label: p.with_name(p.name + ".complete.json")), \
             patch.object(cli, "_validate_config", return_value=self.config):
            with self.assertRaises(Exception):
                cli._validate(arguments(wfs_ags_prefix="11"))

    def test_out_of_prefix_feature_is_rejected_by_target_prepared_validator(self):
        with patch.object(cli.staged, "_stage_pair", side_effect=lambda p, label: p.with_name(p.name + ".complete.json")), \
             patch.object(cli.staged, "_validate_missing_codes", return_value=()), \
             patch.object(cli.staged, "_validate_report_paths", return_value=(Path("/project/a"), Path("/project/b"), Path("/project/c"))), \
             patch.object(cli, "prepare_municipality_stage", return_value=self.prepared):
            with self.assertRaises(Exception):
                cli._validate(arguments(
                    wfs_ags_prefix="11",
                    allow_known_brandenburg_numberreturned_zero=False,
                ))

    def test_cli_reports_validation_failure_without_claiming_wfs_provenance(self):
        sensitive_type = type("SENSITIVE_TYPE_NAME", (ValueError,), {})
        with patch.object(cli, "_validate", side_effect=sensitive_type("sensitive detail")):
            output = StringIO()
            with redirect_stdout(output):
                code = cli.main([
                    "--wfs-stage", "/project/wfs.stage.gz", "--wfs-source-id", "wfs:test",
                    "--wfs-ags-prefix", "12", "--inkar-stage", "/project/inkar.stage.gz",
                    "--inkar-source-id", "inkar:test", "--wfs-report", "/project/wfs-report.json",
                    "--inkar-report", "/project/inkar-report.json", "--report", "/project/report.json",
                ])
        result = json.loads(output.getvalue())
        self.assertEqual(code, 2)
        self.assertEqual(result["status"], "validation_failed")
        self.assertEqual(result["wfs"]["wfs_exception_provenance_status"], "not_verified")
        self.assertEqual(result["error_class"], "Exception")
        self.assertNotIn("sensitive detail", output.getvalue())
        self.assertNotIn("SENSITIVE_TYPE_NAME", output.getvalue())

    def test_valid_preflight_has_success_exit_and_machine_result(self):
        result = {
            "schema": "mosidi-local-input-preflight-v1",
            "operation": "local-input-preflight",
            "status": "inputs_valid",
            "writes_performed": False,
            "database_connection_opened": False,
        }
        with patch.object(cli, "_validate", return_value=result):
            output = StringIO()
            with redirect_stdout(output):
                code = cli.main([
                    "--wfs-stage", "/project/wfs.stage.gz", "--wfs-source-id", "wfs:test",
                    "--wfs-ags-prefix", "12", "--inkar-stage", "/project/inkar.stage.gz",
                    "--inkar-source-id", "inkar:test", "--wfs-report", "/project/wfs-report.json",
                    "--inkar-report", "/project/inkar-report.json", "--report", "/project/report.json",
                ])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output.getvalue())["status"], "inputs_valid")
        self.assertNotIn("database_guard", output.getvalue())
        self.assertNotIn("approvals", output.getvalue())

    def test_regular_help_lists_read_only_preflight(self):
        output = StringIO()
        with redirect_stdout(output), self.assertRaises(SystemExit) as raised:
            combined_cli.main(["--help"])
        self.assertEqual(raised.exception.code, 0)
        self.assertIn("preflight-product", output.getvalue())
        self.assertNotIn("product writes remain blocked", output.getvalue())

    def test_combined_cli_routes_preflight_without_starting_normal_import(self):
        with patch.object(cli, "main", return_value=0) as preflight:
            self.assertEqual(combined_cli.main(["preflight-product", "--unused"]), 0)
        preflight.assert_called_once_with(["--unused"])


if __name__ == "__main__":
    unittest.main()
