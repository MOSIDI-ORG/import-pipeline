from contextlib import redirect_stdout
from contextlib import contextmanager
from io import StringIO
import json
from pathlib import Path
import os
import unittest
from uuid import uuid4
from unittest.mock import Mock, patch

from mosidi_importservice.combined_cli import main
from mosidi_importservice.engine import ReportWriteFailure


@contextmanager
def project_tempdir():
    base = Path(os.environ.get("MOSIDI_TEST_TEMP_ROOT") or Path(__file__).resolve().parents[1])
    root = base / f"combined_cli_{uuid4().hex}"
    root.mkdir()
    try:
        yield root
    finally:
        for child in root.iterdir():
            if child.is_file() or child.is_symlink():
                child.unlink()
        root.rmdir()


class CombinedCLITests(unittest.TestCase):
    def test_guarded_staged_test_dispatches_without_general_connection(self):
        forwarded = ["--wfs-stage", "/test/wfs.gz", "--allow-missing-ags", "12345678"]
        with patch("mosidi_importservice.test_import_cli.main", return_value=7) as staged, \
             patch("mosidi_importservice.combined_cli._connection") as connect:
            self.assertEqual(main(["apply-staged-test", *forwarded]), 7)
        staged.assert_called_once_with(["apply-staged-test", *forwarded], apply_command="apply-staged-test")
        connect.assert_not_called()

    def test_read_only_target_inventory_dispatches_without_general_connection(self):
        with patch("mosidi_importservice.target_inventory_cli.main", return_value=4) as inventory, \
             patch("mosidi_importservice.combined_cli._connection") as connect:
            self.assertEqual(main(["inspect-target", "--source-id", "INKAR"]), 4)
        inventory.assert_called_once_with(["--source-id", "INKAR"])
        connect.assert_not_called()

    def test_target_inventory_is_visible_in_help(self):
        output = StringIO()
        with redirect_stdout(output):
            with self.assertRaises(SystemExit) as stopped:
                main(["--help"])
        self.assertEqual(stopped.exception.code, 0)
        self.assertIn("inspect-target", output.getvalue())

    def test_guarded_staged_test_help_shows_the_callable_command(self):
        output = StringIO()
        with patch("mosidi_importservice.combined_cli._connection") as connect, redirect_stdout(output):
            with self.assertRaises(SystemExit) as stopped:
                main(["apply-staged-test", "--help"])
        self.assertEqual(stopped.exception.code, 0)
        self.assertIn("apply-staged-test", output.getvalue())
        self.assertIn("--wfs-stage", output.getvalue())
        self.assertIn("--inkar-stage", output.getvalue())
        connect.assert_not_called()

    def test_guarded_staged_test_rejects_missing_stages_before_connection(self):
        args = ["apply-staged-test", "--wfs-stage", "/not-present/wfs.gz",
                "--wfs-source-id", "geometry-only:test", "--wfs-ags-prefix", "12",
                "--wfs-report", "/not-present/wfs.json", "--inkar-stage", "/not-present/inkar.gz",
                "--inkar-source-id", "INKAR", "--inkar-report", "/not-present/inkar.json",
                "--temp-tablespace", "mosidi_tmp", "--report", "/not-present/combined.json"]
        output = StringIO()
        with patch("mosidi_importservice.regional_cli._connection") as connect, redirect_stdout(output):
            self.assertEqual(main(args), 2)
        connect.assert_not_called()
        self.assertEqual(json.loads(output.getvalue())["status"], "blocked")

    def test_provision_is_explicit(self):
        connection, store = Mock(), Mock()
        with patch("mosidi_importservice.combined_cli._connection", return_value=connection), \
             patch("mosidi_importservice.combined_cli.WFSFeatureStore", return_value=store), \
             redirect_stdout(StringIO()):
            self.assertEqual(main(["provision"]), 0)
        store.provision.assert_called_once_with()
        connection.close.assert_called_once_with()

    def test_run_uses_one_id_for_both_source_types_and_report(self):
        with project_tempdir() as root:
            csv = {"id": "csv", "source": {"path": str(root / "input.zip")},
                   "mapping": {"source_id": "csv"}, "stage_path": str(root / "csv-A.gz")}
            wfs = {"id": "wfs", "source": {"url": "https://example.invalid/wfs"},
                   "mapping": {"source_id": "wfs"}, "stage_path": str(root / "wfs-A.gz")}
            connection = Mock()
            output = StringIO()
            with patch("mosidi_importservice.combined_cli.csv_configuration", return_value=([csv], lambda: None)) as cc, \
                 patch("mosidi_importservice.combined_cli.wfs_configuration", return_value=([wfs], lambda: None)) as wc, \
                 patch("mosidi_importservice.combined_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.combined_cli.WFSFeatureStore"), \
                 patch("mosidi_importservice.combined_cli.PostgresStore"), \
                 patch("mosidi_importservice.combined_cli.CSVGeographyCheckedStore"), \
                 patch("mosidi_importservice.combined_cli.run_combined_sources",
                       return_value={"sources": [{"status": "success"}, {"status": "success"}]}) as run, \
                 redirect_stdout(output):
                code = main(["run", "--csv-config", str(root / "csv.json"), "--wfs-config", str(root / "wfs.json"),
                             "--report", str(root / "report-{run_id}.json"), "--run-id", "A"])
            self.assertEqual(code, 0)
            self.assertEqual(cc.call_args.args[1], "A")
            self.assertEqual(wc.call_args.args[1], "A")
            self.assertEqual([plan["type"] for plan in run.call_args.args[0]], ["csv", "wfs"])
            self.assertEqual(run.call_args.kwargs["report_destination"], root / "report-A.json")
            self.assertEqual(json.loads(output.getvalue())["status"], "ok")
            connection.close.assert_called_once_with()

    def test_run_accepts_each_source_type_individually(self):
        for kind in ("csv", "wfs", "inkar"):
            with self.subTest(kind=kind), project_tempdir() as root:
                csv = {"id": "csv:one", "source": {"path": str(root / "input.zip")},
                       "mapping": {"source_id": "csv:one"}, "stage_path": str(root / "csv.gz")}
                wfs = {"id": "wfs:one", "source": {"url": "https://example.invalid/wfs"},
                       "mapping": {"source_id": "wfs:one"}, "stage_path": str(root / "wfs.gz")}
                args = ["run", "--report", str(root / "report.json")]
                if kind == "csv":
                    args += ["--csv-config", str(root / "csv.json")]
                elif kind == "wfs":
                    args += ["--wfs-config", str(root / "wfs.json")]
                else:
                    stage = root / "mapped-inkar.gz"
                    stage.write_bytes(b"complete mapped stage")
                    stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
                    config = root / "inkar.json"
                    config.write_text(json.dumps({
                        "source_id": "INKAR", "stage_path": str(stage),
                        "expected_stage_sha256": "d" * 64,
                        "indicator_fields": ["Indikator"],
                    }), encoding="utf-8")
                    args += ["--inkar-config", str(config)]
                outcome = {"sources": [{"source_id": {"csv": "csv:one", "wfs": "wfs:one", "inkar": "INKAR"}[kind],
                                        "status": "success"}]}
                connection = Mock()
                output = StringIO()
                with patch("mosidi_importservice.combined_cli.csv_configuration", return_value=([csv], lambda: None)) as csv_config, \
                     patch("mosidi_importservice.combined_cli.wfs_configuration", return_value=([wfs], lambda: None)) as wfs_config, \
                     patch("mosidi_importservice.combined_cli._connection", return_value=connection), \
                     patch("mosidi_importservice.combined_cli.WFSFeatureStore"), \
                     patch("mosidi_importservice.combined_cli.PostgresStore"), \
                     patch("mosidi_importservice.combined_cli.CSVGeographyCheckedStore"), \
                     patch("mosidi_importservice.combined_cli.run_combined_sources", return_value=outcome) as run, \
                     redirect_stdout(output):
                    self.assertEqual(main(args), 0)
                self.assertEqual([plan["type"] for plan in run.call_args.args[0]], [kind])
                if kind == "inkar":
                    inkar_plan = run.call_args.args[0][0]
                    self.assertTrue(inkar_plan["mapping"]["sync_inkar_catalog"])
                    self.assertIsNone(inkar_plan["mapping"]["metadata_rows"])
                if kind == "csv":
                    csv_config.assert_called_once()
                else:
                    csv_config.assert_not_called()
                if kind == "wfs":
                    wfs_config.assert_called_once()
                else:
                    wfs_config.assert_not_called()
                connection.close.assert_called_once_with()

    def test_run_requires_at_least_one_source_configuration(self):
        with project_tempdir() as root, patch("mosidi_importservice.combined_cli._connection") as connect, \
             redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["run", "--report", str(root / "report.json")]), 2)
        connect.assert_not_called()
        self.assertEqual(json.loads(output.getvalue())["status"], "error")

    def test_boris_config_is_added_to_the_normal_combined_run(self):
        with project_tempdir() as root:
            config = root / "boris.json"
            config.write_text(json.dumps({"source_id": "boris:BR_Bodenrichtwert",
                                          "stage_path": str(root / "boris-{run_id}.gz")}), encoding="utf-8")
            connection = Mock()
            with patch("mosidi_importservice.combined_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.combined_cli.WFSFeatureStore"), \
                 patch("mosidi_importservice.combined_cli.PostgresStore"), \
                 patch("mosidi_importservice.combined_cli.CSVGeographyCheckedStore"), \
                 patch("mosidi_importservice.combined_cli.run_combined_sources",
                       return_value={"sources": [{"status": "success"}]}) as run, \
                 redirect_stdout(StringIO()):
                result = main(["run", "--boris-config", str(config), "--run-id", "A",
                               "--report", str(root / "report.json")])
            self.assertEqual(result, 0)
            plan = run.call_args.args[0][0]
            self.assertEqual((plan["type"], plan["id"], plan["stage_path"]),
                             ("boris", "boris:BR_Bodenrichtwert", root / "boris-A.gz"))
            self.assertIs(run.call_args.args[1]["boris"], connection)

    def test_boris_config_rejects_another_source_before_connecting(self):
        with project_tempdir() as root:
            config = root / "boris.json"
            config.write_text(json.dumps({"source_id": "other", "stage_path": str(root / "boris.gz")}),
                              encoding="utf-8")
            with patch("mosidi_importservice.combined_cli._connection") as connect, redirect_stdout(StringIO()):
                self.assertEqual(main(["run", "--boris-config", str(config),
                                       "--report", str(root / "report.json")]), 2)
            connect.assert_not_called()

    def test_run_includes_existing_explicitly_mapped_inkar_stage(self):
        with project_tempdir() as root:
            wfs = {"id": "wfs", "source": {"url": "https://example.invalid/wfs"},
                   "mapping": {"source_id": "wfs"}, "stage_path": str(root / "wfs.gz")}
            inkar_stage = root / "mapped-inkar.gz"
            inkar_stage.write_bytes(b"complete mapped stage")
            inkar_stage.with_name(inkar_stage.name + ".complete.json").write_text("{}", encoding="utf-8")
            bkg_geopackage = root / "bkg_vg250_2023.gpkg"
            bkg_geopackage.write_bytes(b"pinned local input placeholder")
            inkar_config = root / "inkar.json"
            inkar_config.write_text(json.dumps({
                "source_id": "INKAR", "stage_path": str(inkar_stage),
                "expected_stage_sha256": "d" * 64,
                "indicator_fields": ["Bereich", "Indikator"],
                "missing_geography": "retain_with_warning",
                "allowed_missing_geography_codes": ["12000000", "12000001"],
                "metadata_rows": [{"table_name": "demo",
                                   "dcatde_politicalgeocodingleveluri": "Gemeindeebene",
                                   "dct_catalog_publisher": "INKAR",
                                   "dcat_ap_id": "demo_Gemeindeebene_INKAR",
                                   "dct_title": "Demo"}],
                "refresh_source_granularities": True,
                "bkg_geopackage_path": str(bkg_geopackage),
                "replace_source_scope": True,
            }), encoding="utf-8")
            connection = Mock()
            with patch("mosidi_importservice.combined_cli.wfs_configuration", return_value=([wfs], lambda: None)), \
                 patch("mosidi_importservice.combined_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.combined_cli.WFSFeatureStore"), \
                 patch("mosidi_importservice.combined_cli.PostgresStore"), \
                 patch("mosidi_importservice.combined_cli.CSVGeographyCheckedStore"), \
                 patch("mosidi_importservice.combined_cli.run_combined_sources",
                       return_value={"sources": [{"status": "success"}]}) as run, \
                 redirect_stdout(StringIO()):
                code = main(["run", "--wfs-config", str(root / "wfs.json"),
                             "--inkar-config", str(inkar_config),
                             "--report", str(root / "report-{run_id}.json"), "--run-id", "A"])
            self.assertEqual(code, 0)
            inkar_plan = run.call_args.args[0][-1]
            self.assertEqual((inkar_plan["type"], inkar_plan["id"]), ("inkar", "INKAR"))
            self.assertEqual(inkar_plan["mapping"]["indicator_fields"], ["Bereich", "Indikator"])
            self.assertEqual(inkar_plan["mapping"]["missing_geography"], "retain_with_warning")
            self.assertEqual(inkar_plan["mapping"]["allowed_missing_geography_codes"], ["12000000", "12000001"])
            self.assertEqual(inkar_plan["mapping"]["metadata_rows"][0]["dcat_ap_id"], "demo_Gemeindeebene_INKAR")
            self.assertIsInstance(inkar_plan["mapping"]["metadata_rows"], tuple)
            self.assertTrue(inkar_plan["mapping"]["refresh_source_granularities"])
            self.assertEqual(inkar_plan["mapping"]["bkg_geopackage_path"], bkg_geopackage.resolve())
            self.assertTrue(inkar_plan["mapping"]["replace_source_scope"])
            self.assertEqual([plan["type"] for plan in run.call_args.args[0]], ["wfs", "inkar"])
            connection.close.assert_called_once_with()

    def test_invalid_inkar_metadata_is_rejected_before_connection(self):
        with project_tempdir() as root:
            wfs = {"id": "wfs", "source": {"url": "https://example.invalid/wfs"},
                   "mapping": {"source_id": "wfs"}, "stage_path": str(root / "wfs.gz")}
            config = root / "inkar.json"
            stage = root / "mapped.gz"
            config.write_text(json.dumps({
                "source_id": "INKAR", "stage_path": str(stage),
                "expected_stage_sha256": "a" * 64, "indicator_fields": ["Indikator"],
                "metadata_rows": [{"table_name": "missing required metadata"}],
                "refresh_source_granularities": True,
            }), encoding="utf-8")
            output = StringIO()
            with patch("mosidi_importservice.combined_cli.wfs_configuration", return_value=([wfs], lambda: None)), \
                 patch("mosidi_importservice.combined_cli._connection") as connect, \
                 redirect_stdout(output):
                code = main(["run", "--wfs-config", str(root / "wfs.json"),
                             "--inkar-config", str(config), "--report", str(root / "report.json")])
            self.assertEqual(code, 2)
            connect.assert_not_called()
            self.assertIn("MetadataIntegrationError", json.loads(output.getvalue())["error"])

    def test_bkg_path_must_be_existing_and_source_replacement_is_inkar_only(self):
        for invalid in ("missing_bkg", "replacement_scope"):
            with self.subTest(invalid=invalid), project_tempdir() as root:
                stage = root / "mapped.gz"
                stage.write_bytes(b"complete stage")
                stage.with_name(stage.name + ".complete.json").write_text("{}", encoding="utf-8")
                config = root / "inkar.json"
                values = {"source_id": "INKAR", "stage_path": str(stage),
                          "expected_stage_sha256": "a" * 64,
                          "indicator_fields": ["Indikator"]}
                if invalid == "missing_bkg":
                    values["bkg_geopackage_path"] = str(root / "absent.gpkg")
                else:
                    values["source_id"] = "inkar:other"
                    values["replace_source_scope"] = True
                config.write_text(json.dumps(values), encoding="utf-8")
                output = StringIO()
                with patch("mosidi_importservice.combined_cli._connection") as connect, \
                     redirect_stdout(output):
                    code = main(["run", "--inkar-config", str(config),
                                 "--report", str(root / "report.json")])
                self.assertEqual(code, 2)
                connect.assert_not_called()
                self.assertEqual(json.loads(output.getvalue())["status"], "error")

    def test_collision_or_bad_id_fails_before_connection(self):
        with project_tempdir() as root:
            with patch("mosidi_importservice.combined_cli._connection") as connect, redirect_stdout(StringIO()):
                result = main(["run", "--csv-config", str(root / "csv.json"), "--wfs-config", str(root / "wfs.json"),
                               "--report", str(root / "report.json"), "--run-id", "../bad"])
            self.assertEqual(result, 2)
            connect.assert_not_called()

    def test_report_failure_exposes_completed_results(self):
        with project_tempdir() as root:
            csv = {"id": "csv", "source": {"path": str(root / "input.zip")}, "stage_path": str(root / "csv.gz")}
            wfs = {"id": "wfs", "source": {"url": "https://example.invalid"}, "stage_path": str(root / "wfs.gz")}
            outcome = {"sources": [{"source_id": "csv", "status": "success", "added": 2}]}
            output = StringIO()
            with patch("mosidi_importservice.combined_cli.csv_configuration", return_value=([csv], lambda: None)), \
                 patch("mosidi_importservice.combined_cli.wfs_configuration", return_value=([wfs], lambda: None)), \
                 patch("mosidi_importservice.combined_cli._connection", return_value=Mock()), \
                 patch("mosidi_importservice.combined_cli.WFSFeatureStore"), \
                 patch("mosidi_importservice.combined_cli.PostgresStore"), \
                 patch("mosidi_importservice.combined_cli.CSVGeographyCheckedStore"), \
                 patch("mosidi_importservice.combined_cli.run_combined_sources", side_effect=ReportWriteFailure(outcome)), \
                 redirect_stdout(output):
                result = main(["run", "--csv-config", str(root / "csv.json"), "--wfs-config", str(root / "wfs.json"),
                               "--report", str(root / "report.json")])
            self.assertEqual(result, 3)
            self.assertEqual(json.loads(output.getvalue())["sources"], outcome["sources"])


if __name__ == "__main__":
    unittest.main()
