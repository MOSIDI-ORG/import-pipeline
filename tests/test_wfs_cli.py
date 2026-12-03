from contextlib import contextmanager, nullcontext, redirect_stdout
from io import StringIO
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace

from mosidi_importservice.engine import ImportFailure, Record, ReportWriteFailure
from mosidi_importservice.geometry_validation import GeometryReport
from mosidi_importservice.wfs_preparation import PreparedWFSGeometryOnly
from mosidi_importservice.wfs_cli import WFSCLIError, _check_references, main
from mosidi_importservice.staging import StageResult, stage_records


class WFSCLITests(unittest.TestCase):
    @staticmethod
    def _geometry_prepared(source="geometry-only:cli-test"):
        feature = Record('["12051000"]', {"properties": {"ags": "12051000"},
            "geometry": {"type": "Polygon", "coordinates": [[[13, 52], [13.1, 52],
                         [13.1, 52.1], [13, 52.1], [13, 52]]]}})
        return PreparedWFSGeometryOnly((feature,), GeometryReport(records_read=1, valid=1, complete=True),
            ("ags",), source, "stage", "a" * 64, 1, 100)

    def _observation_stage(self, root):
        stage = root / "existing.gz"
        stage.write_bytes(b"synthetic stage")
        stage.with_name(stage.name + ".complete.json").write_text(json.dumps({"complete": True}), encoding="utf-8")
        return stage

    def test_observe_geometry_cli_commits_only_geometry_report_and_closes_connection(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); stage = self._observation_stage(root); report = root / "observation.json"
            connection = Mock()
            store = Mock()
            store.transaction.return_value = nullcontext()
            store.import_geometry_observations.return_value = {"features_added": 1, "features_changed": 0,
                "features_retained_absent": 0, "features_deleted": 0, "attributes_written": 0}
            output = StringIO()
            with patch("mosidi_importservice.wfs_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.wfs_cli.WFSFeatureStore", return_value=store), \
                 patch("mosidi_importservice.wfs_cli.prepare_wfs_geometry_only", return_value=self._geometry_prepared()), \
                 redirect_stdout(output):
                code = main(["observe-geometry", "--stage", str(stage), "--source-id", "geometry-only:cli-test",
                             "--key-field", "ags", "--report", str(report), "--run-id", "cli-test"])
            result = json.loads(output.getvalue()); saved = json.loads(report.read_text(encoding="utf-8"))
            self.assertEqual((code, result["commit_status"], saved["commit_status"]), (0, "committed", "committed"))
            self.assertFalse(saved["source_scope_complete"])
            self.assertFalse(saved["mosidi_municipality_table_updated"])
            self.assertEqual(saved["attributes_written"], 0)
            connection.close.assert_called_once_with()

    def test_observe_geometry_commit_unknown_and_postcommit_report_failure_are_explicit(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); stage = self._observation_stage(root); connection = Mock()
            store = Mock()
            @contextmanager
            def uncertain(_source):
                raise RuntimeError("commit path failed")
                yield
            store.transaction.side_effect = uncertain
            args = ["observe-geometry", "--stage", str(stage), "--source-id", "geometry-only:cli-test",
                    "--key-field", "ags", "--report", str(root / "unknown.json"), "--run-id", "unknown"]
            output = StringIO()
            with patch("mosidi_importservice.wfs_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.wfs_cli.WFSFeatureStore", return_value=store), \
                 patch("mosidi_importservice.wfs_cli.prepare_wfs_geometry_only", return_value=self._geometry_prepared()), \
                 redirect_stdout(output):
                self.assertEqual(main(args), 1)
            self.assertEqual(json.loads((root / "unknown.json").read_text(encoding="utf-8"))["commit_status"], "unknown")

            committed = Mock(); committed.transaction.return_value = nullcontext()
            committed.import_geometry_observations.return_value = {"features_added": 1, "features_changed": 0,
                "features_retained_absent": 0, "features_deleted": 0, "attributes_written": 0}
            report_error_args = ["observe-geometry", "--stage", str(stage), "--source-id", "geometry-only:cli-test",
                "--key-field", "ags", "--report", str(root / "failed-report.json"), "--run-id", "failed-report"]
            output = StringIO()
            with patch("mosidi_importservice.wfs_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.wfs_cli.WFSFeatureStore", return_value=committed), \
                 patch("mosidi_importservice.wfs_cli.prepare_wfs_geometry_only", return_value=self._geometry_prepared()), \
                 patch("mosidi_importservice.wfs_cli.write_report", side_effect=OSError()), \
                 redirect_stdout(output):
                self.assertEqual(main(report_error_args), 3)
            self.assertEqual(json.loads(output.getvalue())["commit_status"], "committed")

    def test_stage_source_cli_fails_closed_when_exception_provenance_cannot_be_reused(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); config = root / "source.json"; stage = root / "new-stage.gz"
            config.write_text(json.dumps({"sources": [{"id": "bb", "source": {"url": "https://example.invalid/vg_wfs"},
                "stage_path": str(stage)}]}), encoding="utf-8")
            output = StringIO()
            with patch("mosidi_importservice.wfs_cli.stage_wfs_source", side_effect=ImportFailure(
                       "A WFS metadata exception cannot be published to a reusable stage without a persistent verified report")) as fetch, \
                 patch("mosidi_importservice.wfs_cli._connection") as connect, redirect_stdout(output):
                code = main(["stage-source", "--config", str(config), "--run-id", "stage-test"])
            self.assertEqual(code, 2)
            fetch.assert_called_once(); connect.assert_not_called()
            outcome = json.loads(output.getvalue())
            self.assertEqual(outcome["status"], "error")
            self.assertNotIn("metadata_exceptions", outcome)

    def test_stage_source_failure_reports_selected_rule_without_claiming_provenance(self):
        output = StringIO()
        with patch("mosidi_importservice.wfs_cli._configuration",
                   side_effect=WFSCLIError("configuration rejected")), redirect_stdout(output):
            code = main(["stage-source", "--config", "D:/synthetic/source.json", "--run-id", "header-fail",
                         "--allow-known-brandenburg-numberreturned-zero"])
        self.assertEqual(code, 2)
        outcome = json.loads(output.getvalue())
        self.assertEqual(outcome["operation"], "stage-source")
        self.assertTrue(outcome["brandenburg_numberreturned_zero_exception_enabled"])
        self.assertEqual(outcome["wfs_exception_provenance_status"], "not_verified")
        self.assertEqual(outcome["wfs_exception_provenance_scope"], "this_stage_only_no_legacy_inference")
        self.assertNotIn("metadata_exceptions", outcome)

    def test_stage_source_requires_explicit_known_brandenburg_exception_opt_in(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); config = root / "source.json"; stage = root / "new-stage.gz"
            config.write_text("{}", encoding="utf-8")
            exception = {"code": "known_wfs_feature_number_returned_mismatch",
                         "format": "GML", "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs",
                         "type_name": "app:gem", "field": "numberReturned", "reported": 0,
                         "parsed": 1, "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
            staged = SimpleNamespace(destination=stage, records=1, sha256="a" * 64,
                                     metadata_exceptions=(exception,))
            plans = [{"stage_path": str(stage), "source": {"url": "https://isk.geobasis-bb.de/ows/vg_wfs"}}]
            output = StringIO()
            with patch("mosidi_importservice.wfs_cli._configuration", return_value=(plans, lambda: None)), \
                 patch("mosidi_importservice.wfs_cli.stage_wfs_source", return_value=staged) as fetch, \
                 patch("mosidi_importservice.wfs_cli._connection") as connect, redirect_stdout(output):
                code = main(["stage-source", "--config", str(config), "--run-id", "bb-stage",
                             "--allow-known-brandenburg-numberreturned-zero"])
            self.assertEqual(code, 0)
            self.assertTrue(fetch.call_args.kwargs["allow_metadata_exceptions"])
            self.assertEqual(json.loads(output.getvalue())["metadata_exceptions"], [exception])
            connect.assert_not_called()

    def test_observe_geometry_rejects_bad_source_id_and_report_collision_before_db(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); stage = self._observation_stage(root)
            for source_id, report in (("wfs:numeric", root / "new.json"),
                                      ("geometry-only:cli-test", stage)):
                output = StringIO()
                with patch("mosidi_importservice.wfs_cli._connection") as connect, \
                     redirect_stdout(output):
                    code = main(["observe-geometry", "--stage", str(stage), "--source-id", source_id,
                                 "--key-field", "ags", "--report", str(report), "--run-id", "preflight"])
                self.assertEqual(code, 2)
                connect.assert_not_called()
            preview = stage.with_name(stage.name + ".boris-preview-only.json")
            preview.write_text("protected", encoding="utf-8")
            output = StringIO()
            with patch("mosidi_importservice.wfs_cli._connection") as connect, redirect_stdout(output):
                code = main(["observe-geometry", "--stage", str(stage), "--source-id", "geometry-only:cli-test",
                             "--key-field", "ags", "--report", str(root / "preview.json"), "--run-id", "preview"])
            self.assertEqual(code, 2)
            connect.assert_not_called()

    @unittest.skipUnless(importlib.util.find_spec("osgeo"), "GDAL/OGR is required")
    def test_boris_preview_cli_does_not_open_database(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source, output = root / "joined.jsonl.gz", root / "preview.jsonl.gz"
            feature = Record("FACT-1", {"type": "Feature", "id": "FACT-1",
                             "geometry": {"type": "Polygon", "coordinates": [[[13, 52], [14, 52],
                                          [14, 53], [13, 53], [13, 52]]]},
                             "properties": {"gehoertZu": "urn:adv:oid:AREA-1", "boris_area_id": "AREA-1"}})
            stage_records([feature], source, lambda: None, finalize=lambda: None)
            report = StringIO()
            with patch("mosidi_importservice.wfs_cli._connection") as connect, redirect_stdout(report):
                code = main(["stage-boris", "--source-stage", str(source), "--stage", str(output)])
            self.assertEqual(code, 0, report.getvalue())
            connect.assert_not_called()
            outcome = json.loads(report.getvalue())
            self.assertEqual((outcome["records"], outcome["source_scope_completeness"],
                              outcome["database_import_allowed"]), (1, "not_reverified", False))

    def test_reference_dispatch_is_explicit_and_rejects_mixed_levels(self):
        db = Mock()
        mun = Record("a", {"columns": {"granularity": "Gemeindeebene"}})
        planning = Record("b", {"columns": {"granularity": "Planungsräume"}})
        with patch("mosidi_importservice.wfs_cli.check_municipality_references") as m, \
             patch("mosidi_importservice.wfs_cli.check_planning_references") as p:
            _check_references(db, [mun])
            _check_references(db, [planning])
            with self.assertRaises(WFSCLIError):
                _check_references(db, [mun, planning])
        m.assert_called_once_with(db, [mun])
        p.assert_called_once_with(db, [planning])

    def test_unsafe_url_fails_before_database_connection_without_exposing_secret(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "config.json"
            path.write_text(json.dumps({"sources": [{"source": {"url": "https://user:secret@example.invalid/wfs"},
                                                      "stage_path": str(root / "stage.gz")}]}), encoding="utf-8")
            out = StringIO()
            with patch("mosidi_importservice.wfs_cli._connection") as connect, redirect_stdout(out):
                code = main(["run", "--config", str(path), "--report", str(root / "report.json")])
            self.assertEqual(code, 2)
            connect.assert_not_called()
            self.assertNotIn("secret", out.getvalue())

    def test_valid_configuration_runs_with_reference_check_and_closes_connection(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "config.json"
            path.write_text(json.dumps({"sources": [{"id": "demo", "source": {"url": "https://example.invalid/wfs"},
                                                      "stage_path": str(root / "stage.gz")}]}), encoding="utf-8")
            connection = Mock()
            with patch("mosidi_importservice.wfs_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.wfs_cli.WFSFeatureStore"), \
                 patch("mosidi_importservice.wfs_cli.run_wfs_sources", return_value={"sources": [{"status": "success"}]}) as run, \
                 redirect_stdout(StringIO()):
                code = main(["run", "--config", str(path), "--report", str(root / "report.json")])
            self.assertEqual(code, 0)
            self.assertTrue(callable(run.call_args.kwargs["reference_check"]))
            connection.close.assert_called_once_with()

    def test_postcommit_report_failure_exposes_source_results_with_distinct_exit(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / "config.json"
            path.write_text(json.dumps({"sources": [{"id": "demo", "source": {"url": "https://example.invalid/wfs"},
                                                      "stage_path": str(root / "stage.gz")}]}), encoding="utf-8")
            output = StringIO()
            outcome = {"sources": [{"source_id": "demo", "status": "success", "features_added": 1}]}
            with patch("mosidi_importservice.wfs_cli._connection", return_value=Mock()), \
                 patch("mosidi_importservice.wfs_cli.WFSFeatureStore"), \
                 patch("mosidi_importservice.wfs_cli.run_wfs_sources", side_effect=ReportWriteFailure(outcome)), \
                 redirect_stdout(output):
                code = main(["run", "--config", str(path), "--report", str(root / "report.json")])
            self.assertEqual(code, 3)
            self.assertEqual(json.loads(output.getvalue())["sources"], outcome["sources"])
            self.assertEqual(json.loads(output.getvalue())["status"], "report_error")


if __name__ == "__main__":
    unittest.main()
