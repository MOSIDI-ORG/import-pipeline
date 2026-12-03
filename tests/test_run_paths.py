from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import Mock, patch

from mosidi_importservice.run_paths import (
    RunPathError,
    make_run_id,
    resolve_run_path,
    validate_run_artifacts,
)
from mosidi_importservice import regional_cli, wfs_cli


class RunPathTests(unittest.TestCase):
    def setUp(self):
        self.root = Path.cwd().resolve()

    def test_generated_and_explicit_ids_are_path_safe(self):
        generated = make_run_id()
        self.assertRegex(generated, re.compile(r"^[A-Za-z0-9_-]{1,64}$"))
        self.assertEqual(make_run_id("run_17-a"), "run_17-a")
        for value in ("", "bad/id", "bad id", "../x", "x" * 65, "ümlaut"):
            with self.subTest(value=value), self.assertRaises(RunPathError):
                make_run_id(value)

    def test_resolves_only_supported_placeholder_and_requires_absolute_path(self):
        resolved = resolve_run_path(self.root / "stage-{run_id}.gz", "a-7", "Stage")
        self.assertEqual(resolved, self.root / "stage-a-7.gz")
        self.assertEqual(resolve_run_path(self.root / "stage.gz", "a-7", "Stage"),
                         self.root / "stage.gz")
        with self.assertRaises(RunPathError):
            resolve_run_path(self.root / "{unknown}.gz", "a-7", "Stage")
        with self.assertRaises(RunPathError):
            resolve_run_path(Path("relative-{run_id}.gz"), "a-7", "Stage")
        with self.assertRaises(RunPathError):
            resolve_run_path(self.root / "stage-{run_id}.gz", "../escape", "Stage")

    def test_dangling_output_symlink_is_not_resolved_into_a_writable_target(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            stage = root / "stage.gz"
            try:
                os.symlink(str(root / "missing-target.gz"), str(stage))
            except OSError:
                self.skipTest("creating test symlinks is not available")
            resolved = resolve_run_path(stage, "unit", "Stage")
            self.assertTrue(resolved.is_symlink())
            with self.assertRaisesRegex(RunPathError, "already exists"):
                validate_run_artifacts(root / "config.json", root / "report.json", [{
                    "source": {"path": str(root / "input.zip")}, "stage_path": str(resolved),
                }])

    def test_rejects_stage_source_report_and_sidecar_collisions(self):
        config = self.root / "synthetic-config.json"
        source = self.root / "synthetic-input.zip"
        report = self.root / "synthetic-report.json"
        with self.assertRaisesRegex(RunPathError, "Stage path collides"):
            validate_run_artifacts(config, report, [{
                "source": {"path": str(source)}, "stage_path": str(source),
            }])
        with self.assertRaisesRegex(RunPathError, "Report path collides"):
            validate_run_artifacts(config, source, [{
                "source": {"path": str(self.root / "input-2.zip")},
                "stage_path": str(source),
            }])
        with self.assertRaisesRegex(RunPathError, "Stage paths"):
            validate_run_artifacts(config, report, [
                {"source": {"path": str(source)}, "stage_path": str(self.root / "s.gz")},
                {"source": {"path": str(source)}, "stage_path": str(self.root / "s.gz")},
            ])
        with self.assertRaisesRegex(RunPathError, "completion marker"):
            validate_run_artifacts(config, report, [{
                "source": {"path": str(source)},
                "stage_path": str(self.root / "README.md"),
            }])

    def test_regional_run_id_collisions_reject_before_connection(self):
        config_path = self.root / "synthetic-config.json"
        input_path = self.root / "synthetic-input.zip"
        config_data = {"sources": [{
            "id": "demo", "source": {"path": str(input_path)},
            "stage_path": str(input_path),
        }]}
        output = StringIO()
        with patch.object(Path, "open", return_value=StringIO(json.dumps(config_data))), \
             patch.object(regional_cli, "_connection") as connect, \
             redirect_stdout(output):
            code = regional_cli.main([
                "run", "--config", str(config_path),
                "--report", str(self.root / "report-{run_id}.json"),
                "--run-id", "unit-17",
            ])
        self.assertEqual(code, 2)
        connect.assert_not_called()

    def test_both_clis_expand_stage_and_report_before_pipeline(self):
        run_id = "unit-" + make_run_id()[-12:]
        config_path = self.root / f"synthetic-{run_id}.json"
        stage_template = str(self.root / "stage-{run_id}.jsonl.gz")
        report_template = str(self.root / "report-{run_id}.json")
        connection = Mock()

        regional_data = {"sources": [{"id": "demo", "source": {"path": str(self.root / "input.zip")},
                                      "stage_path": stage_template}]}
        with patch.object(Path, "open", return_value=StringIO(json.dumps(regional_data))), \
             patch("mosidi_importservice.regional_cli.CallableGuard", return_value=lambda: None), \
             patch("mosidi_importservice.regional_cli._connection", return_value=connection), \
             patch("mosidi_importservice.regional_cli.PostgresStore"), \
             patch("mosidi_importservice.regional_cli.run_regional_sources", return_value={"sources": [{"status": "success"}]}) as pipeline, \
             redirect_stdout(StringIO()):
            self.assertEqual(regional_cli.main([
                "run", "--config", str(config_path), "--report", report_template,
                "--run-id", run_id,
            ]), 0)
        self.assertEqual(pipeline.call_args.args[0][0]["stage_path"], str(self.root / f"stage-{run_id}.jsonl.gz"))
        self.assertEqual(pipeline.call_args.kwargs["report_destination"], self.root / f"report-{run_id}.json")

        wfs_data = {"sources": [{"id": "demo", "source": {"url": "https://example.invalid/wfs"},
                                  "stage_path": stage_template}]}
        with patch.object(Path, "open", return_value=StringIO(json.dumps(wfs_data))), \
             patch("mosidi_importservice.wfs_cli.CallableGuard", return_value=lambda: None), \
             patch("mosidi_importservice.wfs_cli._connection", return_value=connection), \
             patch("mosidi_importservice.wfs_cli.WFSFeatureStore"), \
             patch("mosidi_importservice.wfs_cli.run_wfs_sources", return_value={"sources": [{"status": "success"}]}) as pipeline, \
             redirect_stdout(StringIO()):
            self.assertEqual(wfs_cli.main([
                "run", "--config", str(config_path), "--report", report_template,
                "--run-id", run_id,
            ]), 0)
        self.assertEqual(pipeline.call_args.args[0][0]["stage_path"], str(self.root / f"stage-{run_id}.jsonl.gz"))
        self.assertEqual(pipeline.call_args.kwargs["report_destination"], self.root / f"report-{run_id}.json")


if __name__ == "__main__":
    unittest.main()
