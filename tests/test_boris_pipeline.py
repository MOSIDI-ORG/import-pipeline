import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from mosidi_importservice.boris_pipeline import run_boris_source
from mosidi_importservice.combined_pipeline import _preflight
from mosidi_importservice.engine import ImportFailure
from mosidi_importservice.sources.boris_public_store import SOURCE_ID
from mosidi_importservice.sources.boris_partition import BorisFetchError


class BorisPipelineTests(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parent
        self.stage = root / ("boris-pipeline-" + uuid4().hex + ".jsonl.gz")
        self.plan = {"type": "boris", "id": SOURCE_ID, "stage_path": self.stage,
                     "source": {}, "mapping": {"source_id": SOURCE_ID}}

    def test_complete_source_is_joined_staged_and_imported_with_change_counts(self):
        fetched = object()
        staged = SimpleNamespace(stage=SimpleNamespace(destination=self.stage))
        imported = SimpleNamespace(source_id=SOURCE_ID, atomic_snapshot=False, added=2, changed=1,
                                   deleted=3, warnings=("non-atomic WFS source",), facts_written=4,
                                   areas_referenced=4, stage_sha256="a" * 64, table="public.boris")
        connection = object()
        with patch("mosidi_importservice.boris_pipeline.fetch_boris_partitioned", return_value=fetched), \
             patch("mosidi_importservice.boris_pipeline.stage_boris_complete", return_value=staged) as stage, \
             patch("mosidi_importservice.boris_pipeline.import_boris_complete_stage", return_value=imported) as apply:
            result = run_boris_source(connection, self.plan, lambda: None)
        self.assertIs(stage.call_args.args[0], fetched)
        self.assertEqual(apply.call_args.args[:2], (connection, self.stage))
        self.assertEqual((result["added"], result["changed"], result["deleted"]), (2, 1, 3))
        self.assertFalse(result["atomic_snapshot"])

    def test_failed_complete_stage_never_reaches_database(self):
        with patch("mosidi_importservice.boris_pipeline.fetch_boris_partitioned", return_value=object()), \
             patch("mosidi_importservice.boris_pipeline.stage_boris_complete", side_effect=ImportFailure("incomplete")), \
             patch("mosidi_importservice.boris_pipeline.import_boris_complete_stage") as apply:
            with self.assertRaisesRegex(ImportFailure, "incomplete"):
                run_boris_source(object(), self.plan, lambda: None)
        apply.assert_not_called()

    def test_fetch_failure_keeps_safe_diagnostic_and_never_stages_or_imports(self):
        with patch("mosidi_importservice.boris_pipeline.fetch_boris_partitioned",
                   side_effect=BorisFetchError("BORIS WFS request failed (HTTP status 503)")), \
             patch("mosidi_importservice.boris_pipeline.stage_boris_complete") as stage, \
             patch("mosidi_importservice.boris_pipeline.import_boris_complete_stage") as apply:
            with self.assertRaisesRegex(ImportFailure, "HTTP status 503"):
                run_boris_source(object(), self.plan, lambda: None)
        stage.assert_not_called()
        apply.assert_not_called()

    def test_combined_preflight_reserves_the_boris_source_report(self):
        sidecar = self.stage.with_name(self.stage.name + ".boris-source-report.json")
        with self.assertRaises(ImportFailure):
            _preflight([self.plan], {"boris": object()}, lambda: None, sidecar, None)


if __name__ == "__main__":
    unittest.main()
