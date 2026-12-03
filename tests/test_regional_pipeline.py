from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
import json
import tempfile
import unittest
import zipfile
from unittest.mock import patch

from mosidi_importservice.engine import ImportFailure, Record, ReportWriteFailure
from mosidi_importservice.regional_pipeline import run_regional_sources


class MemoryStore:
    def __init__(self):
        self.sources = {}
        self.transaction_calls = 0
        self.fail_sources = set()

    @contextmanager
    def transaction(self, source_id):
        self.transaction_calls += 1
        old = deepcopy(self.sources)
        try:
            yield
        except Exception:
            self.sources = old
            raise

    def read_source(self, source_id):
        return self.sources.get(source_id, [])

    def replace_source(self, source_id, records):
        self.sources[source_id] = list(records)
        if source_id in self.fail_sources:
            raise RuntimeError("simulated transactional failure")


class RegionalPipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def plan(self, name, duplicate=False, stage_suffix=""):
        archive_path = self.root / (name + ".zip")
        header = "metric;dimension;geo;time;value;level\n"
        row = "pop;A;01234567;2025-12-31;1,5;GEMEIN\n"
        with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + row + (row if duplicate else ""))
        mapping = {"source_id": name, "granularity": "Gemeindeebene", "geo_field": "geo", "time_field": "time",
                   "value_field": "value", "indicator_fields": ["metric", "dimension"],
                   "key_fields": ["metric", "dimension", "geo", "time", "level"],
                   "filters": {"level": ["GEMEIN"]}}
        return {"id": name, "source": {"path": archive_path, "zip_member": "data.csv", "delimiter": ";"},
                "mapping": mapping, "stage_path": self.root / (name + stage_suffix + ".jsonl.gz")}

    def test_valid_source_runs_when_other_source_fails_and_report_is_written(self):
        good, bad = self.plan("good"), self.plan("bad", duplicate=True)
        store = MemoryStore()
        store.sources["bad"] = [Record("old", {"value": 1})]
        report_path = self.root / "report.json"
        report = run_regional_sources([bad, good], store, lambda: None, report_destination=report_path)
        self.assertEqual([row["status"] for row in report["sources"]], ["error", "success"])
        self.assertEqual(report["sources"][1]["added"], 1)
        self.assertEqual(store.sources["bad"], [Record("old", {"value": 1})])
        self.assertEqual(set(store.sources), {"bad", "good"})
        self.assertEqual(json.loads(report_path.read_text(encoding="utf-8"))["sources"], report["sources"])
        self.assertFalse(Path(bad["stage_path"]).exists())

    def test_unchanged_repeat_has_no_reported_changes(self):
        store = MemoryStore()
        first = self.plan("source", stage_suffix="-first")
        second = self.plan("source", stage_suffix="-second")
        run_regional_sources([first], store, lambda: None)
        result = run_regional_sources([second], store, lambda: None)["sources"][0]
        self.assertEqual((result["added"], result["changed"], result["deleted"]), (0, 0, 0))

    def test_default_omits_invalid_existing_and_counts_absent_separately(self):
        store = MemoryStore()
        first = self.plan("source", stage_suffix="-first")
        header = "metric;dimension;geo;time;value;level\n"
        with zipfile.ZipFile(first["source"]["path"], "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + "pop;A;01234567;2025;10;GEMEIN\n"
                             "pop;B;01234567;2025;20;GEMEIN\n"
                             "pop;C;01234567;2025;30;GEMEIN\n")
        self.assertEqual(run_regional_sources([first], store, lambda: None)["sources"][0]["added"], 3)
        second = self.plan("source", stage_suffix="-second")
        with zipfile.ZipFile(second["source"]["path"], "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + "pop;A;01234567;2025;-;GEMEIN\n"
                             "pop;B;01234567;2025;20;GEMEIN\n")
        result = run_regional_sources([second], store, lambda: None)["sources"][0]
        self.assertEqual((result["added"], result["changed"], result["deleted"], result["skipped_rows"]), (0, 0, 2, 1))
        self.assertEqual((result["skipped_value_action"], result["skipped_value_deleted"],
                          result["source_absent_deleted"], result["preserved"]), ("omit", 1, 1, 0))
        self.assertEqual([row.value["columns"]["wert"] for row in store.sources["source"]], ["20"])
        repeated = self.plan("source", stage_suffix="-third")
        with zipfile.ZipFile(repeated["source"]["path"], "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + "pop;A;01234567;2025;-;GEMEIN\n"
                             "pop;B;01234567;2025;20;GEMEIN\n")
        repeat = run_regional_sources([repeated], store, lambda: None)["sources"][0]
        self.assertEqual((repeat["deleted"], repeat["skipped_value_deleted"], repeat["source_absent_deleted"]),
                         (0, 0, 0))

    def test_new_invalid_value_does_not_count_as_delete(self):
        store = MemoryStore()
        plan = self.plan("source")
        header = "metric;dimension;geo;time;value;level\n"
        with zipfile.ZipFile(plan["source"]["path"], "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + "pop;A;01234567;2025;10;GEMEIN\n"
                             "pop;new;01234567;2025;-;GEMEIN\n")
        result = run_regional_sources([plan], store, lambda: None)["sources"][0]
        self.assertEqual((result["deleted"], result["skipped_value_deleted"], result["source_absent_deleted"]),
                         (0, 0, 0))

    def test_preserve_policy_is_explicit_and_keeps_invalid_existing_value(self):
        store = MemoryStore()
        first = self.plan("source", stage_suffix="-first")
        header = "metric;dimension;geo;time;value;level\n"
        with zipfile.ZipFile(first["source"]["path"], "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + "pop;A;01234567;2025;10;GEMEIN\n"
                             "pop;B;01234567;2025;20;GEMEIN\n"
                             "pop;C;01234567;2025;30;GEMEIN\n")
        run_regional_sources([first], store, lambda: None)
        second = self.plan("source", stage_suffix="-second")
        second["mapping"]["skipped_value_action"] = "preserve"
        with zipfile.ZipFile(second["source"]["path"], "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", header + "pop;A;01234567;2025;-;GEMEIN\n"
                             "pop;B;01234567;2025;20;GEMEIN\n")
        result = run_regional_sources([second], store, lambda: None)["sources"][0]
        self.assertEqual((result["skipped_value_action"], result["skipped_value_deleted"],
                          result["source_absent_deleted"], result["preserved"]), ("preserve", 0, 1, 1))
        self.assertEqual(sorted(row.value["columns"]["wert"] for row in store.sources["source"]), ["10", "20"])

    def test_invalid_policy_and_incomplete_source_never_open_transaction(self):
        store = MemoryStore()
        invalid = self.plan("invalid-policy")
        invalid["mapping"]["skipped_value_action"] = "delete-all"
        result = run_regional_sources([invalid], store, lambda: None)["sources"][0]
        self.assertEqual(result["status"], "error")
        self.assertEqual(store.transaction_calls, 0)
        broken = self.plan("incomplete", duplicate=True)
        result = run_regional_sources([broken], store, lambda: None)["sources"][0]
        self.assertEqual(result["status"], "error")
        self.assertEqual(store.transaction_calls, 0)

    def test_store_failure_rolls_back_complete_snapshot(self):
        store = MemoryStore()
        original = [Record("old", {"value": 1})]
        store.sources["source"] = original
        store.fail_sources.add("source")
        result = run_regional_sources([self.plan("source")], store, lambda: None)["sources"][0]
        self.assertEqual(result["status"], "error")
        self.assertEqual(store.sources["source"], original)

    def test_report_cannot_collide_with_stage_or_existing_file(self):
        store = MemoryStore()
        plan = self.plan("source")
        for report in (Path(plan["stage_path"]), Path(str(plan["stage_path"]) + ".complete.json")):
            with self.subTest(report=report), self.assertRaises(ImportFailure):
                run_regional_sources([plan], store, lambda: None, report_destination=report)
        existing = self.root / "existing.json"
        existing.write_text("preserve", encoding="utf-8")
        with self.assertRaises(ImportFailure):
            run_regional_sources([plan], store, lambda: None, report_destination=existing)
        self.assertEqual(existing.read_text(encoding="utf-8"), "preserve")
        self.assertEqual(store.sources, {})

    def test_postcommit_report_failure_preserves_source_results(self):
        store = MemoryStore()
        plan = self.plan("source")
        with patch("mosidi_importservice.regional_pipeline.write_report", side_effect=OSError("private path")):
            with self.assertRaises(ReportWriteFailure) as caught:
                run_regional_sources([plan], store, lambda: None, report_destination=self.root / "report.json")
        self.assertEqual(caught.exception.report["sources"][0]["status"], "success")
        self.assertEqual(caught.exception.report["sources"][0]["added"], 1)
        self.assertEqual(set(store.sources), {"source"})
        self.assertNotIn("private path", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
