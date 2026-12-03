import json
import io
import os
from pathlib import Path
import unittest
import sys
from types import SimpleNamespace
import tempfile
from unittest.mock import Mock, patch

from mosidi_importservice import inkar_bulk_cli as cli
from mosidi_importservice.engine import Record
from mosidi_importservice.sources.inkar import KEY_COLUMNS
from mosidi_importservice.staging import StageError, iter_stage_records, stage_records
from test_csv_stream import _write_zip64


class INKARBulkCLITests(unittest.TestCase):
    def setUp(self):
        self.stage = Path("D:/project/stage.jsonl.gz")
        self.report = Path("D:/project/new-report.json")

    def _raw_stage(self, root):
        row = {"Bereich": "DE", "ID": "10", "Kuerzel": "alo", "Indikator": "Arbeitslose",
               "Raumbezug": "Gemeinden", "Kennziffer": "01001000", "Name": "Flensburg",
               "Zeitbezug": "2023", "Wert": "1,50"}
        import json as json_module
        key = json_module.dumps([row[field] for field in KEY_COLUMNS], ensure_ascii=False, separators=(",", ":"))
        source = root / "raw.jsonl.gz"
        stage_records([Record(key, row)], source, lambda: None, finalize=lambda: None)
        return source

    def _run_map(self, root, *, fields=("Indikator",)):
        return cli.run_map(str(root / "raw.jsonl.gz"), str(root / "mapped.jsonl.gz"),
                           "INKAR:test", list(fields), str(root / "report.json"))

    def test_map_explicit_fields_streams_verified_source_without_database(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            source = self._raw_stage(root)
            # Exercise a composite indicator identity only when explicitly requested.
            result, code = cli.run_map(str(source), str(root / "mapped.jsonl.gz"), "INKAR:test",
                                       ["Bereich", "Kuerzel", "Indikator"], str(root / "report.json"))
            self.assertEqual(code, 0)
            self.assertEqual(result["status"], "mapped")
            self.assertTrue(result["stage_published"])
            self.assertFalse(result["database_accessed"])
            mapped = list(iter_stage_records(root / "mapped.jsonl.gz", lambda: None))
            columns = mapped[0].value["columns"]
            self.assertEqual(columns["source"], "INKAR:test")
            self.assertEqual(columns["kennziffer"], "01001000")
            self.assertEqual(columns["wert"], "1.5")
            self.assertIn("Arbeitslose", columns["indikator"])
            self.assertEqual(json.loads((root / "report.json").read_text(encoding="utf-8"))["target_records"], 1)

    def test_map_rejects_missing_or_invalid_explicit_fields_before_publication(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            source = self._raw_stage(root)
            for fields in ([], ["Bereich"], ["Indikator", "Indikator"], ["Indikator", "secret"]):
                with self.subTest(fields=fields):
                    result, code = cli.run_map(str(source), str(root / "target.jsonl.gz"),
                                               "INKAR:test", fields, str(root / "report.json"))
                    self.assertEqual(code, 2)
                    self.assertFalse(result["stage_published"])
                    self.assertFalse((root / "target.jsonl.gz.complete.json").exists())
                    (root / "report.json").unlink(missing_ok=True)

    def test_map_collisions_and_existing_target_fail_without_overwrite(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            source = self._raw_stage(root)
            result, code = cli.run_map(str(source), str(source), "INKAR:test", ["Indikator"],
                                       str(root / "report.json"))
            self.assertEqual(code, 2)
            self.assertTrue(source.exists())
            result, code = cli.run_map(str(source), str(root / "other-target.jsonl.gz"), "INKAR:test",
                                       ["Indikator"], str(source.with_name(source.name + ".complete.json")))
            self.assertEqual(code, 2)
            self.assertTrue(source.with_name(source.name + ".complete.json").exists())
            target = root / "mapped.jsonl.gz"
            target.write_bytes(b"keep")
            result, code = cli.run_map(str(source), str(target), "INKAR:test", ["Indikator"],
                                       str(root / "other-report.json"))
            self.assertEqual(code, 2)
            self.assertEqual(target.read_bytes(), b"keep")

    def test_map_guard_or_source_integrity_failure_publishes_no_target_marker(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            source = self._raw_stage(root)
            with patch.object(cli, "resource_guard_paths", side_effect=cli.BulkCLIError("guard")):
                result, code = self._run_map(root)
            self.assertEqual(code, 2)
            self.assertFalse((root / "mapped.jsonl.gz.complete.json").exists())
            (root / "report.json").unlink(missing_ok=True)
            source.write_bytes(b"corrupt")
            result, code = self._run_map(root)
            self.assertEqual(code, 2)
            self.assertFalse((root / "mapped.jsonl.gz.complete.json").exists())

    def test_map_report_failure_after_publication_preserves_stage_and_reports_state(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            source = self._raw_stage(root)
            with patch.object(cli, "resource_guard_paths"), \
                 patch.object(cli, "_write_report", side_effect=OSError("private path detail")):
                result, code = self._run_map(root)
            self.assertEqual(code, 3)
            self.assertEqual(result["status"], "stage_published_report_failed")
            self.assertTrue(result["stage_published"])
            self.assertTrue((root / "mapped.jsonl.gz").is_file())
            self.assertTrue((root / "mapped.jsonl.gz.complete.json").is_file())

    def test_map_does_not_echo_credentials_or_invalid_fields(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            source = self._raw_stage(root)
            report = root / "report.json"
            result, code = cli.run_map(str(source), str(root / "mapped.jsonl.gz"),
                                       "https://user:secret@example.invalid", ["Indikator"], str(report))
            self.assertEqual(code, 2)
            self.assertNotIn("secret", json.dumps(result))
            self.assertNotIn("secret", report.read_text(encoding="utf-8"))
            report.unlink()
            result, code = cli.run_map(str(source), str(root / "mapped.jsonl.gz"),
                                       "INKAR", ["Indikator", "password=secret"], str(report))
            self.assertEqual(code, 2)
            self.assertNotIn("secret", json.dumps(result))

    def test_map_reports_unknown_publication_if_stage_writer_fails_after_output_appears(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            self._raw_stage(root)
            def uncertain_writer(source, target, config, guard):
                target.write_bytes(b"partial")
                raise OSError("unreported output state")
            with patch.object(cli, "resource_guard_paths"), \
                 patch.object(cli, "stage_inkar_attributes", side_effect=uncertain_writer):
                result, code = self._run_map(root)
            self.assertEqual((code, result["status"], result["stage_published"]),
                             (2, "stage_publication_unknown", None))
            self.assertEqual((root / "mapped.jsonl.gz").read_bytes(), b"partial")

    @unittest.skipUnless(os.name == "nt", "Windows drive guard test")
    def test_map_guard_checks_source_and_target_volumes(self):
        usage = SimpleNamespace(free=30 * cli._GIB)
        with patch.dict(os.environ, {"SystemDrive": "C:"}), \
             patch.object(cli.shutil, "disk_usage", return_value=usage) as disk_usage:
            cli.resource_guard_paths(Path("D:/input/source.gz"), Path("E:/output/target.gz"))
        self.assertEqual({str(call.args[0]).upper() for call in disk_usage.call_args_list},
                         {"C:\\", "D:\\", "E:\\"})

    def test_map_guard_tracks_distinct_mount_points_on_posix(self):
        source, target = Path("/input/source.gz"), Path("/output/target.gz")
        _, work_volumes = cli._map_volumes(source, target, "posix")
        self.assertEqual(work_volumes, {source.parent, target.parent})

    def test_map_guard_applies_work_reserve_on_system_volume(self):
        volume = Path("C:/")
        with patch.object(cli, "_map_volumes", return_value=(volume, {volume})), \
             patch.object(cli.shutil, "disk_usage", return_value=SimpleNamespace(free=20 * cli._GIB)):
            with self.assertRaises(cli.BulkCLIError):
                cli.resource_guard_paths(self.stage, self.stage)

    def test_path_validation_rejects_report_overwrite_and_stage_collision(self):
        resolved_stage = self.stage
        project = self.stage.parent
        def resolve(path, strict=False):
            return resolved_stage if path.name == self.stage.name else project
        with patch.object(Path, "resolve", autospec=True, side_effect=resolve), \
             patch.object(Path, "is_file", return_value=True), \
             patch.object(Path, "exists", return_value=False), \
             patch.object(Path, "is_symlink", return_value=False):
            with self.assertRaises(cli.BulkCLIError):
                cli._paths(str(self.stage), str(self.stage))

    def test_apply_fails_closed_without_database_volume_proof(self):
        with patch.object(cli, "_paths", return_value=(self.stage, self.report)), \
             patch.object(cli, "resource_guard"), \
             patch.object(cli, "_reserve_report", return_value=100), \
             patch.object(cli, "_write_report"), patch.object(cli.os, "close"):
            result, code = cli.run("apply", str(self.stage), "INKAR", str(self.report))
        self.assertEqual(code, 2)
        self.assertEqual(result["error"], "database_storage_reserve_unverifiable")

    def test_large_marker_blocks_check_before_database_connection(self):
        fake_psycopg = SimpleNamespace(connect=lambda dsn: self.fail("DB must not be opened"))
        with patch.object(cli, "_paths", return_value=(self.stage, self.report)), \
             patch.object(cli, "resource_guard"), \
             patch.object(cli, "_reserve_report", return_value=100), \
             patch.object(cli, "_write_report"), patch.object(cli.os, "close"), \
             patch.object(cli, "_bounded_marker",
                          side_effect=cli.BulkCLIError("too many", code="stage_marker_over_limit")), \
             patch.dict("os.environ", {"MOSIDI_DATABASE_DSN": "redacted"}), \
             patch.dict(sys.modules, {"psycopg": fake_psycopg}):
            result, code = cli.run("check", str(self.stage), "INKAR", str(self.report))
        self.assertEqual(code, 2)
        self.assertEqual(result["error"], "stage_marker_over_limit")
        self.assertFalse(result["stage_checked_before_database"])

    def test_validator_rejects_marker_above_limit_without_reading_stage(self):
        metadata = {"format": cli._FORMAT, "complete": True, "records": 5001}
        with patch.object(cli, "_stage_signature", return_value=((1, 1, 1, 1, 1), (1, 2, 1, 1, 1))), \
             patch.object(Path, "read_text", return_value=json.dumps(metadata)), \
             self.assertRaises(cli.BulkCLIError) as caught:
            cli._bounded_marker(self.stage)
        self.assertEqual(caught.exception.code, "stage_marker_over_limit")

    def test_validator_rejects_actual_overcount_and_invalid_stage(self):
        signature = ((1, 1, 10, 1, 1), (1, 2, 10, 1, 1))
        with patch.object(cli, "_bounded_marker", return_value=(1, signature)), \
             patch.object(cli, "iter_stage_records", return_value=iter((object(), object()))):
            with self.assertRaises(cli.BulkCLIError) as caught:
                cli.validate_small_stage(self.stage, lambda: None)
        self.assertEqual(caught.exception.code, "stage_record_count_mismatch")
        with patch.object(cli, "_bounded_marker", return_value=(1, signature)), \
             patch.object(cli, "iter_stage_records", side_effect=StageError("sensitive")):
            with self.assertRaises(cli.BulkCLIError) as caught:
                cli.validate_small_stage(self.stage, lambda: None)
        self.assertEqual(caught.exception.code, "stage_integrity_failure")

    def test_check_uses_identity_mapper_and_reports_no_write_counts(self):
        class Connection:
            def close(self):
                self.closed = True

        connection = Connection()
        class Prepared:
            status = "validated_no_changes"
            records = 10
            unreferenced_geography_records = 0
            unreferenced_geography_codes = ()

        connect = Mock(return_value=connection)
        fake_psycopg = SimpleNamespace(connect=connect)
        with patch.object(cli, "_paths", return_value=(self.stage, self.report)), \
             patch.object(cli, "resource_guard"), \
             patch.object(cli, "validate_small_stage", return_value=(10, ((1,), (2,)))), \
             patch.object(cli, "_stage_signature", return_value=((1,), (2,))), \
             patch.object(cli, "_reserve_report", return_value=100), \
             patch.object(cli, "_write_report"), patch.object(cli.os, "close"), \
             patch.dict("os.environ", {"MOSIDI_DATABASE_DSN": "redacted"}), \
             patch.dict(sys.modules, {"psycopg": fake_psycopg}), \
             patch.object(cli, "prepare_inkar_bulk_import", return_value=Prepared()) as prepare:
            result, code = cli.run("check", str(self.stage), "INKAR", str(self.report))
        self.assertEqual(code, 0)
        self.assertEqual(result["stage_records"], 10)
        self.assertTrue(result["stage_checked_before_database"])
        self.assertEqual(result["counts"], {"inserted": 0, "changed": 0, "deleted": 0})
        self.assertTrue(connection.closed)
        connect.assert_called_once_with("redacted", connect_timeout=15)
        record = object()
        self.assertIs(prepare.call_args.args[3](record), record)

    def test_check_reports_explicit_reference_and_allowed_missing_codes(self):
        connection = Mock()
        fake_psycopg = SimpleNamespace(connect=Mock(return_value=connection))
        prepared = SimpleNamespace(status="validated_no_changes", records=10,
                                   unreferenced_geography_records=3,
                                   unreferenced_geography_codes=("01001000",))
        with patch.object(cli, "_paths", return_value=(self.stage, self.report)), \
             patch.object(cli, "resource_guard"), \
             patch.object(cli, "validate_small_stage", return_value=(10, ((1,), (2,)))), \
             patch.object(cli, "_stage_signature", return_value=((1,), (2,))), \
             patch.object(cli, "_reserve_report", return_value=100), \
             patch.object(cli, "_write_report"), patch.object(cli.os, "close"), \
             patch.dict("os.environ", {"MOSIDI_DATABASE_DSN": "redacted"}), \
             patch.dict(sys.modules, {"psycopg": fake_psycopg}), \
             patch.object(cli, "prepare_inkar_bulk_import", return_value=prepared) as prepare:
            result, code = cli.run(
                "check", str(self.stage), "INKAR", str(self.report),
                missing_geography="retain_with_warning",
                allowed_missing_geography_codes=["02000000", "01001000"],
                geography_reference=("reference_2023", "gemeinden"),
            )
        self.assertEqual(code, 0)
        self.assertEqual(result["unreferenced_geography_records"], 3)
        self.assertEqual(result["unreferenced_geography_codes"], ["01001000"])
        self.assertEqual(result["geography_reference"], ["reference_2023", "gemeinden"])
        self.assertEqual(prepare.call_args.kwargs["allowed_missing_geography_codes"],
                         ("01001000", "02000000"))
        self.assertEqual(prepare.call_args.kwargs["missing_geography"], "retain_with_warning")
        self.assertEqual(prepare.call_args.kwargs["geography_reference"], ("reference_2023", "gemeinden"))
        connection.close.assert_called_once()

    def test_check_rejects_unsafe_geography_options_before_any_database_access(self):
        bad_options = (
            {"missing_geography": "retain_with_warning"},
            {"missing_geography": "retain_with_warning", "allowed_missing_geography_codes": ["bad"]},
            {"missing_geography": "error", "allowed_missing_geography_codes": ["01001000"]},
            {"geography_reference": ("public;drop", "Gemeindeebene")},
            {"geography_reference": ("pg_catalog", "pg_class")},
        )
        with patch.object(cli, "_paths") as paths:
            for options in bad_options:
                with self.subTest(options=options):
                    result, code = cli.run("check", str(self.stage), "INKAR", str(self.report), **options)
                    self.assertEqual(code, 2)
                    self.assertEqual(result["error"], "invalid_geography_options")
            paths.assert_not_called()

    def test_apply_rejects_check_only_geography_options(self):
        with patch.object(cli, "_paths") as paths:
            result, code = cli.run("apply", str(self.stage), "INKAR", str(self.report),
                                   geography_reference=("reference_2023", "gemeinden"))
        self.assertEqual(code, 2)
        self.assertEqual(result["error"], "invalid_geography_options")
        paths.assert_not_called()

    def test_check_cli_forwards_explicit_geography_options(self):
        args = ["check", "--stage", str(self.stage), "--source-id", "INKAR",
                "--report", str(self.report), "--geography-reference", "reference_2023", "gemeinden",
                "--missing-geography", "retain_with_warning", "--allow-missing-ags", "01001000"]
        with patch.object(cli, "run", return_value=({"status": "validated_no_changes"}, 0)) as run, \
             patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(cli.main(args), 0)
        self.assertEqual(run.call_args.kwargs["geography_reference"], ("reference_2023", "gemeinden"))
        self.assertEqual(run.call_args.kwargs["allowed_missing_geography_codes"], ["01001000"])
        self.assertEqual(run.call_args.kwargs["missing_geography"], "retain_with_warning")

    def test_resource_guard_checks_both_local_volumes(self):
        class Usage:
            def __init__(self, free):
                self.free = free
        with patch.object(cli, "_disk_roots", return_value=(Path("C:/"), Path("D:/"))), \
             patch.object(cli.shutil, "disk_usage", side_effect=[Usage(30 * cli._GIB), Usage(24 * cli._GIB)]):
            with self.assertRaisesRegex(cli.BulkCLIError, "Stage volume"):
                cli.resource_guard(self.stage)

    def test_stage_archive_builds_raw_stage_from_existing_zip_without_database(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            header = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"
            row = "EU;18668;q_alo;Arbeitslosenquote;EU27;EU27;Europäische Union;2021;7,00\n"
            _write_zip64(archive, (header + row).encode("utf-8"))
            stage, index, report = root / "raw.jsonl.gz", root / "keys.sqlite", root / "report.json"
            args = ["stage-archive", "--archive", str(archive), "--zip-member", "inkar_2025.csv",
                    "--stage", str(stage), "--index", str(index), "--report", str(report),
                    "--max-archive-bytes", str(archive.stat().st_size), "--raumbezug", "EU27"]
            with patch.object(cli, "resource_guard_paths"), \
                 patch.dict(sys.modules, {"psycopg": SimpleNamespace(
                     connect=Mock(side_effect=AssertionError("database access")))}), \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            result = json.loads(stdout.getvalue())
            self.assertEqual(code, 0)
            self.assertEqual(result["status"], "staged")
            self.assertFalse(result["database_accessed"])
            self.assertEqual(result["index_state"], "complete")
            self.assertEqual(result["stage_records"], 1)
            self.assertTrue(stage.is_file())
            self.assertTrue((root / "raw.jsonl.gz.complete.json").is_file())
            self.assertTrue(index.is_file())
            self.assertEqual(json.loads(report.read_text(encoding="utf-8"))["stage_sha256"],
                             result["stage_sha256"])
            records = list(iter_stage_records(stage, lambda: None))
            self.assertEqual(records[0].value["Wert"], "7,00")

    def test_stage_archive_guard_and_size_limit_fail_before_stage_publication(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            header = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"
            _write_zip64(archive, header.encode("utf-8"))
            stage, index, report = root / "raw.jsonl.gz", root / "keys.sqlite", root / "report.json"
            base = ["stage-archive", "--archive", str(archive), "--zip-member", "inkar_2025.csv",
                    "--stage", str(stage), "--index", str(index), "--report", str(report)]
            with patch.object(cli, "resource_guard_paths", side_effect=cli.BulkCLIError("guard")), \
                 patch.object(cli, "stage_inkar_archive") as stage_archive, \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(base + ["--max-archive-bytes", str(archive.stat().st_size)])
            self.assertEqual(code, 2)
            self.assertEqual(json.loads(stdout.getvalue())["error"], "bulk_cli_error")
            stage_archive.assert_not_called()
            self.assertFalse(stage.exists())
            report.unlink()

            with patch.object(cli, "resource_guard_paths") as guard, \
                 patch.object(cli, "stage_inkar_archive") as stage_archive, \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(base + ["--max-archive-bytes", "1"])
            self.assertEqual(code, 2)
            self.assertEqual(json.loads(stdout.getvalue())["error"], "archive_over_limit")
            guard.assert_not_called()
            stage_archive.assert_not_called()
            self.assertFalse(stage.exists())

    def test_stage_archive_guard_detects_archive_change_before_publication(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            header = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"
            _write_zip64(archive, header.encode("utf-8"))
            stage, index, report = root / "raw.jsonl.gz", root / "keys.sqlite", root / "report.json"
            args = ["stage-archive", "--archive", str(archive), "--zip-member", "inkar_2025.csv",
                    "--stage", str(stage), "--index", str(index), "--report", str(report),
                    "--max-archive-bytes", str(archive.stat().st_size)]

            def mutate_then_check(_source, _stage, _index, _guard, *, publication_guard, **_kwargs):
                archive.write_bytes(archive.read_bytes() + b"changed")
                publication_guard()

            with patch.object(cli, "resource_guard_paths"), \
                 patch.object(cli, "stage_inkar_archive", side_effect=mutate_then_check), \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            result = json.loads(stdout.getvalue())
            self.assertEqual(code, 2)
            self.assertEqual(result["error"], "archive_changed")
            self.assertFalse(result["stage_published"])
            self.assertFalse(stage.exists())
            self.assertFalse((root / "raw.jsonl.gz.complete.json").exists())
            self.assertEqual(json.loads(report.read_text(encoding="utf-8"))["error"], "archive_changed")

    def test_stage_archive_does_not_open_archive_at_each_record_guard(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            archive.write_bytes(b"synthetic existing input")
            stage, index, report = root / "raw.jsonl.gz", root / "keys.sqlite", root / "report.json"
            args = ["stage-archive", "--archive", str(archive), "--zip-member", "member.csv",
                    "--stage", str(stage), "--index", str(index), "--report", str(report),
                    "--max-archive-bytes", str(archive.stat().st_size)]

            def fake_stage(_source, _stage, _index, guard, *, publication_guard, **_kwargs):
                for _ in range(1_000):
                    guard()
                publication_guard()
                return SimpleNamespace(records=1, sha256="a" * 64)

            with patch.object(cli, "resource_guard_paths"), \
                 patch.object(cli, "stage_inkar_archive", side_effect=fake_stage), \
                 patch.object(cli, "_archive_signature", wraps=cli._archive_signature) as signature, \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            result = json.loads(stdout.getvalue())
            self.assertEqual(code, 0)
            self.assertEqual(result["status"], "staged")
            self.assertEqual(result["index_state"], "complete")
            self.assertEqual(signature.call_count, 3)

    def test_stage_archive_reports_confirmed_publication_if_source_changes_afterward(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            archive.write_bytes(b"synthetic existing input")
            stage, index, report = root / "raw.jsonl.gz", root / "keys.sqlite", root / "report.json"
            args = ["stage-archive", "--archive", str(archive), "--zip-member", "member.csv",
                    "--stage", str(stage), "--index", str(index), "--report", str(report),
                    "--max-archive-bytes", str(archive.stat().st_size)]

            def publish_then_change(_source, target, _index, _guard, *, publication_guard, **_kwargs):
                staged = stage_records([Record("synthetic-key", {"value": "synthetic"})],
                                       target, lambda: None, finalize=publication_guard)
                archive.write_bytes(archive.read_bytes() + b"changed-after-publish")
                return staged

            with patch.object(cli, "resource_guard_paths"), \
                 patch.object(cli, "stage_inkar_archive", side_effect=publish_then_change), \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            result = json.loads(stdout.getvalue())
            report_result = json.loads(report.read_text(encoding="utf-8"))
            self.assertEqual(code, 2)
            self.assertEqual(result["status"], "stage_published_source_changed")
            self.assertEqual(result["error"], "archive_changed_after_publication")
            self.assertTrue(result["stage_published"])
            self.assertEqual(result["index_state"], "complete")
            self.assertEqual(result["stage_records"], 1)
            self.assertEqual(report_result["status"], "stage_published_source_changed")
            self.assertTrue((root / "raw.jsonl.gz.complete.json").is_file())

    def test_stage_archive_rejects_output_collisions_and_preserves_input(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            archive.write_bytes(b"not overwritten")
            index, report = root / "keys.sqlite", root / "report.json"
            args = ["stage-archive", "--archive", str(archive), "--zip-member", "member.csv",
                    "--stage", str(archive), "--index", str(index), "--report", str(report),
                    "--max-archive-bytes", "100"]
            with patch.object(cli, "stage_inkar_archive") as stage_archive, \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            self.assertEqual(code, 2)
            self.assertEqual(json.loads(stdout.getvalue())["error"], "bulk_cli_error")
            stage_archive.assert_not_called()
            self.assertEqual(archive.read_bytes(), b"not overwritten")

            (root / "keys.sqlite-wal").write_bytes(b"protected")
            args[args.index("--stage") + 1] = str(root / "raw.jsonl.gz")
            with patch.object(cli, "stage_inkar_archive") as stage_archive, \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            self.assertEqual(code, 2)
            stage_archive.assert_not_called()
            self.assertEqual((root / "keys.sqlite-wal").read_bytes(), b"protected")

    def test_stage_archive_reports_published_stage_if_report_write_fails(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent) as folder:
            root = Path(folder)
            archive = root / "input.zip"
            header = "Bereich;ID;Kuerzel;Indikator;Raumbezug;Kennziffer;Name;Zeitbezug;Wert\n"
            row = "EU;18668;q_alo;Arbeitslosenquote;EU27;EU27;Europäische Union;2021;7,00\n"
            _write_zip64(archive, (header + row).encode("utf-8"))
            stage, index, report = root / "raw.jsonl.gz", root / "keys.sqlite", root / "report.json"
            args = ["stage-archive", "--archive", str(archive), "--zip-member", "inkar_2025.csv",
                    "--stage", str(stage), "--index", str(index), "--report", str(report),
                    "--max-archive-bytes", str(archive.stat().st_size)]
            with patch.object(cli, "resource_guard_paths"), \
                 patch.object(cli, "_write_report", side_effect=OSError("detail")), \
                 patch("sys.stdout", new_callable=io.StringIO) as stdout:
                code = cli.main(args)
            result = json.loads(stdout.getvalue())
            self.assertEqual(code, 3)
            self.assertEqual(result["status"], "stage_published_report_failed")
            self.assertTrue(result["stage_published"])
            self.assertTrue(stage.is_file())
            self.assertTrue((root / "raw.jsonl.gz.complete.json").is_file())


if __name__ == "__main__":
    unittest.main()
