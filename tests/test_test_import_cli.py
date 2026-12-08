from __future__ import annotations

from contextlib import ExitStack, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from mosidi_importservice import test_import_cli as cli
from mosidi_importservice.database_resource_guard import DatabaseResourceGuardError
from mosidi_importservice.engine import Record
from mosidi_importservice.staging import StageResult, stage_records
from mosidi_importservice.inkar_bulk import INKARBulkError, _validate_stage_evidence

# Absolute on every platform (a bare "D:/..." path is relative on POSIX).
_METADATA_PATH = Path(os.path.abspath("/test-input/metadata.json"))


def _mock_metadata_file(path, content, *, opened_inode=7, lstat_mode=None):
    info = SimpleNamespace(st_mode=lstat_mode or (stat.S_IFREG | 0o600), st_dev=3, st_ino=7)
    opened = SimpleNamespace(st_mode=stat.S_IFREG | 0o600, st_dev=3, st_ino=opened_inode)
    stack = ExitStack()
    stack.enter_context(patch.object(cli.os, "O_NOFOLLOW", 0x100000, create=True))
    stack.enter_context(patch.object(cli.os, "O_NONBLOCK", 0x200000, create=True))
    stack.enter_context(patch.object(cli.os, "lstat", return_value=info))
    stack.enter_context(patch.object(cli.os, "open", return_value=91))
    stack.enter_context(patch.object(cli.os, "fstat", return_value=opened))
    reader = stack.enter_context(patch.object(cli.os, "read", side_effect=[content, b""]))
    closer = stack.enter_context(patch.object(cli.os, "close"))
    return stack, reader, closer


class INKARStageEvidenceTests(unittest.TestCase):
    def test_consistent_stage_and_marker_replacement_with_same_count_fails_sha_pin(self):
        def record(value):
            return Record("synthetic-key", {"columns": {
                "indikator": "synthetic", "kennziffer": "12001001", "wert": str(value),
                "zeitbezug": 2025, "granularity": "Gemeindeebene", "source": "INKAR:test",
            }})

        with tempfile.TemporaryDirectory(prefix="stage-sha-pin-", dir=Path(__file__).parent) as temp:
            stage = Path(temp) / "inkar.jsonl.gz"
            first = stage_records([record(1)], stage, lambda: None, finalize=lambda: None)
            initial_evidence = cli._verify_inkar_stage_evidence(stage, "INKAR:test")
            self.assertEqual(first.sha256, initial_evidence.sha256)

            stage.unlink()
            first.marker.unlink()
            replacement = stage_records([record(2)], stage, lambda: None, finalize=lambda: None)
            replacement_evidence = cli._verify_inkar_stage_evidence(stage, "INKAR:test")
            self.assertEqual(initial_evidence.records, replacement_evidence.records)
            self.assertNotEqual(initial_evidence.sha256, replacement_evidence.sha256)
            self.assertEqual(replacement.sha256, replacement_evidence.sha256)
            with self.assertRaisesRegex(INKARBulkError, "changed after its initial verification"):
                _validate_stage_evidence(replacement_evidence, initial_evidence.records,
                                         initial_evidence.sha256)

    def test_evidence_requires_full_validated_stream(self):
        stage = Path("/work/inkar.gz")
        evidence = StageResult(stage, Path("/work/inkar.gz.complete.json"), 1, 123, "a" * 64)
        record = Record("key", {"columns": {
            "indikator": "test", "kennziffer": "12001001", "wert": "1.5",
            "zeitbezug": 2025, "granularity": "Gemeindeebene", "source": "INKAR:test",
        }})

        def good_stream(*_args):
            yield record
            return evidence

        def changed_stream(*_args):
            yield record
            raise RuntimeError("stage changed")

        def no_evidence_stream(*_args):
            yield record

        class CloseFailure:
            def __init__(self):
                self._stream = good_stream()

            def __next__(self):
                return next(self._stream)

            def close(self):
                raise OSError("private close detail")

        with patch.object(cli, "iter_stage_records", side_effect=good_stream):
            self.assertEqual(cli._verify_inkar_stage_evidence(stage, "INKAR:test"), evidence)
            self.assertEqual(cli._verify_inkar_stage(stage, "INKAR:test"), 1)
        for bad_stream in (changed_stream, no_evidence_stream):
            with self.subTest(stream=bad_stream.__name__), \
                 patch.object(cli, "iter_stage_records", side_effect=bad_stream):
                with self.assertRaises(cli.TestImportCLIError):
                    cli._verify_inkar_stage_evidence(stage, "INKAR:test")
        with patch.object(cli, "iter_stage_records", return_value=CloseFailure()):
            with self.assertRaises(cli.TestImportCLIError) as failed:
                cli._verify_inkar_stage_evidence(stage, "INKAR:test")
        self.assertNotIn("private close detail", str(failed.exception))

    def test_preflight_rejects_non_municipality_scope_and_invalid_keys(self):
        stage = Path("/work/inkar.gz")
        evidence = StageResult(stage, Path("/work/inkar.gz.complete.json"), 1, 123, "a" * 64)
        for granularity, key in (("Kreisebene", "12001001"),
                                 ("Gemeindeebene", "1200100"),
                                 ("Gemeindeebene", "１２001001")):
            record = Record("key", {"columns": {
                "indikator": "test", "kennziffer": key, "wert": "1.5",
                "zeitbezug": 2025, "granularity": granularity, "source": "INKAR:test",
            }})

            def stream(*_args):
                yield record
                return evidence

            with self.subTest(granularity=granularity, key=key), \
                 patch.object(cli, "iter_stage_records", side_effect=stream):
                with self.assertRaises(cli.TestImportCLIError):
                    cli._verify_inkar_stage_evidence(stage, "INKAR:test")


class _Cursor:
    def __init__(self):
        self.row = None
        self.statement = None

    def execute(self, statement, params=None):
        self.statement = statement
        if statement == "SHOW temp_tablespaces":
            self.row = ("mosidi_tmp",)
        else:
            self.row = ("mosidi_tmp",)

    def fetchone(self):
        return self.row

    def close(self):
        pass


class _Connection:
    def __init__(self):
        self.info = SimpleNamespace(transaction_status=SimpleNamespace(name="IDLE", value=0))
        self.commits = 0
        self.closed = False

    def cursor(self):
        return _Cursor()

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


class _Factory:
    preflight_completed = True

    def __init__(self, guard):
        self.guard = guard
        self.calls = []

    def validate_dsn(self, dsn):
        if dsn != "explicit-test-dsn":
            raise cli.TestImportCLIError("bad dsn")

    def preflight(self):
        self.calls.append("preflight")

    def __call__(self, connection, *, stage_paths):
        self.calls.append(("guard", stage_paths))
        return self.guard


class _Guard:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.calls = 0

    def check(self, connection):
        self.calls += 1
        return self.snapshot


def _snapshot(path="/var/lib/postgresql/mosidi_tmp"):
    return SimpleNamespace(identity=SimpleNamespace(
        registered_tablespaces=("pg_default", "pg_global", "mosidi_tmp"),
        permanent_tablespace_paths={"mosidi_tmp": path},
        temp_tablespaces=("mosidi_tmp",),
        temp_tablespace_paths={"mosidi_tmp": path},
    ))


def _args(*, allow_replace=False, allowlist=None):
    return SimpleNamespace(
        wfs_stage=Path("/work/wfs.jsonl.gz"), inkar_stage=Path("/work/inkar.jsonl.gz"),
        wfs_report=Path("/work/wfs-report.json"), inkar_report=Path("/work/inkar-report.json"),
        report=Path("/work/report.json"), wfs_source_id="geometry-only:mosidi",
        wfs_ags_prefix="01", wfs_max_features=5000, allow_initial_replace=allow_replace,
        allow_known_brandenburg_numberreturned_zero=False,
        inkar_source_id="INKAR:test", allow_missing_ags=allowlist or [],
        temp_tablespace="mosidi_tmp", inkar_metadata_json=None,
        refresh_source_granularities=False,
    )


class TestCombinedTestImportCLI(unittest.TestCase):
    def test_standalone_help_keeps_apply_command(self):
        output = StringIO()
        with redirect_stdout(output):
            with self.assertRaises(SystemExit) as stopped:
                cli.main(["apply", "--help"])
        self.assertEqual(stopped.exception.code, 0)
        self.assertIn(" apply ", output.getvalue())
        self.assertIn("--wfs-stage", output.getvalue())
        self.assertIn("--inkar-stage", output.getvalue())
        self.assertIn("--allow-known-brandenburg-numberreturned-zero", output.getvalue())

    def setUp(self):
        self.connections = [_Connection(), _Connection(), _Connection()]
        self.preflight_connection = self.connections[0]
        self.conn = self.connections[1]
        self.inkar_connection = self.connections[2]
        self.guard = _Guard(_snapshot())
        self.factory = _Factory(self.guard)
        self.wfs_calls = []
        self.prepare_calls = []
        self.inkar_calls = []
        self.reports = []

    def _wfs(self, *args, **kwargs):
        self.wfs_calls.append((args, kwargs))
        kwargs["connection"].close()
        return ({"status": "success", "commit_status": "committed", "report_saved": True,
                 "writes_performed": True}, 0)

    def _inkar(self, *args, **kwargs):
        self.inkar_calls.append((args, kwargs))
        return SimpleNamespace(
            source_id="INKAR:test", records=4, added=4, changed=0, deleted=0,
            source_records=4, accepted_records=4, omitted_geography_records=0,
            omitted_geography_codes=(), omitted_geography_deleted=0, source_absent_deleted=0,
            unreferenced_geography_records=2, unreferenced_geography_codes=("01001000", "01002000"),
        )

    def _prepare(self, connection, stage, source_id, mapper, guard, **kwargs):
        guard()
        self.prepare_calls.append((connection, stage, source_id, kwargs))
        return SimpleNamespace(records=4, status="validated_no_changes")

    def _execute(self, args=None, *, wfs_runner=None, inkar_apply=None, inkar_prepare=None):
        args = args or _args()
        with patch.object(cli, "_stage_pair", side_effect=lambda stage, label: stage.with_name(stage.name + ".complete.json")), \
             patch.object(cli, "_verify_inkar_stage_evidence", return_value=StageResult(
                 args.inkar_stage, args.inkar_stage.with_name(args.inkar_stage.name + ".complete.json"),
                 4, 123, "a" * 64)), \
             patch.object(cli, "_validate_report_paths", return_value=(args.wfs_report, args.inkar_report, args.report)), \
             patch.object(cli.wfs_municipality_cli, "_require_live_docker_guard"), \
             patch.object(cli, "write_report", side_effect=lambda report, path: self.reports.append((report.copy(), path))):
            return cli._execute(
                args, connection_factory=lambda: self.connections.pop(0),
                factory_builder=lambda _path: self.factory,
                wfs_runner=wfs_runner or self._wfs, inkar_apply=inkar_apply or self._inkar,
                inkar_prepare=inkar_prepare or self._prepare,
            )

    def test_mixed_inkar_scope_fails_before_wfs_or_database_connection(self):
        args = _args()
        common = {"indikator": "test", "kennziffer": "12001001", "wert": "1.5",
                  "zeitbezug": 2025, "source": "INKAR:test"}

        def mixed_stage(*_args):
            yield Record("municipality", {"columns": {**common, "granularity": "Gemeindeebene"}})
            yield Record("county", {"columns": {**common, "granularity": "Kreisebene"}})
            return StageResult(args.inkar_stage, Path("/work/inkar.jsonl.gz.complete.json"), 2, 123, "a" * 64)

        with patch.dict(cli.os.environ, {"MOSIDI_TEST_GUARD_CONFIG": "/work/guard.json",
                                         "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}), \
             patch.object(cli, "_stage_pair", side_effect=lambda stage, label: stage.with_name(stage.name + ".complete.json")), \
             patch.object(cli, "_validate_report_paths", return_value=(args.wfs_report, args.inkar_report, args.report)), \
             patch.object(cli, "iter_stage_records", side_effect=mixed_stage):
            with self.assertRaises(cli.TestImportCLIError):
                cli._execute(args, connection_factory=lambda: self.connections.pop(0),
                             factory_builder=lambda _path: self.factory,
                             wfs_runner=self._wfs, inkar_apply=self._inkar)
        self.assertEqual(len(self.connections), 3)
        self.assertEqual(self.wfs_calls, [])
        self.assertEqual(self.inkar_calls, [])

    def test_failure_diagnostics_are_bounded_and_do_not_include_exception_text(self):
        DynamicFailure = type("password=private-value", (Exception,), {
            "sqlstate": "23503", "pgcode": "42501"})
        class_error = DynamicFailure(
            "password=hidden DSN=postgresql://user:secret@private.invalid/data row=private-value")
        details = cli._failure_diagnostics(class_error)
        self.assertEqual(details, {"error_class": "Exception"})
        self.assertNotIn("hidden", json.dumps(details))
        self.assertNotIn("private.invalid", json.dumps(details))
        self.assertNotIn("private-value", json.dumps(details))
        self.assertNotIn("password", json.dumps(details))

        SpoofedPsycopgType = type("ForeignKeyViolation", (Exception,), {
            "__module__": "psycopg.errors", "sqlstate": "23503", "pgcode": "23503"})
        self.assertEqual(cli._failure_diagnostics(SpoofedPsycopgType("foreign")), {
            "error_class": "Exception"})

        forged_attributes = ValueError("postgres://secret")
        forged_attributes.sqlstate = "23503"
        forged_attributes.pgcode = "42501"
        self.assertEqual(cli._failure_diagnostics(forged_attributes), {"error_class": "ValueError"})

    def test_real_psycopg3_error_reports_sqlstate_without_database(self):
        try:
            import psycopg
        except ImportError as exc:
            self.skipTest(f"Psycopg 3 runtime unavailable: {type(exc).__name__}")
        error = psycopg.errors.ForeignKeyViolation("synthetic failure")
        self.assertEqual(cli._failure_diagnostics(error), {
            "error_class": "PsycopgError", "sqlstate": "23503"})

    def test_guard_error_code_is_exactly_allowlisted_and_unknown_code_is_suppressed(self):
        allowed = DatabaseResourceGuardError(
            "database_storage_below_reserve", "private path and password=hidden")
        self.assertEqual(cli._failure_diagnostics(allowed), {
            "error_class": "DatabaseResourceGuardError",
            "guard_error_code": "database_storage_below_reserve",
        })
        unknown = DatabaseResourceGuardError("password=unknown-secret", "DSN=private")
        details = cli._failure_diagnostics(unknown)
        self.assertEqual(details, {"error_class": "DatabaseResourceGuardError"})
        self.assertNotIn("unknown-secret", json.dumps(details))
        self.assertNotIn("private", json.dumps(details))

        class ForeignError(Exception):
            code = "database_storage_below_reserve"

        self.assertEqual(cli._failure_diagnostics(ForeignError("private")),
                         {"error_class": "Exception"})

    def test_outer_cli_failure_report_omits_exception_text(self):
        argv = ["apply", "--wfs-stage", "/work/wfs.jsonl.gz",
                "--wfs-source-id", "geometry-only:synthetic", "--wfs-ags-prefix", "01",
                "--wfs-report", "/work/wfs-report.json", "--inkar-stage", "/work/inkar.jsonl.gz",
                "--inkar-source-id", "INKAR:synthetic", "--inkar-report", "/work/inkar-report.json",
                "--temp-tablespace", "mosidi_tmp", "--report", "/work/report.json"]
        output = StringIO()
        with patch.object(cli, "_execute", side_effect=RuntimeError(
                "password=hidden DSN=postgresql://user:secret@private.invalid/db")), \
             redirect_stdout(output):
            code = cli.main(argv)
        report = json.loads(output.getvalue())
        self.assertEqual(code, 2)
        self.assertEqual(report["failure_diagnostics"], {"error_class": "RuntimeError"})
        for secret in ("hidden", "private.invalid", "secret@", "DSN="):
            self.assertNotIn(secret, output.getvalue())

    def test_inkar_failure_adds_safe_diagnostics_without_changing_reconciliation_state(self):
        def fail_inkar(*_args, **_kwargs):
            raise RuntimeError("password=hidden DSN=postgresql://user:secret@private.invalid/db")

        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(inkar_apply=fail_inkar)
        expected = {"error_class": "RuntimeError"}
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["partial_commit"])
        self.assertTrue(result["commit_uncertain"])
        self.assertTrue(result["reconciliation_required"])
        self.assertEqual(result["error"], "combined_import_step_failed")
        self.assertEqual(result["failure_diagnostics"], expected)
        self.assertEqual(result["inkar"]["failure_diagnostics"], expected)
        serialized = json.dumps(result)
        for secret in ("hidden", "private.invalid", "secret@", "DSN="):
            self.assertNotIn(secret, serialized)

    def test_normal_dispatch_prepares_before_wfs_then_reapplies_inkar(self):
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(_args(allowlist=["01001000", "01002000"]))
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["inkar"]["unreferenced_geography_codes"], ["01001000", "01002000"])
        self.assertTrue(self.wfs_calls[0][1]["allow_initial_replace"] is False)
        self.assertFalse(self.wfs_calls[0][1]["allow_known_brandenburg_numberreturned_zero"])
        self.assertEqual(len(self.inkar_calls), 1)
        self.assertEqual(len(self.prepare_calls), 1)
        self.assertTrue(self.preflight_connection.closed)
        self.assertEqual(self.prepare_calls[0][3]["allowed_missing_geography_codes"],
                         ("01001000", "01002000"))
        self.assertEqual(self.prepare_calls[0][3]["expected_stage_sha256"], "a" * 64)
        self.assertEqual(self.inkar_calls[0][1]["missing_geography"], "retain_with_warning")
        self.assertEqual(self.inkar_calls[0][1]["allowed_missing_geography_codes"], ("01001000", "01002000"))
        self.assertEqual(self.inkar_calls[0][1]["metadata_rows"], ())
        self.assertEqual(self.inkar_calls[0][1]["expected_stage_sha256"], "a" * 64)
        self.assertFalse(self.inkar_calls[0][1]["refresh_source_granularities"])
        self.assertEqual(self.connections, [])
        self.assertEqual(self.inkar_connection.commits, 2)
        self.assertTrue(self.conn.closed)
        self.assertEqual(self.reports[1][0]["wfs"]["commit_status"], "committed")
        self.assertGreaterEqual(self.guard.calls, 1)
        self.assertEqual(len(self.reports), 2)

    def test_explicit_brandenburg_exception_permission_is_passed_to_wfs_runner(self):
        args = _args()
        args.wfs_ags_prefix = "12"
        args.allow_known_brandenburg_numberreturned_zero = True
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(args)
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "success")
        self.assertTrue(self.wfs_calls[0][1]["allow_known_brandenburg_numberreturned_zero"])

    def test_brandenburg_exception_permission_rejects_other_prefix_before_connection(self):
        args = _args()
        args.allow_known_brandenburg_numberreturned_zero = True
        with patch.object(cli, "_stage_pair", side_effect=lambda stage, label: stage.with_name(stage.name + ".complete.json")), \
             patch.object(cli, "_validate_report_paths", return_value=(args.wfs_report, args.inkar_report, args.report)):
            with self.assertRaisesRegex(cli.TestImportCLIError, "AGS prefix 12"):
                cli._execute(args)
        self.assertEqual(len(self.connections), 3)

    def test_wfs_guard_failure_keeps_rule_and_unverified_status_in_combined_report(self):
        args = _args()
        args.wfs_ags_prefix = "12"
        args.allow_known_brandenburg_numberreturned_zero = True
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}), \
             patch.object(cli, "_connection_and_guard", side_effect=RuntimeError("guard unavailable")):
            result, code = self._execute(args)
        self.assertEqual(code, 2)
        wfs = self.reports[1][0]["wfs"]
        self.assertTrue(wfs["brandenburg_numberreturned_zero_exception_enabled"])
        self.assertEqual(wfs["wfs_exception_provenance_status"], "not_verified")
        self.assertEqual(wfs["wfs_exception_provenance_scope"], "this_stage_only_no_legacy_inference")
        self.assertNotIn("metadata_exceptions", wfs)

    def test_inkar_prepare_guard_failure_prevents_wfs(self):
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}), \
             patch.object(cli, "_configure_temp_tablespace",
                          side_effect=RuntimeError("synthetic resource guard failure")):
            result, code = self._execute()
        self.assertEqual(code, 2)
        self.assertEqual(result["phase"], "inkar_preflight")
        self.assertTrue(self.preflight_connection.closed)
        self.assertEqual(self.wfs_calls, [])
        self.assertEqual(self.inkar_calls, [])

    def test_inkar_prepare_error_and_count_mismatch_prevent_wfs(self):
        cases = (
            (lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("duplicate stage")),
             "prepare failure"),
            (lambda *_args, **_kwargs: SimpleNamespace(records=3, status="validated_no_changes"),
             "count mismatch"),
        )
        for prepare, label in cases:
            with self.subTest(case=label):
                self.setUp()
                with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                               "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
                    result, code = self._execute(inkar_prepare=prepare)
                self.assertEqual(code, 2)
                self.assertEqual(result["phase"], "inkar_preflight")
                self.assertTrue(self.preflight_connection.closed)
                self.assertEqual(self.wfs_calls, [])
                self.assertEqual(self.inkar_calls, [])

    def test_prepare_sha_drift_prevents_wfs(self):
        replacement = StageResult(Path("/work/inkar.gz"), Path("/work/inkar.gz.complete.json"),
                                  4, 124, "b" * 64)

        def detect_drift(*_args, expected_stage_sha256=None, **_kwargs):
            _validate_stage_evidence(replacement, 4, expected_stage_sha256)

        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(inkar_prepare=detect_drift)
        self.assertEqual(code, 2)
        self.assertEqual(result["phase"], "inkar_preflight")
        self.assertTrue(self.preflight_connection.closed)
        self.assertEqual(self.wfs_calls, [])

    def test_apply_sha_drift_retains_wfs_partial_commit_report(self):
        def detect_drift(*_args, expected_stage_sha256=None, **_kwargs):
            self.assertEqual(expected_stage_sha256, "a" * 64)
            raise INKARBulkError("The INKAR stage changed after its initial verification")

        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(inkar_apply=detect_drift)
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["partial_commit"])
        self.assertTrue(result["commit_uncertain"])
        self.assertTrue(result["reconciliation_required"])
        self.assertEqual(result["wfs"]["commit_status"], "committed")
        self.assertEqual(result["inkar"]["commit_status"], "unknown")

    def test_inkar_prepare_close_failure_prevents_wfs(self):
        class CloseFailure(_Connection):
            def close(self):
                raise OSError("synthetic close failure")

        self.connections[0] = CloseFailure()
        self.preflight_connection = self.connections[0]
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute()
        self.assertEqual(code, 2)
        self.assertEqual(result["phase"], "inkar_preflight")
        self.assertEqual(self.wfs_calls, [])

    def test_inkar_prepare_unverified_close_prevents_wfs(self):
        class UnverifiedClose(_Connection):
            def close(self):
                pass

        self.connections[0] = UnverifiedClose()
        self.preflight_connection = self.connections[0]
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute()
        self.assertEqual(code, 2)
        self.assertEqual(result["phase"], "inkar_preflight")
        self.assertEqual(self.wfs_calls, [])

    def test_explicit_metadata_is_prevalidated_and_forwarded(self):
        row = {
            "table_name": "gemeinde_test",
            "dcatde_politicalgeocodingleveluri": "https://example.invalid/geo",
            "dct_catalog_publisher": "INKAR",
            "dct_modified": "2026-12-01T10:00:00.1",
            "details": '{"sample": [true, null, 1e1000]}',
        }
        row["dcat_ap_id"] = (
            f"{row['table_name']}_{row['dcatde_politicalgeocodingleveluri']}_INKAR")
        metadata = _METADATA_PATH
        stack, _, _ = _mock_metadata_file(metadata, json.dumps([row]).encode("utf-8"))
        with stack:
            args = _args()
            args.inkar_source_id = "INKAR"
            args.inkar_metadata_json = metadata
            args.refresh_source_granularities = True
            with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                           "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
                result, code = self._execute(args)
        self.assertEqual(code, 0)
        forwarded = self.inkar_calls[0][1]
        self.assertEqual(forwarded["metadata_rows"], (row,))
        self.assertTrue(forwarded["refresh_source_granularities"])

    def test_invalid_metadata_blocks_before_wfs_access(self):
        metadata = _METADATA_PATH
        stack, _, _ = _mock_metadata_file(metadata, json.dumps([{
            "table_name": "gemeinde_test",
            "dcatde_politicalgeocodingleveluri": "https://example.invalid/geo",
            "dct_catalog_publisher": "INKAR",
            "dcat_ap_id": "gemeinde_test_https://example.invalid/geo_INKAR",
            "unapproved_column": "must fail",
        }]).encode("utf-8"))
        with stack:
            args = _args()
            args.inkar_source_id = "INKAR"
            args.inkar_metadata_json = metadata
            with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                           "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
                with self.assertRaises(cli.TestImportCLIError):
                    self._execute(args)
        self.assertEqual(self.wfs_calls, [])
        self.assertEqual(self.inkar_calls, [])

    def test_metadata_open_rejects_symlink_and_inode_race(self):
        path = _METADATA_PATH
        symlink = SimpleNamespace(st_mode=stat.S_IFLNK | 0o777, st_dev=3, st_ino=7)
        with patch.object(cli.os, "O_NOFOLLOW", 0x100000, create=True), \
             patch.object(cli.os, "O_NONBLOCK", 0x200000, create=True), \
             patch.object(cli.os, "lstat", return_value=symlink), \
             patch.object(cli.os, "open") as opened:
            with self.assertRaises(cli.TestImportCLIError):
                cli._read_inkar_metadata(path, "INKAR", False)
        opened.assert_not_called()

        stack, reader, closer = _mock_metadata_file(path, b"[]", opened_inode=8)
        with stack:
            with self.assertRaisesRegex(cli.TestImportCLIError, "changed during secure opening"):
                cli._read_inkar_metadata(path, "INKAR", False)
        reader.assert_not_called()
        closer.assert_called_once_with(91)

    def test_metadata_open_fails_closed_without_nofollow_support(self):
        with patch.object(cli.os, "O_NOFOLLOW", None, create=True), \
             patch.object(cli.os, "lstat") as lstat:
            with self.assertRaisesRegex(cli.TestImportCLIError, "Secure metadata file opening"):
                cli._read_inkar_metadata(_METADATA_PATH, "INKAR", False)
        lstat.assert_not_called()

    def test_refresh_requires_explicit_metadata_before_wfs_access(self):
        args = _args()
        args.refresh_source_granularities = True
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            with self.assertRaises(cli.TestImportCLIError):
                self._execute(args)
        self.assertEqual(self.wfs_calls, [])

    def test_dump_column_types_are_checked_before_wfs_access(self):
        base = {
            "table_name": "gemeinde_test",
            "dcatde_politicalgeocodingleveluri": "https://example.invalid/geo",
            "dct_catalog_publisher": "INKAR",
            "dcat_ap_id": "gemeinde_test_https://example.invalid/geo_INKAR",
        }
        invalid_fields = (
            ("dct_title", []),
            ("dct_title", "contains\x00nul"),
            ("dct_title", "unpaired\ud800surrogate"),
            ("dct_modified", "not-a-timestamp"),
            ("dct_issued", "2026-12-01T10:00:00+01:00"),
            ("details", {"nested": "object"}),
            ("details", "{invalid json"),
            ("details", json.dumps(["\x00"])),
            ("details", json.dumps(["\ud800"])),
            ("details", "1e100000"),
        )
        for field, value in invalid_fields:
            with self.subTest(field=field, value_type=type(value).__name__):
                row = dict(base, **{field: value})
                metadata = _METADATA_PATH
                stack, _, _ = _mock_metadata_file(
                    metadata, json.dumps([row]).encode("utf-8"))
                args = _args()
                args.inkar_source_id = "INKAR"
                args.inkar_metadata_json = metadata
                with stack, patch.dict("os.environ", {
                    "MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                    "MOSIDI_DATABASE_DSN": "explicit-test-dsn",
                }):
                    with self.assertRaises(cli.TestImportCLIError):
                        self._execute(args)
                self.assertEqual(self.wfs_calls, [])

    def test_initial_replace_is_explicit_opt_in(self):
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            self._execute(_args(allow_replace=True))
        self.assertTrue(self.wfs_calls[0][1]["allow_initial_replace"])

    def test_bad_dsn_blocks_before_connection(self):
        calls = []
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "wrong"}), \
             patch.object(cli, "_stage_pair", side_effect=lambda stage, label: stage.with_name(stage.name + ".complete.json")), \
             patch.object(cli, "_verify_inkar_stage_evidence", return_value=StageResult(
                 Path("/work/inkar.gz"), Path("/work/inkar.gz.complete.json"), 1, 123, "a" * 64)), \
             patch.object(cli, "_validate_report_paths", return_value=(Path("/work/a"), Path("/work/b"), Path("/work/c"))), \
             patch.object(cli, "write_report", side_effect=lambda report, path: None):
            with self.assertRaises(cli.TestImportCLIError):
                cli._execute(_args(), connection_factory=lambda: calls.append("connect"),
                             factory_builder=lambda _path: self.factory,
                             wfs_runner=self._wfs, inkar_apply=self._inkar)
        self.assertEqual(calls, [])
        self.assertEqual(self.wfs_calls, [])

    def test_temp_tablespace_mismatch_leaves_wfs_as_reported_partial_commit(self):
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}), \
             patch.object(cli, "_configure_temp_tablespace",
                          side_effect=[None, RuntimeError("synthetic pinned tablespace mismatch")]):
            result, code = self._execute()
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["partial_commit"])
        self.assertEqual(result["inkar"]["commit_status"], "not_started")
        self.assertEqual(self.inkar_calls, [])

    def test_wfs_failure_skips_inkar(self):
        def fail_wfs(*args, **kwargs):
            kwargs["connection"].close()
            return ({"status": "error", "commit_status": "not_started", "report_saved": True}, 1)
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(wfs_runner=fail_wfs)
        self.assertEqual(code, 1)
        self.assertEqual(result["phase"], "wfs")
        self.assertEqual(self.inkar_calls, [])

    def test_runner_exception_reports_unknown_wfs_commit(self):
        def raise_wfs(*args, **kwargs):
            raise RuntimeError("synthetic")
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(wfs_runner=raise_wfs)
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "error")
        self.assertTrue(result["commit_uncertain"])
        self.assertTrue(result["reconciliation_required"])
        self.assertEqual(result["wfs"]["commit_status"], "unknown")

    def test_wfs_report_error_after_commit_is_partial_and_skips_inkar(self):
        def report_error(*args, **kwargs):
            kwargs["connection"].close()
            return ({"status": "report_error", "commit_status": "committed",
                     "report_saved": False}, 3)
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute(wfs_runner=report_error)
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "partial")
        self.assertTrue(result["partial_commit"])
        self.assertTrue(result["reconciliation_required"])
        self.assertEqual(result["wfs"]["commit_status"], "committed")
        self.assertEqual(self.inkar_calls, [])

    def test_close_failure_after_inkar_commit_keeps_commit_known(self):
        class CloseFailure(_Connection):
            def close(self):
                if self.commits >= 2:
                    raise OSError("synthetic")
                self.closed = True
        self.connections[2] = CloseFailure()
        self.inkar_connection = self.connections[2]
        with patch.dict("os.environ", {"MOSIDI_TEST_GUARD_CONFIG": "/run/mosidi/config.json",
                                       "MOSIDI_DATABASE_DSN": "explicit-test-dsn"}):
            result, code = self._execute()
        self.assertEqual(code, 1)
        self.assertEqual(result["phase"], "inkar_close")
        self.assertEqual(result["inkar"]["commit_status"], "committed")
        self.assertFalse(result["commit_uncertain"])
        self.assertFalse(result["partial_commit"])


if __name__ == "__main__":
    unittest.main()
