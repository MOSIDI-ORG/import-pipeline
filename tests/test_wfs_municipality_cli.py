from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from uuid import uuid4
from unittest.mock import Mock, patch

from mosidi_importservice.wfs_municipality_cli import MunicipalityCLIError, _run_import, _valid_counts, main


def counts(features: int = 1) -> dict[str, object]:
    return {
        "stage_features": features,
        "targets_matched": features,
        "geometries_changed": 0,
        "geometries_unchanged": features,
        "ownership_claimed": 0,
        "history_rows": 0,
        "unowned_unchanged_not_claimed": features,
        "geometries_deleted": 0,
        "owned_geometries_retained_absent": 0,
        "source_scope_complete": False,
    }


class Connection:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class ServerGuard:
    def __init__(self) -> None:
        self.calls = 0

    def check(self, connection: Connection) -> object:
        self.calls += 1
        return {"measured": True}


class MunicipalityCLIIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(__file__).parent
        stem = f"wfs_municipality_cli_test_{uuid4().hex}"
        self.stage = self.root / f"{stem}.jsonl.gz"
        self.stage.write_bytes(b"stage")
        self.marker = self.stage.with_name(self.stage.name + ".complete.json")
        self.marker.write_text("{}", encoding="utf-8")
        self.report = self.root / f"{stem}.report.json"

    def tearDown(self) -> None:
        for path in (self.stage, self.marker, self.report):
            path.unlink(missing_ok=True)

    def test_inconsistent_geometry_and_history_counts_are_rejected(self):
        self.assertTrue(_valid_counts(counts(), 1))
        for updates in ({'geometries_changed': 1}, {'history_rows': 1},
                        {'ownership_claimed': 1}, {'unowned_unchanged_not_claimed': 2}):
            with self.subTest(updates=updates):
                self.assertFalse(_valid_counts({**counts(), **updates}, 1))

    def test_standalone_main_fails_closed_before_connection_or_database_access(self):
        factory = Mock(side_effect=AssertionError("must not connect"))
        code = main([
            "--stage", str(self.stage), "--source-id", "geometry-only:test",
            "--ags-prefix", "12", "--report", str(self.report),
        ], connection_factory=factory)
        self.assertEqual(code, 2)
        factory.assert_not_called()
        self.assertFalse(self.report.exists())

    def test_registered_wfs_command_fails_closed_before_connecting(self):
        from mosidi_importservice.wfs_cli import main as wfs_main
        with patch('mosidi_importservice.wfs_cli._connection',
                   side_effect=AssertionError('must not connect')) as connect:
            code = wfs_main(['apply-municipality', '--stage', str(self.stage),
                             '--source-id', 'geometry-only:test', '--ags-prefix', '12',
                             '--report', str(self.report), '--allow-initial-replace'])
        self.assertEqual(code, 2)
        self.assertFalse(self.report.exists())
        connect.assert_not_called()

    def test_guard_measures_existing_report_parent_not_future_report_file(self):
        connection = Connection()
        guard_factory = Mock(return_value=object())
        def fake_run(*args, **kwargs):
            kwargs['connection'].close()
            return {'status': 'success'}, 0
        with patch('mosidi_importservice.wfs_municipality_cli._verified_host_probe_available', return_value=True), \
             patch('mosidi_importservice.wfs_municipality_cli.run_import', side_effect=fake_run):
            code = main(['--stage', str(self.stage), '--source-id', 'geometry-only:test',
                         '--ags-prefix', '12', '--report', str(self.report)],
                        connection_factory=lambda: connection, guard_factory=guard_factory)
        self.assertEqual(code, 0)
        self.assertEqual(guard_factory.call_args.kwargs['stage_paths'],
                         (self.stage, self.marker, self.report.parent))
        self.assertTrue(connection.closed)

    def test_standalone_exception_is_explicit_and_passed_to_guarded_import(self):
        for enabled in (False, True):
            with self.subTest(enabled=enabled):
                connection = Connection()
                args = ['--stage', str(self.stage), '--source-id', 'geometry-only:test',
                        '--ags-prefix', '12', '--report', str(self.report)]
                if enabled:
                    args.append('--allow-known-brandenburg-numberreturned-zero')
                def fake_run(*_args, **kwargs):
                    kwargs['connection'].close()
                    return {'status': 'success'}, 0
                with patch('mosidi_importservice.wfs_municipality_cli._verified_host_probe_available',
                           return_value=True), \
                     patch('mosidi_importservice.wfs_municipality_cli.run_import', side_effect=fake_run) as run:
                    code = main(args, connection_factory=lambda: connection,
                                guard_factory=Mock(return_value=object()))
                self.assertEqual(code, 0)
                self.assertIs(run.call_args.kwargs['allow_known_brandenburg_numberreturned_zero'], enabled)

    def test_standalone_exception_rejects_other_prefix_before_connection(self):
        factory = Mock(side_effect=AssertionError('must not connect'))
        code = main(['--stage', str(self.stage), '--source-id', 'geometry-only:test',
                     '--ags-prefix', '01', '--report', str(self.report),
                     '--allow-known-brandenburg-numberreturned-zero'],
                    connection_factory=factory, guard_factory=Mock())
        self.assertEqual(code, 2)
        factory.assert_not_called()
        self.assertFalse(self.report.exists())

    def test_missing_server_guard_is_reported_without_apply(self):
        connection = Connection()
        prepared = SimpleNamespace(stage_sha256="a" * 64, stage_records=1, wfs_metadata_exceptions=())
        with patch("mosidi_importservice.wfs_municipality_cli.prepare_municipality_stage",
                   return_value=prepared) as prepare, \
             patch("mosidi_importservice.wfs_municipality_cli.apply_municipality_stage") as apply:
            result, code = _run_import(self.stage, "geometry-only:test", "12", self.report,
                                       connection=connection, resource_guard=lambda: None,
                                       require_concrete_guard=False)
        self.assertEqual(code, 1)
        self.assertEqual(result["commit_status"], "not_started")
        self.assertEqual(result["error"], "An attested database-server resource guard is required")
        self.assertFalse(result["brandenburg_numberreturned_zero_exception_enabled"])
        self.assertEqual(result["wfs_exception_provenance_status"], "not_verified")
        self.assertNotIn("metadata_exceptions", result)
        self.assertTrue(result["report_saved"])
        prepare.assert_not_called()
        apply.assert_not_called()
        self.assertTrue(connection.closed)
        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8"))["commit_status"], "not_started")

    def test_success_reports_committed_counts_and_rechecks_guard(self):
        connection, guard = Connection(), ServerGuard()
        exception = {"code": "known_wfs_feature_number_returned_mismatch",
                     "format": "GML", "endpoint": "https://isk.geobasis-bb.de/ows/vg_wfs",
                     "type_name": "app:gem", "field": "numberReturned", "reported": 0,
                     "parsed": 1, "policy": "explicit_known_brandenburg_app_gem_zero", "occurrences": 1}
        prepared = SimpleNamespace(stage_sha256="b" * 64, stage_records=1,
                                   wfs_metadata_exceptions=(exception,))
        with patch("mosidi_importservice.wfs_municipality_cli.prepare_municipality_stage",
                   return_value=prepared) as prepare, \
             patch("mosidi_importservice.wfs_municipality_cli.apply_municipality_stage",
                   side_effect=lambda conn, config, stage, check: (check(), counts())[1]):
            result, code = _run_import(self.stage, "geometry-only:test", "12", self.report,
                                       connection=connection, resource_guard=guard,
                                       require_concrete_guard=False,
                                       allow_known_brandenburg_numberreturned_zero=True)
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["commit_status"], "committed")
        self.assertFalse(result["writes_performed"])
        self.assertEqual(result["source_scope_complete"], False)
        self.assertEqual(result["metadata_exceptions"], [exception])
        self.assertTrue(result["brandenburg_numberreturned_zero_exception_enabled"])
        self.assertEqual(result["wfs_exception_provenance_status"], "verified_present")
        self.assertTrue(prepare.call_args.kwargs["allow_wfs_metadata_exceptions"])
        self.assertGreaterEqual(guard.calls, 2)
        self.assertTrue(connection.closed)
        saved = json.loads(self.report.read_text(encoding="utf-8"))
        self.assertEqual(saved["commit_status"], "committed")
        self.assertEqual(saved["metadata_exceptions"], [exception])
        self.assertEqual(saved["wfs_exception_provenance_status"], "verified_present")
        self.assertTrue(saved["report_saved"])

    def test_successful_v1_stage_reports_no_exception_in_this_stage(self):
        connection, guard = Connection(), ServerGuard()
        prepared = SimpleNamespace(stage_sha256="e" * 64, stage_records=1, wfs_metadata_exceptions=())
        with patch("mosidi_importservice.wfs_municipality_cli.prepare_municipality_stage",
                   return_value=prepared), \
             patch("mosidi_importservice.wfs_municipality_cli.apply_municipality_stage",
                   side_effect=lambda conn, config, stage, check: (check(), counts())[1]):
            result, code = _run_import(self.stage, "geometry-only:test", "12", self.report,
                                       connection=connection, resource_guard=guard,
                                       require_concrete_guard=False)
        self.assertEqual(code, 0)
        self.assertFalse(result["brandenburg_numberreturned_zero_exception_enabled"])
        self.assertEqual(result["wfs_exception_provenance_status"], "none_in_stage")
        self.assertEqual(result["wfs_exception_provenance_scope"], "this_stage_only_no_legacy_inference")
        self.assertEqual(result["metadata_exceptions"], [])
        self.assertEqual(json.loads(self.report.read_text(encoding="utf-8"))["wfs_exception_provenance_status"],
                         "none_in_stage")

    def test_invalid_stage_marker_stays_not_verified_and_is_not_reported_as_exception(self):
        connection, guard = Connection(), ServerGuard()
        with patch("mosidi_importservice.wfs_municipality_cli.prepare_municipality_stage",
                   side_effect=ValueError("invalid marker")), \
             patch("mosidi_importservice.wfs_municipality_cli.apply_municipality_stage") as apply:
            result, code = _run_import(
                self.stage, "geometry-only:test", "12", self.report, connection=connection,
                resource_guard=guard, require_concrete_guard=False,
                allow_known_brandenburg_numberreturned_zero=True)
        self.assertEqual(code, 1)
        self.assertTrue(result["brandenburg_numberreturned_zero_exception_enabled"])
        self.assertEqual(result["wfs_exception_provenance_status"], "not_verified")
        self.assertNotIn("metadata_exceptions", result)
        apply.assert_not_called()
        saved = json.loads(self.report.read_text(encoding="utf-8"))
        self.assertEqual(saved["wfs_exception_provenance_status"], "not_verified")
        self.assertNotIn("metadata_exceptions", saved)

    def test_apply_exception_is_unknown_and_requires_reconciliation(self):
        connection, guard = Connection(), ServerGuard()
        prepared = SimpleNamespace(stage_sha256="c" * 64, stage_records=1, wfs_metadata_exceptions=())
        with patch("mosidi_importservice.wfs_municipality_cli.prepare_municipality_stage",
                   return_value=prepared), \
             patch("mosidi_importservice.wfs_municipality_cli.apply_municipality_stage",
                   side_effect=ConnectionError):
            result, code = _run_import(self.stage, "geometry-only:test", "12", self.report,
                                       connection=connection, resource_guard=guard,
                                       require_concrete_guard=False)
        self.assertEqual(code, 1)
        self.assertEqual(result["commit_status"], "unknown")
        self.assertTrue(result["reconciliation_required"])
        self.assertTrue(result["report_saved"])
        saved = json.loads(self.report.read_text(encoding="utf-8"))
        self.assertEqual(saved["commit_status"], "unknown")

    def test_report_failure_preserves_committed_state_in_return_value(self):
        connection, guard = Connection(), ServerGuard()
        prepared = SimpleNamespace(stage_sha256="d" * 64, stage_records=1, wfs_metadata_exceptions=())
        with patch("mosidi_importservice.wfs_municipality_cli.prepare_municipality_stage",
                   return_value=prepared), \
             patch("mosidi_importservice.wfs_municipality_cli.apply_municipality_stage", return_value=counts()), \
             patch("mosidi_importservice.wfs_municipality_cli.write_report", side_effect=OSError):
            result, code = _run_import(self.stage, "geometry-only:test", "12", self.report,
                                       connection=connection, resource_guard=guard,
                                       require_concrete_guard=False)
        self.assertEqual(code, 3)
        self.assertEqual(result["status"], "report_error")
        self.assertEqual(result["commit_status"], "committed")
        self.assertFalse(result["report_saved"])
        self.assertEqual(result["error"], "report_write_failed")

    def test_failed_path_validation_never_writes_to_unvalidated_report_path(self):
        connection = Connection()
        missing_stage = self.root / "missing-stage.jsonl.gz"
        with patch("mosidi_importservice.wfs_municipality_cli._validate_paths",
                   side_effect=MunicipalityCLIError("A completed regular WFS stage and marker are required")), \
             patch("mosidi_importservice.wfs_municipality_cli.write_report") as write:
            result, code = _run_import(missing_stage, "geometry-only:test", "12", missing_stage,
                                       connection=connection, resource_guard=ServerGuard(),
                                       require_concrete_guard=False)
        self.assertEqual(code, 1)
        self.assertEqual(result["commit_status"], "not_started")
        self.assertFalse(result["report_saved"])
        self.assertFalse(missing_stage.exists())
        write.assert_not_called()
        self.assertTrue(connection.closed)

    def test_connection_factory_failure_does_not_reference_uninitialized_connection(self):
        output = []
        def capture(payload: str, **_kwargs: object) -> None:
            output.append(json.loads(payload))
        with patch("mosidi_importservice.wfs_municipality_cli._validate_paths",
                   return_value=(self.marker, self.report)), \
             patch("mosidi_importservice.wfs_municipality_cli._verified_host_probe_available",
                   return_value=True), \
             patch("builtins.print", side_effect=capture):
            code = main([
                "--stage", str(self.stage), "--source-id", "geometry-only:test",
                "--ags-prefix", "12", "--report", str(self.report),
            ], connection_factory=lambda: (_ for _ in ()).throw(RuntimeError("connect failed")),
               guard_factory=lambda *_args, **_kwargs: ServerGuard())
        self.assertEqual(code, 2)
        self.assertEqual(output[0]["status"], "error")
        self.assertEqual(output[0]["error"], "RuntimeError")


if __name__ == "__main__":
    unittest.main()
