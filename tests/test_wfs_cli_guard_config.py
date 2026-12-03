from __future__ import annotations

from contextlib import redirect_stdout
from io import StringIO
import os
import unittest
from unittest.mock import Mock, patch

from mosidi_importservice import wfs_cli


def argv() -> list[str]:
    return [
        "apply-municipality",
        "--stage", "/data/work/municipality.jsonl.gz",
        "--source-id", "geometry-only:cli-test",
        "--ags-prefix", "12",
        "--report", "/data/work/report.json",
    ]


class WFSCLIGuardConfigurationTests(unittest.TestCase):
    def test_brandenburg_exception_requires_explicit_flag_and_is_forwarded(self) -> None:
        for enabled in (False, True):
            with self.subTest(enabled=enabled):
                arguments = argv()
                if enabled:
                    arguments.append("--allow-known-brandenburg-numberreturned-zero")
                with patch("mosidi_importservice.wfs_cli.municipality_cli", return_value=0) as cli:
                    code = wfs_cli.main(arguments, municipality_connection_factory=Mock(),
                                        municipality_guard_factory=Mock())
                self.assertEqual(code, 0)
                forwarded, = cli.call_args.args
                self.assertEqual("--allow-known-brandenburg-numberreturned-zero" in forwarded, enabled)

    def test_normal_dispatch_selects_checked_factory_and_existing_lazy_connection(self) -> None:
        guard_factory = Mock(name="configured_test_guard_factory")
        guard_factory.preflight_completed = True
        output = StringIO()
        with patch.dict(os.environ, {"MOSIDI_TEST_GUARD_CONFIG": "/etc/mosidi/guard.json"}), \
             patch("mosidi_importservice.wfs_cli.build_test_guard_factory",
                   return_value=guard_factory) as build, \
             patch("mosidi_importservice.wfs_cli.municipality_cli", return_value=0) as cli, \
             patch("mosidi_importservice.wfs_cli._connection") as connect, \
             redirect_stdout(output):
            code = wfs_cli.main(argv())

        self.assertEqual(code, 0)
        build.assert_called_once_with("/etc/mosidi/guard.json")
        forwarded, = cli.call_args.args
        kwargs = cli.call_args.kwargs
        self.assertEqual(forwarded[0], "--stage")
        self.assertEqual(forwarded[1].replace("\\", "/"), "/data/work/municipality.jsonl.gz")
        self.assertTrue(callable(kwargs["connection_factory"]))
        self.assertIs(kwargs["guard_factory"], guard_factory)
        connect.assert_not_called()
        with patch.dict(os.environ, {"MOSIDI_DATABASE_DSN": "safe-pinned-dsn"}):
            with patch("mosidi_importservice.wfs_cli._connection") as connect:
                kwargs["connection_factory"]()
                connect.assert_called_once_with()
        guard_factory.validate_dsn.assert_called_once_with("safe-pinned-dsn")
        self.assertEqual(guard_factory.preflight.call_count, 2)
        self.assertEqual(output.getvalue(), "")

    def test_dsn_validation_blocks_before_existing_connector(self) -> None:
        guard_factory = Mock(name="configured_test_guard_factory")
        guard_factory.preflight_completed = True
        guard_factory.validate_dsn.side_effect = ValueError("private target details")
        with patch.dict(os.environ, {"MOSIDI_TEST_GUARD_CONFIG": "/etc/mosidi/guard.json"}), \
             patch("mosidi_importservice.wfs_cli.build_test_guard_factory", return_value=guard_factory), \
             patch("mosidi_importservice.wfs_cli.municipality_cli") as cli, \
             patch("mosidi_importservice.wfs_cli._connection") as connect:
            wfs_cli.main(argv())
            connection_factory = cli.call_args.kwargs["connection_factory"]
            with self.assertRaises(wfs_cli.WFSCLIError) as caught:
                connection_factory()
        self.assertEqual(str(caught.exception), "database_target_not_pinned")
        guard_factory.preflight.assert_called_once()
        connect.assert_not_called()

    def test_missing_config_blocks_before_connection_and_municipality_dispatch(self) -> None:
        output = StringIO()
        with patch.dict(os.environ, {}, clear=False), \
             patch("mosidi_importservice.wfs_cli.build_test_guard_factory") as build, \
             patch("mosidi_importservice.wfs_cli.municipality_cli") as cli, \
             patch("mosidi_importservice.wfs_cli._connection") as connect, \
             redirect_stdout(output):
            os.environ.pop("MOSIDI_TEST_GUARD_CONFIG", None)
            code = wfs_cli.main(argv())

        self.assertEqual(code, 2)
        build.assert_not_called()
        cli.assert_not_called()
        connect.assert_not_called()
        self.assertIn("explicit_test_guard_config_required", output.getvalue())
        self.assertNotIn("/data/work", output.getvalue())

    def test_invalid_or_incomplete_config_is_sanitized_and_blocks_before_connection(self) -> None:
        for error in ("unreadable private path /secret/abc", "key=supersecret dsn=postgres://hidden"):
            with self.subTest(error=error):
                output = StringIO()
                with patch.dict(os.environ, {"MOSIDI_TEST_GUARD_CONFIG": "/not-shown/private.json"}), \
                     patch("mosidi_importservice.wfs_cli.build_test_guard_factory",
                           side_effect=ValueError(error)) as build, \
                     patch("mosidi_importservice.wfs_cli.municipality_cli") as cli, \
                     patch("mosidi_importservice.wfs_cli._connection") as connect, \
                     redirect_stdout(output):
                    code = wfs_cli.main(argv())

                self.assertEqual(code, 2)
                build.assert_called_once()
                cli.assert_not_called()
                connect.assert_not_called()
                self.assertIn("test_guard_config_or_lease_unavailable", output.getvalue())
                self.assertNotIn(error, output.getvalue())
                self.assertNotIn("supersecret", output.getvalue())
                self.assertNotIn("postgres://hidden", output.getvalue())
                self.assertNotIn("/not-shown", output.getvalue())

    def test_existing_explicit_hooks_are_forwarded_without_config_lookup(self) -> None:
        connection_factory = Mock(name="injected_connection_factory")
        guard_factory = Mock(name="injected_guard_factory")
        with patch.dict(os.environ, {}, clear=False), \
             patch("mosidi_importservice.wfs_cli.build_test_guard_factory") as build, \
             patch("mosidi_importservice.wfs_cli.municipality_cli", return_value=9) as cli:
            os.environ.pop("MOSIDI_TEST_GUARD_CONFIG", None)
            code = wfs_cli.main(argv(), municipality_connection_factory=connection_factory,
                                municipality_guard_factory=guard_factory)

        self.assertEqual(code, 9)
        build.assert_not_called()
        self.assertIs(cli.call_args.kwargs["connection_factory"], connection_factory)
        self.assertIs(cli.call_args.kwargs["guard_factory"], guard_factory)

    def test_partial_explicit_hook_does_not_silently_fill_another_dependency(self) -> None:
        connection_factory = Mock(name="injected_connection_factory")
        with patch.dict(os.environ, {"MOSIDI_TEST_GUARD_CONFIG": "/should-not-read"}), \
             patch("mosidi_importservice.wfs_cli.build_test_guard_factory") as build, \
             patch("mosidi_importservice.wfs_cli.municipality_cli", return_value=2) as cli:
            code = wfs_cli.main(argv(), municipality_connection_factory=connection_factory)

        self.assertEqual(code, 2)
        build.assert_not_called()
        self.assertIs(cli.call_args.kwargs["connection_factory"], connection_factory)
        self.assertIsNone(cli.call_args.kwargs["guard_factory"])


if __name__ == "__main__":
    unittest.main()
