from __future__ import annotations

import os
from pathlib import Path
import stat
import unittest
from unittest.mock import patch

from mosidi_importservice import compose_test_gate as gate


class ComposeTestGateTests(unittest.TestCase):
    def _env(self) -> dict[str, str]:
        return {
            gate.GUARD_CONFIG_ENV: str(Path.cwd() / "run" / "config.json"),
            gate.READY_MARKER_ENV: gate.READY_MARKER,
            gate.READY_TIMEOUT_ENV: "5",
        }

    @staticmethod
    def _marker_path() -> Path:
        return Path.cwd() / "signal" / "ready"

    @staticmethod
    def _stat(mode: int):
        return type("Stat", (), {"st_mode": mode})()

    def test_timeout_does_not_release_on_existing_placeholder_config(self) -> None:
        with patch.dict(os.environ, self._env(), clear=True):
            with patch.object(Path, "lstat", return_value=self._stat(stat.S_IFREG | 0o600)):
                with patch.object(gate, "wait_for_ready_marker",
                                  side_effect=gate.ComposeTestGateError("ready_marker_timeout")):
                    with patch.object(gate.combined_cli, "main") as cli:
                        self.assertEqual(gate.main(["--fixture"]), 2)
                        cli.assert_not_called()

    def test_wait_times_out_when_marker_never_appears(self) -> None:
        marker = self._marker_path()
        def fake_lstat(path: Path):
            if path == marker.parent:
                return self._stat(stat.S_IFDIR | 0o700)
            raise FileNotFoundError
        with patch.object(Path, "lstat", new=fake_lstat):
            with patch.object(gate.time, "monotonic", side_effect=(0.0, 1.0)):
                with self.assertRaisesRegex(gate.ComposeTestGateError, "ready_marker_timeout"):
                    gate.wait_for_ready_marker(marker, gate.MIN_WAIT_SECONDS)

    def test_invalid_marker_file_blocks_before_cli(self) -> None:
        marker = self._marker_path()
        def fake_lstat(path: Path):
            if path == marker.parent:
                return self._stat(stat.S_IFDIR | 0o700)
            if path == marker:
                return self._stat(stat.S_IFREG | 0o600)
            raise AssertionError("unexpected path")
        with patch.object(Path, "lstat", new=fake_lstat):
            with patch.object(gate.os, "O_NOFOLLOW", 0x200000, create=True):
                with patch.object(gate.os, "open", return_value=71):
                    with patch.object(gate.os, "fstat", return_value=self._stat(stat.S_IFREG | 0o600)):
                        with patch.object(gate.os, "read", return_value=b"not-ready\n"):
                            with patch.object(gate.os, "close"):
                                with self.assertRaisesRegex(gate.ComposeTestGateError,
                                                            "ready_marker_content_invalid"):
                                    gate.wait_for_ready_marker(marker, gate.MIN_WAIT_SECONDS)

    def test_symlink_marker_is_rejected(self) -> None:
        marker = self._marker_path()
        def fake_lstat(path: Path):
            mode = stat.S_IFDIR | 0o700 if path == marker.parent else stat.S_IFLNK | 0o777
            return self._stat(mode)
        with patch.object(Path, "lstat", new=fake_lstat):
            with self.assertRaisesRegex(gate.ComposeTestGateError, "ready_marker_file_invalid"):
                gate.wait_for_ready_marker(marker, gate.MIN_WAIT_SECONDS)

    def test_exact_ready_marker_is_accepted(self) -> None:
        marker = self._marker_path()
        def fake_lstat(path: Path):
            mode = stat.S_IFDIR | 0o700 if path == marker.parent else stat.S_IFREG | 0o600
            return self._stat(mode)
        with patch.object(Path, "lstat", new=fake_lstat):
            with patch.object(gate.os, "O_NOFOLLOW", 0x200000, create=True):
                with patch.object(gate.os, "open", return_value=71):
                    with patch.object(gate.os, "fstat", return_value=self._stat(stat.S_IFREG | 0o600)):
                        with patch.object(gate.os, "read", return_value=gate.READY_CONTENT):
                            with patch.object(gate.os, "close"):
                                self.assertIsNone(gate.wait_for_ready_marker(marker, gate.MIN_WAIT_SECONDS))

    def test_forwards_exact_apply_arguments_and_preserves_cli_result(self) -> None:
        arguments = ["--wfs-stage", "/staging/wfs", "--inkar-stage", "/staging/inkar"]
        with patch.dict(os.environ, self._env(), clear=True):
            with patch.object(Path, "lstat", return_value=self._stat(stat.S_IFREG | 0o600)):
                with patch.object(gate, "wait_for_ready_marker") as wait:
                    with patch.object(gate.combined_cli, "main", return_value=2) as cli:
                        self.assertEqual(gate.main(arguments), 2)
        wait.assert_called_once_with(Path(gate.READY_MARKER), 5)
        cli.assert_called_once_with(["apply-staged-test", *arguments])

    def test_invalid_environment_blocks_before_cli(self) -> None:
        with patch.dict(os.environ, {gate.GUARD_CONFIG_ENV: "relative/config.json",
                                     gate.READY_MARKER_ENV: gate.READY_MARKER,
                                     gate.READY_TIMEOUT_ENV: "5"}, clear=True):
            with patch.object(gate.combined_cli, "main") as cli:
                self.assertEqual(gate.main([]), 2)
                cli.assert_not_called()

    def test_timeout_value_is_bounded(self) -> None:
        with patch.dict(os.environ, {**self._env(), gate.READY_TIMEOUT_ENV: "121"}, clear=True):
            with patch.object(gate.combined_cli, "main") as cli:
                self.assertEqual(gate.main([]), 2)
                cli.assert_not_called()


if __name__ == "__main__":
    unittest.main()
