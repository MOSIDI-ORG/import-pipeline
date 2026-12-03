from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from mosidi_importservice.regional_cli import CallableGuard, main


class RegionalCLITests(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "HOME reserve rule is specific to Windows")
    def test_home_work_volume_reserve_blocks_import(self):
        def usage(path):
            free = 24 * 1024**3 if str(path).upper().startswith("D:") else 30 * 1024**3
            return SimpleNamespace(free=free)
        with patch("mosidi_importservice.regional_cli.shutil.disk_usage", side_effect=usage):
            with self.assertRaisesRegex(OSError, "work disk reserve"):
                CallableGuard([Path("D:/work")])()

    def test_connection_errors_do_not_expose_credentials(self):
        output = StringIO()
        with patch("mosidi_importservice.regional_cli._connection", side_effect=ValueError("secret-dsn")):
            with redirect_stdout(output):
                code = main(["provision"])
        self.assertEqual(code, 2)
        self.assertNotIn("secret-dsn", output.getvalue())

    def test_run_validates_paths_then_closes_connection(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            config = root / "config.json"
            report = root / "report.json"
            config.write_text(json.dumps({"sources": [{"id": "demo", "source": {"path": str(root / "input.zip")},
                                                       "stage_path": str(root / "stage.gz")}]}), encoding="utf-8")
            connection = Mock()
            output = StringIO()
            with patch("mosidi_importservice.regional_cli._connection", return_value=connection), \
                 patch("mosidi_importservice.regional_cli.PostgresStore"), \
                 patch("mosidi_importservice.regional_cli.run_regional_sources", return_value={"sources": [{"status": "success"}]}), \
                 redirect_stdout(output):
                code = main(["run", "--config", str(config), "--report", str(report)])
            self.assertEqual(code, 0)
            connection.close.assert_called_once_with()
            self.assertEqual(json.loads(output.getvalue())["status"], "ok")

    def test_existing_report_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.json"
            report.write_text("preserve", encoding="utf-8")
            with patch("mosidi_importservice.regional_cli._connection") as connect, redirect_stdout(StringIO()):
                code = main(["run", "--config", str(Path(temp) / "config.json"), "--report", str(report)])
            self.assertEqual(code, 2)
            connect.assert_not_called()
            self.assertEqual(report.read_text(encoding="utf-8"), "preserve")


if __name__ == "__main__":
    unittest.main()
