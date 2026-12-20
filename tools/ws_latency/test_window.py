"""No network, credentials or current wall-clock dependence."""
import contextlib
import datetime as dt
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run


class Window(unittest.TestCase):
    def test_utc_boundaries(self):
        for utc, expected in (
            ("2026-12-18 21:59", True), ("2026-12-18 22:00", False),  # Friday
            ("2026-12-19 12:00", False), ("2026-12-20 22:59", False),
            ("2026-12-20 23:00", True), ("2026-12-21 22:00", False),
            ("2026-12-21 23:00", True), ("2026-07-12 21:59", False),
            ("2026-07-12 22:00", True),  # daylight saving
        ):
            with self.subTest(utc=utc):
                self.assertEqual(run.regular_session(dt.datetime.fromisoformat(utc + "+00:00")), expected)


    @patch.object(sys, "argv", ["run.py", "--live", "--keyring"])
    @patch.object(run.subprocess, "run")
    def test_closed_never_loads_a_key_or_starts_a_process(self, launch):
        keyring = Mock()
        sunday = dt.datetime(2026, 12, 20, 14, tzinfo=dt.timezone.utc)
        with (patch.dict(sys.modules, credentials=keyring), patch.object(run, "now", return_value=sunday),
              contextlib.redirect_stdout(io.StringIO())):
            self.assertEqual(run.main(), 2)
        launch.assert_not_called()
        keyring.load.assert_not_called()

    @patch.object(sys, "argv", ["run.py", "--live", "--keyring"])
    @patch.object(run.subprocess, "run")
    def test_quiet_attempt_reserves_once(self, launch):
        marker = "synthetic-marker"
        keyring = Mock()
        keyring.load.return_value = marker
        launch.return_value = Mock(returncode=3, stdout=b'{"status":"NO_DATA"}', stderr=b"")
        monday = dt.datetime(2026, 12, 21, 0, tzinfo=dt.timezone.utc)
        with (tempfile.TemporaryDirectory() as tmp, patch.object(run, "OUT", Path(tmp)),
              patch.dict(sys.modules, credentials=keyring), patch.object(run, "now", return_value=monday),
              contextlib.redirect_stdout(io.StringIO()) as out):
            self.assertEqual(run.main(), 3)
            self.assertEqual(run.main(), 2)
            report = (Path(tmp) / "si-2026-12-21" / "summary.json").read_text()
            self.assertEqual(json.loads(report)["status"], "NO_DATA")
            self.assertNotIn(marker, report + out.getvalue())
            live = [c for c in launch.call_args_list if "--live" in c.args[0]]
            self.assertEqual(len(live), 1)
            keyring.load.assert_called_once_with(True)
            self.assertNotIn(marker, str(live[0].args))
            self.assertEqual(live[0].kwargs["env"]["TICKSTREAM_API_KEY"], marker)


if __name__ == "__main__":
    unittest.main()
