"""No actual credentials, connections or host changes."""
from argparse import Namespace
import datetime as dt
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
import io
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import compare as c


class Controls(unittest.TestCase):
    @patch.object(c.run, "now", return_value=dt.datetime(2026, 12, 20, 21, tzinfo=dt.timezone.utc))
    def test_closed(self, _):
        with patch.object(c, "target") as ssh, self.assertRaisesRegex(RuntimeError, "outside_si"):
            c.campaign(Namespace(live=True), {})
        ssh.assert_not_called()

    @patch.object(c.http.client, "HTTPSConnection")
    def test_one_request(self, https):
        conn = https.return_value
        reply = conn.getresponse.return_value
        for status in (401, 403, 429, 302):
            conn.reset_mock()
            reply.status = status
            with self.assertRaisesRegex(RuntimeError, str(status)):
                c.mapping("loopback")
            conn.request.assert_called_once()
            reply.read.assert_not_called()
            conn.close.assert_called_once()
        reply.status = 200
        row = {"symbol":"SI", "exchange":"COMEX", "subscribed":True, "contract":"SIH7",
               "contractSince":"2026-11-25T01:25:49.675289754+00:00"}
        reply.read.return_value = json.dumps({"futures":[row]}).encode()
        self.assertEqual(c.mapping("loopback")["contract"], "SIH7")
        for rows in ([row, row], [{**row, "contract":"SI"}], [{**row, "subscribed":False}]):
            reply.read.return_value = json.dumps({"futures":rows}).encode()
            with self.assertRaises(RuntimeError):
                c.mapping("loopback")

    def test_enforced_permissions(self):
        with tempfile.TemporaryDirectory() as d, patch.object(Path, "home", return_value=Path(d)):
            directory = Path(d)/".config/tickstream-cpp"
            directory.mkdir(mode=0o700, parents=True)
            ref = directory/"TICKSTREAM_API_KEY"
            ref.write_text("loopback\n")
            ref.chmod(0o644)
            with self.assertRaises(RuntimeError):
                c.peer.target_reference()
            ref.chmod(0o600)
            self.assertEqual(c.peer.target_reference(), "loopback")
            ref.unlink()
            ref.symlink_to(directory/"missing")
            with self.assertRaises(OSError):
                c.peer.target_reference()

    @patch.object(c.run, "now", return_value=dt.datetime(2026, 12, 20, 23, 4, tzinfo=dt.timezone.utc))
    def test_reservation_before_ssh(self, _):
        with tempfile.TemporaryDirectory() as tmp, patch.object(c.run, "OUT", Path(tmp)), patch.object(c, "target") as ssh:
            (Path(tmp)/"si-2026-12-20").mkdir()
            with self.assertRaisesRegex(RuntimeError, "reserved"):
                c.campaign(Namespace(live=True), {})
            ssh.assert_not_called()

    def test_single_capture_and_cleanup(self):
        from test_pair_analysis import capture
        import credentials
        remote = Mock()
        remote.wait.return_value = 0
        remote.poll.return_value = 0
        now = dt.datetime(2026, 12, 20, 23, 4, tzinfo=dt.timezone.utc)
        ready = {"stage":"ready", "cores":True, "identity":True, "clock_us":3, "build_id":"1234"}
        frames = [ready, {"stage":"armed", "peer_ns":time.time_ns()},
                  {"stage":"result", "data":capture(*range(20), lag=100000), "clock_us":5},
                  {"stage":"removed", "removed":True}]
        remote.stdout = io.BytesIO(b"".join(json.dumps(v).encode()+b"\n" for v in frames))
        report = {}
        with (tempfile.TemporaryDirectory() as tmp, patch.object(c.run, "OUT", Path(tmp)),
              patch.object(c, "target", return_value=remote),
              patch.object(c.run, "now", return_value=now),
              patch.object(c.peer, "clock", return_value=5000),
              patch.object(c.peer, "enough_cores", return_value=True),
              patch.object(c.peer, "self_test", return_value=5),
              patch.object(c.subprocess, "check_output", return_value="Build ID: 1234"),
              patch.object(c, "mapping", return_value={}) as lookup,
              patch.object(credentials, "load", return_value="mock_field"),
              patch.object(c.peer, "capture", return_value={"data":capture(*range(20)),
                                                            "clock_us":5}) as local):
            c.campaign(Namespace(live=True, binary=Path(__file__)), report)
            self.assertEqual(report["analysis"], "PASS")
            self.assertEqual(report["units_reserved"], 5)
            self.assertTrue(report["removed"])
            lookup.assert_called_once()
            local.assert_called_once()
            writes = [a.args[0] for a in remote.stdin.write.call_args_list]
            self.assertEqual(sum(s.startswith(b"GO ") for s in writes), 1)
            self.assertNotIn(b"mock_field", b"".join(writes))
            summary = json.loads((Path(tmp)/report["folder"]/"summary.json").read_bytes())
            self.assertEqual(summary["paired"], 20)

    def test_stop_on_peer_refusal(self):
        with patch.object(c.peer, "clock", return_value=20), patch.object(c.peer.subprocess, "Popen") as launch:
            child = launch.return_value.__enter__.return_value
            child.poll.return_value = None
            child.communicate.side_effect = c.subprocess.TimeoutExpired("mock", 1)
            result = c.peer.capture("fake", "loopback", "1"*64, (), cancel=lambda: True)
            child.kill.assert_called_once()
            self.assertEqual(result["data"]["reason"], "peer_stopped")


if __name__ == "__main__":
    unittest.main()
