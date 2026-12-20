"""Synthetic SI captures only; no clock, service or credential dependencies."""
import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pair_analysis as p


START = 1_800_000_000_000_000_000


def capture(*ids, lag=0, **overrides):
    ticks = []
    for i, key in enumerate(ids):
        recv = START + (i + 1) * 1_000_000 + lag
        ticks.append(dict(seq=i, id=f"{key:064x}", recv_utc_ns=recv, dispatch_ns=500,
                          consume_ns=750, age_us=(recv - START) // 1000 - key))
    data = dict(status="PASS" if ids else "NO_DATA", reason="window_complete" if ids else "no_ticks",
                source="loopback", symbol="SI", pair_key_id="a" * 64, welcome=True, confirmed=True,
                realtime=True, delayed=False, stale=False, disconnected=False, gap_detected=False, reported_dropped=0,
                dropped_full=0, dropped_oversize=0, tick_count=len(ids),
                start_utc_ns=START, end_utc_ns=START + 4_000_000_000,
                source_out_of_order=sum(a > b for a, b in zip(ids, ids[1:])),
                clock_error_ns=25, clock_step_ns=75, ticks=ticks)
    return {**data, **overrides}


class PairAnalysis(unittest.TestCase):
    def test_distinct_stages_and_clock_uncertainty(self):
        local, remote = capture(1), capture(1, lag=3201)
        local["ticks"][0].update(dispatch_ns=501, consume_ns=8000)
        report, rows = p.analyze(local, remote, 1, 2)
        self.assertEqual(report["delta_bound_ns"], 3200)
        self.assertEqual(report["status"], "PASS")
        self.assertEqual(rows[0]["recv_delta_ns"], 3201)
        self.assertEqual(rows[0]["dispatch_delta_ns"], 3200)
        self.assertEqual(rows[0]["consume_delta_ns"], -4049)
        for stage, expected in zip(p.STAGES, ("local", "unresolved", "remote")):
            self.assertEqual(rows[0][stage + "_first"], expected)
            self.assertEqual(report[stage]["first"][expected], 1)

    def test_no_clock_no_leader_even_with_long_delay(self):
        local, remote = capture(1), capture(1, lag=2_000_000_000)
        report, rows = p.analyze(local, remote, 1, None)
        self.assertEqual(report["status"], "LIMITED")
        self.assertIsNone(report["delta_bound_ns"])
        self.assertEqual(rows[0]["recv_first"], "unknown")
        self.assertEqual(rows[0]["recv_delta_ns"], 2_000_000_000)
        self.assertEqual(p.analyze(local, remote, 1, 1)[1][0]["recv_first"], "local")

    def test_full_capture_uniqueness_and_denominators(self):
        local = capture(1, 1, 2, 3)
        remote = capture(1, 2, 4, lag=1_000_000, start_utc_ns=START + 1_000_000)
        report, rows = p.analyze(local, remote, 1, 1)
        self.assertEqual(report["status"], "LIMITED")
        self.assertEqual(report["local"]["outside_fraction"], 0.25)
        self.assertEqual(report["remote"]["outside"], 0)
        # First copy outside overlap. Second copy must still be excluded on both sides.
        self.assertEqual([(r["local_seq"], r["remote_seq"]) for r in rows], [(2, 1)])
        for side in p.SIDES:
            stats = report[side]
            self.assertEqual(stats["unmatched"], 1)
            self.assertEqual(stats["ambiguous"], 1)
            self.assertEqual(stats["in_window"], report["paired"] + 2)

    def test_source_and_pair_reordering_not_matched_by_position(self):
        report, rows = p.analyze(capture(1, 2), capture(2, 1), 0, 0)
        self.assertEqual(report["pair_order_regressions"], 1)
        self.assertIn("remote_source_out_of_order", report["issues"])
        self.assertEqual([r["remote_seq"] for r in rows], [1, 0])
        self.assertEqual(report["status"], "LIMITED")

    def test_same_source_timestamp_does_not_imply_same_trade(self):
        local, remote = capture(1, 2), capture(1, 3)
        for data in (local, remote):
            data["ticks"][1]["age_us"] = 1999
        report, rows = p.analyze(local, remote, 1, 1)
        self.assertEqual(report["local"]["source_timestamp_repeats"], 1)
        self.assertEqual(report["remote"]["unmatched"], 1)
        self.assertEqual([r["local_seq"] for r in rows], [0])

    def test_no_data_and_no_unique_match(self):
        for remote in (capture(), capture(1, 1), capture(2)):
            report, rows = p.analyze(capture(1), remote, 0, 0)
            self.assertEqual(report["status"], "NO_DATA")
            self.assertFalse(rows)
            self.assertIsNone(report["recv"]["delta_ns"])

    def test_reject_unqualified_inputs(self):
        for bad in (dict(symbol="SIH7"), dict(source=p.LIVE), dict(pair_key_id="b" * 64),
                    dict(status="FAIL", reason="delayed_source"), dict(disconnected=True),
                    dict(confirmed=False), dict(welcome=False), dict(gap_detected=True),
                    dict(stale=True), dict(delayed=True), dict(realtime=False),
                    dict(reported_dropped=1), dict(dropped_full=1), dict(dropped_oversize=1),
                    dict(clock_step_ns=1_000_001), dict(tick_count=True), dict(source_out_of_order=1)):
            with self.subTest(bad=bad), self.assertRaises(p.Rejected):
                p.analyze(capture(1), capture(1, **bad), 1, 1)
        for bad in (dict(seq=1), dict(id="raw"), dict(recv_utc_ns=START - 1), dict(consume_ns=499),
                    dict(age_us=3_000_000), dict(age_us=-1), dict(age_us=998)):
            remote = capture(1)
            remote["ticks"][0].update(bad)
            with self.subTest(bad=bad), self.assertRaises(p.Rejected):
                p.analyze(capture(1), remote, 1, 1)

    def test_invalid_overlap_or_clock(self):
        with self.assertRaisesRegex(p.Rejected, "no_overlap"):
            p.analyze(capture(1, end_utc_ns=START + 2_000_000),
                      capture(1, lag=2_000_000, start_utc_ns=START + 2_000_000))
        with self.assertRaisesRegex(p.Rejected, "clock_uncertainty"):
            p.analyze(capture(1), capture(1), 1_000_000, 1_000_000)
        with self.assertRaisesRegex(p.Rejected, "invalid_clock_bound"):
            p.analyze(capture(1), capture(1), -1, 1)

    def test_tail_support(self):
        for threshold, key in ((20, "p50"), (200, "p95"), (1000, "p99"), (10000, "p99_9")):
            self.assertNotIn(key, p.distribution(range(threshold - 1)))
            self.assertEqual(p.distribution(range(threshold))[key], threshold - 11)

    def test_cli_redaction_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            left, right, out = [Path(tmp) / name for name in ("left", "right", "out")]
            left.write_text(json.dumps(capture(1, extra="not-for-export")))
            right.write_text(json.dumps(capture(1, lag=2_500_000)))
            cmd = [sys.executable, "-I", "-B", p.__file__, left, right, out,
                   "--local-clock-bound-us", "3", "--remote-clock-bound-us", "4"]
            proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
            self.assertEqual(json.loads(proc.stdout)["status"], "PASS")
            report = (out / "summary.json").read_text()
            csv_data = (out / "pairs.csv").read_text()
            self.assertEqual(next(csv.DictReader(csv_data.splitlines()))["consume_first"], "local")
            for private in ("not-for-export", "a" * 64, f"{1:064x}", str(START)):
                self.assertNotIn(private, report + csv_data + proc.stdout + proc.stderr)
            right.write_text("not-for-export")
            self.assertEqual(subprocess.run(cmd, capture_output=True).returncode, 2)
            self.assertEqual(report, (out / "summary.json").read_text())
            cmd[6] = Path(tmp) / "failed"
            proc = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 1)
            self.assertNotIn("not-for-export", proc.stdout + proc.stderr)


if __name__ == "__main__":
    unittest.main()
