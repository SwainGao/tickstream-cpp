"""Offline contract tests. Never open a network connection."""
import json
from pathlib import Path
import sys
import unittest
import tempfile
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run
from compare import Stop, validate


class LevelOne(unittest.TestCase):
    def test_symbols_fixture_is_small_and_synthetic(self):
        fixture = json.loads((run.ROOT / "tests/fixtures/symbols.json").read_text())
        self.assertEqual(fixture["note"], "Synthetic fixture for offline tests only.")
        self.assertEqual([row["symbol"] for row in fixture["futures"]], ["ES", "SI", "ZZ"])
        self.assertEqual(len(fixture["options"]), 1)
        self.assertEqual(run.silver(fixture)["current_contract"], run.PLAN["offline_contract"])

    def test_root_only_on_wire(self):
        for op in ("recent", "ticks", "quote"):
            self.assertEqual(run.query(op)["symbol"], "SI")
        self.assertEqual(run.query("quote"), {"symbol": "SI"})
        self.assertNotIn("book", run.LIVE_ROUTES)
        self.assertLessEqual(2 * len(run.LIVE_ROUTES) + 2, 10)

    def test_mapping_is_evidence_not_a_target(self):
        row = dict(symbol="SI", exchange="COMEX", subscribed=True, contract="SIH7",
                   contractSince="2026-01-01T00:00:00.000000001Z")
        self.assertEqual(run.silver({"futures": [row]})["attribution"], "mapped_at_window")
        for value in (None, "2026-12-18T15:00:00.000000001Z", "2026-12-19T00:00:00Z"):
            row["contractSince"] = value
            self.assertEqual(run.silver({"futures": [row]})["attribution"], "unverified")
        with self.assertRaises(Stop):
            run.silver({"futures": [row, row]})

    def test_root_response_without_per_print_month(self):
        doc = json.loads((run.HERE / "ticks.json").read_text())
        self.assertEqual(doc["symbol"], "SI")
        validate("ticks", doc, "SI", run.PLAN)
        for bad in ("SIH7", "SIL"):
            with self.assertRaises(Stop):
                validate("ticks", dict(doc, symbol=bad), "SI", run.PLAN)

    def test_zero_network_campaign_and_terminal_statuses(self):
        for stop in (None, "unauthorized", "forbidden", "rate_limited"):
            calls = []

            def pair(sdk, op, port, budget, entry):
                calls.append(op)
                budget.charge()
                if op == "recent" and stop:
                    entry["requests"].append({"status": {"unauthorized": 401, "forbidden": 403,
                                                          "rate_limited": 429}[stop]})
                    raise Stop(stop, "BLOCKED")
                budget.charge()
                entry["status"] = "PASS"
                return [{"size": 1}]

            with (tempfile.TemporaryDirectory() as tmp, patch.object(run, "OUT", Path(tmp)),
                  patch.dict(run.os.environ, {run.KEY: "sk_test_loopback"}, clear=True),
                  patch.object(run, "pair", pair),
                  patch.object(run.sunday, "probe", return_value={"status": "PASS"}) as ws):
                report = {"real": {}, "websocket": {}}
                if stop:
                    with self.assertRaises(Stop) as why:
                        run.run_live(None, report)
                    self.assertEqual(why.exception.reason, stop)
                    self.assertEqual(calls, ["symbols", "recent"])
                    ws.assert_not_called()
                    self.assertEqual(report["live_attempts"], 3)
                else:
                    run.run_live(None, report)
                    self.assertEqual(calls, ["symbols", "recent", "ticks", "quote"])
                    self.assertEqual(report["live_attempts"], 10)
                    ws.assert_called_once()
                with self.assertRaises(Stop) as why:
                    run.run_live(None, report)
                self.assertEqual(why.exception.reason, "insufficient_remaining_budget")
                self.assertEqual(report["live_attempts"], 0)

    def test_official_error_codes_preserved(self):
        for code in ("contract_not_addressable", "bad_start", "bad_end", "window_too_large"):
            item = {"requests": []}
            q = run.query("recent")
            req = dict(url=run.BASE + run.suffix("recent", q), method="GET", status=400, transport_us=1)
            with self.assertRaises(Stop) as caught:
                run.record(item, "python", {"request": req, "code": code}, "recent", q, None)
            self.assertEqual(caught.exception.reason, code)
            self.assertEqual(item["requests"][0]["api_code"], code)


if __name__ == "__main__":
    unittest.main()
