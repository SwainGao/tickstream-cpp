"""Exercise the installed-SDK WS latency consumer against disposable loopback feeds."""
import asyncio
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import time

from tornado.httpserver import HTTPServer
from tornado.netutil import bind_sockets
from tornado.web import Application
from tornado.websocket import WebSocketClosedError, WebSocketHandler


MARKER = "not-for-summary"


def require(condition, label):
    if not condition:
        raise ValueError(label)


async def exercise(binary, scenario, status, reason, count):
    upgrades = 0
    faults = []

    class Trades(WebSocketHandler):
        async def open(self):
            nonlocal upgrades
            upgrades += 1
            if (set(self.request.query_arguments) != {"symbols", "key"}
                    or self.get_query_arguments("symbols") != ["SI"]
                    or self.get_query_arguments("key") != ["loopback"]):
                faults.append("wrong_upgrade")
                self.close()
                return
            try:
                if scenario == "unconfirmed":
                    return
                if scenario == "preconfirmation":
                    await self.write_message({"type": "tick", "symbol": "SI"})
                    return
                if scenario == "rejected":
                    await self.write_message({"type": "welcome", "subscribed": []})
                    await self.write_message({"type": "error", "code": "unknown_symbol",
                                              "message": MARKER, "symbol": "SI"})
                    return
                await self.write_message({"type": "welcome",
                                          "subscribed": [] if scenario == "ack" else ["SI"],
                                          "caps": {"ticks": scenario != "no_permission"},
                                          "futures": {"delayed": scenario == "delayed"}})
                if scenario == "ack":
                    await self.write_message({"type": "subscribed", "channel": "ticks",
                                              "symbols": ["SI"]})
                if scenario in ("quiet", "delayed", "no_permission"):
                    return
                now = time.time_ns() // 1_000
                if scenario == "stale":
                    now -= 86_400_000_000
                if scenario == "future":
                    now += 86_400_000_000
                def tick(stamp):
                    return {"type": "tick", "symbol": "SI", "ts": stamp // 1_000_000,
                            "tsu": stamp, "price": 98765.4321, "size": 0 if scenario == "bad_trade" else 918273,
                            "exch": MARKER, "side": "buy"}
                if scenario == "cap":
                    await self.write_message(json.dumps([tick(now)] * 10001, separators=(",", ":")))
                    return
                stamps = [now, now, now - 1000, now + 1] if scenario == "ordered_checks" else [now]
                for stamp in stamps:
                    if stamp > time.time_ns() // 1_000 and scenario == "ordered_checks":
                        await asyncio.sleep(0.002)
                    await self.write_message(tick(stamp))
                if scenario == "lag":
                    await self.write_message({"type": "warning",
                                              "warning": {"code": "ticks_lagged", "dropped": 11}})
                elif scenario == "feed":
                    await self.write_message({"type": "feed", "state": "restarting"})
                elif scenario == "disconnect":
                    self.close()
            except WebSocketClosedError:
                pass  # terminal condition can make the client stop immediately

        def on_message(self, _message):
            faults.append("unexpected_client_message")

    server = HTTPServer(Application([(r"/v1", Trades)], log_function=lambda _: None))
    sockets = bind_sockets(0, "127.0.0.1")
    server.add_sockets(sockets)
    try:
        env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ}
        result = await asyncio.to_thread(
            subprocess.run, [str(binary), "--loopback", str(sockets[0].getsockname()[1])],
            env=env, timeout=6, check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        require(not faults and upgrades == 1, "one_correct_upgrade")
        require(not result.stderr, "unexpected_stderr")
        for forbidden in (MARKER.encode(), b"98765.4321", b'"price"', b'"size"',
                          b"127.0.0.1", b"loopback"):
            require(forbidden not in result.stdout, "summary_leaked_input")
        state = json.loads(result.stdout)
        require((state["status"], state["reason"], state["tick_count"]) == (status, reason, count),
                "unexpected_summary")
        require(state["duplicate_trade_count"] is None, "dedup_identity_claim")
        require(result.returncode == {"PASS": 0, "FAIL": 1, "NO_DATA": 3}[status], "exit_status")
        require(state["connect_us"] >= state["upgrade_us"] >= 0 and
                state["dns_us"] >= 0 and state["tcp_us"] >= 0 and state["tls_us"] is None,
                "connect_stages")
        if state["confirmed"]:
            require(state["start_to_confirmation_us"] >= state["connect_us"], "ack_order")
        if state["timing_samples"]:
            for key in ("dispatch_ns", "source_apparent_age_us"):
                d = state[key]
                require(d["min"] <= d["p50"] <= d["max"], "metric_order")
                if scenario == "cap":
                    require(d["p50"] <= d["p95"] <= d["p99"] <= d["p99_9"] <= d["max"], "cap_tail")
                else:
                    require(not ({"p95", "p99", "p99_9"} & d.keys()), "small_sample_tail")
            require(state["dispatch_ns"]["min"] >= 0, "monotonic_dispatch")
        else:
            require(state["dispatch_ns"] is None and state["source_apparent_age_us"] is None,
                    "fabricated_latency")
        if scenario == "ordered_checks":
            require(state["source_out_of_order"] == 1 and state["source_timestamp_repeats"] == 1,
                    "timestamp_counts")
            require(state["confirmed"] and not state["gap_detected"] and state["ticks_per_second"] > 0,
                    "successful_density")
        if scenario in ("lag", "feed", "disconnect", "preconfirmation"):
            require(state["gap_detected"], "missed_gap")
        if scenario == "lag":
            require(state["reported_dropped"] == 11, "missed_drop_count")
        return True
    finally:
        server.stop()
        await server.close_all_connections()


async def main(binary):
    cases = (
        ("ordered_checks", "PASS", "window_complete", 4),
        ("ack", "PASS", "window_complete", 1),
        ("cap", "PASS", "tick_limit", 10000),
        ("quiet", "NO_DATA", "no_ticks", 0),
        ("preconfirmation", "FAIL", "tick_before_confirmation", 0),
        ("rejected", "FAIL", "subscription_rejected", 0),
        ("unconfirmed", "FAIL", "confirmation_timeout", 0),
        ("delayed", "FAIL", "delayed_source", 0),
        ("no_permission", "FAIL", "subscription_rejected", 0),
        ("bad_trade", "FAIL", "invalid_trade", 1),
        ("stale", "FAIL", "stale_source", 1),
        ("future", "FAIL", "future_source", 1),
        ("lag", "FAIL", "provider_gap", 1),
        ("feed", "FAIL", "feed_state_change", 1),
        ("disconnect", "FAIL", "disconnected", 1),
    )
    outcomes = []
    for args in cases:
        try:
            await exercise(binary, *args)
            outcomes.append({"scenario": args[0], "status": "PASS"})
        except (ValueError, KeyError, TypeError, OSError, subprocess.TimeoutExpired):
            outcomes.append({"scenario": args[0], "status": "FAIL"})
    good = all(outcome["status"] == "PASS" for outcome in outcomes)
    print(json.dumps({"status": "PASS" if good else "FAIL", "scenarios": outcomes}))
    return 0 if good else 1


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 -I -B tools/ws_latency/loopback.py <ts_ws_latency>")
    logging.disable(logging.CRITICAL)
    sys.exit(asyncio.run(main(Path(sys.argv[1]).resolve())))
