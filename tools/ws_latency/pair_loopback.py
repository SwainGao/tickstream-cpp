"""Offline SI wire checks: python3 -I -B tools/ws_latency/pair_loopback.py <ts_ws_pair>."""
import asyncio
import hmac
import json
import logging
import os
from pathlib import Path
import struct
import subprocess
import sys
import time

from tornado.httpserver import HTTPServer
from tornado.netutil import bind_sockets
from tornado.web import Application
from tornado.websocket import WebSocketClosedError, WebSocketHandler


MARKER = "not-in-report"
SALT = "0123456789abcdef" * 4


def require(test, message):
    if not test:
        raise ValueError(message)


def digest(message):
    return hmac.digest(SALT.encode(), message, "sha256").hex()


def identity(t):
    fields = struct.pack(">QdQB", t["tsu"], t["price"], t["size"], {"buy": 0, "sell": 1}[t["side"]])
    for field in ("symbol", "exch"):
        data = t[field].encode()
        fields += bytes([len(data)]) + data
    return digest(b"tick-v1" + fields)


async def exercise(binary, case, reason):
    upgrades = []
    sent = []

    class Server(WebSocketHandler):
        async def open(self):
            upgrades.append(self.request.query_arguments)
            try:
                await self.send_ticks()
            except WebSocketClosedError:
                pass

        async def send_ticks(self):
            if case == "timeout":
                return
            if case == "pre_ack":
                await self.write_message({"type": "tick", "symbol": "SI"})
                return
            welcome = {"type": "welcome", "caps": {"ticks": case != "no_ticks_permission"},
                       "futures": {"delayed": case == "delayed",
                                   "plan": "none" if case == "plan" else "realtime"},
                       "subscribed": [] if case in ("ack", "reject") else ["SI"]}
            if case == "wrong":
                welcome["subscribed"] = ["ES", "SI"]
            if case == "no_caps":
                del welcome["caps"]
            if case == "no_plan":
                del welcome["futures"]["plan"]
            await self.write_message(welcome)
            if case == "reject":
                await self.write_message({"type": "error", "code": "unknown_symbol", "message": MARKER})
                return
            if case == "ack":
                await self.write_message({"type": "subscribed", "channel": "ticks", "symbols": ["SI"]})
            if case in ("quiet", "wrong", "no_caps", "no_ticks_permission", "plan", "no_plan", "delayed"):
                return
            if case == "parse":
                await self.write_message('{"type":"tick","bad":' + MARKER)
                return
            now = time.time_ns() // 1000 + {"stale": -4000000, "future": 4000000}.get(case, 0)
            t = {"type": "tick", "symbol": "ES" if case == "wrong_tick" else "SI", "tsu": now,
                 "price": 98765.4321, "size": 0 if case == "bad" else 918273,
                 "side": "buy", "exch": MARKER * 2 if case == "oversize" else MARKER}
            if case in ("batch", "ack"):
                sent.extend([t, t, dict(t, tsu=now-1), dict(t, price=98765.4322),
                             dict(t, size=1), dict(t, side="sell"), dict(t, exch="SIM")])
                await self.write_message(json.dumps(sent, separators=(",", ":")))
                return
            await self.write_message(t)
            if case in ("lag", "feed", "disconnect"):
                sent.append(t)
                if case == "lag":
                    await self.write_message({"type": "warning", "warning": {
                        "code": "ticks_lagged", "dropped": 11}})
                elif case == "feed":
                    await self.write_message({"type": "feed", "state": MARKER})
                else:
                    self.close(reason=MARKER)

        def on_message(self, _):
            upgrades.append(None)

    server = HTTPServer(Application([(r"/v1", Server)], log_function=lambda _: None))
    sockets = bind_sockets(0, "127.0.0.1")
    server.add_sockets(sockets)
    try:
        args = [binary, "--loopback", str(sockets[0].getsockname()[1])]
        cpus = sorted(os.sched_getaffinity(0))
        if case == "ack" and len(cpus) >= 2:
            args.extend(map(str, cpus[:2]))
        proc = await asyncio.to_thread(subprocess.run, args, env={"TICKSTREAM_PAIR_SALT": SALT},
                                       capture_output=True, timeout=6)
    finally:
        server.stop()
        await server.close_all_connections()
    require(upgrades == [{"symbols": [b"SI"], "key": [b"loopback"]}], "one SI upgrade")
    require(not proc.stderr, "unexpected stderr")
    for marker in (MARKER, SALT, "98765.4321", '"price"', '"size"', '"tsu"', '"exch"', '"side"'):
        require(marker.encode() not in proc.stdout, "input leaked")
    state = json.loads(proc.stdout)
    expected = {"window_complete": ("PASS", 0), "no_ticks": ("NO_DATA", 3)}.get(reason, ("FAIL", 1))
    require((state["status"], proc.returncode) == expected and state["reason"] == reason,
            "unexpected status")
    require(state["source"] == "loopback" and state["symbol"] == "SI" and
            state["pair_key_id"] == digest(b"pair-key-id"), "source or pairing tag")
    require(state["tick_count"] == len(state["ticks"]) == len(sent), "row count")
    require(state["clock_step_ns"] >= 0 and state["clock_error_ns"] >= 0, "clock diagnostics")
    require(state["stale"] == (case == "stale") and state["delayed"] == (case == "delayed"),
            "freshness")
    require(state["dropped_oversize"] == (case == "oversize") and state["dropped_full"] == 0,
            "local gap")
    require(state["reported_dropped"] == (11 if case == "lag" else 0), "provider gap")
    require(state["disconnected"] == (case == "disconnect"), "disconnect")
    if case in ("lag", "feed", "disconnect", "oversize", "pre_ack"):
        require(state["gap_detected"], "gap undetected")
    if expected[0] != "FAIL":
        require(state["confirmed"] and state["welcome"] and state["realtime"] and
                not state["gap_detected"], "ack")
        require(state["end_utc_ns"] - state["start_utc_ns"] == 500000000, "window")
    if case in ("batch", "ack"):
        require(state["source_out_of_order"] == 1, "timestamp inversions")
        require(len({r["recv_utc_ns"] for r in state["ticks"]}) == 1, "one frame")
    for i, (wire, row) in enumerate(zip(sent, state["ticks"])):
        require(row["id"] == identity(wire) and row["seq"] == i, "identity or order")
        require(state["start_utc_ns"] <= row["recv_utc_ns"] < state["end_utc_ns"], "window")
        require(row["age_us"] == row["recv_utc_ns"] // 1000 - wire["tsu"], "age")
        require(0 <= row["dispatch_ns"] <= row["consume_ns"], "handoff")


async def main(binary):
    cases = {"batch": "window_complete", "ack": "window_complete", "quiet": "no_ticks",
             "timeout": "confirmation_timeout", "reject": "subscription_rejected",
             "no_ticks_permission": "subscription_rejected", "no_caps": "subscription_rejected",
             "delayed": "delayed_source", "plan": "non_realtime", "no_plan": "non_realtime",
             "wrong": "unexpected_subscription",
             "pre_ack": "tick_before_confirmation", "wrong_tick": "unexpected_symbol",
             "oversize": "queue_rejected", "bad": "invalid_trade", "future": "future_source",
             "stale": "stale_source", "parse": "parse_error", "lag": "provider_gap",
             "feed": "feed_state_change", "disconnect": "disconnected"}
    for case, reason in cases.items():
        try:
            await exercise(binary, case, reason)
        except Exception as e:
            raise RuntimeError(case) from e
    print(json.dumps({"status": "PASS", "loopback_cases": len(cases)}))


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    asyncio.run(main(Path(sys.argv[1]).resolve()))
