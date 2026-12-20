"""SI L1 smoke: one C++ WebSocket, one symbol, no market data retained."""
import asyncio
import json
import subprocess
import time

from compare import require


def probe(binary, env, root, port=None):
    result = subprocess.run([binary, "live" if port is None else str(port), root],
                            env=env, timeout=30 if port is None else 5, check=True,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    state = json.loads(result.stdout)
    ok = (state["connected"] and state["welcome"] and state["ack"] and state["stopped"]
          and not any(state[k] for k in ("error", "disconnected", "parse_errors", "reconnects",
                                         "handler_exceptions", "warnings", "invalid_ticks")))
    if ok and state["observed_us"]:
        state["received_per_s"] = round(state["ticks_received"] * 1_000_000 / state["observed_us"], 4)
        if not state["delayed"]:
            state["fresh_per_s"] = round(state["fresh_ticks"] * 1_000_000 / state["observed_us"], 4)
    return dict(state, symbol=root, channel="ticks", subscription="upgrade_symbols",
                status="PASS" if ok else "FAIL",
                data="PASS" if ok and state["fresh_tick"] else "LIVE_DATA_NOT_TESTED")


async def loopback(binary, env, root):
    # Test dependency only. The local server receives no account key.
    from tornado.web import Application
    from tornado.websocket import WebSocketHandler
    from tornado.netutil import bind_sockets
    from tornado.httpserver import HTTPServer

    seen = []

    class Local(WebSocketHandler):
        def open(self):
            roots = self.get_query_arguments("symbols")
            seen.append(roots)
            accepted = roots if scenario not in ("refused", "unconfirmed", "explicit") else []
            self.write_message({"type": "welcome", "subscribed": accepted, "caps": {"ticks": True}})
            if scenario == "explicit":
                self.write_message({"type": "subscribed", "channel": "ticks", "symbols": roots})
            if scenario == "lag":
                self.write_message({"type": "warning", "warning": {"code": "ticks_lagged", "dropped": 2}})
            if scenario == "refused":
                self.write_message({"type": "error", "code": "unknown_symbol", "symbol": root})
                return
            tsu = time.time_ns() // 1000
            offsets = {"stale": [86_400_000_000], "skew": [-5_000_000],
                       "missing": [0]}.get(scenario, [90_000, 50_000, 20_000])
            for offset in offsets:
                stamp = tsu - offset
                self.write_message({"type": "tick", "symbol": root, "tsu": 0 if scenario == "missing" else stamp, "ts": stamp // 1000000,
                                    "exch": "CME", "size": 1, "price": 123.5, "side": "buy"})

        def on_message(self, message):
            seen.append("unexpected_frame")

    server = HTTPServer(Application([(r"/v1", Local)], log_function=lambda _: None))
    sockets = bind_sockets(0, "127.0.0.1")
    server.add_sockets(sockets)
    outcomes = {}
    try:
        for scenario in ("fresh", "stale", "skew", "missing", "refused", "unconfirmed", "lag", "explicit"):
            seen.clear()
            res = await asyncio.to_thread(probe, binary, env, root, sockets[0].getsockname()[1])
            require(seen == [[root]], "wrong_ws_subscription")
            require(res["status"] == ("FAIL" if scenario in ("refused", "unconfirmed", "lag") else "PASS")
                    and res["error"] == (scenario == "refused")
                    and res["data"] == ("PASS" if scenario in ("fresh", "explicit") else "LIVE_DATA_NOT_TESTED"),
                    "ws_control_" + scenario)
            if scenario == "fresh":
                require(res.get("fresh_ticks") == res.get("ticks_received") == 3
                        and res["observed_us"] >= 700_000
                        and res["fresh_per_s"] == round(3_000_000 / res["observed_us"], 4)
                        and res["exchange_age_us"]["p50"] >= 50_000
                        and res["exchange_age_us"]["p95"] is None
                        and res["dispatch_ns"]["n"] == 3, "wrong_density_or_latency")
            elif scenario == "stale":
                require(res["ticks_received"] == 1 and not res["fresh_ticks"]
                        and res["over_10s"] == res["different_utc_day"] == 1
                        and res["exchange_age_us"]["min"] >= 86_400_000_000, "stale_counted_as_fresh")
            elif scenario == "skew":
                require(res["negative_age"] == 1 and res["exchange_age_us"]["max"] < 0, "skew_lost")
            elif scenario == "missing":
                require(res["missing_tsu"] == 1 and res["exchange_age_us"] is None, "missing_time")
            elif scenario == "explicit":
                require(res["explicit_ack"] and not res["welcome_match"], "explicit_ack_missing")
            else:
                require("received_per_s" not in res, "density_without_subscription")
                if scenario == "unconfirmed":
                    require(res["unconfirmed_ticks"] == 3 and not res["ticks_received"],
                            "unconfirmed_ticks_counted")
            outcomes[scenario] = {"status": "PASS", "observed": res}
    finally:
        server.stop()
        await server.close_all_connections()
    return outcomes
