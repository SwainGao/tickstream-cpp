"""Exercise the hybrid smoke CLI against one disposable, local WS/HTTP server."""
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
from tornado.web import Application, RequestHandler
from tornado.websocket import WebSocketHandler


SYMBOL = "SI"
KEY = "loopback"
POLL_COUNT = 5
POLL_INTERVAL_NS = 50_000_000
TICK_COUNT = 5
TIMEOUT_SEC = 8


class Failure(Exception):
    """A test failure whose message contains only a fixed diagnostic label."""


def require(condition, label):
    if not condition:
        raise Failure(label)


async def exercise(binary, scenario, *, ticks=False, stale=False, http=200, refused=False):
    ws = None
    upgrades = 0
    welcome_at = None
    starts = []
    finishes = []
    http_connections = []
    faults = []

    class Trades(WebSocketHandler):
        async def open(self):
            nonlocal ws, upgrades, welcome_at
            upgrades += 1
            if (upgrades != 1 or set(self.request.query_arguments) != {"symbols", "key"}
                    or self.get_query_arguments("symbols") != [SYMBOL]
                    or self.get_query_arguments("key") != [KEY]):
                faults.append("wrong_ws_upgrade")
                self.close()
                return
            ws = self
            if not refused:
                welcome_at = time.monotonic_ns()
            await self.write_message({"type": "welcome", "subscribed": [] if refused else [SYMBOL],
                                      "caps": {"ticks": True, "book": False}, "delayed": False})
            if refused:
                await self.write_message({"type": "error", "code": "unknown_symbol", "symbol": SYMBOL})

        def on_message(self, _message):
            faults.append("unexpected_ws_client_frame")

    class Quote(RequestHandler):
        async def get(self):
            starts.append(time.monotonic_ns())
            http_connections.append(self.request.connection.stream)
            if welcome_at is None or set(self.request.query_arguments) != {"symbol"} or (
                    self.get_query_arguments("symbol") != [SYMBOL]):
                faults.append("quote_without_si_subscription")
            if len(starts) != len(finishes) + 1:
                faults.append("overlapping_quotes")

            if http == 200:
                # Begin the tick train only after the first HTTP request starts, and
                # keep that response pending while all five frames are written.
                if ticks and len(starts) == 1 and ws is not None:
                    for _ in range(TICK_COUNT):
                        await asyncio.sleep(0.020)
                        tsu = time.time_ns() // 1_000
                        await ws.write_message({"type": "tick", "symbol": SYMBOL,
                                                "tsu": tsu, "ts": tsu // 1_000_000,
                                                "exch": "CME", "size": 1,
                                                "price": 32.105, "side": "buy"})
                    await asyncio.sleep(0.100)
                now = time.time_ns() // 1_000_000_000
                quote_ts = now - 86_400 if stale else now
                body = {"symbol": SYMBOL, "price": 32.105, "bid": 32.10, "ask": 32.11,
                        "ts": now, "price_ts": now, "quote_ts": quote_ts,
                        "delayed": False, "delay_secs": 0}
            else:
                self.set_status(http)
                if http == 429:
                    self.set_header("Retry-After", "1")
                body = {"error": {"code": "rate_limited" if http == 429 else "forbidden"}}
            # Record just before sending; the client's next start must leave at least
            # the full interval after this response, not after the preceding start.
            finishes.append(time.monotonic_ns())
            await self.finish(body)

    server = HTTPServer(Application([(r"/v1", Trades), (r"/v1/quote", Quote)],
                                    log_function=lambda _: None))
    sockets = bind_sockets(0, "127.0.0.1")
    server.add_sockets(sockets)
    try:
        env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ}
        result = await asyncio.to_thread(subprocess.run,
                                         [str(binary), "--loopback", str(sockets[0].getsockname()[1])],
                                         env=env, timeout=TIMEOUT_SEC, check=False,
                                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)

        require(not faults, faults[0] if faults else "")
        require(upgrades == 1, "expected_one_ws_upgrade")
        successes = POLL_COUNT if http == 200 and not refused else 0
        attempts = 0 if refused else (POLL_COUNT if http == 200 else 1)
        require(len(starts) == len(finishes) == attempts, "unexpected_http_request_count")
        if successes:
            require(all(conn is http_connections[0] for conn in http_connections),
                    "quote_connection_not_reused")
            require(all(start - end >= POLL_INTERVAL_NS
                        for start, end in zip(starts[1:], finishes)), "quotes_not_spaced_after_response")

        state = json.loads(result.stdout)
        require(isinstance(state, dict), "expected_one_summary_object")
        fresh = successes > 0 and not stale
        status, rc = ("FAIL", 1) if not successes else (("PASS", 0) if ticks and fresh else ("NO_DATA", 3))
        expected = {"status": status, "tick_count": TICK_COUNT if ticks else 0,
                    "quote_attempts": attempts, "quote_successes": successes,
                    "quote_fresh": fresh, "subscribed": not refused,
                    "last_http": 0 if refused else http, "quotes_at_first_tick": 0 if ticks else None}
        extra = {"quote_changes", "quote_ts", "trade_fresh", "gap_detected", "delayed",
                 "ready_us", "duration_us", "quote_elapsed_us", "tick_timing"}
        require(state.keys() == expected.keys() | extra, "unexpected_summary_fields")
        timing = state["tick_timing"]
        if ticks:
            require(set(timing) == {"first_us", "age_min_us", "age_max_us", "dispatch_min_ns",
                                    "dispatch_max_ns", "session_hz"}, "wrong_tick_fields")
            require(0 <= timing["first_us"] <= state["duration_us"]
                    and 0 <= timing["dispatch_min_ns"] <= timing["dispatch_max_ns"]
                    and timing["age_min_us"] <= timing["age_max_us"]
                    and abs(timing["session_hz"] * state["duration_us"] / 1e6 - TICK_COUNT) < 0.001,
                    "wrong_tick_timing")
        else:
            require(timing is None, "fabricated_tick_timing")
        require(len(state["quote_elapsed_us"]) == successes and state["trade_fresh"] == ticks
                and state["quote_changes"] == 0 and not state["delayed"], "wrong_metrics")
        for field, value in expected.items():
            if field == "last_http" and refused and state[field] is None:
                continue
            require(type(state[field]) is type(value) and state[field] == value, "wrong_" + field)
        require(result.returncode == rc, "wrong_exit_status")
        return {"scenario": scenario, "status": "PASS"}
    finally:
        if ws is not None:
            ws.close()
        server.stop()
        await server.close_all_connections()


async def run(binary):
    cases = (("fresh_during_slow_http", {"ticks": True}),
             ("no_trades", {}),
             ("stale_quote", {"ticks": True, "stale": True}),
             ("rate_limited", {"http": 429}),
             ("forbidden", {"http": 403}),
             ("ws_refused", {"refused": True}))
    outcomes = []
    for name, options in cases:
        try:
            outcomes.append(await exercise(binary, name, **options))
        except Failure as exc:
            outcomes.append({"scenario": name, "status": "FAIL", "reason": str(exc)})
        except (json.JSONDecodeError, UnicodeDecodeError):
            outcomes.append({"scenario": name, "status": "FAIL", "reason": "invalid_cli_json"})
        except subprocess.TimeoutExpired:
            outcomes.append({"scenario": name, "status": "FAIL", "reason": "cli_timeout"})
        except OSError:
            outcomes.append({"scenario": name, "status": "FAIL", "reason": "local_io_error"})

    passed = all(item["status"] == "PASS" for item in outcomes)
    print(json.dumps({"status": "PASS" if passed else "FAIL", "scenarios": outcomes}))
    return 0 if passed else 1


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 -I -B tools/hybrid/loopback.py build/ts_hybrid_smoke")
    # Neither Tornado's access/error logs nor subprocess stderr belong in evidence.
    logging.disable(logging.CRITICAL)
    sys.exit(asyncio.run(run(Path(sys.argv[1]).resolve())))
