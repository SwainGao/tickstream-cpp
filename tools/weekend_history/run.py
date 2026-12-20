#!/usr/bin/env python3
"""Offline by default. One bounded SI L1 campaign: four REST pairs plus WS."""
import argparse
import asyncio
import contextlib
import datetime as dt
import fcntl
import io
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import tempfile
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
import urllib.request as url
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REF = ROOT / "ref/tickstream-python"
OUT = ROOT / "build-l1-smoke"
# Keep the completed campaign's installed consumers separate from current builds.
CURRENT = ROOT / "build-l1-replay"
BIN = CURRENT / "consumer/history_consumer"
WS_BIN = CURRENT / "consumer/sunday_probe"
PLAN = json.loads((HERE / "plan.json").read_text())
BASE = "https://api.tick-stream.xyz/v1"
LIVE_ROUTES = {"symbols": "/symbols", "recent": "/ticks", "ticks": "/history/ticks", "quote": "/quote"}
ROUTES = {**LIVE_ROUTES, "book": "/history/book"}  # L2 fixture is loopback-only
KEY = "TICKSTREAM_API_KEY"
ENV = {k: v for k, v in os.environ.items() if k not in (KEY, "SSLKEYLOGFILE") and not k.lower().endswith("_proxy")}
sys.path.insert(0, str(HERE))
import sunday
from compare import Stop, require, validate, diffs, project, decode, records, rows_key, service_diff, check_typed


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, env=ENV, stderr=subprocess.DEVNULL, text=True).strip()


def prepare(live):
    require(command("git", "-C", REF, "rev-parse", "HEAD") == PLAN["python_revision"]
            and not command("git", "-C", REF, "status", "--porcelain"), "python_ref_changed", "BLOCKED")
    revision = command("git", "rev-parse", "HEAD")
    require(not live or revision == PLAN["cpp_base"], "cpp_base_changed", "BLOCKED")
    sys.path.insert(0, str(REF))
    import tickstream
    require(Path(tickstream.__file__).resolve() == (REF / "tickstream/__init__.py").resolve()
            and tickstream.__version__ == PLAN["python_version"] and tickstream.REST_BASE == BASE
            and tickstream.WS_BASE == "wss://stream.tick-stream.xyz/v1",
            "unexpected_python_sdk", "BLOCKED")
    for field in ("start", "end"):
        stamp = dt.datetime.fromtimestamp(PLAN[field], dt.timezone.utc)
        require(stamp.strftime("%Y-%m-%dT%H:%M:%SZ") == PLAN["utc_" + field], "invalid_window")
    require(0 < PLAN["end"] - PLAN["start"] <= 5 and 0 < PLAN["archive_limit"] <= 100,
            "window_too_large")
    require(PLAN["root"] == "SI" and PLAN["exchange"] == "COMEX", "outside_l1_plan")
    frozen = OUT / "frozen"
    require(not live or frozen.is_dir(), "missing_frozen_candidate", "BLOCKED")
    if live:
        for name in ("CMakeLists.txt", "include", "src", "cmake", "tools/weekend_history", "libtickstream.a"):
            current = ROOT / ("build" if name == "libtickstream.a" else ".") / name
            require(subprocess.run(["diff", "-qr", current, frozen / name], env=ENV,
                                   capture_output=True).returncode == 0, "candidate_changed", "BLOCKED")
    CURRENT.mkdir(exist_ok=True)
    with (CURRENT / "build.log").open("w") as log:
        subprocess.run(["bash", HERE / "build.sh"], cwd=ROOT, env=ENV, check=True,
                       stdout=log, stderr=subprocess.STDOUT)
    version = command(BIN, "version")
    require(version == PLAN["cpp_version"], "unexpected_binary", "BLOCKED")
    return tickstream, {"python": sys.version.split()[0], "sdk": tickstream.__version__,
                         "python_revision": PLAN["python_revision"], "cpp_base": revision,
                         "cpp_version": version, "archive_bytes": (ROOT / "build/libtickstream.a").stat().st_size,
                         "frozen_copy_checked": live,
                         "ws_build_id": re.search(r"Build ID: (\w+)", command("readelf", "-n", WS_BIN))[1],
                         "consumer_build_id": re.search(r"Build ID: (\w+)", command("readelf", "-n", BIN))[1]}


def query(op, bad_range=False):
    if op == "symbols":
        return {}
    if op == "quote":
        return {"symbol": PLAN["root"]}
    params = dict(symbol=PLAN["root"], start=PLAN["start"], end=PLAN["end"])
    if bad_range:
        params["end"] = params["start"] - 1
    if op != "recent":
        params["limit"] = PLAN["archive_limit"]
    return params


def suffix(op, q):
    from urllib.parse import urlencode
    return ROUTES[op] + ("?" + urlencode(q) if q else "")


class NoRedirect(url.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Budget:
    def __init__(self, ledger):
        self.ledger = ledger
        self.used = 0

    def charge(self, n=1):
        # Debit *before* I/O; killed processes and timeouts cannot restore budget.
        require(self.ledger.tell() + n <= min(10, PLAN["request_ceiling"]), "request_ceiling", "BLOCKED")
        self.ledger.write(b"1" * n)
        self.ledger.flush()
        os.fsync(self.ledger.fileno())
        self.used += n


def python_get(sdk, op, q, port, budget):
    base = BASE if port is None else f"http://127.0.0.1:{port}/v1"
    opener = url.build_opener(url.ProxyHandler({}), NoRedirect())
    info = {}
    raw = None

    def send(request, timeout):
        nonlocal raw
        require(not info and request.get_method() == "GET" and request.full_url == base + suffix(op, q),
                "python_request_outside_plan")
        info.update(method="GET", url=request.full_url, status=0)
        if port is None:
            budget.charge()
        start = time.monotonic_ns()
        try:
            with opener.open(request, timeout=timeout) as r:
                info["status"] = r.status
                for k in ("date", "etag", "last-modified", "x-history-clamped", "x-end-clamped"):
                    if k in r.headers:
                        info[k] = r.headers[k]
                raw = r.read(4194305)
                require(len(raw) <= 4194304, "oversize")
                return io.BytesIO(raw)
        except url.HTTPError as error:
            info["status"] = error.code
            raise
        finally:
            info["transport_us"] = (time.monotonic_ns() - start) // 1000

    client = sdk.Tickstream(None if port is None else "sk_test_loopback", rest_base=base,
                            timeout=10 if port is None else 0.35, retries=0)
    call = {"symbols": client.symbols, "quote": client.quote, "recent": client.ticks,
            "ticks": client.history.ticks, "book": client.history.book}[op]
    try:
        with patch.object(sdk, "urlopen", send):
            data = call(**q)
        return {"request": info, "data": data, "raw": raw}
    except sdk.TickstreamError as err:
        return {"request": info, "error": "api" if err.status else "transport", "code": err.code}
    except (TimeoutError, OSError, ValueError):
        return {"request": info, "error": "parse" if info.get("status") else "transport"}


def cpp_get(op, q, port, budget, replay=None):
    env = ENV.copy()
    mode = "replay" if replay is not None else str(port)
    if replay is None and port is None:
        mode = "live"
        env[KEY] = os.environ[KEY]
        budget.charge()
    args = [BIN, mode, op, q.get("symbol", ""), str(q.get("start", 0)),
            str(q.get("end", 0)), str(q.get("limit", 0)), suffix(op, q)]
    proc = subprocess.run(args, env=env, input=replay or b"", stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, timeout=15, check=True)
    return json.loads(proc.stdout)


def record(entry, client, response, op, q, port):
    req = response["request"]
    base = BASE if port is None else f"http://127.0.0.1:{port}/v1"
    require(req.get("url") == base + suffix(op, q) and req.get("method") == "GET", "wrong_request")
    code = req["status"]
    note = {"client": client, "method": "GET", "path": "/v1" + suffix(op, q), "status": code,
            "completed_utc": now(), "transport_us": req["transport_us"]}
    for name in ("date", "etag", "last-modified"):
        if name in req and re.fullmatch(r'[a-zA-Z0-9 ,:./"_+-]{1,96}', req[name]):
            note[name] = req[name]
    entry["requests"].append(note)
    if code >= 400:
        # Keep only recognized machine codes; never copy the vendor's error text.
        label = response.get("code")
        note["api_code"] = label if label in ("bad_range", "bad_symbol", "unsupported_symbol",
                "contract_not_addressable", "missing_symbol", "bad_start", "bad_end", "window_too_large",
                "data_plan_required", "account_suspended", "no_data",
                "unknown_symbol", "invalid_symbol", "invalid_range", "invalid_parameter", "bad_request",
                "plan_required", "unauthorized", "rate_limited", "history_busy") else "other"
    if code in (401, 403, 429):
        reason = {401: "unauthorized", 403: "forbidden", 429: "rate_limited"}[code]
        if code == 403 and str(response.get("code")).endswith("_required"):
            reason = "entitlement_required"
        raise Stop(reason, "BLOCKED")
    if code == 400:
        raise Stop(note["api_code"] if note["api_code"] != "other" else "invalid_request")
    require(code == 200, "http_failure" if code else "transport_failure")
    require("error" not in response, "decoder_failure")
    require(req.get("x-history-clamped", "").lower() not in ("true", "1") and
            not req.get("x-end-clamped"), "clamped_response", "BLOCKED")
    doc = decode(response["raw"])
    require(isinstance(doc, dict), "unexpected_root")
    if op == "quote":
        for key in ("ts", "price_ts", "quote_ts", "delay_secs", "delayed"):
            if type(doc.get(key)) in (int, bool):
                note[key] = doc[key]
        return doc
    rows = doc.get(rows_key(op))
    note["rows"] = len(rows) if isinstance(rows, list) else None
    if isinstance(rows, list) and op == "symbols":
        note["comex_si"] = [
            {"fixed_contract": fixed_symbol(r), "subscribed": r.get("subscribed") is True,
             "streaming": r.get("streaming") is True}
            for r in rows if isinstance(r, dict) and is_silver(r)]
    elif isinstance(rows, list):
        note["id_fields"] = [name for name in ("seq", "ord", "id", "order_id", "trade_id", "sequence")
                             if any(isinstance(row, dict) and name in row for row in rows)]
    if doc.get("order") in ("asc", "desc"):
        note["order"] = doc["order"]
    if isinstance(doc.get("window"), dict):
        note["window"] = {k: doc["window"][k] for k in ("start", "end")
                          if type(doc["window"].get(k)) is int}
    for field in ("snapshot_until", "start", "end", "count", "history_clamped", "truncated"):
        if field in doc and type(doc[field]) in (int, bool, type(None)):
            note[field] = doc[field]
    return doc


def is_silver(row):
    return row.get("exchange") == PLAN["exchange"] and row.get("symbol") == PLAN["root"]


def fixed_symbol(row):
    value = row.get("contract")
    if isinstance(value, str) and re.fullmatch(r"SI[FGHJKMNQUVXZ](?:[0-9]{1,2}|[0-9]{4})", value):
        return value
    return None


def silver(doc):
    choices = [r for r in doc["futures"] if is_silver(r)
               and r.get("subscribed") is True and fixed_symbol(r)]
    require(len(choices) == 1, "no_unique_fixed_COMEX_SI_contract", "BLOCKED")
    row = choices[0]
    since = row.get("contractSince")
    mapping = {"current_contract": row["contract"], "contract_since": None,
               "attribution": "unverified"}
    if since:
        require(isinstance(since, str) and re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(?:[.][0-9]{1,9})?(?:Z|[+-][0-9]{2}:[0-9]{2})", since),
            "invalid_contract_since")
        mapping["contract_since"] = since
        start = dt.datetime.fromtimestamp(PLAN["start"], dt.timezone.utc)
        instant = dt.datetime.fromisoformat(since)
        # fromisoformat truncates sub-microseconds. Never attribute a roll inside the window.
        fraction = re.search(r"[.]([0-9]+)", since)
        if instant < start or (instant == start and not (fraction and int(fraction[1]))):
            mapping["attribution"] = "mapped_at_window"
    return mapping


def pair(sdk, op, port, budget, entry):
    root = PLAN["root"]
    q = query(op)
    py = python_get(sdk, op, q, port, budget)
    doc = record(entry, "python", py, op, q, port)
    validate(op, doc, root, PLAN)

    def python_fields(row):
        # Project known binary64 fields, retain integer identifiers without rounding.
        return {k: v for k, v in row.items() if k not in ("price", "bid", "ask")} | project(op, row)

    entry["python_typed_diff"] = diffs([python_fields(r) for r in records(op, doc)],
                                      [python_fields(r) for r in records(op, py["data"])])
    require(not entry["python_typed_diff"], "python_decoder_changed_rows")
    replay = cpp_get(op, q, port, budget, py["raw"])
    require("error" not in replay and replay["raw"].encode() == py["raw"], "replay_decode_failed")
    check_typed(op, doc, replay, entry, "same_body")
    cpp = cpp_get(op, q, port, budget)
    other = record(entry, "cpp", cpp, op, q, port)
    validate(op, other, root, PLAN)
    check_typed(op, other, cpp, entry, "cpp_own_body")
    matches = service_diff(op, doc, other, entry)
    require(matches, "snapshot_changed" if op == "quote" else "service_responses_differ",
            "BLOCKED" if op == "quote" else "FAIL")
    if op in ("ticks", "recent"):
        entry["ticks_per_s"] = len(records(op, doc)) / (PLAN["end"] - PLAN["start"])
    if op == "symbols":
        mapping = silver(doc)
        require(mapping == silver(other), "mapping_changed", "BLOCKED")
        entry.update(mapping)
    if op == "quote":
        require(not doc.get("delayed") and not doc.get("delay_secs"), "delayed_quote", "BLOCKED")
    entry["status"] = "PASS"
    if op in ("recent", "ticks"):
        return [project(op, row) for row in records(op, doc)]


@contextlib.contextmanager
def local_http(payload, status=200, delay=0):
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            seen.append(self.path)
            if delay:
                time.sleep(delay)
            try:
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            yield server.server_port, seen
        finally:
            server.shutdown()
            thread.join()


def offline(sdk, output):
    fixtures = ROOT / "tests/fixtures"
    for op in ROUTES:
        item = output[op] = {"requests": [], "status": "FAIL"}
        name = "ticks" if op == "recent" else op
        filename = (fixtures if op == "symbols" else HERE) / (name + ".json")
        q = query(op)
        with local_http(filename.read_bytes()) as (port, seen):
            pair(sdk, op, port, None, item)
        if op == "symbols":
            require(item["current_contract"] == PLAN["offline_contract"], "fixture_contract_changed")
        require(seen == ["/v1" + suffix(op, q)] * 2, "wire_path_or_retries")
    controls = output["controls"] = {}
    for status, code in [(400, "bad_range"), (401, "unauthorized"), (403, "plan_required"),
                         (429, "rate_limited"), (503, "history_busy"), (200, "invalid_json"),
                         (0, "timeout")]:
        q = query("ticks", status == 400)
        body = b'{"ticks":' if status == 200 else json.dumps({"error": {"code": code}}).encode()
        results = []
        for lang in ("python", "cpp"):
            with local_http(body, status or 200, 0 if status else 0.55) as (port, seen):
                res = python_get(sdk, "ticks", q, port, None) if lang == "python" else cpp_get("ticks", q, port, None)
            require(seen == ["/v1" + suffix("ticks", q)], "negative_wire_path_or_retries")
            require(res["request"]["status"] == status and "error" in res, "negative_not_detected_" + code)
            if status >= 400:
                require(res.get("code") == code, "wrong_error_code")
            if status == 403 and lang == "cpp":
                require(res["gated"], "wrong_gate")
            if status in (401, 403, 429):
                try:
                    record({"requests": []}, lang, res, "ticks", q, port)
                except Stop as err:
                    reason = "entitlement_required" if status == 403 else code
                    require(err.status == "BLOCKED" and err.reason == reason, "wrong_stop")
                else:
                    raise Stop("missing_stop")
            if not status and lang == "cpp":
                require(res["error"] == "timeout", "wrong_timeout")
            results.append(status)
        controls[code] = {"status": "PASS", "http_py_cpp": results}

    original = json.loads((HERE / "ticks.json").read_text())
    for name, delta, reason in [
            ("empty", {"ticks": [], "count": 0}, "empty_window"),
            ("truncated", {"truncated": True}, "incomplete_or_unconfirmed_page"),
            ("clamped", {"history_clamped": True}, "incomplete_or_unconfirmed_page"),
            ("count", {"count": 4}, "count_mismatch"),
            ("wrong_month_key", {"symbol": "SIH7"}, "wrong_root"),
            ("end_boundary", {"ticks": original["ticks"][:-1] +
                              [dict(original["ticks"][-1], ts=PLAN["end"] * 1_000_000)]},
             "boundary_or_timestamp_unit")]:
        with local_http(json.dumps(original | delta).encode()) as (port, seen):
            q = query("ticks")
            py = python_get(sdk, "ticks", q, port, None)
            cpp = cpp_get("ticks", q, port, None)
        require(len(seen) == 2 and "error" not in py, "negative_transport")
        strict_reject = name in ("count", "wrong_month_key")
        if strict_reject:
            require(cpp.get("error") == "parse", "strict_page_not_rejected")
        else:
            require("error" not in cpp, "negative_transport")
        for res in ((py,) if strict_reject else (py, cpp)):
            try:
                validate("ticks", decode(res["raw"]), PLAN["root"], PLAN)
            except Stop as err:
                require(err.reason == reason, "wrong_rejection_" + name)
            else:
                raise Stop("false_pass_" + name)
        controls[name] = {"status": "PASS", "rejected_as": reason, "http_py_cpp": [200, 200]}

    changed = json.loads((HERE / "ticks.json").read_text())
    changed["ticks"][-1].update(price=32.135, seq=9007199254740996)
    evidence = {}
    require(not service_diff("ticks", original, changed, evidence) and
            evidence["service_diff"] == [{"index": 2, "fields": ["price", "seq"]}], "diff_incomplete")
    controls["last_row"] = {"status": "PASS", **evidence}

    for name, futures in [
            ("no_fixed_contract", [{"symbol": "SI", "contract": "SI", "exchange": "COMEX", "subscribed": True}]),
            ("ambiguous_contract", json.loads((fixtures / "symbols.json").read_bytes())["futures"] * 2)]:
        try:
            silver({"futures": futures})
        except Stop as err:
            require(err.status == "BLOCKED", "wrong_mapping_gate")
            controls[name] = {"status": "PASS", "rejected_as": err.reason}
        else:
            raise Stop("unsafe_contract_selection")

    with tempfile.TemporaryFile(dir=OUT) as ledger:
        ledger.write(b"1" * 8)
        budget = Budget(ledger)
        budget.charge(2)
        require(budget.used == 2, "incorrect_ws_budget")
        try:
            Budget(ledger).charge()
        except Stop as err:
            require(err.reason == "request_ceiling" and ledger.tell() == 10, "wrong_budget")
            controls["budget"] = {"status": "PASS", "rejected_attempt": 11}
        else:
            raise Stop("missing_budget_stop")


def run_live(sdk, report):
    checks = report["real"]
    key = os.environ.get(KEY, "")
    require(key, "credential_unavailable", "BLOCKED")
    # The official Python SDK would print a prefix on an unfamiliar key shape.
    require(key.startswith(("sk_live_", "sk_test_")) and key.isascii() and key.isprintable()
            and not any(c.isspace() for c in key), "credential_unavailable_or_format", "BLOCKED")
    with (OUT / "attempts-l1-si-20261220").open("ab") as ledger:
        budget = Budget(ledger)
        try:
            require(ledger.tell() + 2 * (len(LIVE_ROUTES) + 1) <= min(10, PLAN["request_ceiling"]),
                    "insufficient_remaining_budget", "BLOCKED")
            history = {}
            for op in LIVE_ROUTES:
                item = checks[op] = {"requests": [], "status": "FAIL"}
                try:
                    history[op] = pair(sdk, op, None, budget, item)
                except Stop as err:
                    item.update(status=err.status, reason=err.reason)
                    # A data mismatch on a valid 200 is local to this endpoint.
                    # Never continue on refusal, rate limit, transport error or a failed mapping.
                    if (op == "symbols" or not item["requests"] or
                            item["requests"][-1]["status"] != 200):
                        raise
            if "recent" in history and "ticks" in history:
                delta = diffs(history["recent"], history["ticks"])
                report["recent_vs_archive"] = {"status": "FAIL" if delta else "PASS", "diff": delta}
            # Reserve handshake and subscription separately even though both go in the URL.
            budget.charge(2)
            report["websocket"].update(status="FAIL", reason="probe_incomplete")
            ws = sunday.probe(WS_BIN, ENV | {KEY: key}, PLAN["root"])
            ws["completed_utc"] = now()
            report["websocket"] = ws
            require(ws["status"] == "PASS", "subscription_not_confirmed")
            require(not any(item["status"] == "FAIL" for item in checks.values())
                    and not report.get("recent_vs_archive", {}).get("diff"), "comparison_failed")
            require(all(item["status"] == "PASS" for item in checks.values()),
                    "incomplete_rest_comparison", "BLOCKED")
        finally:
            report["live_attempts"] = budget.used
            report["attempts_in_campaign"] = ledger.tell()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Run the authorized L1 SI campaign after offline checks")
    parser.add_argument("--sunday", action="store_true", help="Compatibility option; WS loopback now runs by default")
    args = parser.parse_args()
    os.environ.pop("SSLKEYLOGFILE", None)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    os.umask(0o077)
    OUT.mkdir(exist_ok=True)
    lock = (OUT / "run.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    report = {"started_utc": now(), "plan": PLAN, "live_attempts": 0,
              "real_scope": "REST pairs and WS control only; see websocket.data for live trades",
              "offline": {}, "real": {op: {"status": "NOT_TESTED"} for op in LIVE_ROUTES},
              "fixed_expiry": {"status": "BLOCKED", "reason": "contract_not_addressable"},
              "book": {"status": "NOT_TESTED", "reason": "outside_l1"},
              "websocket": {"status": "NOT_TESTED", "data": "LIVE_DATA_NOT_TESTED"}}
    stage = "offline"
    exit_code = 0
    try:
        sdk, report["versions"] = prepare(args.live)
        offline(sdk, report["offline"])
        report["offline"]["websocket"] = asyncio.run(sunday.loopback(WS_BIN, ENV, PLAN["root"]))
        report["offline_status"] = "PASS"
        stage = "real"
        if args.live:
            run_live(sdk, report)
            report["real_status"] = "PASS"
        else:
            report["real_status"] = "NOT_TESTED"
    except Stop as err:
        report[stage + "_status"] = err.status
        report["reason"] = err.reason
        exit_code = 2 if err.status == "BLOCKED" else 1
    except Exception as err:
        report[stage + "_status"] = "FAIL"
        report["reason"] = type(err).__name__   # never str(err): headers/body may be echoed
        exit_code = 1
    report["completed_utc"] = now()
    path = OUT / (("live-" if args.live else "offline-") + str(time.time_ns()) + ".json")
    text = json.dumps(report, indent=2)
    key = os.environ.get(KEY)
    if key and key in text:
        raise Stop("unsafe_output")
    path.write_text(text + "\n")
    print("offline:", report.get("offline_status"), "real:",
          report.get("real_status", "NOT_TESTED"),
          "live attempts:", report["live_attempts"], "reason:", report.get("reason", "-"))
    for op, item in report["real"].items():
        if item.get("requests"):
            print(op, item["status"], "transport ms:", [r["transport_us"] / 1000 for r in item["requests"]],
                  "ticks/s:", item.get("ticks_per_s", "-"))
    if args.live:
        ws = report["websocket"]
        print("WS:", ws["status"], ws.get("symbol", "-"), "tick:", ws["data"])
        if "received_per_s" in ws:
            print("ready ms:", ws["ready_us"] / 1000, "observed s:", ws["observed_us"] / 1e6,
                  "ticks:", ws["ticks_received"], "ticks/s:", ws["received_per_s"],
                  "fresh ticks/s:", ws.get("fresh_per_s", "-"))
            print("exchange age us:", ws["exchange_age_us"], "dispatch ns:", ws["dispatch_ns"])
    print(path.relative_to(ROOT))
    return exit_code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        print("BLOCKED: cannot start or safely write report")
        sys.exit(2)
