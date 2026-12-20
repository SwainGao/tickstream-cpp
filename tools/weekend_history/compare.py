"""Compare all rows in delivery order. Exceptions carry classifications, never bodies."""
import json
import math
import struct
from decimal import Decimal


class Stop(Exception):
    def __init__(self, reason, status="FAIL"):
        self.reason, self.status = reason, status


def require(ok, reason, status="FAIL"):
    if not ok:
        raise Stop(reason, status)


def decode(body):
    def unique(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), "duplicate_json_key")
        return obj
    return json.loads(body, parse_float=Decimal, object_pairs_hook=unique)


def bits(price):
    require(type(price) in (Decimal, float, int) and math.isfinite(price), "bad_price")
    return struct.unpack(">Q", struct.pack(">d", float(price)))[0]


def rows_key(op):
    return {"symbols": "futures", "ticks": "ticks", "recent": "ticks", "book": "book"}[op]


def records(op, doc):
    return [doc] if op == "quote" else doc[rows_key(op)]


def project(op, row):
    require(isinstance(row, dict), "non_object_row")
    if op == "quote":
        fields = {k: row[k] for k in ("symbol", "ts", "price_ts", "quote_ts", "delayed", "delay_secs")
                  if k in row}
        require(all(type(fields.get(k)) is int for k in ("ts", "price_ts", "quote_ts")),
                "missing_quote_timestamp")
        return fields | {k + "_bits": bits(row.get(k)) for k in ("price", "bid", "ask")}
    if op == "symbols":
        return {k: row.get(k) or "" for k in ("symbol", "exchange", "contract", "contractSince")} | {
            k: row.get(k, False) for k in ("subscribed", "streaming")}
    fields = ["ts", "size", "side"]
    if op == "book":
        fields += ["level", "flag"]
    require(all(k in row for k in fields + ["price"]), "missing_row_field")
    for name in fields:
        if name != "side":
            require(type(row[name]) is int, "non_integer_" + name)
    require(isinstance(row["side"], str), "missing_side")
    return {k: row[k] for k in fields} | {"price_bits": bits(row["price"])}


def diffs(left, right):
    # Include all changed row indices, with extension names redacted.
    known = {"type", "symbol", "contract", "price", "price_bits", "ts", "side", "size",
             "level", "flag", "id", "order_id", "seq", "ord", "exchange", "contractSince",
             "streaming", "subscribed", "trade_id", "sequence", "price_ts", "quote_ts",
             "bid_bits", "ask_bits", "bid", "ask", "delayed", "delay_secs"}
    result = []
    for i in range(max(len(left), len(right))):
        if i >= min(len(left), len(right)):
            fields = ["missing_row"]
        else:
            a, b = left[i], right[i]
            fields = sorted({k if k in known else "extension" for k in a.keys() | b.keys()
                             if k not in a or k not in b or type(a[k]) != type(b[k]) or a[k] != b[k]})
        if fields:
            result.append({"index": i, "fields": fields})
    return result


def check_typed(op, doc, typed, report, stage):
    rows = records(op, doc)
    changes = diffs([project(op, r) for r in rows], typed["rows"])
    report[stage] = {"rows": len(rows), "diff": changes}
    require(not changes, stage + "_row_mismatch")
    if op in ("symbols", "quote"):
        return
    expected = {"count": doc["count"], "truncated": doc["truncated"]}
    if op == "recent":
        expected["order"] = doc.get("order", "")
        win = doc.get("window", doc)
        if "start" in win:
            expected.update(start=win["start"], end=win["end"])
    else:
        expected.update(symbol=doc["symbol"], history_clamped=doc.get("history_clamped", False))
        if op == "ticks":
            expected.update(start=doc["start"], end=doc["end"], snapshot_until=doc.get("snapshot_until"))
    bad = [k for k, v in expected.items() if k not in typed or typed[k] != v or type(typed[k]) != type(v)]
    report[stage]["metadata_diff"] = bad
    require(not bad, stage + "_metadata_mismatch")


def validate(op, doc, root, plan):
    require(isinstance(doc, dict) and "error" not in doc, "invalid_envelope")
    if op == "quote":
        require(doc.get("symbol") == root, "wrong_root")
        project(op, doc)
        return
    rows = doc.get(rows_key(op))
    require(isinstance(rows, list), "missing_row_array")
    require(len(rows) > 0, "empty_window" if op != "symbols" else "empty_symbols", "BLOCKED")
    if op == "symbols":
        return
    require(type(doc.get("count")) is int and doc["count"] == len(rows), "count_mismatch")
    require(doc.get("truncated") is False and doc.get("history_clamped", False) is False
            and not any(doc.get(k) for k in ("next", "next_cursor", "has_more", "end_clamped")),
            "incomplete_or_unconfirmed_page", "BLOCKED")
    if op != "recent":
        require(len(rows) <= plan["archive_limit"], "limit_exceeded")
    # Recent pages may only identify the symbol in the verified request.
    require(doc.get("symbol", root if op == "recent" else None) == root, "wrong_root")
    win = doc.get("window", doc)
    require(isinstance(win, dict), "invalid_window_metadata")
    if op == "ticks":
        require("start" in doc and "end" in doc, "missing_archive_window")
        require(doc.get("snapshot_until") is None, "archive_snapshot_limited", "BLOCKED")
    for k in ("start", "end"):
        if k in win:
            require(type(win[k]) is int and win[k] == plan[k], "changed_window", "BLOCKED")
    order = doc.get("order", "asc")
    require(order in ("asc", "desc"), "unknown_order")
    last = None
    for r in rows:
        project(op, r)
        require(r.get("symbol", root) == root, "row_root_mismatch")
        if "type" in r:
            require(r["type"] == ("book" if op == "book" else "tick"), "unexpected_message_type")
        for k in ("seq", "ord", "id", "order_id", "trade_id", "sequence"):
            if k in r:
                require(type(r[k]) in (int, str), "imprecise_id")
        t = r["ts"]
        require(plan["start"] * 1_000_000 <= t < plan["end"] * 1_000_000,
                "boundary_or_timestamp_unit", "BLOCKED")
        if last is not None:
            require(t >= last if order == "asc" else t <= last, "unexpected_order")
        last = t


def service_diff(op, py, cpp, result):
    changes = diffs(records(op, py), records(op, cpp))
    result["service_diff"] = changes
    if op not in ("symbols", "quote"):
        fields = ("symbol", "contract", "count", "truncated", "order", "window", "start",
                  "end", "snapshot_until", "history_clamped", "has_more", "next_cursor")
        result["envelope_diff"] = [k for k in fields if (k in py) != (k in cpp) or py.get(k) != cpp.get(k)]
    return not changes and not result.get("envelope_diff")
