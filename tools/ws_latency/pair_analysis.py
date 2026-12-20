"""Offline SI comparison. A unique fingerprint is a candidate, not a trade ID."""
import argparse
from collections import Counter
import csv
import json
import os
from pathlib import Path
import re
import sys


LIVE = "wss://stream.tick-stream.xyz/v1?symbols=SI"
HEX = re.compile("[0-9a-f]{64}")
SIDES = ("local", "remote")
STAGES = ("recv", "dispatch", "consume")
METRICS = ("age_us", "dispatch_ns", "consume_ns")
FIELDS = (["local_seq", "remote_seq"]
          + [f"{side}_{metric}" for side in SIDES for metric in METRICS]
          + [f"{stage}_{field}" for stage in STAGES for field in ("delta_ns", "first")])


class Rejected(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise Rejected(reason)


def integer(record, key):
    value = record[key]
    require(type(value) is int and value >= 0, "invalid_counter_or_time")
    return value


def source_us(tick):
    return tick["recv_utc_ns"] // 1000 - tick["age_us"]


def validate(data):
    if data["status"] == "FAIL" and data["reason"] in (
            "non_realtime", "delayed_source", "stale_source", "future_source", "disconnected",
            "provider_gap", "queue_rejected", "connection_limit", "connect_failed",
            "subscription_rejected", "confirmation_timeout", "feed_state_change", "tick_limit"):
        raise Rejected(data["reason"])
    require(data["status"] in ("PASS", "NO_DATA"), "capture_failed")
    require(data["welcome"] is True and data["confirmed"] is True, "unconfirmed")
    require(data["realtime"] is True and data["delayed"] is False and data["stale"] is False,
            "not_realtime")
    require(data["disconnected"] is False and data["gap_detected"] is False, "capture_gap")
    for key in ("reported_dropped", "dropped_full", "dropped_oversize"):
        require(integer(data, key) == 0, key)
    require(data["symbol"] == "SI" and data["source"] in (LIVE, "loopback"), "wrong_feed")
    require(HEX.fullmatch(data["pair_key_id"]), "invalid_run")
    start, end = integer(data, "start_utc_ns"), integer(data, "end_utc_ns")
    require(0 < start < end, "invalid_window")
    ticks = data["ticks"]
    require(isinstance(ticks, list) and integer(data, "tick_count") == len(ticks), "invalid_count")
    expected = ("PASS", "window_complete") if ticks else ("NO_DATA", "no_ticks")
    require((data["status"], data["reason"]) == expected, "incomplete_window")
    prev_recv, prev_source, regressions = start, 0, 0
    for i, tick in enumerate(ticks):
        require(integer(tick, "seq") == i and HEX.fullmatch(tick["id"]), "invalid_sequence_or_id")
        recv = integer(tick, "recv_utc_ns")
        require(prev_recv <= recv < end, "invalid_receive_time")
        require(integer(tick, "dispatch_ns") <= integer(tick, "consume_ns"), "invalid_stages")
        require(integer(tick, "age_us") < 3_000_000 and source_us(tick) > 0, "invalid_age")
        regressions += source_us(tick) < prev_source
        prev_recv, prev_source = recv, source_us(tick)
    require(regressions == integer(data, "source_out_of_order"), "invalid_order_count")
    require(integer(data, "clock_step_ns") <= 1_000_000, "clock_step")
    return integer(data, "clock_error_ns") + data["clock_step_ns"]


def distribution(values):
    values = sorted(values)
    if not values:
        return None
    result = {"min": values[0], "max": values[-1]}
    # Nearest rank; at least ten observations in the upper tail.
    for label, permille in (("p50", 500), ("p95", 950), ("p99", 990), ("p99_9", 999)):
        if len(values) * (1000 - permille) >= 10_000:
            result[label] = values[(len(values) * permille + 999) // 1000 - 1]
    return result


def arrival(tick, stage):
    return tick["recv_utc_ns"] + (0 if stage == "recv" else tick[stage + "_ns"])


def pair(left, right, bound):
    require(source_us(left) == source_us(right), "inconsistent_source_time")
    row = {"local_seq": left["seq"], "remote_seq": right["seq"]}
    for side, tick in zip(SIDES, (left, right)):
        for metric in METRICS:
            row[f"{side}_{metric}"] = tick[metric]
    for stage in STAGES:
        delta = arrival(right, stage) - arrival(left, stage)
        first = "unknown"
        if bound is not None:
            first = "local" if delta > bound else "remote" if delta < -bound else "unresolved"
        row[stage + "_delta_ns"] = delta
        row[stage + "_first"] = first
    return row


def analyze(local, remote, local_bound_us=None, remote_bound_us=None):
    captures = (local, remote)
    bounds = (local_bound_us, remote_bound_us)
    error = 0
    for side, capture, bound in zip(SIDES, captures, bounds):
        try:
            error += validate(capture)
            require(bound is None or (type(bound) is int and bound >= 0), "invalid_clock_bound")
            if bound is not None:
                error += bound * 1000
        except Rejected as exc:
            raise Rejected(f"{side}_{exc}") from None

    require(local["source"] == remote["source"], "different_feed")
    require(local["pair_key_id"] == remote["pair_key_id"], "different_run")
    start = max(data["start_utc_ns"] for data in captures)
    end = min(data["end_utc_ns"] for data in captures)
    require(end > start, "no_overlap")
    bound = None if None in bounds else error
    issues = ["unverified_clock"] if bound is None else []
    summary = dict(symbol="SI", source=local["source"], overlap_ns=end - start,
                   match="unique_fingerprint_only_no_trade_id_or_feed_sequence",
                   contract="SI_root_no_per_tick_month", delta="remote_minus_local",
                   delta_bound_ns=bound, issues=issues)

    # Count before clipping: a duplicate just outside the overlap still disqualifies the ID.
    ambiguous = set()
    for data in captures:
        counts = Counter(t["id"] for t in data["ticks"])
        ambiguous.update(key for key, n in counts.items() if n > 1)
    eligible = []
    for side, data, other, utc_bound in zip(SIDES, captures, reversed(captures), bounds):
        # Each receive must fall inside the other session even under relative clock error.
        low = max(start, other["start_utc_ns"] + error)
        high = min(end, other["end_utc_ns"] - error)
        require(low < high, "clock_uncertainty_exceeds_overlap")
        inside = [t for t in data["ticks"] if low <= t["recv_utc_ns"] < high]
        unique = {t["id"]: t for t in inside if t["id"] not in ambiguous}
        eligible.append(unique)
        total = data["tick_count"]
        outside = total - len(inside)
        summary[side] = dict(total=total, outside=outside, outside_fraction=outside / total if total else None,
                             in_window=len(inside), ambiguous=len(inside) - len(unique),
                             source_timestamp_repeats=total - len({source_us(t) for t in data["ticks"]}),
                             source_out_of_order=data["source_out_of_order"],
                             clock_bound_us=utc_bound, clock_error_ns=data["clock_error_ns"],
                             clock_step_ns=data["clock_step_ns"])
    left, right = eligible
    rows = [pair(tick, right[key], bound) for key, tick in left.items() if key in right]
    summary["paired"] = len(rows)
    summary["pair_order_regressions"] = sum(a["remote_seq"] > b["remote_seq"]
                                            for a, b in zip(rows, rows[1:]))
    if summary["pair_order_regressions"]:
        issues.append("pair_order_regressions")
    for side, unique in zip(SIDES, eligible):
        stats = summary[side]
        stats["unmatched"] = len(unique) - len(rows)
        for name in ("source_out_of_order", "ambiguous", "unmatched"):
            if stats[name]:
                issues.append(f"{side}_{name}")
        stats["paired"] = {key: distribution(r[f"{side}_{key}"] for r in rows) for key in METRICS}
    for stage in STAGES:
        votes = Counter(r[stage + "_first"] for r in rows)
        summary[stage] = dict(delta_ns=distribution(r[stage + "_delta_ns"] for r in rows),
                              first={s: votes[s] for s in ("local", "remote", "unresolved", "unknown")})
    if not rows:
        issues.append("no_ticks" if any(not c["ticks"] for c in captures) else "no_unique_pairs")
    summary["status"] = "NO_DATA" if not rows else "LIMITED" if issues else "PASS"
    return summary, rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("local", "remote", "output_dir"):
        parser.add_argument(key, type=Path)
    for side in SIDES:
        parser.add_argument(f"--{side}-clock-bound-us", type=int,
                            help="UTC error upper bound over the whole capture, in microseconds")
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        require(not args.local.samefile(args.remote), "same_capture")
        report, rows = analyze(json.loads(args.local.read_bytes()), json.loads(args.remote.read_bytes()),
                               args.local_clock_bound_us, args.remote_clock_bound_us)
    except Rejected as exc:
        report, rows = {"status": "FAIL", "reason": str(exc)}, []
    except (OSError, ValueError, TypeError, KeyError):
        report, rows = {"status": "FAIL", "reason": "invalid_input"}, []
    output = json.dumps(report, indent=2)
    try:
        args.output_dir.mkdir(parents=True, exist_ok=True)
        summary = args.output_dir / "summary.json"
        if summary.exists():
            raise FileExistsError
        with (args.output_dir / "pairs.csv").open("x", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        with summary.open("x") as stream:
            stream.write(output + "\n")
    except OSError:
        print("Cannot create new output files", file=sys.stderr)
        return 2
    print(output)
    return {"FAIL": 1, "NO_DATA": 3}.get(report["status"], 0)


if __name__ == "__main__":
    sys.exit(main())
