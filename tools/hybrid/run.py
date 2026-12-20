#!/usr/bin/env python3
"""Offline by default. One authorized SI L1 campaign: WS plus at most five quotes."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import credentials

ROOT = HERE.parents[1]
OUT = ROOT / "build-hybrid-smoke"
BINARY = ROOT / "build/ts_hybrid_smoke"
KEY = "TICKSTREAM_API_KEY"
ENV = {k: os.environ[k] for k in ("PATH", "LANG", "LC_ALL") if k in os.environ}


def run(*cmd, api_key=None):
    child = ENV.copy()
    if api_key is not None:
        child[KEY] = api_key
    return subprocess.run(cmd, env=child, cwd=ROOT, text=True, capture_output=True,
                          timeout=50 if api_key is not None else 60, check=api_key is None)


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Use the single SI allocation after loopback")
    parser.add_argument("--store-key", action="store_true", help="Save a replacement in Secret Service, no API call")
    parser.add_argument("--keyring", action="store_true", help="For --live, use Secret Service instead of the environment")
    args = parser.parse_args()
    if (args.keyring and not args.live) or (args.store_key and args.live):
        parser.error("Use --store-key alone, or --live [--keyring]")
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    os.umask(0o077)
    if args.store_key:
        if not credentials.store():
            print("BLOCKED: secure interactive terminal and unlocked Secret Service required")
            return 2
        print("Saved to desktop Secret Service. No API calls.")
        return 0
    OUT.mkdir(exist_ok=True)
    if args.live and (OUT / "reserved-si-7").exists():
        print("BLOCKED: SI campaign already reserved; do not rerun")
        return 2
    if not BINARY.is_file() or "no work to do" not in run(
            "ninja", "-C", "build", "-n", "ts_hybrid_smoke").stdout:
        print("BLOCKED: build ts_hybrid_smoke first")
        return 2
    build_id = re.search(r"Build ID: (\w+)", run("readelf", "-n", BINARY).stdout)[1]
    controls = json.loads(run(sys.executable, "-I", "-B", HERE / "loopback.py", BINARY).stdout)
    if controls.get("status") != "PASS":
        print("FAIL: offline control")
        return 1
    report = {"build_id": build_id, "cpp_base": run("git", "rev-parse", "HEAD").stdout.strip(),
              "offline": controls, "live": {"status": "NOT_TESTED"}}
    print("Offline PASS:", len(controls["scenarios"]), "scenarios")
    path = OUT / "offline.json"
    rc = 0
    if args.live:
        api_key = credentials.load(args.keyring)
        if not api_key:
            print("BLOCKED: selected credential not set")
            return 2
        # The executable atomically reserves all seven units before any network I/O.
        started = now()
        proc = run(BINARY, "--live", api_key=api_key)
        if proc.returncode not in (0, 1, 3):
            print("BLOCKED: campaign unavailable or consumer error; do not repeat")
            return 2
        state = json.loads(proc.stdout)
        rc = proc.returncode
        report["live"] = dict(state, symbol="SI", started_utc=started, completed_utc=now(),
                              ws_path="/v1?symbols=SI", rest_path="/v1/quote?symbol=SI",
                              quote_interval_ms=1000, max_age_ms=3000, reserved_units=7,
                              units_including_ws=2 + state["quote_attempts"])
        path = OUT / "live.json"
    text = json.dumps(report, indent=2)
    if args.live and api_key in text:
        return 2
    with path.open("x" if args.live else "w") as out:
        out.write(text + "\n")
    print("Hybrid:", report["live"]["status"], path.relative_to(ROOT))
    return rc


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        print("BLOCKED: build, loopback, or report failed; check reservation before retrying")
        sys.exit(2)
