"""Offline by default. One explicit SI WS probe per UTC date, no REST or retry."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
OUT = ROOT / "build-ws-latency"
BINARY = OUT / "consumer/ts_ws_latency"


def regular_session(utc):
    """CME SI weekly schedule; check exchange holidays separately."""
    local = utc.astimezone(ZoneInfo("America/Chicago"))
    day = local.weekday()
    return (day <= 4 and local.hour < 16) or ((day <= 3 or day == 6) and local.hour >= 17)


def now():
    return dt.datetime.now(dt.timezone.utc)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="one SI connection after offline checks")
    parser.add_argument("--keyring", action="store_true", help="use Secret Service instead of the environment")
    args = parser.parse_args()
    if args.keyring and not args.live:
        parser.error("--keyring requires --live")
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    os.umask(0o077)
    if args.live:
        current = now()
        if not regular_session(current):
            print("BLOCKED: outside regular SI hours; no connection attempted")
            return 2
        reservation = OUT / ("si-" + current.date().isoformat())
        if reservation.exists():
            print("BLOCKED: already reserved")
            return 2
    clean = {"LANG": "C", "PATH": os.defpath}
    subprocess.run([sys.executable, "-I", "-B", HERE / "loopback.py", BINARY],
                   env=clean, timeout=100, check=True)
    if not args.live:
        return 0

    sys.path.insert(0, str(HERE.parent / "hybrid"))
    import credentials
    key = credentials.load(args.keyring)
    if not key or not key.isascii() or not all(
            c.isalnum() or c in "_-." for c in key):
        print("BLOCKED: invalid or missing credential")
        return 2
    start = now()
    if not regular_session(start) or start.date() != current.date():
        print("BLOCKED: closed or UTC date changed")
        return 2
    reservation.mkdir()
    proc = subprocess.run([BINARY, "--live"], cwd=ROOT, capture_output=True, timeout=45,
                          env={**clean, "TICKSTREAM_API_KEY": key})
    state = json.loads(proc.stdout)
    if key.encode() in proc.stdout or proc.stderr or proc.returncode not in (0, 1, 3):
        print("BLOCKED: consumer error; allocation retained")
        return 2
    state.update(symbol="SI", started_utc=start.isoformat(), finished_utc=now().isoformat(),
                 endpoint="wss://stream.tick-stream.xyz/v1", reserved_units=2)
    report = json.dumps(state, indent=2)
    with (reservation / "summary.json").open("x") as out:
        out.write(report + "\n")
    print(report)
    return proc.returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        sys.exit("BLOCKED: check build, loopback, clock and reservation before retrying")
