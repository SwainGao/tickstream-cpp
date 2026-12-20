"""One bounded SI comparison via a strictly verified jump host. No live requests by default."""
import argparse
import datetime as dt
import gzip
import http.client
import json
import os
from pathlib import Path
import re
import resource
import secrets
import shlex
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(HERE), str(HERE.parent / "hybrid")]
import peer
from peer import check
import run


def mapping(key):
    conn = http.client.HTTPSConnection("api.tick-stream.xyz", timeout=8)
    try:
        conn.request("GET", "/v1/symbols", headers={"Authorization": "Bearer " + key})
        response = conn.getresponse()
        check(response.status == 200, "symbols_http_" + str(response.status))
        doc = json.loads(response.read(2**20))
    finally:
        conn.close()
    rows = [r for r in doc["futures"] if r.get("exchange") == "COMEX" and r.get("symbol") == "SI"]
    check(len(rows) == 1 and rows[0].get("subscribed") is True, "entitlement_or_mapping")
    row = rows[0]
    check(re.fullmatch(r"SI[FGHJKMNQUVXZ](?:[0-9]{1,2}|[0-9]{4})", row["contract"]), "mapping")
    since = dt.datetime.fromisoformat(row["contractSince"])
    check(since <= run.now(), "future_mapping")
    return {"root": "SI", "contract": row["contract"], "since": since.isoformat(), "http": 200}


def target(args, build_id):
    opts = ["-T", "-oStrictHostKeyChecking=yes", "-oUpdateHostKeys=no", "-oBatchMode=yes",
            "-oForwardAgent=no", "-oClearAllForwardings=yes", "-oControlMaster=no", "-oControlPath=none",
            "-oConnectTimeout=10", "-oPermitLocalCommand=no", "-oLogLevel=ERROR", "-oSendEnv=-*"]
    for name in (args.jump, args.target, args.identity):
        check(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_-]*", name), "invalid_alias")
    route = shlex.join(["ssh", *opts, "-W", "%h:%p", args.jump])
    cmd = shlex.join(["timeout", "165s", "python3", "-I", "-B", "-c", (HERE/"peer.py").read_text(),
                      args.identity.lower().replace("-", ""), build_id])
    return subprocess.Popen(["ssh", *opts, "-o", "ProxyCommand=" + route, args.target, cmd],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            env={k: os.environ[k] for k in ("PATH", "HOME", "SSH_AUTH_SOCK") if k in os.environ})


def send(remote, data):
    remote.stdin.write(data)
    remote.stdin.flush()


def receive(remote, stage):
    raw = remote.stdout.readline(30_000_000)
    check(raw, "ssh_no_response")
    value = json.loads(raw)
    check(value["stage"] == stage, "peer_" + stage + "_failed")
    return value


def campaign(args, report):
    if args.live:
        start = run.now()
        check(run.regular_session(start), "outside_si_session")
        check(not (run.OUT / ("si-" + start.date().isoformat())).exists(), "already_reserved")
    binary = args.binary.resolve()
    note = subprocess.check_output(["readelf", "-n", binary], env=peer.CLEAN, text=True)
    build_id = re.search(r"Build ID: ([0-9a-f]+)", note)[1]
    initial = peer.self_test(binary)
    report.update(build_id=build_id, local_clock_us=initial)
    remote = target(args, build_id)
    try:
        buf = gzip.compress(binary.read_bytes(), compresslevel=3)
        send(remote, str(len(buf)).encode() + b"\n" + buf)
        ready = receive(remote, "ready")
        check(ready["identity"] and ready["build_id"] == build_id, "identity")
        check(peer.enough_cores(), "local_needs_two_cores")
        report.update(affinity="inherited", target_clock_us=ready["clock_us"], target_pair=ready["cores"], self_test="PASS")
        if not args.live:
            send(remote, b"STOP\n")
        else:
            check(ready["cores"], "target_needs_two_cores")
            import credentials
            key = credentials.load(True)
            peer.check_key(key)
            before_ns = time.time_ns()
            send(remote, b"ARM\n")
            t = receive(remote, "armed")["peer_ns"]
            # Only a causality cross-check. No symmetric-route assumption.
            low, high = t - time.time_ns(), t - before_ns
            report["clock_crosscheck_ns"] = [low, high]
            tolerance = (peer.clock() + ready["clock_us"] + 20000) * 1000
            check(low <= high and low <= tolerance and high >= -tolerance, "inconsistent_clocks")
            now = run.now()
            check(run.regular_session(now) and run.regular_session(now + dt.timedelta(minutes=3)),
                  "session_too_short")
            out = run.OUT / ("si-" + now.date().isoformat())
            out.mkdir(parents=True)
            report["folder"] = out.name
            report["units_reserved"] = 5
            report["mapping"] = mapping(key)
            check(run.now().date() == now.date(), "date_changed")
            salt = secrets.token_hex(32)
            report["start_utc"] = run.now().isoformat()
            send(remote, b"GO " + salt.encode() + b"\n")
            left = peer.capture(binary, key, salt, (), lambda: peer.pending(remote.stdout))
            if left["data"]["status"] == "FAIL" and left["data"]["reason"] != "peer_stopped":
                try:
                    send(remote, b"STOP\n")
                except BrokenPipeError:
                    pass
            del key, salt
            right = receive(remote, "result")
            for side, result in (("local", left), ("remote", right)):
                report[side] = {k: result["data"][k] for k in ("status", "reason")}
                with (out / (side + ".json")).open("x") as f:
                    json.dump(result["data"], f)
            rc = subprocess.run([sys.executable, "-I", "-B", HERE / "pair_analysis.py",
                                 out/"local.json", out/"remote.json", out,
                                 "--local-clock-bound-us", str(left["clock_us"]),
                                 "--remote-clock-bound-us", str(right["clock_us"])],
                                env=peer.CLEAN, timeout=15, stdout=subprocess.DEVNULL).returncode
            check(rc in (0, 1, 3), "analysis_error")
            report["analysis"] = json.loads((out/"summary.json").read_text())["status"]
    finally:
        try:
            remote.stdin.close()
            cleanup = receive(remote, "removed")
            report["removed"] = cleanup["removed"] and remote.wait(timeout=10) == 0
        finally:
            if remote.poll() is None:
                try:
                    remote.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    remote.kill()
                    remote.wait()
    check(report["removed"], "target_cleanup_unconfirmed")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    for opt in ("jump", "target", "identity"):
        p.add_argument("--" + opt, required=True)
    p.add_argument("--live", action="store_true")
    args = p.parse_args()
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    os.umask(0o077)
    report = dict(live=args.live, units_reserved=0, removed=False)
    try:
        campaign(args, report)
        report["status"] = report.get("analysis", "OFFLINE_PASS")
    except Exception as exc:
        report["status"] = "BLOCKED"
        report["reason"] = str(exc) if type(exc) is RuntimeError else type(exc).__name__
    if "folder" in report:
        with (run.OUT / report["folder"] / "campaign.json").open("x") as f:
            json.dump(report, f, indent=2)
    print(json.dumps(report))
    return 0 if report["status"] in ("PASS", "LIMITED", "OFFLINE_PASS") else 2


if __name__ == "__main__":
    sys.exit(main())
