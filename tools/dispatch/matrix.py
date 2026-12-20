"""Compare local WSS delivery paths using one installed SDK, never a vendor API."""
import argparse
from contextlib import contextmanager
import csv
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile

# Balanced order: each pinned combination runs once in each position per cycle.
ORDERS = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))
CLEAN = {"PATH": os.defpath, "LANG": "C"}


def verify_cores(cores):
    if cores is None:
        return (-1, -1, -1)
    topology = Path("/sys/devices/system/cpu")
    if not set(cores) <= os.sched_getaffinity(0):
        raise ValueError("CPU not allowed in current process affinity")
    groups = {(topology / f"cpu{i}/topology/thread_siblings_list").read_text().strip() for i in cores}
    if len(groups) != 3:
        raise ValueError("pick three distinct physical cores")
    return tuple(cores)


def measure(binary, directory, cores, mode, burst, count, *, trace=False):
    busy, queue = divmod(mode, 2)
    sender, io, worker = cores
    params = [busy, queue, count, burst, sender, io, worker if queue else -1]
    if trace:
        params.append("--trace")
    result = subprocess.run([binary, *map(str, params)], cwd=directory, env=CLEAN, text=True,
                            stdout=subprocess.PIPE, timeout=30, check=True)
    data = {name: int(value) for name, value in
            (entry.split("=") for entry in result.stdout.strip().split(","))}
    if data["count"] != count or data["duration_ns"] <= 0:
        raise ValueError("incomplete result")
    for metric in ("strategy", "frame", "dispatch", "handoff"):
        keys = ["p50", "p95"] + (["p99"] if count >= 1000 else []) + (["p999"] if count >= 10000 else [])
        timings = [data[f"{metric}_{key}_ns"] for key in keys + ["max"]]
        if timings != sorted(timings) or timings[0] < 0:
            raise ValueError("invalid distribution")
    if not queue and (data["handoff_max_ns"] or data["worker_cpu_ns"]):
        raise ValueError("direct mode recorded an extra hop")
    return dict(profile="burst" if burst else "light", busy=busy, queue=queue,
                sender_cpu=sender, io_cpu=io, worker_cpu=params[6], **data)


@contextmanager
def certificate():
    with tempfile.TemporaryDirectory() as directory:
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-keyout", "server.key", "-out", "server.crt"],
                       env=CLEAN, cwd=directory, capture_output=True, check=True, timeout=15)
        yield directory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--cpus", type=int, nargs=3, metavar=("SENDER", "IO", "WORKER"))
    parser.add_argument("--smoke", action="store_true", help="short correctness check only")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    cores = verify_cores(args.cpus)
    rows = []
    with certificate() as directory:
        for r, order in enumerate(ORDERS[:1] if args.smoke else ORDERS):
            for burst in (0, 1):
                cases = [(cores, mode) for mode in order]
                if args.cpus:
                    # Standard, unpinned I/O control in addition to the matched 2x2.
                    cases.insert(0 if r % 2 == 0 else len(cases), ((cores[0], -1, -1), 0))
                for placement, mode in cases:
                    row = measure(args.binary.resolve(), directory, placement, mode, burst,
                                  256 if args.smoke else 12000)
                    rows.append(dict(trial=r + 1, **row))
    if args.output:
        with args.output.open("x", newline="") as out:
            writer = csv.DictWriter(out, rows[0].keys(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    print(f"PASS: {len(rows)} runs; {sum(r['count'] for r in rows)} measured trades")
    if not args.smoke:
        print("profile busy queue io_cpu strategy_p50_us p99_us p99.9_us max_us cpu_pct")
        groups = {}
        for r in rows:
            key = (r["profile"], r["busy"], r["queue"], r["io_cpu"])
            groups.setdefault(key, []).append(r)
        for key, runs in sorted(groups.items()):
            times = [median(r[f"strategy_{p}_ns"] for r in runs) for p in ("p50", "p99", "p999")]
            times.append(max(r["strategy_max_ns"] for r in runs))
            pct = median((r["worker_cpu_ns"] + r["io_cpu_ns"]) * 100 / r["duration_ns"] for r in runs)
            print(*key, *(f"{v / 1000:.3f}" for v in times), f"{pct:.2f}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"FAIL: {exc}")
