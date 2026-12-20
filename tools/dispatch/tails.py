"""Reproduce CPU interference on synthetic WSS only. No privileges or persistent changes."""
import argparse
import csv
import itertools
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import matrix
import placement


def compete(cpu, start, seconds):
    # Ordinary priority. Bounded ~4.4% duty per competitor. No catch-up storms.
    if not (cpu in os.sched_getaffinity(0) and 0 < seconds <= 11 and abs(time.monotonic() - start) < 1):
        raise ValueError("invalid pressure bounds")
    os.sched_setaffinity(0, {cpu})
    end = start + seconds
    while time.monotonic() < end:
        time.sleep(max(0, start - time.monotonic()))
        until = time.monotonic() + .00282
        while time.monotonic() < until:
            pass
        start += .0637
        if start < time.monotonic():
            raise ValueError("pressure source missed a period")


def trial(args, d, index, mode, pressure):
    sender, io, worker = args.cpus
    if index % 2:
        io, worker = worker, io
    jobs = []
    try:
        start = time.monotonic() + .06
        if pressure:
            for j, core in enumerate((io, worker)):
                jobs.append(subprocess.Popen([sys.executable, "-I", "-B", __file__, "load",
                                              str(core), str(start + j * .00273),
                                              str(args.samples / 10000 + 1)], env=matrix.CLEAN))
        time.sleep(.1)
        mask = None
        if mode == "lane":
            pair = placement.observe(sender, low_wake=True)
            cores = matrix.verify_cores((sender, *pair)) if pair else (sender, -1, -1)
        elif mode == "pool":
            mask = placement.observe(sender, flexible=True)
            cores = (sender, -1, -1)
        elif mode == "observe":
            pair = placement.observe(sender)
            if not pair:
                raise ValueError("no usable core pair")
            cores = matrix.verify_cores((sender, *pair))
        else:
            time.sleep(.64)
            cores = (sender, io, worker) if mode == "fixed" else (sender, -1, -1)
        allowed = os.sched_getaffinity(0)
        try:
            if mask:
                os.sched_setaffinity(0, mask)
            row = matrix.measure(args.binary.resolve(), d, cores, 3, 1, args.samples, trace=args.trace)
        finally:
            if mask:
                os.sched_setaffinity(0, allowed)
        row["pool_size"] = len(mask or ())
        for job in jobs:
            if job.wait(timeout=3):
                raise ValueError("competitor failed")
        return dict(trial=index + 1, mode=mode, pressure=int(pressure), **row)
    finally:
        for job in jobs:
            if job.poll() is None:
                job.terminate()
                job.wait()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("--cpus", nargs=3, type=int, required=True, metavar=("SENDER", "IO", "WORKER"))
    p.add_argument("--pressure", action="store_true", help="inject staggered CPU contention")
    choice = p.add_mutually_exclusive_group()
    choice.add_argument("--lane", action="store_true", help="prefer rarely scheduled lanes")
    choice.add_argument("--pool", action="store_true", help="test a filtered pool instead of two fixed idle cores")
    p.add_argument("--trace", action="store_true", help="diagnostic thread clocks (perturbs timings)")
    p.add_argument("--samples", type=int, metavar="N", default=20000)
    p.add_argument("--rounds", type=int, choices=range(1, 25), default=6)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    if not 1000 <= args.samples <= 100000:
        p.error("expected 1,000–100,000 samples")
    matrix.verify_cores(args.cpus)
    orders = list(itertools.permutations(("fixed", "free", "lane" if args.lane else "pool" if args.pool else "observe")))
    with matrix.certificate() as d, args.output.open("x", newline="") as file:
        writer = None
        for i in range(args.rounds):
            for mode in orders[i % len(orders)]:
                row = trial(args, d, i, mode, args.pressure)
                if writer is None:
                    writer = csv.DictWriter(file, row.keys(), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
                file.flush()
                print(i + 1, mode, ">=1ms", row["slow_1ms"], "max ns", row["strategy_max_ns"],
                      flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "load":
        compete(int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]))
    else:
        main()
