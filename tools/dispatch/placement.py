"""Linux launch-time placement. Observe the host, never change host policy."""
import os
from pathlib import Path
import time


def choose(groups, delta):
    """Score physical cores including disallowed siblings, pin only allowed CPUs."""
    best = {}
    for cpu, siblings in groups.items():
        if not all(i in delta for i in siblings):
            continue
        cost = sum(run + wait for run, wait in map(delta.get, siblings))
        rank = (cost, sum(delta[cpu]), cpu)
        if siblings not in best or rank < best[siblings]:
            best[siblings] = rank
    ranked = sorted(best.values())
    return tuple(t[-1] for t in ranked[:2]) if len(ranked) >= 2 else None


def pool(groups, delta, window_ns):
    """Prefer migration over fixing two threads to transiently idle CPUs."""
    best = {}
    for cpu, siblings in groups.items():
        if cpu not in delta:
            continue
        used = sum(delta[cpu])
        if used * 100 > 3 * window_ns:
            continue
        best[siblings] = min(best.get(siblings, (used, cpu)), (used, cpu))
    return tuple(sorted(cpu for _, cpu in best.values())) if len(best) >= 3 else None


def lanes(groups, delta, switches, window_ns):
    """For busy loops avoid *frequent* wakeups, even when each task is small."""
    best = {}
    for cpu, siblings in groups.items():
        if cpu not in delta or sum(delta[cpu]) * 100 > 3 * window_ns:
            continue
        rank = (switches[cpu], sum(delta[cpu]), cpu)
        best[siblings] = min(rank, best.get(siblings, rank))
    ranked = sorted(best.values())
    return tuple(t[-1] for t in ranked[:2]) if len(ranked) >= 2 else None


def siblings(cpu):
    path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings")
    mask = int(path.read_text().replace(",", ""), 16)
    if not mask & (1 << cpu):
        raise ValueError("invalid topology")
    return tuple(i for i in range(mask.bit_length()) if mask & (1 << i))


def snapshot():
    out = {}
    with open("/proc/schedstat") as f:
        if f.readline().split() not in (["version", "15"], ["version", "16"], ["version", "17"]):
            raise ValueError("unknown scheduler statistics format")
        for line in f:
            if line.startswith("cpu"):
                fields = line.split()
                out[int(fields[0][3:])] = int(fields[7]), int(fields[8]), int(fields[9])
    return out


def observe(sender=None, seconds=0.64, *, flexible=False, low_wake=False):
    """Return an I/O and a worker CPU, or None to keep scheduling unrestricted."""
    try:
        skip = () if sender is None else siblings(sender)
        groups = {c: siblings(c) for c in os.sched_getaffinity(0) if c not in skip and c < 1024}
        start = time.monotonic_ns()
        a = snapshot()
        time.sleep(seconds)
        b = snapshot()
        delta = {c: (x - a[c][0], y - a[c][1]) for c, (x, y, z) in b.items()
                 if c in a and x >= a[c][0] and y >= a[c][1] and z >= a[c][2]}
        if not any(run for run, _ in delta.values()):
            return None
        if low_wake:
            switches = {c: b[c][2] - a[c][2] for c in delta}
            return lanes(groups, delta, switches, time.monotonic_ns() - start)
        if flexible:
            return pool(groups, delta, time.monotonic_ns() - start)
        return choose(groups, delta)
    except (OSError, ValueError, IndexError):
        return None


if __name__ == "__main__":
    pair = observe()
    if not pair:
        raise SystemExit("No usable physical pair; leave unpinned")
    print(*pair)
