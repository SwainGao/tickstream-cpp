"""Same probe on either Linux host. Only the target reads its protected reference."""
import ctypes
import gzip
import json
import os
from pathlib import Path
import re
import resource
import select
import socket
import stat
import subprocess
import sys
import tempfile
import time

CLEAN = {"PATH": os.defpath, "LANG": "C"}


def check(ok, name):
    if not ok:
        raise RuntimeError(name)


def clock():
    # glibc x86_64 ntptimeval: timeval, maxerror (us), esterror (us), reserved.
    buf = (ctypes.c_long * 12)()
    state = ctypes.CDLL(None).ntp_gettime(ctypes.byref(buf))
    check(ctypes.sizeof(ctypes.c_long) == 8 and state == 0 and buf[2] > 0, "clock_unsynced")
    return int(buf[2])


def target_reference():
    folder = Path.home() / ".config/tickstream-cpp"
    directory = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(directory)
        check(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700, "config_mode")
        fd = os.open("TICKSTREAM_API_KEY", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=directory)
    finally:
        os.close(directory)
    with os.fdopen(fd, "rb") as f:
        meta = os.fstat(fd)
        check(meta.st_uid == os.geteuid() and meta.st_mode == (stat.S_IFREG | 0o600)
              and meta.st_nlink == 1 and 0 < meta.st_size <= 512, "key_mode")
        return f.read(513).removesuffix(b"\n").decode("ascii")


def check_key(key):
    check(key and re.fullmatch(r"[a-zA-Z0-9_.-]{1,512}", key), "credential_unavailable")


def enough_cores():
    # Two distinct physical CPUs available to this process, not a reservation.
    groups = {Path(f"/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list").read_text()
              for c in os.sched_getaffinity(0)}
    return len(groups) >= 2


def self_test(binary):
    result = subprocess.run([binary, "--self-test"], capture_output=True, env=CLEAN,
                            check=True, timeout=5)
    check(json.loads(result.stdout) == {"status": "PASS", "reason": "self_test"}, "self_test")
    return clock()


def pending(pipe):
    return bool(select.select([pipe], [], [], 0)[0])


def capture(binary, key, salt, cores, cancel):
    check_key(key)
    check(re.fullmatch("[a-f0-9]{64}", salt), "invalid_salt")
    bound = clock()
    before = time.monotonic()
    launched = time.time_ns()
    with subprocess.Popen([binary, "--live", *map(str, cores)], stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          env=dict(CLEAN, TICKSTREAM_API_KEY=key, TICKSTREAM_PAIR_SALT=salt)) as child:
        try:
            while True:
                try:
                    out, _ = child.communicate(timeout=1)
                    break
                except subprocess.TimeoutExpired:
                    check(time.monotonic() - before < 105, "probe_timeout")
                    bound = max(bound, clock())
                    # The other end cannot complete a valid 90 s window this early.
                    if time.monotonic() - before < 89 and cancel():
                        return dict(data={"status": "FAIL", "reason": "peer_stopped"}, clock_us=bound)

        finally:
            if child.poll() is None:
                child.kill()
    check(child.returncode in (0, 1, 3) and key.encode() not in out and salt.encode() not in out,
          "probe_error")
    data = json.loads(out)
    if data.get("confirmed"):
        data["spawn_to_confirm_ns"] = data["start_utc_ns"] - launched
    return dict(data=data, clock_us=max(bound, clock()) + 1000)


def emit(**kwargs):
    print(json.dumps(kwargs, separators=(",", ":")), flush=True)


def remote():
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    expected, build_id = sys.argv[1:3]
    check(socket.gethostname().split(".")[0].lower().replace("-", "") == expected, "wrong_host")
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="si-pair-") as d:
        os.chdir(d)
        n = int(sys.stdin.buffer.readline(16))
        check(0 < n < 8000000, "length")
        data = gzip.decompress(sys.stdin.buffer.read(n))
        check(data.startswith(b"\x7fELF") and b"GNU\x00" + bytes.fromhex(build_id) in data, "binary")
        with open("pair", "xb") as f:
            f.write(data)
        os.chmod("pair", 0o700)
        initial = self_test("./pair")
        cores = enough_cores()
        emit(stage="ready", identity=True, clock_us=initial, cores=bool(cores), build_id=build_id)
        msg = sys.stdin.buffer.readline(128)
        if msg == b"ARM\n":
            key = target_reference()
            check_key(key)
            emit(stage="armed", peer_ns=time.time_ns())
            msg = sys.stdin.buffer.readline(128)
            if msg.startswith(b"GO "):
                salt = msg[3:].strip().decode("ascii")
                result = capture("./pair", key, salt, (), lambda: pending(sys.stdin))
                emit(stage="result", **result)
                del key, salt
        os.chdir("/")
    emit(stage="removed", removed=not os.path.exists(d))


if __name__ == "__main__":
    try:
        remote()
    except Exception as exc:
        emit(stage="blocked", reason=str(exc) if type(exc) is RuntimeError else type(exc).__name__)
        sys.exit(2)
