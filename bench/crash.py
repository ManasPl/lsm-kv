"""Crash test (KNOWLEDGE.md section 10): kill the server with SIGKILL mid-write, many times;
every acknowledged write must survive.

  python -m bench.crash --rounds 30        # all three fsync modes; writes docs/crash-results.md

Each client writes keys c<client>:<seq> = v<seq> with seq rising, and remembers the highest
seq the server acknowledged. After every restart, all keys up to that seq must read back
with the right value. Writes in flight at the kill may or may not have survived; either is
correct, since they were never acknowledged.
"""

from __future__ import annotations

import argparse
import random
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from bench.client import Client

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start(data: str, port: int, mode: str, memtable_mb: float) -> tuple[subprocess.Popen, float]:
    t0 = time.perf_counter()
    proc = subprocess.Popen(
        [sys.executable, "-m", "lsmkv", "--dir", data, "--port", str(port), "--fsync", mode,
         "--memtable-mb", str(memtable_mb)],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )  # fmt: skip
    for line in proc.stdout:
        if line.startswith("ready"):
            return proc, time.perf_counter() - t0
    raise RuntimeError(f"server did not start: exit {proc.wait()}")


def verify(port: int, acked: dict[int, int]) -> int:
    c, checked = Client(port), 0
    for client, top in acked.items():
        for lo in range(1, top + 1, 500):
            seqs = range(lo, min(top, lo + 499) + 1)
            got = c.pipeline([("GET", f"c{client}:{s:08d}") for s in seqs])
            for s, v in zip(seqs, got, strict=True):
                if v != b"v%d" % s:
                    raise AssertionError(f"lost acknowledged write c{client}:{s}: got {v!r}")
            checked += len(seqs)
    c.close()
    return checked


def run(mode: str, rounds: int, clients: int = 8, memtable_mb: float = 0.05, seed: int = 0,
        min_s: float = 0.3, max_s: float = 1.2, log=print) -> dict:  # fmt: skip
    rng = random.Random(seed)
    data, port = tempfile.mkdtemp(prefix="lsmkv-crash-"), free_port()
    acked = dict.fromkeys(range(clients), 0)
    recover_s, checked_total = [], 0
    try:
        for r in range(rounds + 1):
            proc, ready = start(data, port, mode, memtable_mb)
            recover_s.append(ready)
            checked_total += verify(port, acked)
            if r == rounds:
                proc.send_signal(signal.SIGTERM)
                proc.wait(30)
                break

            def writer(c: int):
                try:
                    cl = Client(port)
                    seq = acked[c] + 1
                    while True:
                        if cl.call("SET", f"c{c}:{seq:08d}", f"v{seq}") == "OK":
                            acked[c] = seq
                        seq += 1
                except (ConnectionError, OSError, RuntimeError):
                    return

            threads = [threading.Thread(target=writer, args=(c,)) for c in range(clients)]
            for t in threads:
                t.start()
            time.sleep(rng.uniform(min_s, max_s))
            proc.kill()  # SIGKILL: no cleanup, no flush, nothing
            proc.wait()
            for t in threads:
                t.join(30)
            log(f"{mode}: round {r + 1}/{rounds} killed; {sum(acked.values())} writes acknowledged so far")
    finally:
        shutil.rmtree(data, ignore_errors=True)
    return {"mode": mode, "kills": rounds, "acked": sum(acked.values()), "checked": checked_total,
            "lost": 0, "recover_median_s": statistics.median(recover_s), "recover_max_s": max(recover_s)}  # fmt: skip


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=30)
    ap.add_argument("--modes", default="always,group,never")
    a = ap.parse_args()
    results = [run(m, a.rounds) for m in a.modes.split(",")]
    lines = [
        "# Crash test results",
        "",
        f"`python -m bench.crash --rounds {a.rounds}`: 8 clients writing, the server killed with SIGKILL at a random "
        "moment (0.3–1.2 s into each round), restarted, and every acknowledged write read back. 50 KB memtable, "
        "so kills also land during flushes and compactions.",
        "",
        "| fsync mode | Kills | Writes acknowledged | Reads checked after restarts | Acknowledged writes lost "
        "| Restart time (median / max) |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in results:
        lines.append(f"| {r['mode']} | {r['kills']} | {r['acked']:,} | {r['checked']:,} | **{r['lost']}** "
                     f"| {r['recover_median_s']:.2f} s / {r['recover_max_s']:.2f} s |")  # fmt: skip
    lines += ["", "`never` survives these kills too: a killed process's data is still in the OS page cache. "
              "Only a power failure or OS crash would show the difference, and this test can't cause one."]  # fmt: skip
    out = "\n".join(lines) + "\n"
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs" / "crash-results.md").write_text(out)
    print(out)


if __name__ == "__main__":
    main()
