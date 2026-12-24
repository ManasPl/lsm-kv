"""Benchmarks (KNOWLEDGE.md section 10). Writes docs/benchmarks.md.

  python -m bench.perf

1. Server throughput with redis-benchmark, per fsync mode and number of clients.
2. GET throughput on a store with data spread over several SSTables.
3. What bloom filters save: lookups of missing keys with and without them (in-process).
4. Write and space amplification of size-tiered compaction (in-process).
"""

from __future__ import annotations

import csv
import io
import platform
import random
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

from bench.client import Client
from bench.crash import free_port, start
from lsmkv import DB, Options

ROOT = Path(__file__).resolve().parent.parent


def redis_benchmark(port: int, test: str, n: int, clients: int, keyspace: int, pipeline: int = 1) -> dict:
    out = subprocess.run(
        ["redis-benchmark", "-p", str(port), "-t", test, "-n", str(n), "-c", str(clients), "-r", str(keyspace),
         "-d", "100", "-P", str(pipeline), "--csv"],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    row = list(csv.DictReader(io.StringIO(out)))[-1]
    return {"rps": float(row["rps"]), "p50": float(row["p50_latency_ms"]), "p99": float(row["p99_latency_ms"])}


def server_writes() -> list[tuple]:
    rows = []
    cases = [
        ("never", 1, 1, 20_000), ("never", 50, 1, 100_000), ("never", 50, 16, 300_000),
        ("group", 1, 1, 500), ("group", 50, 1, 20_000), ("group", 200, 1, 40_000), ("group", 50, 16, 100_000),
        ("always", 1, 1, 500), ("always", 50, 1, 1_500),
    ]  # fmt: skip
    for mode, clients, pipeline, n in cases:
        data, port = tempfile.mkdtemp(), free_port()
        proc, _ = start(data, port, mode, 4)
        r = redis_benchmark(port, "set", n, clients, 1_000_000, pipeline)
        stats = Client(port).call("STATS").decode()
        fsyncs = int(stats.split('"fsyncs": ')[1].split(",")[0])
        rows.append((mode, clients, pipeline, r, n / max(fsyncs, 1) if mode != "never" else None))
        print(mode, clients, pipeline, r, flush=True)
        proc.send_signal(signal.SIGTERM)
        proc.wait(60)
        shutil.rmtree(data)
    return rows


def server_reads(keys: int = 200_000) -> tuple[dict, dict, dict]:
    data, port = tempfile.mkdtemp(), free_port()
    proc, _ = start(data, port, "never", 4)
    c = Client(port)
    value = b"x" * 100
    for lo in range(0, keys, 5000):  # redis-benchmark's key format: key:<12-digit number>
        c.pipeline([("SET", b"key:%012d" % i, value) for i in range(lo, lo + 5000)])
    time.sleep(2)  # let flushes and compactions settle
    info = c.call("STATS").decode()
    r1 = redis_benchmark(port, "get", 200_000, 50, keys)
    r16 = redis_benchmark(port, "get", 500_000, 50, keys, 16)
    c.close()
    proc.send_signal(signal.SIGTERM)
    proc.wait(60)
    shutil.rmtree(data)
    tables = info.split('"tables": ')[1].split(",")[0]
    return r1, r16, {"tables": tables}


def bloom_savings(tables: int = 8, per_table: int = 50_000, lookups: int = 50_000) -> list[tuple]:
    rows = []
    for bits in (10, 0):
        d = tempfile.mkdtemp()
        db = DB(d, Options(fsync="never", bloom_bits_per_key=bits, compaction_threshold=1000))
        for t in range(tables):  # interleaved keys: every table's key range covers every lookup
            for i in range(per_table):
                db.put(b"k%09d" % (i * tables + t), b"v" * 20, wait=False)
            db.flush()
        rng = random.Random(1)
        missing = [b"k%09d5" % rng.randrange(per_table * tables) for _ in range(lookups)]  # never written
        before = dict(db.stats)
        t0 = time.perf_counter()
        for k in missing:
            db.get(k)
        dt = time.perf_counter() - t0
        reads = db.stats["block_reads"] - before["block_reads"]
        fps = db.stats["bloom_false_positives"] - before["bloom_false_positives"]
        rows.append((bits, lookups / dt, reads / lookups, fps / (lookups * tables)))
        db.close()
        shutil.rmtree(d)
    return rows


def amplification(writes: int = 1_000_000, keyspace: int = 200_000) -> dict:
    d = tempfile.mkdtemp()
    db = DB(d, Options(fsync="never"))
    rng = random.Random(2)
    t0 = time.perf_counter()
    for _ in range(writes):
        db.put(b"key%08d" % rng.randrange(keyspace), b"v" * 100, wait=False)
    db.flush()
    db.wait_idle()
    dt = time.perf_counter() - t0
    info = db.info()
    live = sum(len(k) + len(v) for k, v in db.range(b"", None, limit=10**9))
    db.close()
    shutil.rmtree(d)
    user = info["bytes_user"]
    return {
        "writes": writes, "keyspace": keyspace, "seconds": dt, "user_mb": user / 1e6,
        "wal_mb": info["bytes_wal"] / 1e6, "flushed_mb": info["bytes_flushed"] / 1e6,
        "compacted_mb": info["bytes_compacted"] / 1e6, "flushes": info["flushes"],
        "compactions": info["compactions"], "tables": info["table_sizes"], "disk_mb": info["disk_bytes"] / 1e6,
        "live_mb": live / 1e6,
    }  # fmt: skip


def main() -> None:
    chip = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip()
    writes = server_writes()
    r1, r16, read_info = server_reads()
    bloom = bloom_savings()
    amp = amplification()

    L = [
        "# Benchmarks",
        "",
        f"`python -m bench.perf` on {chip or platform.machine()}, macOS {platform.mac_ver()[0]}, Python "
        f"{platform.python_version()}, the built-in SSD. Durable syncs use `F_FULLFSYNC` (~3.8 ms each here).",
        "",
        "## Writes over the network (`redis-benchmark -t set -d 100`)",
        "",
        "| fsync | Clients | Pipeline | Writes/s | p50 ms | p99 ms | Writes per sync |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for mode, c, p, r, per in writes:
        L.append(f"| {mode} | {c} | {p} | {r['rps']:,.0f} | {r['p50']:.2f} | {r['p99']:.2f} | "
                 f"{'—' if per is None else f'{per:.1f}'} |")  # fmt: skip
    L += [
        "",
        "- `always` is capped by one sync per write: about 260/s, however many clients there are.",
        "- `group` gives the same durability, but each sync covers every write that queued up during the previous "
        "one, so throughput grows with the number of clients.",
        "- `never` shows the cost of the store and server alone.",
        "",
        f"## Reads (`redis-benchmark -t get`, 200,000 keys of 100 bytes in {read_info['tables']} SSTables)",
        "",
        "| Clients | Pipeline | Reads/s | p50 ms | p99 ms |",
        "| ---: | ---: | ---: | ---: | ---: |",
        f"| 50 | 1 | {r1['rps']:,.0f} | {r1['p50']:.2f} | {r1['p99']:.2f} |",
        f"| 50 | 16 | {r16['rps']:,.0f} | {r16['p50']:.2f} | {r16['p99']:.2f} |",
        "",
        "## What bloom filters save",
        "",
        "8 SSTables of 50,000 keys each, with key ranges that overlap completely, so the min/max-key check "
        "can't rule a table out. 50,000 lookups of keys that don't exist (in-process):",
        "",
        "| Bloom filter | Lookups/s | Block reads per lookup | False-positive rate |",
        "| --- | ---: | ---: | ---: |",
    ]
    for bits, rate, reads, fp in bloom:
        L.append(f"| {'10 bits/key' if bits else 'off'} | {rate:,.0f} | {reads:.2f} | "
                 f"{f'{fp:.2%}' if bits else '—'} |")  # fmt: skip
    a = amp
    total = a["wal_mb"] + a["flushed_mb"] + a["compacted_mb"]
    L += [
        "",
        "## Write and space amplification (size-tiered compaction)",
        "",
        f"{a['writes']:,} writes of 100-byte values to {a['keyspace']:,} random keys (each key overwritten ~"
        f"{a['writes'] / a['keyspace']:.0f} times), 4 MB memtable, in-process with `fsync=never`: "
        f"{a['seconds']:.1f} s ({a['writes'] / a['seconds']:,.0f} writes/s, including every flush and compaction).",
        "",
        "| | MB |",
        "| --- | ---: |",
        f"| Written by the user (keys + values) | {a['user_mb']:.1f} |",
        f"| Written to the log | {a['wal_mb']:.1f} |",
        f"| Written by {a['flushes']} flushes | {a['flushed_mb']:.1f} |",
        f"| Written by {a['compactions']} compactions | {a['compacted_mb']:.1f} |",
        f"| **Write amplification** (log + flushes + compactions ÷ user) | **{total / a['user_mb']:.2f}×** |",
        f"| Write amplification of the SSTables alone (flushes + compactions ÷ user) | "
        f"{(a['flushed_mb'] + a['compacted_mb']) / a['user_mb']:.2f}× |",
        f"| Live data at the end | {a['live_mb']:.1f} |",
        f"| SSTables on disk at the end ({len(a['tables'])} tables) | {a['disk_mb']:.1f} |",
        f"| **Space amplification** (disk ÷ live data) | **{a['disk_mb'] / a['live_mb']:.2f}×** |",
    ]
    out = "\n".join(L) + "\n"
    (ROOT / "docs" / "benchmarks.md").write_text(out)
    print(out)


if __name__ == "__main__":
    main()
