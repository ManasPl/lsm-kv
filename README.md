# lsm-kv

A key-value store built from scratch in Python on a **log-structured merge tree (LSM tree)**. LevelDB, RocksDB, Cassandra and ScyllaDB are built on the same idea. It speaks a subset of the Redis protocol, so `redis-cli` and `redis-benchmark` work with it unchanged.

## Results

Measured on an Apple M5 MacBook. Full tables are in [docs/benchmarks.md](docs/benchmarks.md) and [docs/crash-results.md](docs/crash-results.md).

| | |
| --- | --- |
| Crash safety | **0 acknowledged writes lost** across 90 SIGKILLs: 1,168,678 acknowledged writes checked after restarts |
| Durable writes, 1 client | 268/s: one real sync (`F_FULLFSYNC`, ~3.8 ms) per write |
| Durable writes, 200 clients (group commit) | **26,455/s**, about 99 writes per sync |
| Writes without sync, 50 clients | 78,555/s (107,681/s pipelined) |
| Reads, 50 clients | 70,947/s (129,836/s pipelined) |
| Bloom filters, lookups of missing keys | 8 block reads per lookup → 0.07, and 8× faster; 0.83% false positives |
| Size-tiered compaction | Write amplification 3.36× (log included), space amplification 1.21× |

Building it turned up three problems worth knowing about:
1. On macOS, plain `fsync` doesn't make data durable.
2. A `write()` blocks while another thread syncs the same file, which at first held group commit to 2.7 writes per sync.
3. A thread hand-off per request capped the server at about 11,000 writes/s.

[KNOWLEDGE.md section 11](KNOWLEDGE.md#11-what-building-it-taught) explains each one and its fix. The learning notes for every concept are in [KNOWLEDGE.md](KNOWLEDGE.md).

## What it shows

- **Durability:**
  - Every write goes to a **write-ahead log** before it's acknowledged, with a CRC on each record. A half-written record at the end of the log, from a crash, is detected and cut off.
  - **Group commit:** many writers share one `fsync`. A flag makes every write wait for its own `fsync` instead.
- **A skip list memtable**, written by hand: the sorted in-memory structure LevelDB uses.
- **SSTables:** sorted, immutable files with 4 KB blocks, a sparse index, a **bloom filter** that lets reads skip files without the key, and checksums on every block.
- **Range scans:** `RANGE start end [LIMIT n]` returns keys in order, merged from every source. Redis's own `SCAN` is unordered and cursor-based, so ordered scans get their own command name.
- **Deletes** are tombstones that hide older values, and are removed for good during compaction once that's safe.
- **Size-tiered compaction:** 4 files of similar size are merged into one with a k-way merge.
- **A manifest** listing the live files, replaced in one atomic step, so a crash never leaves a half-updated set of files.
- **Tested by crashing it:** the server is killed with `SIGKILL` mid-write, again and again, and every acknowledged write must survive. A model test runs random operations against a plain `dict`.
- **Measured:** throughput under each `fsync` mode, bloom filter savings, and write amplification.

## Stack

Python 3.12 (standard library only), asyncio, pytest and Hypothesis, GitHub Actions. Benchmarks use `redis-benchmark`.

## Run it

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m lsmkv --dir data --port 6390        # --fsync always|group|never (default group)
redis-cli -p 6390 SET hello world
redis-cli -p 6390 GET hello
redis-cli -p 6390 RANGE a z LIMIT 10
redis-cli -p 6390 STATS
.venv/bin/pytest -q                                      # 26 tests, including SIGKILL crash tests
.venv/bin/python -m bench.crash --rounds 30              # writes docs/crash-results.md
.venv/bin/python -m bench.perf                           # needs redis-benchmark; writes docs/benchmarks.md
```

## Layout

| Path | What it does |
| --- | --- |
| `lsmkv/wal.py` | Write-ahead log: record format, torn-tail recovery, group commit |
| `lsmkv/skiplist.py` | The memtable's skip list |
| `lsmkv/bloom.py` | Bloom filter with double hashing |
| `lsmkv/sstable.py` | SSTable writer and reader: blocks, sparse index, checksums |
| `lsmkv/manifest.py` | Atomic manifest updates |
| `lsmkv/db.py` | Write and read paths, flush, size-tiered compaction |
| `lsmkv/server.py` | RESP server and the shared durability thread |
| `lsmkv/fs.py` | Durable sync (`F_FULLFSYNC` on macOS) |
| `bench/` | Crash test, benchmarks, a small RESP client |
