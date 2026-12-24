# lsm-kv

A key-value store built from scratch in Python on a **log-structured merge tree (LSM tree)**. LevelDB, RocksDB, Cassandra and ScyllaDB are built on the same idea. It speaks a subset of the Redis protocol, so `redis-cli` and `redis-benchmark` work with it unchanged.

> **Status:** design written; code in progress. The learning notes for every concept are in [KNOWLEDGE.md](KNOWLEDGE.md).

## What it shows

- **Durability:**
  - Every write goes to a **write-ahead log** before it's acknowledged, with a CRC on each record. A half-written record at the end of the log, from a crash, is detected and cut off.
  - **Group commit:** many writers share one `fsync`. A flag makes every write wait for its own `fsync` instead.
- **A skip list memtable**, written by hand: the sorted in-memory structure LevelDB uses.
- **SSTables:** sorted, immutable files with 4 KB blocks, a sparse index, a **bloom filter** that lets reads skip files without the key, and checksums on every block.
- **Deletes** are tombstones that hide older values, and are removed for good during compaction once that's safe.
- **Size-tiered compaction:** 4 files of similar size are merged into one with a k-way merge.
- **A manifest** listing the live files, replaced in one atomic step, so a crash never leaves a half-updated set of files.
- **Tested by crashing it:** the server is killed with `SIGKILL` mid-write, again and again, and every acknowledged write must survive. A model test runs random operations against a plain `dict`.
- **Measured:** throughput under each `fsync` mode, bloom filter savings, and write amplification.

## Stack

Python 3.12 (standard library only), asyncio, pytest and Hypothesis, GitHub Actions. Benchmarks use `redis-benchmark`.
