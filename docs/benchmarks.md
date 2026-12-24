# Benchmarks

`python -m bench.perf` on Apple M5, macOS 26.5.1, Python 3.12.16, the built-in SSD. Durable syncs use `F_FULLFSYNC` (~3.8 ms each here).

## Writes over the network (`redis-benchmark -t set -d 100`)

| fsync | Clients | Pipeline | Writes/s | p50 ms | p99 ms | Writes per sync |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| never | 1 | 1 | 22,989 | 0.04 | 0.07 | — |
| never | 50 | 1 | 78,555 | 0.56 | 1.33 | — |
| never | 50 | 16 | 107,681 | 4.75 | 65.22 | — |
| group | 1 | 1 | 268 | 3.96 | 5.03 | 1.0 |
| group | 50 | 1 | 6,425 | 7.91 | 8.55 | 25.0 |
| group | 200 | 1 | 26,455 | 7.73 | 9.86 | 99.3 |
| group | 50 | 16 | 96,432 | 7.92 | 24.00 | 395.3 |
| always | 1 | 1 | 265 | 3.97 | 4.91 | 1.0 |
| always | 50 | 1 | 271 | 190.08 | 212.09 | 1.0 |

- `always` is capped by one sync per write: about 260/s, however many clients there are.
- `group` gives the same durability, but each sync covers every write that queued up during the previous one, so throughput grows with the number of clients.
- `never` shows the cost of the store and server alone.

## Reads (`redis-benchmark -t get`, 200,000 keys of 100 bytes in 2 SSTables)

| Clients | Pipeline | Reads/s | p50 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: |
| 50 | 1 | 70,947 | 0.69 | 1.19 |
| 50 | 16 | 129,836 | 5.99 | 9.94 |

## What bloom filters save

8 SSTables of 50,000 keys each, with key ranges that overlap completely, so the min/max-key check can't rule a table out. 50,000 lookups of keys that don't exist (in-process):

| Bloom filter | Lookups/s | Block reads per lookup | False-positive rate |
| --- | ---: | ---: | ---: |
| 10 bits/key | 99,435 | 0.07 | 0.83% |
| off | 12,570 | 8.00 | — |

## Write and space amplification (size-tiered compaction)

1,000,000 writes of 100-byte values to 200,000 random keys (each key overwritten ~5 times), 4 MB memtable, in-process with `fsync=never`: 7.9 s (126,685 writes/s, including every flush and compaction).

| | MB |
| --- | ---: |
| Written by the user (keys + values) | 111.0 |
| Written to the log | 128.0 |
| Written by 29 flushes | 112.1 |
| Written by 9 compactions | 133.2 |
| **Write amplification** (log + flushes + compactions ÷ user) | **3.36×** |
| Write amplification of the SSTables alone (flushes + compactions ÷ user) | 2.21× |
| Live data at the end | 22.0 |
| SSTables on disk at the end (2 tables) | 26.7 |
| **Space amplification** (disk ÷ live data) | **1.21×** |
