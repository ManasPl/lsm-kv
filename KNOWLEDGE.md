# Knowledge guide: lsm-kv

Everything you need to explain this project in an interview, from first principles. Each section matches a part of the code.

---

## 1. Why an LSM tree?

A key-value store keeps `key → value` pairs and answers `GET`, `SET`, `DEL` and range scans.

The classic on-disk structure is the **B-tree** (PostgreSQL, MySQL InnoDB). It updates pages **in place**, so a single `SET` may rewrite a whole 8 KB page somewhere random on disk.

An **LSM tree** never updates in place:

1. A write is appended to a log and put in a sorted in-memory table (the **memtable**).
2. When the memtable is full, it's written out in one sequential pass as a sorted, **immutable** file (an **SSTable**, Sorted String Table).
3. In the background, SSTables are merged into bigger ones (**compaction**).

Writes are therefore always sequential, which is fast on any disk. The cost moves to reads, which may have to look in several places, and to compaction, which rewrites data more than once. Every design choice below is about managing those two costs.

---

## 2. The write-ahead log (WAL)

The memtable lives in memory and is lost in a crash. So every write is first appended to the **write-ahead log** file, and replayed from it on restart.

**Record format:**

```
[crc32: 4 bytes][length: 4 bytes][payload: op, key length, key, value length, value]
```

**Torn writes.** A crash can stop a write halfway, leaving a partial record at the end of the log. On replay, a record whose length runs past the end of the file, or whose CRC doesn't match, marks the end of the valid log. The tail is cut off. Nothing after a torn record can have been acknowledged, because acknowledgements only happen after the bytes are safely on disk.

**`write()` is not durable; `fsync()` is.** `write()` only copies bytes into the operating system's page cache. If the machine loses power, they're gone. `fsync()` waits until the disk has them. It costs about 0.1–10 ms depending on the disk, which is far more than the write itself.

**Three modes** (`--fsync`):

| Mode | When a write is acknowledged | Survives |
| --- | --- | --- |
| `always` | After its own `fsync` | Process crash and power loss |
| `group` (default) | After an `fsync` that includes it, shared with other writers | Process crash and power loss |
| `never` | After `write()` | Process crash only: the OS still has the bytes |

**Group commit.** With `always`, 100 clients writing at once need 100 `fsync`s, one after another. With group commit, writers add their records to an in-memory **log buffer** and then wait:

1. The first one to arrive becomes the **leader**.
2. It takes everything in the buffer, writes it to the file with one `write()`, and calls `fsync` once.
3. It wakes every writer whose records that covered.

Writes that arrive during the `fsync` go into the buffer and are covered by the next leader. No timer is involved: the batch is simply everything that queued up while the previous `fsync` was running. PostgreSQL (its WAL buffers) and LevelDB do the same thing. Measured here: 1 client gets 268 durable writes/s, and 200 clients get 26,455/s, with about 99 writes per `fsync`.

**`fsync` on macOS.** On Linux, `fsync()` makes the drive write its cache to stable storage. On macOS it doesn't, and only `fcntl(F_FULLFSYNC)` does. This store uses `F_FULLFSYNC` where it exists, as SQLite and PostgreSQL do on Macs. On this machine, plain `fsync` takes about 20 µs and `F_FULLFSYNC` about 3.8 ms: that difference is the real price of durability.

---

## 3. The memtable: a skip list

The memtable must stay **sorted**, because it's written out as a sorted file and scans read keys in order. A Python `dict` isn't sorted, and sorting on every flush wouldn't serve range scans in between.

A **skip list** is a sorted linked list with "express lanes":

```
level 2:  head ──────────────────► m ─────────────────────► nil
level 1:  head ──────► d ────────► m ──────► r ──────────► nil
level 0:  head ► b ──► d ► g ────► m ► p ──► r ► t ──────► nil
```

- Each node is on level 0. With probability ¼ it's also on level 1, with ¼ of those on level 2, and so on.
- **Search:** start at the top level, move right while the next key is smaller, then drop down a level. About log₄(n) levels, each with a few steps: O(log n) on average.
- **Insert:** search, remembering the last node visited on each level, then link the new node in at each of its levels.

It's used instead of a balanced tree (red-black, AVL) because it's much simpler: no rotations. It's also easy to read while another thread writes, which is why LevelDB uses one. Levels are random, so the O(log n) is expected rather than guaranteed. Getting a much worse result is extremely unlikely.

**Size.** The memtable counts the bytes of keys and values it holds. At 4 MB it's frozen (becomes **immutable**) and a new, empty one takes over, with a new WAL file. The frozen one is written to an SSTable in the background, and reads still check it until that's done.

---

## 4. SSTables

An SSTable is written once, from sorted data, and never changed:

```
┌───────────────┬───────────────┬─────┬───────────┬──────────────┬────────┐
│ data block 0  │ data block 1  │ ... │ index     │ bloom filter │ footer │
└───────────────┴───────────────┴─────┴───────────┴──────────────┴────────┘
```

- **Data blocks** are about 4 KB of sorted entries `(key, value)` or `(key, tombstone)`. Each block ends with a CRC32, so corruption is detected when the block is read.
- **The index is sparse:** one entry per block, holding the block's first key and its position. With 4 KB blocks and 100-byte entries, that's 1 index entry per ~40 keys, small enough to keep in memory.
- **The footer** has a fixed size and sits at the very end, so a reader can find it without knowing anything else. It says where the index and bloom filter start, and holds a "magic number" that identifies the file type.

**Reading a key from one SSTable:**

1. Ask the bloom filter (section 5). If it says "not here", stop: no disk read.
2. Binary-search the in-memory index for the last block whose first key ≤ the key.
3. Read that one block (one disk read), check its CRC, and scan it.

---

## 5. Bloom filters

Most SSTables don't contain a given key. Reading a block from each one just to find that out is wasted work. This matters most for keys that don't exist at all.

A **bloom filter** is a bit array of *m* bits plus *k* hash functions:

- **Add a key:** set the *k* bits at positions `h1(key) … hk(key)`.
- **Check a key:** if any of its *k* bits is 0, the key was **definitely never added**. If all are 1, it was **probably** added.

It never gives a false "no", so skipping a file on "no" is always safe. It can give a false "yes" (a **false positive**), which only costs one unnecessary block read.

With 10 bits per key and *k* = 7, the false-positive rate is about 1%. The formula is (1 − e^(−kn/m))^k. The best *k* is (m/n) × ln 2 ≈ 6.9.

**Getting *k* hashes from one.** Hash the key once to 128 bits and split it into *h1* and *h2*. Then use *gᵢ = h1 + i × h2*. This "double hashing" (Kirsch and Mitzenmacher, 2006) is as good as *k* independent hashes for a bloom filter.

---

## 6. Reads, deletes and scans

**Newest wins.** The same key can be in the memtable, the immutable memtable and several SSTables, with different values. A read checks them from newest to oldest and stops at the first one that has the key.

**Deletes are tombstones.** You can't delete a key from an immutable SSTable. Instead, `DEL` writes a **tombstone**: a marker meaning "this key is deleted". A read that reaches a tombstone first answers "not found", even if older files still hold a value.

**Range scans** (`RANGE start end`) merge sorted streams from every source with a heap (**k-way merge**). For each key, only the newest version counts, and tombstoned keys are skipped.

---

## 7. Compaction

Without compaction, SSTables pile up: every read checks more files, and old values and tombstones waste disk.

**Size-tiered compaction** (Cassandra's default; this project uses it):

- Look for a run of tables that are **adjacent in age**, each within 50% of the run's average size. They must be adjacent because "newest wins" comes from table order (section 11, lesson 5).
- When a group has 4 tables, merge them into 1 with a k-way merge, keeping only the newest version of each key.
- Freshly flushed tables are all about 4 MB, so they merge into one ~16 MB table. Four of those merge into ~64 MB, and so on.

**When can a tombstone be dropped?** Only when no **older** table outside the merge could still hold a value for that key. Otherwise, dropping the tombstone would bring the old value back to life. So tombstones are dropped only when the merge includes the oldest table. Otherwise they're kept and copied forward.

**The three amplifications.** Every storage engine trades these off:

| | Meaning | Size-tiered |
| --- | --- | --- |
| **Write amplification** | Bytes written to disk ÷ bytes the user wrote | Low: each byte is rewritten about once per tier |
| **Read amplification** | Files checked per read | Higher: up to 3 tables per tier (bloom filters skip most of them) |
| **Space amplification** | Disk used ÷ live data | Higher: old versions live until their tier merges, and a merge temporarily needs space for its output too |

**Leveled compaction** (LevelDB, RocksDB's default) keeps each level's tables non-overlapping. That gives lower read and space amplification but higher write amplification. Size-tiered was chosen here because it's simpler to explain and better for write-heavy loads.

---

## 8. The manifest

Which SSTables are live? The answer must survive crashes, including a crash in the middle of a compaction.

The **manifest** is a small JSON file listing the live tables. It's never edited in place:

1. Write the new list to `MANIFEST.tmp` and `fsync` it.
2. `rename()` it over `MANIFEST`. On POSIX, rename is **atomic**: anyone reading sees the old file or the new one, never a mix.
3. `fsync` the **directory**, so the rename itself is on disk.

**The order of a flush:** write the SSTable and `fsync` it → update the manifest → delete the old WAL. If the process crashes after step 1, the SSTable isn't in the manifest. It's an orphan, deleted at startup, and the old WAL is still there to replay.

**The order of a compaction:** write the merged table → update the manifest to swap the inputs for the output → delete the inputs. A crash at any point leaves either the old set or the new set live, never both or neither.

---

## 9. The network protocol: RESP

The server speaks a subset of **RESP**, the Redis protocol, so standard Redis tools can talk to it.

- A command is an array of byte strings: `*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n` means `SET k v`.
- Replies are: `+OK` for a simple string, `$5\r\nhello` for a bulk string, `$-1` for null, `:1` for an integer, and `-ERR ...` for an error.
- **Pipelining:** a client may send many commands before reading any reply. The server answers in order, and the replies to one batch of reads are sent with one socket write.

**How the server runs commands.** Everything runs on one asyncio event loop: parsing, executing and replying. That's fast because a write is only an append to the log buffer and the memtable, and a read usually finds its block in the operating system's page cache. Writes still need to be durable before they're acknowledged. So the connection hands its writes' positions in the log to a single **durability thread** and awaits. That thread waits for one group commit covering every connection's pending writes, then wakes all those connections at once.

The trade-offs:
- Anything that blocks pauses every connection: a cold disk read, a write stall, or `fsync=always`, which syncs every write by definition.
- A `GET` can see another client's write before that write is durable. The writer itself isn't told "OK" until it is.

Commands: `PING`, `GET`, `SET`, `DEL`, `RANGE start end [LIMIT n]` and `STATS`. Redis's own `SCAN` is cursor-based over an unordered keyspace. Sorted range scans are something an LSM tree can do that Redis's `SCAN` can't, so they get their own command name instead of changing what `SCAN` means.

---

## 10. Testing a storage engine

- **Model test.** Hypothesis generates random sequences of `SET`, `DEL`, `GET`, `RANGE`, flush, compaction and restart. It runs each one against the store and against a plain Python `dict`, and checks after every step that they agree. A tiny memtable makes flushes and compactions happen constantly.
- **Crash test.** Start the server in a separate process. Clients write and record every acknowledged write, then the server is killed with `SIGKILL` (no cleanup at all) at a random moment, many times. After each restart, every acknowledged write must be readable with the right value.
- **Torn-log test.** Cut the WAL off at every possible byte position. Recovery must succeed and keep exactly the complete records before the cut.

---

## 11. What building it taught

1. **On macOS, `fsync` doesn't make data durable.** See section 2. If I'd only tested on a Mac with plain `fsync`, the "durable" mode would have been fast and wrong.
2. **A `write()` blocks while `F_FULLFSYNC` runs on the same file.** At first, writers appended directly to the log file, while holding the store's lock. Group commit then averaged only **2.7 writes per sync**, even with 100 clients.
   - Measuring each part separately found the cause: a 139-byte `write()` took **3.3 ms** while another thread was syncing the same file. With plain `fsync` it took 7 µs.
   - So every writer was stuck in the kernel behind each sync, and almost nothing could join the next batch.
   - The fix is the in-memory log buffer described in section 2. With 128 threads, batches went from about 4 writes to **63 per sync**.
3. **Handing every request to a thread pool capped the server.** With no `fsync` at all, the server topped out around **11,000 writes/s** with 50 clients. Running commands on the event loop, with one durability thread (section 9), raised that to **78,555/s**. Durable group-commit writes went from about 700/s to **6,425/s** with 50 clients.
4. **asyncio's `Server.wait_closed()` waits for every client connection** (Python 3.12). One idle client kept the server from shutting down on SIGTERM. The server now closes open connections itself, and there's a test for it.
5. **Only adjacent tables can be merged.** Entries carry no sequence numbers, so "newest wins" comes entirely from the order of the tables. Merging a newer table with an older one while skipping a table between them would let old values beat newer ones. Size-tiered compaction here therefore picks runs of tables that are adjacent in age. Cassandra can merge any tables of similar size because every cell carries a timestamp.
6. **"No acknowledged write lost" needs a precise test.** Each client remembers only the highest write the server acknowledged. Writes in flight at the kill may or may not survive, and both outcomes are correct. Across 90 SIGKILLs (30 per `fsync` mode), 1,168,678 acknowledged writes were checked after restarts, and none was missing. `never` survives these kills too, because a killed process's data is still in the OS page cache. Only a power failure would show the difference, and a test can't cause one.

---

## 12. Glossary

| Term | Meaning |
| --- | --- |
| LSM tree | Log-structured merge tree: buffer writes in memory, write sorted immutable files, merge them in the background |
| WAL | Write-ahead log: every write is logged before it's acknowledged |
| fsync | Ask the OS to put a file's data on the disk itself |
| Group commit | One `fsync` shared by many writers |
| Memtable | The sorted in-memory table of recent writes |
| Skip list | A sorted linked list with randomly chosen express lanes; O(log n) expected |
| SSTable | Sorted String Table: an immutable sorted file of key-value pairs |
| Sparse index | One index entry per block, not per key |
| Bloom filter | A bit array that can say "definitely not here" or "probably here" |
| Tombstone | A marker recording that a key was deleted |
| Compaction | Merging SSTables into fewer, larger ones |
| Write / read / space amplification | Extra writes, extra lookups and extra disk caused by the design |
| Manifest | The file listing which SSTables are live |
| Log buffer | Records waiting in memory for the next group commit's single write and sync |
| F_FULLFSYNC | The macOS call that really makes a file durable (plain fsync doesn't) |
| RESP | The Redis serialization protocol |

---

## 13. Interview questions to practise

1. Why are writes fast in an LSM tree and slower in a B-tree?
2. What exactly does `fsync` guarantee that `write` doesn't? What is group commit?
3. How do you detect a torn write at the end of a log?
4. How does a skip list search work? Why use one instead of a red-black tree?
5. What is in an SSTable, and how is one key found with a single disk read?
6. How does a bloom filter work? Can it give a false negative? How do you choose *k*?
7. Why are deletes tombstones? When is it safe to drop one?
8. Compare size-tiered and leveled compaction using the three amplifications.
9. How do you swap a set of files atomically so a crash never leaves a mix?
10. How would you test that a storage engine never loses an acknowledged write?
11. Group commit isn't batching, even with many writers. What would you measure, and in what order?
12. Why can't size-tiered compaction here merge any 4 tables of similar size, the way Cassandra can?
