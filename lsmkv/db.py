"""The store: write path, read path, flush and compaction (KNOWLEDGE.md sections 1-8).

Files in the data directory:
  wal-<id>.log      write-ahead logs (the active one, plus one being flushed)
  sst-<id>.sst      SSTables
  MANIFEST          the live SSTables, oldest first
"""

from __future__ import annotations

import heapq
import logging
import os
import re
import threading
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from lsmkv import manifest
from lsmkv import wal as wallib
from lsmkv.fs import sync_dir
from lsmkv.skiplist import MISSING, SkipList
from lsmkv.sstable import Table, write_table

log = logging.getLogger("lsmkv")
FSYNC_MODES = ("always", "group", "never")
_WAL_RE = re.compile(r"^wal-(\d+)\.log$")
_SST_RE = re.compile(r"^sst-(\d+)\.sst$")


@dataclass
class Options:
    memtable_bytes: int = 4 * 1024 * 1024
    block_bytes: int = 4096
    bloom_bits_per_key: int = 10  # 0 turns bloom filters off (to measure what they save)
    fsync: str = "group"  # always | group | never (section 2)
    compaction_threshold: int = 4  # merge when this many similar-size tables are adjacent
    tier_ratio: float = 0.5  # "similar" = within ±50% of the tier's average size


def _tag(items: Iterable[tuple[bytes, bytes | None]], rank: int) -> Iterator[tuple[bytes, int, bytes | None]]:
    for k, v in items:
        yield k, rank, v


def merge_newest_first(sources: list[Iterable[tuple[bytes, bytes | None]]]) -> Iterator[tuple[bytes, bytes | None]]:
    """k-way merge of sorted sources, given newest first: each key once, with its newest value
    (None = tombstone). The heap orders by (key, rank), so for equal keys the newest comes first."""
    last = None
    for k, _, v in heapq.merge(*(_tag(s, rank) for rank, s in enumerate(sources))):
        if k != last:
            last = k
            yield k, v


class DB:
    def __init__(self, path: str, options: Options | None = None):
        self.dir = path
        self.o = options or Options()
        if self.o.fsync not in FSYNC_MODES:
            raise ValueError(f"fsync must be one of {FSYNC_MODES}")
        os.makedirs(path, exist_ok=True)
        self.stats: dict[str, int] = dict.fromkeys(
            ["puts", "deletes", "gets", "ranges", "flushes", "compactions", "tombstones_dropped", "write_stalls",
             "bytes_user", "bytes_wal", "bytes_flushed", "bytes_compacted", "block_reads", "bloom_skips",
             "bloom_false_positives", "wal_records_recovered"], 0)  # fmt: skip
        self._fsyncs_done = 0

        metas, self._next_table_id, self._flushed_wal = manifest.load(path)
        live = {m.file for m in metas}
        for name in os.listdir(path):  # leftovers from a crash: never listed, so never live
            if (_SST_RE.match(name) and name not in live) or name == manifest.NAME + ".tmp":
                os.remove(os.path.join(path, name))
        self._tables = [Table(os.path.join(path, m.file), m, self.stats) for m in metas]  # oldest first

        # Replay every log not yet flushed into a table, oldest first.
        self._mem, self._mem_bytes = SkipList(), 0
        wal_ids = sorted(int(m.group(1)) for n in os.listdir(path) if (m := _WAL_RE.match(n)))
        for wid in wal_ids:
            p = self._wal_path(wid)
            if wid <= self._flushed_wal:
                os.remove(p)
                continue
            for key, value in wallib.recover(p):
                self._mem.put(key, value)
                self._mem_bytes += len(key) + len(value or b"") + 9
                self.stats["wal_records_recovered"] += 1
        self._wal_id = max([self._flushed_wal, *wal_ids]) + 1
        self._wal = wallib.WAL(self._wal_path(self._wal_id), self._wal_id, self.o.fsync)
        sync_dir(path)  # make the new log's directory entry durable

        self._imm: SkipList | None = None  # frozen memtable being flushed
        self._imm_wal: wallib.WAL | None = None
        self._cv = threading.Condition()
        self._closing = False
        self._busy = False
        self._error: BaseException | None = None
        self._bg = threading.Thread(target=self._background, name="lsmkv-background", daemon=True)
        self._bg.start()

    def _wal_path(self, wid: int) -> str:
        return os.path.join(self.dir, f"wal-{wid:06d}.log")

    # ---- writes ----------------------------------------------------------------------------

    def put(self, key: bytes, value: bytes, wait: bool = True):
        if not isinstance(value, bytes | bytearray):
            raise TypeError("value must be bytes")
        return self._write(key, bytes(value), wait)

    def delete(self, key: bytes, wait: bool = True):
        return self._write(key, None, wait)

    def wait(self, token) -> None:
        """Block until a write made with wait=False is durable (group commit)."""
        wal, end = token
        wal.wait_durable(end)

    def _write(self, key: bytes, value: bytes | None, wait: bool):
        if not isinstance(key, bytes | bytearray) or not key:
            raise TypeError("key must be non-empty bytes")
        key = bytes(key)
        record = wallib.encode(key, value)
        with self._cv:
            self._check()
            self._make_room()
            w = self._wal
            end = w.append(record)  # log first, then memtable: nothing is in memory that isn't logged
            self._mem.put(key, value)
            self._mem_bytes += len(key) + len(value or b"") + 9
            self.stats["puts" if value is not None else "deletes"] += 1
            self.stats["bytes_user"] += len(key) + len(value or b"")
            self.stats["bytes_wal"] += len(record)
        token = (w, end)
        if wait:
            w.wait_durable(end)
        return token

    def _make_room(self) -> None:
        """Called under the lock. A full memtable is frozen and a new one started. If the
        previous frozen one is still being flushed, writers wait: a 'write stall', the
        backpressure that stops memory growing without bound."""
        if self._mem_bytes < self.o.memtable_bytes:
            return
        if self._imm is not None:
            self.stats["write_stalls"] += 1
            while self._imm is not None:
                self._check()
                self._cv.wait()
        self._rotate()

    def _rotate(self) -> None:
        self._imm, self._imm_wal = self._mem, self._wal
        self._mem, self._mem_bytes = SkipList(), 0
        self._wal_id += 1
        self._wal = wallib.WAL(self._wal_path(self._wal_id), self._wal_id, self.o.fsync)
        sync_dir(self.dir)
        self._cv.notify_all()

    def _check(self) -> None:
        if self._error is not None:
            raise RuntimeError("background flush/compaction failed") from self._error
        if self._closing:
            raise RuntimeError("database is closed")

    # ---- reads -----------------------------------------------------------------------------

    def get(self, key: bytes) -> bytes | None:
        """Newest wins: memtable, then the frozen memtable, then tables newest first (section 6)."""
        with self._cv:
            self.stats["gets"] += 1
            v = self._mem.get(key)
            if v is MISSING and self._imm is not None:
                v = self._imm.get(key)
            tables = self._tables
        if v is MISSING:
            for t in reversed(tables):
                v = t.get(key)
                if v is not MISSING:
                    break
        return None if v is MISSING else v

    def range(self, start: bytes = b"", end: bytes | None = None, limit: int = 1000) -> list[tuple[bytes, bytes]]:
        """Live pairs with start <= key < end (end None = no upper bound), in key order."""

        def bounded(items):
            for kv in items:
                if end is not None and kv[0] >= end:
                    return
                yield kv

        with self._cv:
            self.stats["ranges"] += 1
            # Memtables are copied under the lock (at most a few MB); tables are read after.
            sources: list = [list(bounded(self._mem.items(start)))]
            if self._imm is not None:
                sources.append(list(bounded(self._imm.items(start))))
            tables = self._tables
        sources += [bounded(t.items(start)) for t in reversed(tables)]
        out = []
        for k, v in merge_newest_first(sources):
            if v is not None:
                out.append((k, v))
                if len(out) >= limit:
                    break
        return out

    # ---- background: flush and compaction ----------------------------------------------------

    def _background(self) -> None:
        while True:
            with self._cv:
                while True:
                    if self._imm is not None:
                        job: tuple = ("flush",)
                        break
                    run = self._pick_compaction()
                    if run is not None:
                        job = ("compact", *run)
                        break
                    if self._closing:
                        return
                    self._cv.wait()
                self._busy = True
            try:
                if job[0] == "flush":
                    self._flush()
                else:
                    self._compact(job[1], job[2])
            except BaseException as e:  # noqa: BLE001 - surfaced to every caller by _check()
                log.exception("background %s failed", job[0])
                with self._cv:
                    self._error = e
                    self._busy = False
                    self._cv.notify_all()
                return
            with self._cv:
                self._busy = False
                self._cv.notify_all()

    def _new_table_path(self) -> tuple[int, str]:
        tid = self._next_table_id  # only the background thread allocates table ids
        self._next_table_id += 1
        return tid, os.path.join(self.dir, f"sst-{tid:06d}.sst")

    def _flush(self) -> None:
        """Frozen memtable → SSTable. Order (section 8): write + fsync the table, commit the
        manifest, then delete the log. A crash before the commit leaves an orphan table
        (deleted at startup) and the log is replayed."""
        imm, imm_wal = self._imm, self._imm_wal
        tid, path = self._new_table_path()
        meta = write_table(path, tid, imm.items(), self.o.block_bytes, self.o.bloom_bits_per_key)
        new = self._tables + ([Table(path, meta, self.stats)] if meta else [])
        manifest.commit(self.dir, [t.meta for t in new], self._next_table_id, imm_wal.id)
        with self._cv:
            self._tables = new
            self._imm = self._imm_wal = None
            self._flushed_wal = imm_wal.id
            self.stats["flushes"] += 1
            self.stats["bytes_flushed"] += meta.size if meta else 0
            self._fsyncs_done += imm_wal.fsyncs
            self._cv.notify_all()
        imm_wal.retire()

    def _pick_compaction(self) -> tuple[int, int] | None:
        """Size-tiered (section 7): a run of adjacent tables, each within ±tier_ratio of the
        run's average size, at least compaction_threshold long. Only *adjacent* tables (in age
        order) may be merged: 'newest wins' comes from table order, so the merged table must
        take the place of its inputs without jumping over another table."""
        ts, r = self._tables, self.o.tier_ratio
        for i in range(len(ts)):
            run = [ts[i].meta.size]
            for t in ts[i + 1 :]:
                avg = sum(run) / len(run)
                if (1 - r) * avg <= t.meta.size <= (1 + r) * avg:
                    run.append(t.meta.size)
                else:
                    break
            if len(run) >= self.o.compaction_threshold:
                return i, i + len(run)
        return None

    def _compact(self, i: int, j: int) -> None:
        inputs = self._tables[i:j]
        bottom = i == 0  # no older table exists, so a tombstone has nothing left to hide

        def entries():
            for k, v in merge_newest_first([t.items() for t in reversed(inputs)]):
                if v is None and bottom:
                    self.stats["tombstones_dropped"] += 1
                    continue
                yield k, v

        tid, path = self._new_table_path()
        meta = write_table(path, tid, entries(), self.o.block_bytes, self.o.bloom_bits_per_key)
        new = self._tables[:i] + ([Table(path, meta, self.stats)] if meta else []) + self._tables[j:]
        manifest.commit(self.dir, [t.meta for t in new], self._next_table_id, self._flushed_wal)
        with self._cv:
            self._tables = new
            self.stats["compactions"] += 1
            self.stats["bytes_compacted"] += meta.size if meta else 0
        for t in inputs:
            os.remove(t.path)  # open readers keep working: the descriptor outlives the name

    # ---- control ---------------------------------------------------------------------------

    def flush(self) -> None:
        """Write the current memtable to an SSTable now and wait for it."""
        with self._cv:
            self._check()
            if self._mem.count:
                while self._imm is not None:
                    self._cv.wait()
                self._rotate()
            while self._imm is not None:
                self._check()
                self._cv.wait()

    def wait_idle(self) -> None:
        """Wait until no flush or compaction is pending."""
        with self._cv:
            while self._imm is not None or self._busy or self._pick_compaction() is not None:
                self._check()
                self._cv.wait()

    def info(self) -> dict:
        with self._cv:
            fsyncs = self._fsyncs_done + self._wal.fsyncs + (self._imm_wal.fsyncs if self._imm_wal else 0)
            user = self.stats["bytes_user"] or 1
            written = self.stats["bytes_wal"] + self.stats["bytes_flushed"] + self.stats["bytes_compacted"]
            return {
                **self.stats,
                "fsyncs": fsyncs,
                "fsync_mode": self.o.fsync,
                "memtable_bytes": self._mem_bytes,
                "memtable_keys": self._mem.count,
                "tables": len(self._tables),
                "table_sizes": [t.meta.size for t in self._tables],
                "disk_bytes": sum(t.meta.size for t in self._tables),
                "write_amplification": round(written / user, 2),
            }

    def close(self) -> None:
        """Finish pending background work and sync the log. Unflushed data stays in the log
        and is replayed on the next open."""
        with self._cv:
            if self._closing:
                return
            self._closing = True
            self._cv.notify_all()
        self._bg.join()
        self._wal.sync()
        self._wal.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
