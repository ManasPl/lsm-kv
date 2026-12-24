"""Write-ahead log with group commit (KNOWLEDGE.md section 2).

Record: [crc32 u32][payload length u32][payload]
Payload: [op u8][key length u32][key] and, for a put, [value length u32][value]
"""

from __future__ import annotations

import os
import struct
import threading
import zlib
from collections.abc import Iterator

from lsmkv.fs import sync_file

OP_PUT, OP_DEL = 1, 2
_HEAD = struct.Struct("<II")
_OPKEY = struct.Struct("<BI")
_LEN = struct.Struct("<I")


def encode(key: bytes, value: bytes | None) -> bytes:
    if value is None:
        payload = _OPKEY.pack(OP_DEL, len(key)) + key
    else:
        payload = _OPKEY.pack(OP_PUT, len(key)) + key + _LEN.pack(len(value)) + value
    return _HEAD.pack(zlib.crc32(payload), len(payload)) + payload


def decode_all(data: bytes) -> tuple[list[tuple[bytes, bytes | None]], int]:
    """All complete, intact records, and the byte length they cover. Reading stops at the
    first record that runs past the end or fails its CRC: a torn write from a crash."""
    out, pos = [], 0
    while pos + _HEAD.size <= len(data):
        crc, length = _HEAD.unpack_from(data, pos)
        end = pos + _HEAD.size + length
        if end > len(data):
            break
        payload = data[pos + _HEAD.size : end]
        if zlib.crc32(payload) != crc:
            break
        op, klen = _OPKEY.unpack_from(payload)
        key = payload[_OPKEY.size : _OPKEY.size + klen]
        if op == OP_PUT:
            (vlen,) = _LEN.unpack_from(payload, _OPKEY.size + klen)
            start = _OPKEY.size + klen + _LEN.size
            out.append((key, payload[start : start + vlen]))
        else:
            out.append((key, None))
        pos = end
    return out, pos


def recover(path: str) -> Iterator[tuple[bytes, bytes | None]]:
    """Replay a log, cutting off any torn tail so new records never follow garbage."""
    with open(path, "rb") as f:
        data = f.read()
    records, valid = decode_all(data)
    if valid < len(data):
        with open(path, "r+b") as f:
            f.truncate(valid)
            sync_file(f.fileno())
    return iter(records)


class WAL:
    """An append-only log file. Appends happen under the DB lock (so log order = memtable
    order); waiting for durability happens outside it, so writers can share an fsync.

    In group mode, append() only copies the record into an in-memory buffer; the leader
    writes the whole buffer with one write() and then syncs. Writing to the file directly
    doesn't work on macOS: a write() to a file blocks while F_FULLFSYNC runs on it (~3.3 ms
    measured), which stalled every writer behind each sync (KNOWLEDGE.md section 11)."""

    def __init__(self, path: str, wal_id: int, mode: str):
        self.path, self.id, self.mode = path, wal_id, mode
        self._f = open(path, "ab", buffering=0)  # unbuffered: write() goes straight to the OS
        self.written = self._f.tell()  # bytes appended (in group mode, some may still be in _buf)
        self.synced = self.written  # bytes known to be on disk
        self.fsyncs = 0
        self._buf = bytearray()
        self._cv = threading.Condition()
        self._syncing = False
        self._retired = False

    def _write_all(self, data: bytes | bytearray) -> None:
        view = memoryview(data)
        while view:
            n = self._f.write(view)
            view = view[n:]

    def append(self, record: bytes) -> int:
        """Add one record; returns the offset a writer must wait for."""
        if self.mode == "group":
            with self._cv:
                self._buf += record
                self.written += len(record)
                return self.written
        self._write_all(record)  # always/never: in the OS before the write is acknowledged
        with self._cv:
            self.written += len(record)
            end = self.written
        if self.mode == "always":
            self._fsync()
            with self._cv:
                self.synced = max(self.synced, end)
        return end

    def _fsync(self) -> None:
        sync_file(self._f.fileno())
        self.fsyncs += 1

    def wait_durable(self, offset: int) -> None:
        """Group commit: the first waiter becomes the leader. It takes everything buffered so
        far, writes it and syncs it once; writers arriving meanwhile buffer their records and
        wait for the next leader. No timer: a batch is whatever queued up while the previous
        sync ran."""
        if self.mode != "group":
            return
        with self._cv:
            while self.synced < offset:
                if self._syncing:
                    self._cv.wait()
                    continue
                self._syncing = True
                data, target = bytes(self._buf), self.written
                self._buf.clear()
                self._cv.release()
                try:
                    self._write_all(data)
                    self._fsync()
                finally:
                    self._cv.acquire()
                    self._syncing = False
                    self._cv.notify_all()
                self.synced = max(self.synced, target)
                self._cv.notify_all()

    def sync(self) -> None:
        """Write anything buffered and sync (used by close)."""
        with self._cv:
            while self._syncing:
                self._cv.wait()
            if not self._retired:
                self._write_all(self._buf)
                self._buf.clear()
                self._fsync()
                self.synced = self.written

    def retire(self) -> None:
        """This log's records are now safely in an SSTable: release any waiters, close and
        delete it."""
        with self._cv:
            while self._syncing:
                self._cv.wait()
            self._retired = True
            self.synced = self.written
            self._buf.clear()
            self._cv.notify_all()
        self._f.close()
        os.remove(self.path)

    def close(self) -> None:
        self._f.close()
