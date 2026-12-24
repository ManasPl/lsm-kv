"""SSTables: sorted, immutable files (KNOWLEDGE.md section 4).

  [data block]...[data block][index][bloom][footer]

Data block: entries, then a CRC32 of the entries.
  entry: [key length u32][flag u8: 0 value, 1 tombstone][value length u32][key][value]
Index: [count u32] then per block [first-key length u32][first key][offset u64][length u32], then CRC32.
Footer (fixed size, at the end): index offset/length, bloom offset/length, entry count, magic.
"""

from __future__ import annotations

import bisect
import os
import struct
import zlib
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from lsmkv.bloom import Bloom
from lsmkv.errors import CorruptionError
from lsmkv.fs import sync_file
from lsmkv.skiplist import MISSING

MAGIC = 0x4C534D4B56535354  # "LSMKVSST"
_ENTRY = struct.Struct("<IBI")
_INDEX_ENTRY = struct.Struct("<QI")
_U32 = struct.Struct("<I")
_FOOTER = struct.Struct("<QIQIQQ")


@dataclass
class TableMeta:
    id: int
    file: str
    size: int
    count: int
    min_key: bytes
    max_key: bytes


def write_table(
    path: str, table_id: int, items: Iterable[tuple[bytes, bytes | None]], block_bytes: int, bloom_bits: int
) -> TableMeta | None:
    """Write sorted (key, value-or-None) pairs. Returns None if there were no items. The file is
    fsynced; it only becomes live when the manifest lists it (section 8)."""
    keys: list[bytes] = []
    index: list[tuple[bytes, int, int]] = []
    block = bytearray()
    first_key = None
    offset = 0
    with open(path, "wb") as f:

        def finish_block():
            nonlocal block, offset, first_key
            data = bytes(block) + _U32.pack(zlib.crc32(block))
            f.write(data)
            index.append((first_key, offset, len(data)))
            offset += len(data)
            block, first_key = bytearray(), None

        for key, value in items:
            if first_key is None:
                first_key = key
            v = b"" if value is None else value
            block += _ENTRY.pack(len(key), 1 if value is None else 0, len(v)) + key + v
            keys.append(key)
            if len(block) >= block_bytes:
                finish_block()
        if block:
            finish_block()
        if not keys:
            f.close()
            os.remove(path)
            return None
        idx = bytearray(_U32.pack(len(index)))
        for k, off, length in index:
            idx += _U32.pack(len(k)) + k + _INDEX_ENTRY.pack(off, length)
        idx += _U32.pack(zlib.crc32(idx))
        bloom = Bloom.for_keys(keys, bloom_bits)
        bloom_data = bloom.to_bytes() if bloom else b""
        f.write(idx)
        f.write(bloom_data)
        f.write(_FOOTER.pack(offset, len(idx), offset + len(idx), len(bloom_data), len(keys), MAGIC))
        f.flush()
        sync_file(f.fileno())
        size = f.tell()
    return TableMeta(table_id, os.path.basename(path), size, len(keys), keys[0], keys[-1])


def _entries(block: bytes) -> Iterator[tuple[bytes, bytes | None]]:
    pos = 0
    while pos < len(block):
        klen, flag, vlen = _ENTRY.unpack_from(block, pos)
        pos += _ENTRY.size
        key = block[pos : pos + klen]
        pos += klen
        value = None if flag else block[pos : pos + vlen]
        pos += vlen
        yield key, value


class Table:
    """An open SSTable. The index and bloom filter are kept in memory; data blocks are read
    with one pread each. The file descriptor is closed when the last reader lets go of the
    object, so a compaction can delete the file while a scan is still reading it (POSIX
    keeps an unlinked file readable through open descriptors)."""

    def __init__(self, path: str, meta: TableMeta, stats: dict | None = None):
        self.path, self.meta = path, meta
        self.stats = stats if stats is not None else {}
        self._fd = os.open(path, os.O_RDONLY)
        size = os.fstat(self._fd).st_size
        footer = os.pread(self._fd, _FOOTER.size, size - _FOOTER.size)
        idx_off, idx_len, bloom_off, bloom_len, count, magic = _FOOTER.unpack(footer)
        if magic != MAGIC:
            raise CorruptionError(f"{path}: not an SSTable (bad magic)")
        idx = os.pread(self._fd, idx_len, idx_off)
        if zlib.crc32(idx[:-4]) != _U32.unpack_from(idx, len(idx) - 4)[0]:
            raise CorruptionError(f"{path}: index checksum mismatch")
        (n,) = _U32.unpack_from(idx)
        pos = _U32.size
        self._first_keys: list[bytes] = []
        self._blocks: list[tuple[int, int]] = []
        for _ in range(n):
            (klen,) = _U32.unpack_from(idx, pos)
            pos += _U32.size
            self._first_keys.append(idx[pos : pos + klen])
            pos += klen
            off, length = _INDEX_ENTRY.unpack_from(idx, pos)
            pos += _INDEX_ENTRY.size
            self._blocks.append((off, length))
        self.bloom = Bloom.from_bytes(os.pread(self._fd, bloom_len, bloom_off)) if bloom_len else None
        self.count = count

    def _read_block(self, i: int) -> bytes:
        off, length = self._blocks[i]
        data = os.pread(self._fd, length, off)
        self.stats["block_reads"] = self.stats.get("block_reads", 0) + 1
        if len(data) != length or zlib.crc32(data[:-4]) != _U32.unpack_from(data, length - 4)[0]:
            raise CorruptionError(f"{self.path}: block {i} checksum mismatch")
        return data[:-4]

    def get(self, key: bytes):
        """The value, None for a tombstone, or MISSING."""
        if key < self.meta.min_key or key > self.meta.max_key:
            return MISSING
        if self.bloom is not None and not self.bloom.might_contain(key):
            self.stats["bloom_skips"] = self.stats.get("bloom_skips", 0) + 1
            return MISSING
        i = bisect.bisect_right(self._first_keys, key) - 1
        if i < 0:
            return MISSING
        for k, v in _entries(self._read_block(i)):
            if k == key:
                return v
            if k > key:
                break
        if self.bloom is not None:  # the filter said "probably here" and was wrong
            self.stats["bloom_false_positives"] = self.stats.get("bloom_false_positives", 0) + 1
        return MISSING

    def items(self, start: bytes | None = None) -> Iterator[tuple[bytes, bytes | None]]:
        i = 0 if start is None else max(0, bisect.bisect_right(self._first_keys, start) - 1)
        for b in range(i, len(self._blocks)):
            for k, v in _entries(self._read_block(b)):
                if start is None or k >= start:
                    yield k, v

    def __del__(self):
        fd = getattr(self, "_fd", None)
        if fd is not None:
            os.close(fd)
            self._fd = None
