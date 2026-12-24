"""Skip list, bloom filter, log and SSTable on their own."""

import os
import random
import threading

import pytest

from lsmkv import wal as wallib
from lsmkv.bloom import Bloom
from lsmkv.errors import CorruptionError
from lsmkv.skiplist import MISSING, SkipList
from lsmkv.sstable import Table, write_table


def test_skiplist_matches_sorted_dict():
    rng = random.Random(3)
    sl, model = SkipList(seed=1), {}
    for _ in range(5000):
        k = b"%05d" % rng.randrange(2000)
        v = None if rng.random() < 0.2 else os.urandom(4)
        sl.put(k, v)
        model[k] = v
    assert list(sl.items()) == sorted(model.items())
    assert sl.count == len(model)
    assert sl.get(b"99999") is MISSING
    assert list(sl.items(b"01000"))[0][0] >= b"01000"
    deleted = next(k for k, v in model.items() if v is None)
    assert sl.get(deleted) is None  # a tombstone is not the same as missing


def test_skiplist_levels_thin_out_by_a_quarter():
    sl = SkipList(seed=7)
    for i in range(40_000):
        sl.put(b"%06d" % i, b"")
    levels = sl.levels()
    assert levels[0] == 40_000
    assert 0.2 < levels[1] / levels[0] < 0.3 and 0.2 < levels[2] / levels[1] < 0.3


def test_bloom_never_says_no_to_an_added_key_and_false_positives_near_one_percent():
    keys = [b"key%d" % i for i in range(20_000)]
    bloom = Bloom.for_keys(keys, 10)
    assert bloom.k == 7
    assert all(bloom.might_contain(k) for k in keys)
    fp = sum(bloom.might_contain(b"other%d" % i) for i in range(20_000)) / 20_000
    assert 0.003 < fp < 0.02
    again = Bloom.from_bytes(bloom.to_bytes())
    assert all(again.might_contain(k) for k in keys[:100])
    assert Bloom.for_keys(keys, 0) is None


def records(n=50):
    return [(b"k%03d" % i, None if i % 7 == 0 else b"value-%d" % i) for i in range(n)]


def test_wal_cut_at_every_byte_recovers_exactly_the_complete_records(tmp_path):
    full = b"".join(wallib.encode(k, v) for k, v in records(12))
    bounds, pos = [], 0
    for k, v in records(12):
        pos += len(wallib.encode(k, v))
        bounds.append(pos)
    for cut in range(len(full) + 1):
        p = tmp_path / "w.log"
        p.write_bytes(full[:cut])
        got = list(wallib.recover(str(p)))
        complete = sum(1 for b in bounds if b <= cut)
        assert got == records(12)[:complete]
        assert p.stat().st_size == (bounds[complete - 1] if complete else 0)  # torn tail removed


def test_wal_stops_at_a_corrupted_record(tmp_path):
    data = bytearray(b"".join(wallib.encode(k, v) for k, v in records(5)))
    second = len(wallib.encode(*records(5)[0]))
    data[second + 10] ^= 0xFF  # flip a byte inside record 2
    p = tmp_path / "w.log"
    p.write_bytes(bytes(data))
    assert list(wallib.recover(str(p))) == records(5)[:1]


@pytest.mark.parametrize("mode", ["always", "group", "never"])
def test_wal_modes_and_group_commit_shares_syncs(tmp_path, mode):
    w = wallib.WAL(str(tmp_path / "w.log"), 1, mode)
    rec = wallib.encode(b"k", b"v" * 100)

    def writer():
        for _ in range(50):
            w.wait_durable(w.append(rec))

    ts = [threading.Thread(target=writer) for _ in range(16)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    w.sync()
    assert os.path.getsize(tmp_path / "w.log") == 800 * len(rec)
    if mode == "always":
        assert w.fsyncs == 800 + 1
    elif mode == "group":
        assert w.fsyncs < 800  # writers shared syncs
    w.close()


def test_sstable_roundtrip_lookup_and_scan(tmp_path):
    items = [(b"key%05d" % i, None if i % 10 == 0 else b"v%d" % i) for i in range(0, 3000, 3)]
    stats = {}
    meta = write_table(str(tmp_path / "t.sst"), 1, items, block_bytes=512, bloom_bits=10)
    t = Table(str(tmp_path / "t.sst"), meta, stats)
    assert (meta.count, meta.min_key, meta.max_key) == (1000, b"key00000", b"key02997")
    for k, v in items[::37]:
        assert t.get(k) == v
    assert t.get(b"key00001") is MISSING  # between keys
    assert t.get(b"zzz") is MISSING and t.get(b"a") is MISSING  # outside the key range
    assert list(t.items()) == items
    assert list(t.items(b"key01500")) == [kv for kv in items if kv[0] >= b"key01500"]
    before = stats.get("block_reads", 0)
    for i in range(1, 3000, 3):
        t.get(b"key%05d" % i)  # 1000 absent keys inside the range
    assert stats["bloom_skips"] > 950  # ~1% false positives cost a block read; the rest cost nothing
    assert stats["block_reads"] - before == stats.get("bloom_false_positives", 0)


def test_sstable_detects_corruption(tmp_path):
    p = tmp_path / "t.sst"
    meta = write_table(str(p), 1, [(b"a%d" % i, b"x" * 50) for i in range(100)], 512, 10)
    data = bytearray(p.read_bytes())
    data[100] ^= 0xFF
    p.write_bytes(bytes(data))
    with pytest.raises(CorruptionError):
        Table(str(p), meta).get(b"a0")
    assert write_table(str(tmp_path / "empty.sst"), 2, [], 512, 10) is None
    assert not (tmp_path / "empty.sst").exists()
