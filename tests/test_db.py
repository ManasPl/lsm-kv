import os
import threading

import pytest

from lsmkv import DB, Options
from lsmkv import manifest as mf

TINY = Options(memtable_bytes=2048, block_bytes=256, fsync="never")


def k(i: int) -> bytes:
    return b"key%05d" % i


def test_put_get_overwrite_delete(tmp_path):
    with DB(str(tmp_path), TINY) as db:
        db.put(b"a", b"1")
        db.put(b"a", b"2")
        assert db.get(b"a") == b"2" and db.get(b"zz") is None
        db.delete(b"a")
        assert db.get(b"a") is None
        with pytest.raises(TypeError):
            db.put(b"", b"x")


def test_newest_wins_across_memtable_and_tables(tmp_path):
    with DB(str(tmp_path), Options(fsync="never", compaction_threshold=100)) as db:
        db.put(b"x", b"old")
        db.flush()
        db.put(b"x", b"new")
        db.flush()
        db.delete(b"y")
        db.put(b"y", b"back")
        assert db.info()["tables"] == 2
        assert db.get(b"x") == b"new" and db.get(b"y") == b"back"
        db.delete(b"x")
        assert db.get(b"x") is None  # tombstone in the memtable hides both tables
        db.flush()
        assert db.get(b"x") is None  # and does so from a table too


def test_range_merges_every_source_and_skips_tombstones(tmp_path):
    with DB(str(tmp_path), Options(fsync="never", compaction_threshold=100)) as db:
        for i in range(0, 100):
            db.put(k(i), b"t1")
        db.flush()
        for i in range(0, 100, 2):
            db.put(k(i), b"t2")
        db.flush()
        for i in range(0, 100, 3):
            db.delete(k(i))
        got = dict(db.range(k(10), k(20)))
        want = {k(i): (b"t2" if i % 2 == 0 else b"t1") for i in range(10, 20) if i % 3}
        assert got == want
        assert len(db.range(b"", None, limit=7)) == 7
        assert [kv[0] for kv in db.range(k(95))] == [k(i) for i in range(95, 100) if i % 3]


def test_size_tiered_compaction_and_tombstone_dropping(tmp_path):
    with DB(str(tmp_path), Options(fsync="never", compaction_threshold=4)) as db:
        for t in range(4):
            for i in range(200):
                db.put(k(i), b"v%d" % t)
            db.delete(k(1000 + t))
            db.flush()
        db.wait_idle()
        info = db.info()
        assert info["tables"] == 1 and info["compactions"] == 1
        assert info["tombstones_dropped"] == 4  # the merge included the oldest table
        assert db.get(k(5)) == b"v3"
        live = {m.file for m in mf.load(str(tmp_path))[0]}
        assert {n for n in os.listdir(tmp_path) if n.endswith(".sst")} == live  # inputs deleted


def test_tombstones_kept_when_an_older_table_could_hold_the_key(tmp_path):
    o = Options(fsync="never", compaction_threshold=4)
    with DB(str(tmp_path), o) as db:
        for i in range(3000):
            db.put(k(i), b"x" * 100)  # one big, old table holding key00001
        db.flush()
        for t in range(4):
            db.delete(k(1)) if t == 0 else db.put(k(5000 + t), b"y")
            db.flush()
        db.wait_idle()
        info = db.info()
        assert info["compactions"] == 1 and info["tombstones_dropped"] == 0
        assert db.get(k(1)) is None  # the old value stays hidden


def test_restart_replays_log_and_keeps_tables(tmp_path):
    db = DB(str(tmp_path), TINY)
    for i in range(500):
        db.put(k(i), b"v%d" % i)
    db.delete(k(3))
    db.close()
    db = DB(str(tmp_path), TINY)
    assert db.get(k(499)) == b"v499" and db.get(k(3)) is None
    assert db.info()["tables"] >= 1
    db.close()


def test_crash_after_table_written_but_before_manifest(tmp_path, monkeypatch):
    """The flush order means a crash between steps loses nothing: the orphan table is deleted
    and the log, never deleted, is replayed."""
    db = DB(str(tmp_path), Options(fsync="never"))
    for i in range(100):
        db.put(k(i), b"v")

    def crash(*a, **kw):
        raise SystemExit("simulated crash")

    monkeypatch.setattr(mf, "commit", crash)
    with pytest.raises(RuntimeError):
        db.flush()
    names = os.listdir(tmp_path)
    assert any(n.endswith(".sst") for n in names) and not any(n == "MANIFEST" for n in names)
    monkeypatch.undo()
    db2 = DB(str(tmp_path), Options(fsync="never"))  # "restart" (the old object is abandoned)
    assert not any(n.endswith(".sst") for n in os.listdir(tmp_path))  # orphan removed
    assert all(db2.get(k(i)) == b"v" for i in range(100))
    db2.close()


def test_write_stall_when_flush_is_behind(tmp_path, monkeypatch):
    import lsmkv.db as dbmod

    gate = threading.Event()
    real = dbmod.write_table

    def slow(*a, **kw):
        gate.wait(5)
        return real(*a, **kw)

    monkeypatch.setattr(dbmod, "write_table", slow)
    db = DB(str(tmp_path), Options(memtable_bytes=1000, fsync="never"))
    done = threading.Event()

    def writer():
        for i in range(100):  # fills the memtable twice: the second rotation must wait
            db.put(k(i), b"x" * 20)
        done.set()

    t = threading.Thread(target=writer)
    t.start()
    assert not done.wait(0.5)  # stalled behind the slow flush
    gate.set()
    t.join(5)
    assert done.is_set() and db.info()["write_stalls"] >= 1
    db.close()
