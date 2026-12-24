"""Model-based test: random operations against the store and a dict must always agree."""

import shutil
import tempfile

from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from lsmkv import DB, Options

KEYS = st.binary(min_size=1, max_size=3).map(lambda b: b"k" + b)  # few distinct keys: lots of overwrites
VALUES = st.binary(min_size=0, max_size=40)
OPTS = Options(memtable_bytes=300, block_bytes=64, fsync="never", compaction_threshold=3)


class StoreVsDict(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.dir = tempfile.mkdtemp()
        self.db = DB(self.dir, OPTS)
        self.model: dict[bytes, bytes] = {}

    @rule(key=KEYS, value=VALUES)
    def put(self, key, value):
        self.db.put(key, value)
        self.model[key] = value

    @rule(key=KEYS)
    def delete(self, key):
        self.db.delete(key)
        self.model.pop(key, None)

    @rule(key=KEYS)
    def get(self, key):
        assert self.db.get(key) == self.model.get(key)

    @rule(a=KEYS, b=KEYS, limit=st.integers(1, 20))
    def range(self, a, b, limit):
        lo, hi = min(a, b), max(a, b)
        want = sorted((k, v) for k, v in self.model.items() if lo <= k < hi)[:limit]
        assert self.db.range(lo, hi, limit) == want

    @rule()
    def flush(self):
        self.db.flush()

    @rule()
    def settle(self):
        self.db.wait_idle()

    @precondition(lambda self: True)
    @rule()
    def restart(self):
        self.db.close()
        self.db = DB(self.dir, OPTS)

    @invariant()
    def everything_readable(self):
        for key, value in list(self.model.items())[:10]:
            assert self.db.get(key) == value

    def teardown(self):
        self.db.close()
        shutil.rmtree(self.dir, ignore_errors=True)


TestStoreVsDict = StoreVsDict.TestCase
TestStoreVsDict.settings = settings(max_examples=60, stateful_step_count=80, deadline=None)
