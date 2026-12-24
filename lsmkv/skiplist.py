"""The memtable's sorted structure: a skip list (KNOWLEDGE.md section 3).

Values are bytes, or None for a tombstone (a deleted key).
"""

from __future__ import annotations

import random
from collections.abc import Iterator

MAX_LEVEL = 12  # 4^12 ≈ 16 million keys before the top level gets crowded; a memtable holds far fewer
P = 0.25  # chance a node also appears one level up (LevelDB uses 1/4)
MISSING = object()  # "this key isn't here at all", as opposed to None = "deleted"


class _Node:
    __slots__ = ("key", "value", "next")

    def __init__(self, key: bytes | None, value: bytes | None, level: int):
        self.key = key
        self.value = value
        self.next: list[_Node | None] = [None] * level


class SkipList:
    def __init__(self, seed: int | None = None):
        self._head = _Node(None, None, MAX_LEVEL)
        self._level = 1  # levels currently in use
        self._rng = random.Random(seed)
        self.count = 0

    def _random_level(self) -> int:
        level = 1
        while level < MAX_LEVEL and self._rng.random() < P:
            level += 1
        return level

    def _find(self, key: bytes, update: list | None = None) -> _Node:
        """Walk down from the top level; returns the last node with node.key < key on level 0."""
        x = self._head
        for i in range(self._level - 1, -1, -1):
            while (n := x.next[i]) is not None and n.key < key:
                x = n
            if update is not None:
                update[i] = x
        return x

    def put(self, key: bytes, value: bytes | None) -> None:
        update: list[_Node] = [self._head] * MAX_LEVEL
        x = self._find(key, update).next[0]
        if x is not None and x.key == key:
            x.value = value  # overwrite in place: only the newest version matters in a memtable
            return
        level = self._random_level()
        self._level = max(self._level, level)  # update[] already holds the head for new levels
        node = _Node(key, value, level)
        for i in range(level):
            # Link the new node in before publishing it, so a reader never sees a half-linked node.
            node.next[i] = update[i].next[i]
            update[i].next[i] = node
        self.count += 1

    def get(self, key: bytes):
        """The value, None for a tombstone, or MISSING."""
        x = self._find(key).next[0]
        return x.value if x is not None and x.key == key else MISSING

    def items(self, start: bytes | None = None) -> Iterator[tuple[bytes, bytes | None]]:
        """(key, value) in key order, from the first key >= start."""
        x = (self._find(start) if start is not None else self._head).next[0]
        while x is not None:
            yield x.key, x.value
            x = x.next[0]

    def levels(self) -> list[int]:
        """How many nodes are on each level (for tests and STATS)."""
        out = []
        for i in range(self._level):
            n, x = 0, self._head.next[i]
            while x is not None:
                n, x = n + 1, x.next[i]
            out.append(n)
        return out
