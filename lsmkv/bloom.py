"""Bloom filter (KNOWLEDGE.md section 5): 'definitely not here' or 'probably here'."""

from __future__ import annotations

import hashlib
import math
import struct
from collections.abc import Iterable

_HEADER = struct.Struct("<IB")  # number of bits, number of hash functions


class Bloom:
    def __init__(self, m: int, k: int, bits: bytearray | None = None):
        self.m, self.k = m, k
        self.bits = bits if bits is not None else bytearray((m + 7) // 8)

    @classmethod
    def for_keys(cls, keys: Iterable[bytes], bits_per_key: int) -> Bloom | None:
        """Sized for the keys given. bits_per_key=0 means no filter (used to measure what it saves)."""
        keys = list(keys)
        if bits_per_key <= 0:
            return None
        m = max(64, len(keys) * bits_per_key)
        k = max(1, min(30, round(bits_per_key * math.log(2))))  # best k = (m/n) ln 2 → 7 for 10 bits/key
        bloom = cls(m, k)
        for key in keys:
            bloom.add(key)
        return bloom

    def _positions(self, key: bytes):
        # One 128-bit hash split in two; g_i = h1 + i*h2 (Kirsch–Mitzenmacher double hashing).
        d = hashlib.blake2b(key, digest_size=16).digest()
        h1 = int.from_bytes(d[:8], "little")
        h2 = int.from_bytes(d[8:], "little") | 1
        m = self.m
        return [(h1 + i * h2) % m for i in range(self.k)]

    def add(self, key: bytes) -> None:
        for p in self._positions(key):
            self.bits[p >> 3] |= 1 << (p & 7)

    def might_contain(self, key: bytes) -> bool:
        bits = self.bits
        return all(bits[p >> 3] & (1 << (p & 7)) for p in self._positions(key))

    def to_bytes(self) -> bytes:
        return _HEADER.pack(self.m, self.k) + bytes(self.bits)

    @classmethod
    def from_bytes(cls, data: bytes) -> Bloom:
        m, k = _HEADER.unpack_from(data)
        return cls(m, k, bytearray(data[_HEADER.size :]))
