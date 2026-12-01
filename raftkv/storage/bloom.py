"""
Bloom filter — stdlib only (no external deps).

Uses k independent hash functions derived from two base hashes (double hashing
technique — Kirsch & Mitzenmacher 2006).  Error rate ≈ (1-e^{-kn/m})^k.

Usage::

    bf = BloomFilter(capacity=10_000, error_rate=0.01)
    bf.add("hello")
    "hello" in bf   # True (no false negatives)
    "world" in bf   # False (or True with probability ≤ error_rate)
"""

import hashlib
import math


class BloomFilter:
    def __init__(self, capacity: int = 10_000, error_rate: float = 0.01):
        # Optimal bit-array size and number of hash functions.
        m = -capacity * math.log(error_rate) / (math.log(2) ** 2)
        k = (m / capacity) * math.log(2)
        self._m = int(m) + 1  # bit-array length
        self._k = max(1, int(k))
        self._bits = bytearray(math.ceil(self._m / 8))

    def _hashes(self, key: str):
        """Yield k bit-positions for key using double hashing."""
        b = key.encode()
        h1 = int(hashlib.sha256(b).hexdigest(), 16)
        h2 = int(hashlib.md5(b).hexdigest(), 16)
        for i in range(self._k):
            yield (h1 + i * h2) % self._m

    def add(self, key: str):
        for bit in self._hashes(key):
            self._bits[bit >> 3] |= 1 << (bit & 7)

    def __contains__(self, key: str) -> bool:
        return all(
            self._bits[bit >> 3] & (1 << (bit & 7))
            for bit in self._hashes(key)
        )
