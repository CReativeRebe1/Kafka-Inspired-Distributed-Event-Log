"""Key -> partition routing (Strategy pattern).

``HashPartitioner`` uses murmur2, bit-compatible with Kafka's default partitioner, so the
same key always lands on the same partition (which is what gives per-key ordering). Python's
built-in ``hash()`` is salted per process and must not be used for this.
"""
from __future__ import annotations

import itertools
from abc import ABC, abstractmethod
from collections.abc import Callable


def murmur2(data: bytes) -> int:
    """32-bit murmur2 exactly as in ``org.apache.kafka.common.utils.Utils.murmur2``
    (returns the signed Java int)."""
    length = len(data)
    seed, m, r = 0x9747B28C, 0x5BD1E995, 24
    h = (seed ^ length) & 0xFFFFFFFF
    for i in range(length // 4):
        i4 = i * 4
        k = data[i4] | (data[i4 + 1] << 8) | (data[i4 + 2] << 16) | (data[i4 + 3] << 24)
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    idx = length & ~3
    extra = length % 4
    if extra >= 3:
        h ^= data[idx + 2] << 16
    if extra >= 2:
        h ^= data[idx + 1] << 8
    if extra >= 1:
        h ^= data[idx]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h - (1 << 32) if h & 0x80000000 else h


class Partitioner(ABC):
    @abstractmethod
    def partition(self, topic: str, key: bytes | None, num_partitions: int) -> int: ...


class RoundRobinPartitioner(Partitioner):
    def __init__(self) -> None:
        self._counters: dict[str, itertools.count] = {}

    def partition(self, topic, key, num_partitions) -> int:
        c = self._counters.setdefault(topic, itertools.count())
        return next(c) % num_partitions


class HashPartitioner(Partitioner):
    """Keyed records: ``toPositive(murmur2(key)) % n``. Records without a key: round-robin."""

    def __init__(self) -> None:
        self._rr = RoundRobinPartitioner()

    def partition(self, topic, key, num_partitions) -> int:
        if key is None:
            return self._rr.partition(topic, key, num_partitions)
        return (murmur2(key) & 0x7FFFFFFF) % num_partitions


PARTITIONERS: dict[str, Callable[[], Partitioner]] = {"hash": HashPartitioner, "roundrobin": RoundRobinPartitioner}
