from eventlog.client.partitioner import HashPartitioner, murmur2
from eventlog.common.types import TopicPartition
from eventlog.controller.strategies import RangeAssignor, ReplicaPlacer, RoundRobinAssignor, choose_leader


def test_murmur2_matches_kafka_reference_vectors():
    # Vectors from Kafka's UtilsTest#testMurmur2
    cases = {
        b"21": -973932308,
        b"foobar": -790332482,
        b"a-little-bit-long-string": -985981536,
        b"a-little-bit-longer-string": -1486304829,
        b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
        b"abc": 479470107,
    }
    for data, expected in cases.items():
        assert murmur2(data) == expected, data


def test_same_key_same_partition_and_spread():
    p = HashPartitioner()
    assert len({p.partition("t", b"user-42", 4) for _ in range(100)}) == 1
    used = {p.partition("t", f"k{i}".encode(), 4) for i in range(200)}
    assert used == {0, 1, 2, 3}
    assert [p.partition("t", None, 4) for _ in range(8)] == [0, 1, 2, 3, 0, 1, 2, 3]


def test_range_assignor():
    subs = {"c": ["t"], "a": ["t"], "b": ["t"]}
    out = RangeAssignor().assign(subs, {"t": 4})
    assert out == {"a": [TopicPartition("t", 0), TopicPartition("t", 1)],
                   "b": [TopicPartition("t", 2)], "c": [TopicPartition("t", 3)]}


def test_roundrobin_assignor_and_more_members_than_partitions():
    out = RoundRobinAssignor().assign({m: ["t"] for m in "abcde"}, {"t": 4})
    assert sum(len(v) for v in out.values()) == 4
    assert out["e"] == []
    out = RangeAssignor().assign({m: ["t"] for m in "abcde"}, {"t": 4})
    assert sorted(len(v) for v in out.values()) == [0, 1, 1, 1, 1]


def test_replica_placement_spreads_leaders():
    a = ReplicaPlacer().place([3, 1, 2], 4, 3)
    assert a == [[1, 2, 3], [2, 3, 1], [3, 1, 2], [1, 2, 3]]
    assert all(len(set(r)) == 3 for r in a)


def test_choose_leader_prefers_highest_epoch_then_leo_then_preferred():
    replicas = [1, 2, 3]
    assert choose_leader({2: (3, 10), 3: (3, 12)}, replicas) == 3        # longer log
    assert choose_leader({2: (4, 5), 3: (3, 12)}, replicas) == 2         # newer epoch beats length
    assert choose_leader({2: (3, 12), 3: (3, 12)}, replicas) == 2        # tie -> preferred order
