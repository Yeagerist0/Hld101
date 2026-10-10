import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from batch_writer import BatchWriter
from cache import ConsistentHashCache


def test_consistent_hash_cache_honors_vnodes_and_ttl_zero():
    with pytest.raises(ValueError, match="num_nodes"):
        ConsistentHashCache(num_nodes=0)
    with pytest.raises(ValueError, match="vnodes"):
        ConsistentHashCache(vnodes=0)

    c = ConsistentHashCache(num_nodes=2, vnodes=10, ttl=60)
    assert len(c._sorted_keys) == 20

    c.set("basic:python", ["python"], ttl=0)
    assert c.get("basic:python") is None

    c.set("basic:rust", ["rust"], ttl=60)
    assert c.get("basic:rust") == ["rust"]
    c.invalidate_for_query("basic:rust")
    assert c.get("basic:rust") is None


def test_batch_writer_preserves_buffer_on_flush_error_and_stops_cleanly():
    with pytest.raises(ValueError, match="batch_size"):
        BatchWriter(lambda d: None, batch_size=0)

    attempts = 0
    flushed = []

    def flaky_flush(batch):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient db failure")
        flushed.append(batch)

    writer = BatchWriter(flaky_flush, batch_size=2, flush_interval=60.0)
    try:
        writer.add("  ")
        assert writer.stats()["total_searches_received"] == 0

        writer.add("redis")
        with pytest.raises(RuntimeError, match="transient db failure"):
            writer.add("raft")

        # Failed batch must remain buffered and flush on retry
        writer.flush()
        assert flushed == [{"redis": 1, "raft": 1}]
    finally:
        writer.stop()


def test_cache_add_and_remove_node():
    from cache import ConsistentHashCache
    c = ConsistentHashCache(num_nodes=2, vnodes=20, ttl=60)
    c.add_node("cache_node_2")
    assert len(c.stats()) == 3
    assert c.remove_node("cache_node_2") is True
    assert len(c.stats()) == 2
    assert c.remove_node("cache_node_0") is True
    assert c.remove_node("cache_node_1") is False


def test_cache_evictions_and_purge():
    import time
    from cache import ConsistentHashCache
    c = ConsistentHashCache(num_nodes=2, vnodes=10, ttl=1)
    c.set("k1", [1], ttl=0)
    time.sleep(0.02)
    assert c.purge_expired() == 1
    assert sum(v["evictions"] for v in c.stats().values()) == 1


def test_cache_node_capacity_eviction():
    from cache import ConsistentHashCache
    c = ConsistentHashCache(num_nodes=1, vnodes=5, max_items_per_node=2)
    c.set("a", 1)
    c.set("b", 2)
    c.set("c", 3)
    assert c.get("a") is None and c.get("c") == 3


def test_batch_writer_normalizes_whitespace_and_case():
    from batch_writer import BatchWriter
    flushed = []
    bw = BatchWriter(flush_fn=lambda u: flushed.append(dict(u)), batch_size=10, flush_interval=60.0)
    bw.add("  System   Design ")
    bw.add("system design")
    bw.stop()
    assert flushed == [{"system design": 2}]
