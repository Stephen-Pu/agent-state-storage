"""Cached KV of a node, used from another process over its TCP transport."""

from __future__ import annotations

import hashlib
from concurrent.futures import ThreadPoolExecutor

import pytest

from cached_kv import CachedKv

KiB = 1 << 10


@pytest.fixture
def tcp_node(fresh_node, monkeypatch):
    fresh_node.stop()
    monkeypatch.setenv("KVCACHE_NIXL_BACKEND", "tcp")
    fresh_node.start()
    return fresh_node


def content(client: int, entry: int, size: int) -> bytes:
    return hashlib.shake_128(b"%d/%d" % (client, entry)).digest(size)


def test_clients_that_write_at_the_same_time_read_back_their_own(tcp_node):
    size = 600 * KiB  # sent back in more than one piece

    def client(c: int) -> list[int]:
        cache = CachedKv(tcp_node.address, f"tenant-{c}")
        for e in range(12):
            cache.write(e, size, content(c, e, size))
        return [e for e in range(12) if cache.read(e, size) != content(c, e, size)]

    with ThreadPoolExecutor(5) as pool:
        assert list(pool.map(client, range(5))) == [[]] * 5


def test_every_slot_has_a_place_of_its_own(tcp_node):
    cache = CachedKv(tcp_node.address)
    slots = [cache.reserve(e, 4096) for e in range(8)]
    assert sorted(s[6] for s in slots) == [i * 4096 * KiB for i in range(8)]
