"""Cached KV of a node, used from another process over its TCP transport."""

from __future__ import annotations

import hashlib
import socket
import struct
from concurrent.futures import ThreadPoolExecutor

import grpc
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


@pytest.mark.parametrize("backend", ["loopback", "tcp"])
def test_no_read_writes_into_the_node(fresh_node, monkeypatch, backend):
    fresh_node.stop()
    monkeypatch.setenv("KVCACHE_NIXL_BACKEND", backend)
    fresh_node.start()
    cache = CachedKv(fresh_node.address)
    cache.write(1, 4096)
    other = cache.reserve(2, 4096)
    targets = {
        "nothing": {},
        "an address in the node": {"address": other[2]},
        "no valid address": {"address": 4096},
        "a region of the node": {"address": 1, "region": other[4]},
        "a slot of the node": {"address": 1, "descriptor": other[5]},
    }
    accepted = []
    for name, target in targets.items():
        try:
            cache.fetch_into(1, 4096, **target)
            accepted.append(name)
        except grpc.RpcError as e:
            assert e.code() != grpc.StatusCode.UNAVAILABLE, name  # the node has gone
    assert accepted == []
    assert cache.has(1)


def test_nobody_reads_what_another_tenant_has_left(tcp_node):
    size = 4096
    a, b = CachedKv(tcp_node.address, "a"), CachedKv(tcp_node.address, "b")
    for e in range(16):  # more than there are slots
        a.write(e, size, b"a" * size)
    for e in range(16):
        b.write(e, size)  # reserves and publishes, but sends nothing
    assert [b.read(e, size) for e in range(16)] == [bytes(size)] * 16


def test_no_entry_is_longer_than_its_slot(tcp_node):
    cache = CachedKv(tcp_node.address)
    slot = cache.reserve(1, 100)
    for size in (101, 5 << 20, 1 << 40):
        with pytest.raises(grpc.RpcError) as e:
            cache.publish(slot, size)
        assert e.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    cache.publish(slot, 100)


def test_node_without_a_transport_connects_to_nobody(fresh_node):
    cache = CachedKv(fresh_node.address)
    cache.write(1, 4096)
    with socket.create_server(("127.0.0.1", 0)) as server:
        here = struct.pack("<H9sHIQ", 9, b"127.0.0.1", server.getsockname()[1], 1, 4096)
        with pytest.raises(grpc.RpcError):
            cache.fetch_into(1, 4096, descriptor=here)
        server.settimeout(0.5)
        with pytest.raises(TimeoutError):
            server.accept()
    assert "memory transport" not in fresh_node.log()


def test_tcp_transport_comes_with_a_warning(tcp_node):
    assert "WARNING: the tcp memory transport" in tcp_node.log()
