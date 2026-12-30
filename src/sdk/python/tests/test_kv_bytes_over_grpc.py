"""The bytes of cached KV over gRPC. The node has its default transport, which
does not reach other processes."""

from __future__ import annotations

import threading
import time

import grpc
import pytest

from cached_kv import CachedKv, _data, _fixed64, _number
from test_cached_kv import content

MiB = 1 << 20


@pytest.fixture
def cache(fresh_node):
    return CachedKv(fresh_node.address)


def refused(code: grpc.StatusCode, call, *args, **kwargs) -> None:
    with pytest.raises(grpc.RpcError) as e:
        call(*args, **kwargs)
    assert e.value.code() == code, e.value.details()


@pytest.mark.parametrize("size", [1, MiB - 1, MiB, MiB + 1, 4 * MiB])
@pytest.mark.parametrize("piece", [700_001, 4 * MiB])
def test_comes_back_as_it_was_sent(cache, size, piece):
    slot = cache.reserve(1, size)
    cache.send(slot, content(1, 1, size), piece)
    cache.seal(slot, 1)
    assert cache.receive(1) == content(1, 1, size)


def test_nothing_is_kept_of_a_write_that_is_not_complete(cache):
    size = 100_000
    whole = content(1, 1, size)
    slot = cache.reserve(1, size)
    refused(grpc.StatusCode.INVALID_ARGUMENT, cache.send, slot, whole[:-1], announce=size)
    refused(grpc.StatusCode.FAILED_PRECONDITION, cache.seal, slot, 1)
    refused(grpc.StatusCode.FAILED_PRECONDITION, cache.publish, slot, size)
    assert not cache.has(1)
    cache.send(slot, whole)
    # Now it is complete, and then again not.
    refused(grpc.StatusCode.INVALID_ARGUMENT, cache.send, slot, b"x" * 10, announce=size)
    refused(grpc.StatusCode.FAILED_PRECONDITION, cache.seal, slot, 1)
    cache.send(slot, whole)
    # A shorter one would leave the end of this one behind it.
    refused(grpc.StatusCode.INVALID_ARGUMENT, cache.send, slot, b"x" * 10)
    cache.seal(slot, 1)
    assert cache.receive(1) == whole


def test_client_that_dies_leaves_no_entry(cache):
    slot = cache.reserve(1, 1000)

    def messages():
        yield _fixed64(1, slot[1]) + _number(2, 1000) + _data(3, b"x" * 500)
        raise RuntimeError("the client dies")

    with pytest.raises(grpc.RpcError):
        cache.stream(messages())
    for _ in range(100):  # until the node has noticed
        try:
            cache.send(slot, b"y" * 1000)
            break
        except grpc.RpcError as e:
            assert e.code() == grpc.StatusCode.ABORTED
            time.sleep(0.05)
    cache.seal(slot, 1)
    assert cache.receive(1) == b"y" * 1000


def test_more_than_there_is_room_for(cache):
    slot, other = cache.reserve(1, 1000), cache.reserve(2, 1000)
    cache.send(other, b"o" * 1000)
    wrong = grpc.StatusCode.INVALID_ARGUMENT
    refused(wrong, cache.send, slot, b"x" * 1001, announce=1000)
    refused(wrong, cache.send, slot, b"x" * 1000, announce=0)
    refused(wrong, cache.send, {1: 12345}, b"x" * 1000)
    refused(wrong, cache.stream, iter([]))
    slot = cache.reserve(3, 1000)
    refused(wrong, cache.send, slot, b"x" * 5000)
    cache.seal(other, 2)
    assert cache.receive(2) == b"o" * 1000


def test_slot_of_a_client_that_was_too_slow_goes_to_others(cache):
    size, go_on = 1000, threading.Event()
    slow = cache.reserve(0, size, ttl=1)

    def messages():
        yield _fixed64(1, slow[1]) + _number(2, size) + _data(3, b"s" * 500)
        go_on.wait(20)
        yield _data(3, b"s" * 500)

    result = []

    def write():
        try:
            cache.stream(messages())
            result.append(None)
        except grpc.RpcError as e:
            result.append(e.code())

    thread = threading.Thread(target=write)
    thread.start()
    time.sleep(1.5)
    others = {e: cache.reserve(e, size) for e in range(1, 9)}  # all slots there are
    for e, slot in others.items():
        cache.send(slot, b"%d" % e * size)
    go_on.set()
    thread.join()
    assert result == [grpc.StatusCode.INVALID_ARGUMENT]
    for e, slot in others.items():
        cache.seal(slot, e)
    assert [cache.receive(e) for e in others] == [b"%d" % e * size for e in others]


def test_two_writes_to_one_slot(cache):
    slot, go_on = cache.reserve(1, 1000), threading.Event()

    def messages():
        yield _fixed64(1, slot[1]) + _number(2, 1000) + _data(3, b"1" * 500)
        go_on.wait(20)
        yield _data(3, b"1" * 500)

    thread = threading.Thread(target=cache.stream, args=(messages(),))
    thread.start()
    time.sleep(0.3)
    refused(grpc.StatusCode.ABORTED, cache.send, slot, b"2" * 1000)
    refused(grpc.StatusCode.FAILED_PRECONDITION, cache.seal, slot, 1)
    go_on.set()
    thread.join()
    cache.seal(slot, 1)
    assert cache.receive(1) == b"1" * 1000


def test_clients_that_send_nothing_do_not_hold_up_the_others(cache):
    go_on = threading.Event()

    def nothing():
        go_on.wait(20)
        yield from ()

    channel = cache._channel.stream_unary("/kvcache.proto.NodeData/Write")
    idle = [channel.future(nothing()) for _ in range(90)]
    time.sleep(0.3)
    started = time.monotonic()
    slot = cache.reserve(1, MiB)
    cache.send(slot, b"x" * MiB)
    cache.seal(slot, 1)
    assert cache.receive(1) == b"x" * MiB
    assert time.monotonic() - started < 5
    go_on.set()
    for call in idle:
        assert call.exception(20).code() == grpc.StatusCode.INVALID_ARGUMENT
