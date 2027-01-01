"""`timeout` for blobs: how long a transfer may stand still, not how long it may take."""

from __future__ import annotations

import asyncio
import os
import signal
import threading
import time
from concurrent import futures

import grpc
import pytest

from agent_state_storage import AgentStateError, AsyncClient, Client
from agent_state_storage._proto import agentstate_pb2 as pb
from agent_state_storage._proto import agentstate_pb2_grpc as pb_grpc

TIMEOUT = 0.4
BIG = b"x" * (16 << 20)  # more than is sent ahead to a node that does not read


class StalledNode(pb_grpc.AgentStateServicer):
    """The name of a blob says where the node stops."""

    def __init__(self):
        self.end = threading.Event()
        self.cancelled = threading.Event()
        self.receives = threading.Event()

    def GetBlob(self, request, context):
        context.add_callback(self.cancelled.set)
        if request.name == "stop":
            self.end.wait(10)
        for i in range(6):
            if request.name == "slow":
                time.sleep(0.25)
            yield pb.BlobChunk(data=b"%d" % i)
            if request.name == "stop-later":
                self.end.wait(10)

    def PutBlob(self, chunks, context):
        context.add_callback(self.cancelled.set)
        name, size = None, 0
        for c in chunks:
            self.receives.set()
            name = name or c.name
            if name == "stop":
                self.end.wait(10)
            if name == "slow":
                time.sleep(0.04)
            size += len(c.data)
        if name == "stop-later":
            self.end.wait(10)
        return pb.PutBlobResponse(size=size)


@pytest.fixture
def stalled():
    node = StalledNode()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    pb_grpc.add_AgentStateServicer_to_server(node, server)
    node.address = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
    server.start()
    yield node
    node.end.set()
    server.stop(None).wait()


class SlowFile:
    """A file that takes longer than the timeout for its second chunk."""

    def __init__(self):
        self.parts = [b"a", b"b", b""]

    def read(self, _size):
        if len(self.parts) == 2:
            time.sleep(TIMEOUT * 2)
        return self.parts.pop(0)


def ends_in_time(start: float, e) -> None:
    assert e.value.code == grpc.StatusCode.DEADLINE_EXCEEDED
    assert TIMEOUT * 0.9 < time.monotonic() - start < TIMEOUT + 2


@pytest.mark.parametrize("name", ["stop", "stop-later"])
@pytest.mark.parametrize("call", ["get_blob", "put_blob"])
def test_stalled_transfer_ends(stalled, name, call):
    with Client(stalled.address, "t", timeout=TIMEOUT) as c:
        start = time.monotonic()
        with pytest.raises(AgentStateError) as e:
            c.get_blob(name) if call == "get_blob" else c.put_blob(name, BIG)
        ends_in_time(start, e)
        assert stalled.cancelled.wait(5), "the call goes on at the node"


@pytest.mark.parametrize("name", ["stop", "stop-later"])
@pytest.mark.parametrize("call", ["get_blob", "put_blob"])
async def test_async_stalled_transfer_ends(stalled, name, call):
    async with AsyncClient(stalled.address, "t", timeout=TIMEOUT) as c:
        start = time.monotonic()
        with pytest.raises(AgentStateError) as e:
            await (c.get_blob(name) if call == "get_blob" else c.put_blob(name, BIG))
        ends_in_time(start, e)
        assert stalled.cancelled.wait(5), "the call goes on at the node"


# Up to 8 MiB are sent ahead. The node needs 0.3 s for them, and 2 s for all.
SLOW = b"x" * (48 << 20)


def test_slow_transfer_may_take_longer(stalled):
    with Client(stalled.address, "t", timeout=1) as c:
        assert c.get_blob("slow") == b"012345"
        assert c.put_blob("slow", SLOW) == len(SLOW)


async def test_async_slow_transfer_may_take_longer(stalled):
    async with AsyncClient(stalled.address, "t", timeout=1) as c:
        assert await c.get_blob("slow") == b"012345"
        assert await c.put_blob("slow", SLOW) == len(SLOW)


def test_time_the_caller_takes_does_not_count(stalled):
    with Client(stalled.address, "t", timeout=TIMEOUT) as c:
        got = []
        for chunk in c.open_blob("b"):
            got.append(chunk)
            if len(got) == 2:
                time.sleep(TIMEOUT * 2)
        assert b"".join(got) == b"012345"
        assert c.put_blob("b", SlowFile()) == 2


async def test_async_time_the_caller_takes_does_not_count(stalled):
    async with AsyncClient(stalled.address, "t", timeout=TIMEOUT) as c:
        got = []
        async for chunk in await c.open_blob("b"):
            got.append(chunk)
            if len(got) == 2:
                await asyncio.sleep(TIMEOUT * 2)
        assert b"".join(got) == b"012345"
        assert await c.put_blob("b", SlowFile()) == 2


def test_no_timeout(stalled):
    with Client(stalled.address, "t", timeout=None) as c:
        assert c.get_blob("slow") == b"012345"
        assert c.put_blob("b", BIG) == len(BIG)


async def test_async_no_timeout(stalled):
    async with AsyncClient(stalled.address, "t", timeout=None) as c:
        assert await c.get_blob("slow") == b"012345"
        assert await c.put_blob("b", BIG) == len(BIG)


def test_error_of_the_file_is_not_hidden(stalled):
    class Broken:
        reads = 0

        def read(self, _size):
            self.reads += 1
            if self.reads == 1:
                return b"x"
            # The node learns of the end only of a call that has reached it.
            stalled.receives.wait(5)
            raise OSError("disk gone")

    with Client(stalled.address, "t", timeout=TIMEOUT) as c:
        with pytest.raises(AgentStateError):
            c.put_blob("b", Broken())
        assert stalled.cancelled.wait(5)


async def test_giving_up_an_upload_ends_it_at_the_node(stalled):
    async with AsyncClient(stalled.address, "t") as c:
        task = asyncio.create_task(c.put_blob("stop-later", b"x"))
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stalled.cancelled.wait(5)


def test_closing_the_client_ends_an_upload(stalled):
    c = Client(stalled.address, "t")
    threading.Timer(0.2, c.close).start()
    with pytest.raises(AgentStateError) as e:
        c.put_blob("stop-later", b"x")
    assert e.value.code == grpc.StatusCode.CANCELLED


def test_client_can_be_closed_when_the_node_has_stopped(fresh_node):
    """What is already on its way is never taken by a process that has stopped."""
    c = Client(fresh_node.address, "t", timeout=TIMEOUT)
    c.put_blob("a", b"x")  # connects
    os.kill(fresh_node.pid, signal.SIGSTOP)
    try:
        with pytest.raises(AgentStateError) as e:
            c.put_blob("b", BIG)
        assert e.value.code == grpc.StatusCode.DEADLINE_EXCEEDED
        closing = threading.Thread(target=c.close, daemon=True)
        closing.start()
        closing.join(5)
        assert not closing.is_alive()
    finally:
        os.kill(fresh_node.pid, signal.SIGCONT)
