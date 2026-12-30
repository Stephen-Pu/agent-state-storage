"""A download that fails after its first chunks must never look complete."""

from __future__ import annotations

import asyncio
import threading
from concurrent import futures

import grpc
import pytest

from agent_state_storage import AgentStateError, AsyncClient, Client
from agent_state_storage._proto import agentstate_pb2 as pb
from agent_state_storage._proto import agentstate_pb2_grpc as pb_grpc


class BrokenNode(pb_grpc.AgentStateServicer):
    """Sends two chunks of every blob, then fails; or waits, for the blob "slow"."""

    def __init__(self):
        self.cancelled = threading.Event()

    def GetBlob(self, request, context):
        context.add_callback(self.cancelled.set)
        yield pb.BlobChunk(data=b"first ")
        yield pb.BlobChunk(data=b"second ")
        if request.name == "slow":
            self.cancelled.wait(10)
            return
        context.abort(grpc.StatusCode.DATA_LOSS, "blob is damaged")


@pytest.fixture
def broken():
    node = BrokenNode()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    pb_grpc.add_AgentStateServicer_to_server(node, server)
    node.address = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
    server.start()
    yield node
    server.stop(None).wait()


def test_get_blob_raises(broken):
    with Client(broken.address, tenant="t") as c, pytest.raises(AgentStateError) as e:
        c.get_blob("b")
    assert e.value.code == grpc.StatusCode.DATA_LOSS


def test_open_blob_raises_after_the_chunks(broken):
    got = []
    with Client(broken.address, tenant="t") as c, pytest.raises(AgentStateError, match="damaged"):
        for chunk in c.open_blob("b"):
            got.append(chunk)
    assert got == [b"first ", b"second "]


async def test_async_get_blob_raises(broken):
    async with AsyncClient(broken.address, tenant="t") as c:
        with pytest.raises(AgentStateError) as e:
            await c.get_blob("b")
    assert e.value.code == grpc.StatusCode.DATA_LOSS


async def test_async_open_blob_raises_after_the_chunks(broken):
    got = []
    async with AsyncClient(broken.address, tenant="t") as c:
        with pytest.raises(AgentStateError, match="damaged"):
            async for chunk in await c.open_blob("b"):
                got.append(chunk)
    assert got == [b"first ", b"second "]


def test_leaving_early_ends_the_download(broken):
    with Client(broken.address, tenant="t") as c:
        chunks = c.open_blob("slow")
        assert next(chunks) == b"first "
        chunks.close()
        assert broken.cancelled.wait(5)


async def test_async_leaving_early_ends_the_download(broken):
    async with AsyncClient(broken.address, tenant="t") as c:
        chunks = await c.open_blob("slow")
        assert await anext(chunks) == b"first "
        await chunks.aclose()
        assert broken.cancelled.wait(5)


@pytest.fixture
def snapshot_files(monkeypatch):
    """The temporary files that snapshot downloads open."""
    agents = pytest.importorskip("agent_state_storage.openai_agents")
    files = []
    real = agents.tempfile.SpooledTemporaryFile
    monkeypatch.setattr(agents.tempfile, "SpooledTemporaryFile",
                        lambda **kw: files.append(real(**kw)) or files[-1])
    return files


async def test_failed_snapshot_download_closes_its_file(broken, snapshot_files):
    from agent_state_storage.openai_agents import AgentStateSnapshotClient

    async with AsyncClient(broken.address, tenant="t") as c:
        with pytest.raises(AgentStateError, match="damaged"):
            await AgentStateSnapshotClient(c).download("s")
    assert [f.closed for f in snapshot_files] == [True]


async def test_cancelled_snapshot_download_closes_its_file(broken, snapshot_files):
    from agent_state_storage.openai_agents import AgentStateSnapshotClient

    async with AsyncClient(broken.address, tenant="t") as c:
        client = AgentStateSnapshotClient(c, prefix="")
        task = asyncio.create_task(client.download("slow"))
        while not snapshot_files or snapshot_files[0].tell() < len(b"first second "):
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert broken.cancelled.wait(5)
    assert [f.closed for f in snapshot_files] == [True]
