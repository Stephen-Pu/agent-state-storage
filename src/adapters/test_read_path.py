"""Reading a cached value through each adapter: the right bytes or none, and no handle left."""

from __future__ import annotations

import os
import shutil
import uuid

import pytest

pytest.importorskip("cffi", reason="cffi is required for the C ABI tests")

from kvcache_aibrix import AIBrixKVConnector, AsyncAIBrixKVConnector
from kvcache_core import KVCacheError
from kvcache_dynamo import AsyncDynamoKVBMConnector, DynamoKVBMConnector
from kvcache_lmdeploy import AsyncLMDeployBlockCache, LMDeployBlockCache
from kvcache_mii import AsyncMIIKVCache, MIIKVCache
from kvcache_sglang import AsyncSGLangKVBackend, SGLangKVBackend
from kvcache_tgi import AsyncTGIPrefixCache, TGIPrefixCache
from kvcache_vllm import VllmKVConnector
from kvcache_vllm.async_load import AsyncLoadDriver

if os.environ.get("KVCACHE_LIB"):
    HAVE_LIBRARY = os.path.isfile(os.environ["KVCACHE_LIB"])
else:
    HAVE_LIBRARY = shutil.which("cmake") is not None
pytestmark = pytest.mark.skipif(not HAVE_LIBRARY, reason="libkvcache.so not available")

BPT = 64
# class, write, read, start an asynchronous read, collect it
ADAPTERS = [
    (AIBrixKVConnector, "put", "get", None, None),
    (AsyncAIBrixKVConnector, "put", "get", "prefetch", "pop"),
    (DynamoKVBMConnector, "offload", "onboard", None, None),
    (AsyncDynamoKVBMConnector, "offload", "onboard", "start_onboard", "take"),
    (LMDeployBlockCache, "add", "get", None, None),
    (AsyncLMDeployBlockCache, "add", "get", "prefetch", "collect"),
    (MIIKVCache, "put", "get", None, None),
    (AsyncMIIKVCache, "put", "get", "schedule_load", "collect"),
    (SGLangKVBackend, "store", "retrieve", None, None),
    (AsyncSGLangKVBackend, "store", "retrieve", "kick_off", "pop"),
    (TGIPrefixCache, "insert", "load", None, None),
    (AsyncTGIPrefixCache, "insert", "load", "prefill", "take"),
]
READERS = [(*a[:3], {}) for a in ADAPTERS] + [
    (*a[:3], {"compress": True}) for a in ADAPTERS if not a[3]]
every_reader = pytest.mark.parametrize(
    "adapter", READERS, ids=lambda a: a[0].__name__ + ("-compress" if a[3] else ""))
every_adapter = pytest.mark.parametrize("adapter", ADAPTERS, ids=lambda a: a[0].__name__)
every_async = pytest.mark.parametrize("adapter", [a for a in ADAPTERS if a[3]],
                                      ids=lambda a: a[0].__name__)


def value(n_tokens: int, bytes_per_token: int = BPT) -> bytes:
    """Every token has bytes of its own."""
    return b"".join(bytes([t + 1]) * bytes_per_token for t in range(n_tokens))


def tokens(n: int) -> list[int]:
    return list(range(1000, 1000 + n))


class Handles:
    """Counts the handles that a connector takes and gives back."""

    def __init__(self, cx):
        self.open = 0
        lookup, release = cx.lookup, cx.release

        def counted_lookup(toks):
            hit = lookup(toks)
            self.open += hit is not None
            return hit

        def counted_release(handle):
            release(handle)
            self.open -= 1

        cx.lookup, cx.release = counted_lookup, counted_release


@pytest.fixture
def model() -> str:
    return uuid.uuid4().hex


@every_adapter
@pytest.mark.parametrize("n", [16, 32, 33, 40, 47])
def test_whole_chunks_of_any_length(adapter, model, n):
    cls, write, read, *_ = adapter
    with cls("t", model, BPT) as kv:
        handles = Handles(kv._cx)
        getattr(kv, write)(tokens(n), value(n))
        assert getattr(kv, read)(tokens(n)) == value(n // 16 * 16)
        assert handles.open == 0


@every_async
@pytest.mark.parametrize("n", [32, 40])
def test_async_whole_chunks_of_any_length(adapter, model, n):
    cls, write, _, start, collect = adapter
    with cls("t", model, BPT) as kv:
        handles = Handles(kv._cx)
        getattr(kv, write)(tokens(n), value(n))
        assert getattr(kv, start)("r", tokens(n)) == 32
        assert getattr(kv, collect)("r") == value(32)
        assert handles.open == 0


# What is missing must not be made up of zeros.
@every_async
def test_async_value_that_is_too_short_raises(adapter, model):
    cls, write, _, start, collect = adapter
    with cls("t", model, BPT // 2) as other, cls("t", model, BPT) as kv:
        getattr(other, write)(tokens(32), value(32, BPT // 2))
        handles = Handles(kv._cx)
        getattr(kv, start)("r", tokens(32))
        with pytest.raises(ValueError, match="1024 bytes, not 2048"):
            getattr(kv, collect)("r")
        assert handles.open == 0


@every_adapter
@pytest.mark.parametrize("written_with", [BPT // 2, BPT * 2, BPT + 5])
@pytest.mark.parametrize("n", [16, 40])
def test_value_of_another_layout_is_a_miss(adapter, model, written_with, n):
    cls, write, read, *_ = adapter
    with cls("t", model, written_with) as other, cls("t", model, BPT) as kv:
        getattr(other, write)(tokens(n), value(n, written_with))
        handles = Handles(kv._cx)
        assert getattr(kv, read)(tokens(n)) is None
        assert handles.open == 0


@pytest.mark.parametrize("written_with", [BPT // 2, BPT * 2, BPT + 4])
def test_compressed_value_of_another_layout_is_a_miss(model, written_with):
    with SGLangKVBackend("t", model, written_with, compress=True) as other, \
            SGLangKVBackend("t", model, BPT, compress=True) as kv:
        other.store(tokens(40), bytes(40 * written_with))
        assert other.retrieve(tokens(40)) == bytes(32 * written_with)
        handles = Handles(kv._cx)
        assert kv.retrieve(tokens(40)) is None
        assert handles.open == 0


@every_reader
def test_value_evicted_after_the_lookup_is_a_miss(adapter, model):
    cls, write, read, options = adapter
    with cls("t", model, BPT, **options) as kv:
        getattr(kv, write)(tokens(32), bytes(32 * BPT))
        handles = Handles(kv._cx)

        def gone(*_):
            raise KVCacheError("kv_fetch", -3)

        kv._cx.fetch = gone
        assert getattr(kv, read)(tokens(32)) is None
        assert handles.open == 0


@every_reader
def test_failed_read_leaves_no_handle(adapter, model):
    cls, write, read, options = adapter
    with cls("t", model, BPT, **options) as kv:
        getattr(kv, write)(tokens(32), bytes(32 * BPT))
        handles = Handles(kv._cx)

        def broken(*_):
            raise KVCacheError("kv_fetch", -13)

        kv._cx.fetch = broken
        with pytest.raises(KVCacheError):
            getattr(kv, read)(tokens(32))
        assert handles.open == 0


@pytest.mark.parametrize("compress", [False, True])
def test_vllm_asks_again_for_the_same_request(model, compress):
    with VllmKVConnector("t", model, BPT, compress=compress) as c:
        c.save("w", tokens(32), bytes(32 * BPT))
        handles = Handles(c._cx)
        for _ in range(3):
            assert c.get_num_new_matched_tokens("r", tokens(32), 0) == 32
        assert c.get_num_new_matched_tokens("r", tokens(5), 0) == 0  # now a miss
        assert handles.open == 0
        assert c.get_num_new_matched_tokens("r", tokens(32), 0) == 32
        dst = bytearray(b"x" * (32 * BPT + 8))  # the engine's may be larger
        c.wait_for_layer_load("r", c.start_load_kv("r", dst))
        assert dst == bytes(32 * BPT) + b"x" * 8
        c.release("r")
        assert handles.open == 0


# The order of the bytes is up to the engine, so a part of them is of no use.
@pytest.mark.parametrize("n, written_with", [(40, BPT), (32, BPT // 2), (32, BPT * 2)])
def test_vllm_reports_only_what_it_can_load(model, n, written_with):
    with VllmKVConnector("t", model, written_with) as other, VllmKVConnector("t", model, BPT) as c:
        other.save("w", tokens(n), value(n, written_with))
        handles = Handles(c._cx)
        assert c.get_num_new_matched_tokens("r", tokens(n), 0) == 0
        assert handles.open == 0


def test_vllm_failed_load_is_not_taken_for_data():
    class Broken:
        def start_load_kv(self, rid, dst):
            raise KVCacheError("kv_fetch", -3)

    driver = AsyncLoadDriver(Broken())
    driver.kick_off("r", bytearray(8))
    driver._executor.shutdown(wait=True)
    with pytest.raises(KVCacheError):
        driver.pop_staging("r")
