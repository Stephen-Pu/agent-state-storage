"""The bridge with a scheduler and a worker that share only the metadata, as in vLLM.

Runs without vLLM: only the base classes are needed, and a stand-in will do.
"""

from __future__ import annotations

import enum
import importlib
import os
import pickle
import shutil
import sys
import types
import uuid

import pytest

pytest.importorskip("cffi", reason="cffi is required for the C ABI tests")

if os.environ.get("KVCACHE_LIB"):
    HAVE_LIBRARY = os.path.isfile(os.environ["KVCACHE_LIB"])
else:
    HAVE_LIBRARY = shutil.which("cmake") is not None
pytestmark = pytest.mark.skipif(not HAVE_LIBRARY, reason="libkvcache.so not available")

BASE = "vllm.distributed.kv_transfer.kv_connector.v1.base"
BPT = 64  # two layers of 32 bytes for each token
LAYERS = ("layer0", "layer1")


class Role(enum.Enum):
    SCHEDULER = 0
    WORKER = 1


class ConnectorBase:
    def __init__(self, vllm_config, role):
        self._connector_metadata = None

    def bind_connector_metadata(self, metadata):
        self._connector_metadata = metadata

    def clear_connector_metadata(self):
        self._connector_metadata = None


@pytest.fixture
def make(monkeypatch):
    try:
        importlib.import_module(BASE)
        stand_in = False
    except ImportError:
        stand_in = True
        parts = BASE.split(".")
        for i in range(1, len(parts) + 1):
            monkeypatch.setitem(sys.modules, ".".join(parts[:i]), types.ModuleType(parts[i - 1]))
        sys.modules[BASE].KVConnectorBase_V1 = ConnectorBase
        sys.modules[BASE].KVConnectorRole = Role
        monkeypatch.delitem(sys.modules, "kvcache_vllm.vllm_bridge", raising=False)
    bridge = importlib.import_module("kvcache_vllm.vllm_bridge")
    model = uuid.uuid4().hex

    def make(role: str, **options):
        extra = {"tenant_id": "t", "model_id": model, "bytes_per_token": BPT, **options}
        config = types.SimpleNamespace(
            kv_transfer_config=types.SimpleNamespace(kv_connector_extra_config=extra))
        c = bridge.KVCacheVllmConnector(config, bridge.KVConnectorRole[role])
        c.register_kv_caches({name: None for name in LAYERS})
        return c

    yield make
    if stand_in:
        sys.modules.pop("kvcache_vllm.vllm_bridge", None)


def request(rid, tokens):
    return types.SimpleNamespace(request_id=rid, all_token_ids=tokens)


def save(worker, batch, cut=0):
    """``batch`` is a list of (request, tokens, byte for the first layer)."""
    for i, layer in enumerate(LAYERS):
        data = b"".join(bytes([mark + i]) * 32 * len(toks) for _, toks, mark in batch)
        worker.save_kv_layer(layer, data[:len(data) - cut],
                             request_ids=[rid for rid, _, _ in batch],
                             token_ids_by_request={rid: toks for rid, toks, _ in batch})
    worker.wait_for_save()


def load(worker, rid, n):
    dst = {layer: bytearray(b"\xee" * 32 * n) for layer in LAYERS}
    worker.start_load_kv(request_ids=[rid], layer_destinations={rid: dst})
    for layer in LAYERS:
        worker.wait_for_layer_load(layer)
    return [bytes(dst[layer]) for layer in LAYERS]


# With 16, 32 and 48 tokens, a third of the bytes is as long as the value of the second.
@pytest.mark.parametrize("lengths", [(32, 64), (16, 32, 48), (32, 32), (64,)])
def test_requests_of_one_batch_keep_their_own_bytes(make, lengths):
    c = make("WORKER")
    batch = [(f"w{i}", list(range(1000 * i, 1000 * i + n)), 10 * (i + 1))
             for i, n in enumerate(lengths)]
    save(c, batch)
    for rid, toks, mark in batch:
        n = len(toks)
        assert c.get_num_new_matched_tokens(request("r" + rid, toks), 0) == (n, False)
        assert load(c, "r" + rid, n) == [bytes([mark]) * 32 * n, bytes([mark + 1]) * 32 * n]


def test_batch_that_cannot_be_divided_is_not_saved(make, caplog):
    c = make("WORKER")
    a, b = list(range(32)), list(range(500, 564))
    save(c, [("a", a, 10), ("b", b, 20)], cut=1)
    assert "not saved" in caplog.text
    assert c.get_num_new_matched_tokens(request("r", a), 0) == (0, False)
    assert c.get_num_new_matched_tokens(request("s", b), 0) == (0, False)


# The value is one layer after the other. To cut its end off would put the last tokens
# of the first layer where the second begins, with the right length and no error.
@pytest.mark.parametrize("lengths", [(40,), (40, 64), (64, 40), (40, 40)])
def test_prompt_that_does_not_fill_its_last_chunk(make, lengths):
    c = make("WORKER")
    batch = {f"w{i}": list(range(1000 * i, 1000 * i + n)) for i, n in enumerate(lengths)}

    def rows(i, n):  # every token of every request and layer has a byte of its own
        return [b"".join(bytes([first + 100 * i + t]) * 32 for t in range(n))
                for first in (0, 50)]

    for layer, name in enumerate(LAYERS):
        c.save_kv_layer(name, b"".join(rows(i, n)[layer] for i, n in enumerate(lengths)),
                        request_ids=list(batch), token_ids_by_request=batch)
    c.wait_for_save()
    for i, (rid, toks) in enumerate(batch.items()):
        n = len(toks)
        hit, _ = c.get_num_new_matched_tokens(request("r" + rid, toks), 0)
        assert hit == (n if n % 16 == 0 else 0)
        if hit:
            assert load(c, "r" + rid, n) == rows(i, n)


def metadata(scheduler, *requests):
    """What reaches the worker."""
    output = types.SimpleNamespace(scheduled_new_reqs=list(requests))
    return pickle.loads(pickle.dumps(scheduler.build_connector_meta(output)))


@pytest.mark.parametrize("fields", [True, False])  # vLLM itself passes no request ids
def test_hit_that_the_worker_cannot_load_raises(make, fields):
    scheduler, worker = make("SCHEDULER"), make("WORKER")
    toks = list(range(32))
    save(worker, [("w", toks, 10)])
    assert scheduler.get_num_new_matched_tokens(request("r", toks), 0) == (32, False)
    worker.bind_connector_metadata(metadata(scheduler, request("r", toks)))
    with pytest.raises(RuntimeError, match="r"):
        load(worker, "r", 32) if fields else worker.start_load_kv(object())


def test_nothing_to_load_does_not_raise(make):
    scheduler, worker = make("SCHEDULER"), make("WORKER")
    toks = list(range(32))
    save(worker, [("w", toks, 10)])
    miss, computed = request("m", list(range(900, 932))), request("c", toks)
    assert scheduler.get_num_new_matched_tokens(miss, 0) == (0, False)
    assert scheduler.get_num_new_matched_tokens(computed, 32) == (0, False)
    worker.bind_connector_metadata(metadata(scheduler, miss, computed))
    worker.start_load_kv(object())
    worker.clear_connector_metadata()
    worker.start_load_kv(object())


@pytest.mark.parametrize("async_load", [False, True])
def test_hit_that_is_loaded_does_not_raise(make, async_load):
    c = make("WORKER", async_load=async_load)
    toks = list(range(32))
    save(c, [("w", toks, 10)])
    assert c.get_num_new_matched_tokens(request("r", toks), 0) == (32, async_load)
    c.bind_connector_metadata(metadata(c, request("r", toks)))
    assert load(c, "r", 32) == [bytes([10]) * 1024, bytes([11]) * 1024]
