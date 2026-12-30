"""Phase A6 — VllmKVConnector lossy KV-tensor compression on the hot path.

Unlike the SGLang/AIBrix adapters (whose retrieve is a synchronous
``bytes`` return), vLLM's load path is two-phase — ``start_load_kv``
issues an async fetch into an engine-owned buffer and
``wait_for_layer_load`` blocks for it. The compressed mode therefore
fetches the variable-size codec blob into an internal buffer in
``start_load_kv`` and only decodes + copies into the engine buffer once
``wait_for_layer_load`` confirms the fetch landed. These tests exercise
that two-phase decode through the live C ABI.

Skipped (not failed) if libkvcache.so or cffi aren't available — same
gate the other vLLM tests use.
"""

from __future__ import annotations

import array
import os
import shutil

import pytest

cffi = pytest.importorskip("cffi", reason="cffi is required for the C ABI tests")

from kvcache_vllm import VllmKVConnector

CHUNK = 16
BYTES_PER_TOKEN = 64
ELEMS = BYTES_PER_TOKEN // 4


def _have_library() -> bool:
    if os.environ.get("KVCACHE_LIB"):
        return os.path.isfile(os.environ["KVCACHE_LIB"])
    return shutil.which("cmake") is not None


def _smooth_kv_bytes(n_tokens: int) -> bytes:
    # Smooth along the token axis so the codec's per-token DPCM + int8
    # quantization reconstructs within tolerance.
    vals = [1.0 + 0.01 * t + 0.1 * (e % 5)
            for t in range(n_tokens) for e in range(ELEMS)]
    return array.array("f", vals).tobytes()


pytestmark = pytest.mark.skipif(not _have_library(),
                                 reason="libkvcache.so not available")


def test_compressed_save_then_two_phase_load_round_trip():
    tokens = list(range(82000, 82000 + 2 * CHUNK))
    payload = _smooth_kv_bytes(len(tokens))
    with VllmKVConnector(tenant_id="vllm-zc", model_id="vllm-zc-rt",
                         bytes_per_token=BYTES_PER_TOKEN,
                         compress=True) as conn:
        # Save compresses + seals the codec blob.
        conn.save("seed", tokens, payload)
        conn.wait_for_save("seed")
        conn.release("seed")

        # A second request hits the cached prefix.
        rid = "load"
        extra = conn.get_num_new_matched_tokens(rid, tokens,
                                                 num_computed_tokens=0)
        assert extra == 2 * CHUNK

        # Two-phase load: start_load_kv fetches the blob into an internal
        # buffer; wait_for_layer_load decodes into the engine buffer.
        dst = bytearray(2 * CHUNK * BYTES_PER_TOKEN)
        cid = conn.start_load_kv(rid, dst)
        conn.wait_for_layer_load(rid, cid)

        orig = array.array("f"); orig.frombytes(payload)
        rec = array.array("f"); rec.frombytes(bytes(dst))
        assert len(rec) == len(orig)
        # Lossy: reconstruction within the int8 quantization step.
        assert max(abs(a - b) for a, b in zip(orig, rec)) < 0.01

        loaded, _ = conn.get_finished([rid])
        assert loaded == {rid}
        conn.release(rid)


def test_compressed_stored_smaller_than_raw():
    tokens = list(range(83000, 83000 + 4 * CHUNK))
    payload = _smooth_kv_bytes(len(tokens))
    with VllmKVConnector(tenant_id="vllm-zc", model_id="vllm-zc-size",
                         bytes_per_token=BYTES_PER_TOKEN,
                         compress=True) as conn:
        conn.save("seed", tokens, payload)
        # Peek at the sealed slot via a fresh lookup through the inner cx.
        hit = conn._cx.lookup(tokens)
        assert hit is not None
        stored = conn._cx.stored_bytes(hit.handle)
        conn._cx.release(hit.handle)
        assert stored < len(payload)
        conn.release("seed")


@pytest.mark.parametrize("written_with", [BYTES_PER_TOKEN // 2, BYTES_PER_TOKEN * 2])
def test_compressed_value_of_another_shape_raises(written_with):
    tokens = list(range(84000, 84000 + 2 * CHUNK))
    model = f"vllm-zc-shape-{written_with}"
    with VllmKVConnector("vllm-zc", model, written_with, compress=True) as other, \
            VllmKVConnector("vllm-zc", model, BYTES_PER_TOKEN, compress=True) as conn:
        other.save("seed", tokens, array.array("f", [1.0] * (32 * written_with // 4)).tobytes())
        assert conn.get_num_new_matched_tokens("r", tokens, 0) == 32
        dst = bytearray(b"\xee" * (32 * BYTES_PER_TOKEN))
        cid = conn.start_load_kv("r", dst)
        with pytest.raises(ValueError, match=f"{written_with // 4} floats"):
            conn.wait_for_layer_load("r", cid)
        assert dst == b"\xee" * (32 * BYTES_PER_TOKEN)  # not shorter either
        assert conn.get_finished(["r"]) == (set(), set())


def test_compressed_value_with_too_few_tokens_raises():
    tokens = list(range(86000, 86000 + 2 * CHUNK))
    with VllmKVConnector("vllm-zc", "vllm-zc-few", BYTES_PER_TOKEN, compress=True) as conn:
        blob = conn._cx.compress_kv([1.0] * (CHUNK * ELEMS), CHUNK, ELEMS)
        r = conn._cx.reserve(conn._cx.make_locator(tokens), len(blob))
        conn._cx.write_into_slot(r.slot_addr, blob)
        conn._cx.publish(r.handle, len(blob))
        conn._cx.seal(r.handle, tokens)
        assert conn.get_num_new_matched_tokens("r", tokens, 0) == 32
        dst = bytearray(b"\xee" * (32 * BYTES_PER_TOKEN))
        with pytest.raises(ValueError, match="has 16 tokens"):
            conn.wait_for_layer_load("r", conn.start_load_kv("r", dst))
        assert dst == b"\xee" * (32 * BYTES_PER_TOKEN)


# The compressed mode takes one token after the other, so an end can be cut off.
def test_compressed_prompt_that_does_not_fill_its_last_chunk():
    tokens = list(range(85000, 85040))
    with VllmKVConnector("vllm-zc", "vllm-zc-tail", BYTES_PER_TOKEN, compress=True) as conn:
        payload = _smooth_kv_bytes(40)
        conn.save("seed", tokens, payload)
        assert conn.get_num_new_matched_tokens("r", tokens, 0) == 32
        dst = bytearray(b"\xee" * (40 * BYTES_PER_TOKEN))
        conn.wait_for_layer_load("r", conn.start_load_kv("r", dst))
        want, got = array.array("f", payload)[:32 * ELEMS], array.array("f", bytes(dst))[:32 * ELEMS]
        assert max(abs(a - b) for a, b in zip(want, got)) < 0.01
        assert dst[32 * BYTES_PER_TOKEN:] == b"\xee" * (8 * BYTES_PER_TOKEN)


def test_compress_requires_fp32_aligned():
    with pytest.raises(ValueError):
        VllmKVConnector(tenant_id="t", model_id="m",
                        bytes_per_token=66, compress=True)
