"""A connector finds what was written for its tenant and model, and nothing else."""

from __future__ import annotations

import os
import shutil
import uuid

import pytest

pytest.importorskip("cffi", reason="cffi is required for the C ABI tests")

from kvcache_core import KVCacheConnector

if os.environ.get("KVCACHE_LIB"):
    HAVE_LIBRARY = os.path.isfile(os.environ["KVCACHE_LIB"])
else:
    HAVE_LIBRARY = shutil.which("cmake") is not None
pytestmark = pytest.mark.skipif(not HAVE_LIBRARY, reason="libkvcache.so not available")

TOKENS = list(range(3000, 3032))


def found(tenant: str, model: str) -> bool:
    with KVCacheConnector(tenant, model) as cx:
        hit = cx.lookup(TOKENS)
        if hit:
            cx.release(hit.handle)
        return hit is not None


# Names of different lengths, because they lie in memory of different sizes.
@pytest.mark.parametrize("length", [1, 8, 20, 40, 100, 1000])
def test_each_tenant_and_model_has_its_own_entries(length):
    tenant, model = (uuid.uuid4().hex + "x" * length for _ in range(2))
    assert not found(tenant, model)
    with KVCacheConnector(tenant, model) as cx:
        r = cx.reserve(cx.make_locator(TOKENS), 2048)
        cx.write_into_slot(r.slot_addr, bytes(2048))
        cx.publish(r.handle, 2048)
        cx.seal(r.handle, TOKENS)
    assert found(tenant, model)
    for other in range(20):
        assert not found(f"{other}{tenant}", model)
        assert not found(tenant, f"{other}{model}")
