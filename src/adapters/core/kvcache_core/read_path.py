"""Reading a cached value, shared by the engine adapters."""

from __future__ import annotations

from typing import Optional, Sequence

from .connector import KVCacheError

CHUNK_TOKENS = 16
KV_E_NOT_FOUND = -3


def retrieve(cx, tokens: Sequence[int], bytes_per_token: int) -> Optional[bytes]:
    """The bytes of the longest cached prefix of ``tokens``, or ``None``.

    For values that hold ``bytes_per_token`` bytes for each token, one token after
    the other. One whose length does not fit is a miss, and so is one that is evicted
    between the lookup and the fetch. The length does not tell every other layout:
    16 tokens of 68 bytes look like 17 of 64.
    """
    hit = cx.lookup(tokens)
    if hit is None:
        return None
    try:
        # Lookups match whole chunks; the value may have up to 15 tokens more.
        beyond, rest = divmod(cx.stored_bytes(hit.handle), bytes_per_token)
        if rest or not 0 <= beyond - hit.matched_tokens < CHUNK_TOKENS:
            return None
        buf = bytearray(hit.matched_tokens * bytes_per_token)
        cx.wait(cx.fetch(hit.handle, buf))
        return bytes(buf)
    except KVCacheError as e:
        if e.status == KV_E_NOT_FOUND:
            return None
        raise
    finally:
        cx.release(hit.handle)
