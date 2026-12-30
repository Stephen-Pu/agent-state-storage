"""What a node checks before it takes calls and before it talks to etcd."""

from __future__ import annotations

import hashlib
import os
import socket
import subprocess
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import grpc
import pytest

from conftest import _node_binary


@pytest.fixture
def etcd():
    """An address that notes the requests it gets, and answers none of them."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.server.requests.append(self.path)
            self.send_error(503)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.requests = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def _free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        return s.getsockname()[1]


def _run(etcd, *args: str, seconds: float = 3.0, env: dict[str, str] | None = None,
         until: Callable[[list[str]], bool] = bool) -> tuple[int | None, bool, str]:
    """Start a cluster node and wait until it serves and its requests to etcd are
    as `until` says. Returns its exit code (None: it kept running), whether it
    took connections for calls, and what it printed."""
    binary = _node_binary()
    if binary is None:
        pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
    port = _free_port()
    node = subprocess.Popen(
        [str(binary), "--grpc-port", str(port), "--node-id", "n1",
         "--advertise-host", "127.0.0.1", *args],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        env={**os.environ, **(env or {})},
    )
    served = False
    deadline = time.monotonic() + seconds
    while node.poll() is None and time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            served = True
        except OSError:
            pass
        if served and until(etcd.requests):
            break
    code = node.poll()
    if code is None:
        node.kill()
    return code, served, node.communicate()[0]


def test_starts_inside_the_boundary(etcd):
    code, served, log = _run(
        etcd, "--metrics-port", "0", "--regulated-mode", "--boundary-allow", "127.0.0.1",
        "--etcd-endpoints", f"127.0.0.1:{etcd.server_port}", seconds=15,
    )
    assert code is None and served and etcd.requests, log


@pytest.mark.parametrize("outside", ["etcd.example:2379", "http://[2001:db8::1]:2379"])
def test_every_etcd_address_must_be_inside_the_boundary(etcd, outside):
    code, served, log = _run(
        etcd, "--metrics-port", "0", "--regulated-mode", "--boundary-allow", "127.0.0.1",
        "--etcd-endpoints", f"127.0.0.1:{etcd.server_port},{outside}",
    )
    assert code == 1 and "out of boundary" in log, log
    assert not served and not etcd.requests, log


def test_metrics_port_in_use(etcd):
    with socket.create_server(("0.0.0.0", 0)) as other:
        code, served, log = _run(
            etcd, "--metrics-port", str(other.getsockname()[1]),
            "--etcd-endpoints", f"127.0.0.1:{etcd.server_port}",
        )
    assert code == 1, log
    assert not served and not etcd.requests, log


def _cluster(etcd) -> list[str]:
    return ["--metrics-port", "0", "--etcd-endpoints", f"127.0.0.1:{etcd.server_port}"]


@pytest.mark.parametrize("env", [{}, {"KVCACHE_KV_FORWARDING": "on"}])
def test_a_cluster_node_looks_for_the_others(etcd, env):
    both = {"/v3/lease/grant", "/v3/kv/range"}
    code, served, log = _run(etcd, *_cluster(etcd), env=env, until=both.issubset, seconds=15)
    assert code is None and served, log
    assert both <= set(etcd.requests), log


def test_a_node_can_register_without_sharing_cached_kv(etcd):
    code, served, log = _run(
        etcd, *_cluster(etcd), env={"KVCACHE_KV_FORWARDING": "off"}, seconds=15,
        until=lambda requests: len(requests) >= 2)
    assert code is None and served, log
    assert set(etcd.requests) == {"/v3/lease/grant"}, log


def test_forwarding_is_on_or_off(etcd):
    code, served, log = _run(etcd, *_cluster(etcd), env={"KVCACHE_KV_FORWARDING": "no"})
    assert code == 2 and "KVCACHE_KV_FORWARDING" in log, log
    assert not served and not etcd.requests, log


@pytest.mark.parametrize("env", [
    {"KVCACHE_TIER_DRAM_BYTES": "lots"},
    {"KVCACHE_TIER_PINNED_BYTES": "1.5Gi"},
    {"KVCACHE_MAX_ENTRY_BYTES": "64Mi"},  # more than the write buffer has
    {"KVCACHE_TIER_DRAM_BYTES": "1000Ti"},  # more than the machine has
])
def test_does_not_start_with_a_cache_size_it_cannot_have(etcd, env):
    code, served, log = _run(etcd, *_cluster(etcd), env=env)
    assert code == 2 and next(iter(env)) in log, log
    assert not served and not etcd.requests, log


@pytest.mark.parametrize("env", [
    {"KVCACHE_TIER_NVME_PATH": "/tmp/nvme.bin"}, {"KVCACHE_TIER_NVME_BYTES": "1Ti"}])
def test_says_that_the_nvme_tier_is_not_used(etcd, env):
    code, served, log = _run(etcd, *_cluster(etcd), env=env, seconds=15)
    assert code is None and served and next(iter(env)) in log, log


class _Cache:
    """The cached-KV calls these tests need. The SDK has no client for this service."""

    def __init__(self, address: str):
        self._channel = grpc.insecure_channel(address)

    def _call(self, method: str, *fields: bytes) -> bytes:
        return self._channel.unary_unary(f"/kvcache.proto.NodeData/{method}")(
            b"".join(fields), timeout=10)

    def reserve(self, entry: int, size: int) -> bytes:
        """The handle of the new entry, as a field for the other calls."""
        tenant = hashlib.sha1(b"t").digest()[:16]
        locator = (_data(1, tenant) + _fixed64(2, 7) + _data(3, b"%016d" % entry)
                   + _data(4, _number(6, 32)) + _number(5, 1))
        return self._call("Reserve", _data(1, locator), _number(2, size))[:9]

    def write(self, entry: int, size: int) -> None:
        handle = self.reserve(entry, size)
        self._call("Publish", handle, _number(2, size))
        self._call("Seal", handle, _data(2, self._tokens(entry)))

    def has(self, entry: int) -> bool:
        answer = self._call("Lookup", _data(1, b"t"), _fixed64(2, 7), _data(3, self._tokens(entry)))
        return answer.startswith(_number(1, 1))

    @staticmethod
    def _tokens(entry: int) -> bytes:
        return b"".join(_varint(1000 * entry + k + 1) for k in range(32))


def _varint(n: int) -> bytes:
    return bytes([n & 127 | 128]) + _varint(n >> 7) if n > 127 else bytes([n])


def _number(field: int, n: int) -> bytes:
    return _varint(field << 3) + _varint(n)


def _fixed64(field: int, n: int) -> bytes:
    return _varint(field << 3 | 1) + n.to_bytes(8, "little")


def _data(field: int, value: bytes) -> bytes:
    return _varint(field << 3 | 2) + _varint(len(value)) + value


def test_the_largest_cached_entry_can_be_chosen(fresh_node, monkeypatch):
    node, MiB = fresh_node, 1 << 20

    def refusal(size: int) -> grpc.StatusCode:
        with pytest.raises(grpc.RpcError) as e:
            _Cache(node.address).reserve(1, size)
        return e.value.code()

    _Cache(node.address).reserve(1, 4 * MiB)
    # Not RESOURCE_EXHAUSTED: trying again later cannot help.
    assert refusal(4 * MiB + 1) is grpc.StatusCode.INVALID_ARGUMENT
    node.stop()
    monkeypatch.setenv("KVCACHE_TIER_PINNED_BYTES", "128Mi")
    monkeypatch.setenv("KVCACHE_TIER_DRAM_BYTES", "256Mi")
    monkeypatch.setenv("KVCACHE_MAX_ENTRY_BYTES", "64Mi")
    node.start()
    _Cache(node.address).reserve(1, 64 * MiB)
    assert refusal(64 * MiB + 1) is grpc.StatusCode.INVALID_ARGUMENT
    _Cache(node.address).reserve(1, 64 * MiB)
    assert refusal(1) is grpc.StatusCode.RESOURCE_EXHAUSTED  # both are lent


def test_the_memory_for_cached_entries_can_be_chosen(fresh_node, monkeypatch):
    node, size = fresh_node, 4 << 20

    def kept() -> int:
        cache = _Cache(node.address)
        for entry in range(40):
            cache.write(entry, size)
        return sum(cache.has(entry) for entry in range(40))

    assert kept() == 16  # 64 MiB
    node.stop()
    monkeypatch.setenv("KVCACHE_TIER_DRAM_BYTES", "128Mi")
    node.start()
    assert kept() == 32
