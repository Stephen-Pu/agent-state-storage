"""What a node checks before it takes calls and before it talks to etcd."""

from __future__ import annotations

import socket
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from conftest import _node_binary


@pytest.fixture
def etcd():
    """An address that counts the requests it gets, and answers none of them."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.server.requests += 1
            self.send_error(503)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.requests = 0
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def _free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        return s.getsockname()[1]


def _run(etcd, *args: str, seconds: float = 3.0) -> tuple[int | None, bool, str]:
    """Start a cluster node. Returns its exit code (None: it kept running),
    whether it took connections for calls, and what it printed."""
    binary = _node_binary()
    if binary is None:
        pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
    port = _free_port()
    node = subprocess.Popen(
        [str(binary), "--grpc-port", str(port), "--node-id", "n1",
         "--advertise-host", "127.0.0.1", *args],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    served = False
    deadline = time.monotonic() + seconds
    while node.poll() is None and time.monotonic() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            served = True
        except OSError:
            pass
        if served and etcd.requests:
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
