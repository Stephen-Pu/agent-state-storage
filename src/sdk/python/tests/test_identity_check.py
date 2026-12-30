"""A node compares each request with the identities in etcd, and refuses nothing."""

from __future__ import annotations

import base64
import itertools
import json
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from agent_state_storage import Client, TlsConfig
from conftest import _node_binary

PREFIX = "/kvcache/identities/demo/"


@pytest.fixture
def etcd():
    """The part of etcd that a node reads. `hold` replaces what it holds."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path != "/v3/kv/range" or not self.server.up:
                return self.send_error(503)
            start, end = base64.b64decode(body["key"]), base64.b64decode(body.get("range_end", ""))
            kvs = [{"key": base64.b64encode(k.encode()).decode(),
                    "value": base64.b64encode(json.dumps(v).encode()).decode(),
                    "mod_revision": str(revision), "create_revision": "1"}
                   for k, (v, revision) in self.server.entries.items()
                   if start <= k.encode() and (k.encode() < end if end else k.encode() == start)]
            answer = json.dumps({"kvs": kvs, "count": str(len(kvs))}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.up, server.entries, revisions = True, {}, itertools.count(1)

    def hold(entries):
        now = next(revisions)
        old = server.entries
        server.entries = {k: old[k] if k in old and old[k][0] == v else (v, now)
                          for k, v in entries.items()}

    server.hold = hold
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def certs(tmp_path):
    if not shutil.which("openssl"):
        pytest.skip("needs openssl")

    def openssl(*args):
        subprocess.run(["openssl", *map(str, args)], check=True, capture_output=True)

    key = ["-newkey", "rsa:2048", "-nodes"]
    openssl("req", "-x509", *key, "-keyout", tmp_path / "ca.key", "-out", tmp_path / "ca.crt",
            "-subj", "/CN=ca", "-days", "2")
    (tmp_path / "ext").write_text("subjectAltName=DNS:localhost,IP:127.0.0.1\n")
    for name in ("node", "acme"):
        openssl("req", *key, "-keyout", tmp_path / f"{name}.key", "-out", tmp_path / f"{name}.csr",
                "-subj", f"/CN={name}")
        openssl("x509", "-req", "-in", tmp_path / f"{name}.csr", "-CA", tmp_path / "ca.crt",
                "-CAkey", tmp_path / "ca.key", "-CAcreateserial", "-days", "2",
                "-extfile", tmp_path / "ext", "-out", tmp_path / f"{name}.crt")
    return tmp_path


def _wait(what, seconds=15.0):
    deadline = time.monotonic() + seconds
    while not (found := what()):
        assert time.monotonic() < deadline, "waited too long"
        time.sleep(0.05)
    return found


def test_compares_and_refuses_nothing(etcd, certs):
    binary = _node_binary()
    if binary is None:
        pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
    entry = {"cn": "acme", "tenant": "acme"}
    other_cluster = {"/kvcache/identities/demo-2/t/acme": entry}
    etcd.up = False
    etcd.hold(other_cluster)
    log = certs / "log"
    with open(log, "w") as out:
        node = subprocess.Popen(
            [str(binary), "--listen-address", "127.0.0.1", "--grpc-port", "0", "--metrics-port", "0",
             "--node-id", "n1", "--advertise-host", "127.0.0.1",
             "--etcd-endpoints", f"127.0.0.1:{etcd.server_port}", "--tls-ca", str(certs / "ca.crt"),
             "--tls-cert", str(certs / "node.crt"), "--tls-key", str(certs / "node.key")],
            stdout=out, stderr=subprocess.STDOUT,
            env={**os.environ, "KVCACHE_CLUSTER_NAME": "demo", "KVCACHE_KV_FORWARDING": "off"})
    try:
        ports = _wait(lambda: re.search(r"listening \(grpc=(\d+) metrics=(\d+)", log.read_text()))

        def counts():
            text = urllib.request.urlopen(f"http://127.0.0.1:{ports[2]}/metrics").read().decode()
            found = re.findall(
                r'kvcache_identity_check_total\{api="session",result="(\w+)"\} (\d+)', text)
            return {result: int(n) for result, n in found}

        tls = TlsConfig(*((certs / f).read_bytes() for f in ("ca.crt", "acme.crt", "acme.key")))
        with Client(f"localhost:{ports[1]}", tls=tls) as client:
            def result_of_a_request():
                before = counts()
                client.append_items("s", [b"x"])
                after = counts()
                return [r for r in after if after[r] != before.get(r, 0)]

            assert result_of_a_request() == ["not_read"]
            etcd.up = True
            _wait(lambda: result_of_a_request() == ["refused"])
            assert "CN 'acme' would be refused: it is not on the list" in log.read_text()

            etcd.hold({**other_cluster, PREFIX + "t/acme": entry})
            _wait(lambda: result_of_a_request() == ["same"])
            etcd.hold({**other_cluster, PREFIX + "t/acme": {**entry, "tenant": "0123"}})
            _wait(lambda: result_of_a_request() == ["other_data"])
            etcd.hold(other_cluster)
            _wait(lambda: result_of_a_request() == ["refused"])

            assert len(client.get_items("s")) == sum(counts().values()) - 1  # this read
        assert log.read_text().count("identity check") == 3  # two differences, and that it compares
        node.terminate()
        assert node.wait(timeout=10) == 0
    finally:
        node.kill()
        node.wait()
