"""A node compares each request with the list of tenants in etcd, and refuses nothing."""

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

LIST = "/kvcache/identities/demo/list"
AGENT = "spiffe://td/agent/1"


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
    for name, cn, san in (("node", "node", "DNS:localhost,IP:127.0.0.1"), ("acme", "acme", "DNS:acme"),
                          ("spiffe", "acme", f"DNS:acme,URI:{AGENT}")):
        (tmp_path / "ext").write_text(f"subjectAltName={san}\n")
        openssl("req", *key, "-keyout", tmp_path / f"{name}.key", "-out", tmp_path / f"{name}.csr",
                "-subj", f"/CN={cn}")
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

    def a_list(version, *tenants, more=()):
        return {"schema_version": 2, "namespace": "ns", "version": version, "retired": [],
                "tenants": [{"tenant": t, "data": data, "uid": "u", "name": "n",
                             "identities": [{"cn": "acme", "kind": "tenant"}, *more]} for t, data in tenants]}

    other_cluster = {"/kvcache/identities/demo-2/list": a_list(9, ("0af", "acme"))}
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

        def metric(pattern):
            text = urllib.request.urlopen(f"http://127.0.0.1:{ports[2]}/metrics").read().decode()
            return re.findall(pattern, text, re.M)

        def counts():
            found = metric(r'^kvcache_identity_check_requests{api="session",result="(\w+)"} (\d+)$')
            return {result: int(n) for result, n in found if n != "0"}

        def version():
            return int(metric(r"^kvcache_identity_list_version (\d+)$")[0])

        def connect(name):
            tls = TlsConfig(*((certs / f).read_bytes() for f in ("ca.crt", f"{name}.crt", f"{name}.key")))
            return Client(f"localhost:{ports[1]}", tls=tls)

        with connect("acme") as client, connect("spiffe") as agent:
            requests = 0

            def two_requests_are(result, client=client):
                nonlocal requests
                for _ in range(2):
                    client.append_items("s", [b"x"])
                    requests += 1
                assert counts() == {result: 2}  # so the numbers start again with each list

            def publish(*args, **more):
                etcd.hold({**other_cluster, LIST: a_list(*args, **more)})
                _wait(lambda: version() == args[0])

            assert version() == 0
            two_requests_are("not_read")
            etcd.up = True
            time.sleep(1.5)  # the list of another cluster is not ours
            assert version() == 0 and counts() == {"not_read": 2}

            publish(1)
            two_requests_are("refused")
            assert "CN 'acme' would be refused: it is not on the list" in log.read_text()
            publish(2, ("0af", "acme"))  # the old data, bound to the tenant
            two_requests_are("same")
            publish(3, ("0af", "0af"))
            two_requests_are("other_data")
            assert "CN 'acme' would get the data '0af' of tenant '0af'" in log.read_text()
            publish(4, ("0af", "acme"))  # the same CN, but the certificate has a SPIFFE ID too
            two_requests_are("cn_only", agent)
            assert f"'{AGENT}' would be refused: it is not on the list; its CN 'acme' is" in log.read_text()
            publish(5, ("0af", "acme"), more=[{"spiffe_id": AGENT, "kind": "tenant"}])
            two_requests_are("same", agent)
            publish(6, ("0af", "acme"))  # withdrawn: that it would be refused is what was asked for
            two_requests_are("cn_only", agent)
            publish(7, ("0af", "acme"))
            two_requests_are("same")
            etcd.hold(other_cluster)  # an etcd that was replaced says nothing yet
            time.sleep(1.5)
            assert version() == 7
            assert len(client.get_items("s")) == requests  # nothing was refused
        node.terminate()
        assert node.wait(timeout=10) == 0
    finally:
        node.kill()
        node.wait()
