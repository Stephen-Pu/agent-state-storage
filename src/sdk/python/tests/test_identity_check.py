"""A node compares each request with the list of tenants in etcd. It refuses nothing
without --only-listed-tenants."""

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
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from agent_state_storage import AgentStateError, Client, PermissionDenied, TlsConfig
from conftest import _node_binary

LIST = "/kvcache/identities/demo/list"
REPORTS = b"/kvcache/identity-checks/demo/n1/"
ANSWERS = "/kvcache/identities/demo/answers"
QUESTIONS = b"/kvcache/identity-questions/demo/"
AGENT = "spiffe://td/agent/1"


@pytest.fixture
def etcd():
    """The part of etcd that a node needs. `hold` replaces what it holds, except the reports."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path == "/v3/kv/put" and self.server.up:
                key, value = (base64.b64decode(body[k]) for k in ("key", "value"))
                if key.startswith(REPORTS):
                    self.server.reports[key] = json.loads(value)
                    return self.answer({"header": {"revision": "1"}})
                if key.startswith(QUESTIONS) and body["lease"] == "7":
                    self.server.questions[key[len(QUESTIONS):].decode()] = json.loads(value)["question"]
                    return self.answer({"header": {"revision": "1"}})
            if self.path == "/v3/lease/grant" and self.server.up:
                return self.answer({"ID": "7", "TTL": body["TTL"]})
            if self.path != "/v3/kv/range" or not self.server.up:
                return self.send_error(503)
            start, end = base64.b64decode(body["key"]), base64.b64decode(body.get("range_end", ""))
            kvs = [{"key": base64.b64encode(k.encode()).decode(),
                    "value": base64.b64encode(json.dumps(v).encode()).decode(),
                    "mod_revision": str(revision), "create_revision": "1"}
                   for k, (v, revision) in self.server.entries.items()
                   if start <= k.encode() and (k.encode() < end if end else k.encode() == start)]
            self.answer({"kvs": kvs, "count": str(len(kvs))})

        def answer(self, what):
            answer = json.dumps(what).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.up, server.entries, server.reports, revisions = True, {}, {}, itertools.count(1)
    server.questions = {}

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
    return Certs(tmp_path)


class Certs:
    KEY = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]

    def __init__(self, path):
        self.path = path
        self.openssl("req", "-x509", *self.KEY, "-keyout", path / "ca.key", "-out", path / "ca.crt",
                     "-subj", "/CN=ca", "-days", "2")
        self.make("node", "node", "DNS:localhost", "IP:127.0.0.1")

    @staticmethod
    def openssl(*args):
        subprocess.run(["openssl", *map(str, args)], check=True, capture_output=True)

    def make(self, name, cn, *sans):
        p = self.path
        (p / "ext").write_text("subjectAltName=" + ",".join(sans or ["DNS:client"]) + "\n")
        self.openssl("req", *self.KEY, "-keyout", p / f"{name}.key", "-out", p / f"{name}.csr",
                     "-subj", f"/CN={cn}" if cn else "/")
        self.openssl("x509", "-req", "-in", p / f"{name}.csr", "-CA", p / "ca.crt", "-CAkey", p / "ca.key",
                     "-CAcreateserial", "-days", "2", "-extfile", p / "ext", "-out", p / f"{name}.crt")

    def tls(self, name):
        return TlsConfig(*((self.path / f).read_bytes() for f in ("ca.crt", f"{name}.crt", f"{name}.key")))


def _wait(what, seconds=15.0):
    deadline = time.monotonic() + seconds
    while not (found := what()):
        assert time.monotonic() < deadline, "waited too long"
        time.sleep(0.05)
    return found


class Node:
    """A node of the cluster "demo" with mTLS."""

    def __init__(self, etcd, certs, *flags, **env):
        binary = _node_binary()
        if binary is None:
            pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
        self.certs, self.log, d = certs, certs.path / "log", certs.path
        with open(self.log, "w") as out:
            self.process = subprocess.Popen(
                [str(binary), "--listen-address", "127.0.0.1", "--grpc-port", "0", "--metrics-port", "0",
                 "--node-id", "n1", "--advertise-host", "127.0.0.1",
                 "--etcd-endpoints", f"127.0.0.1:{etcd.server_port}", "--tls-ca", str(d / "ca.crt"),
                 "--tls-cert", str(d / "node.crt"), "--tls-key", str(d / "node.key"), *flags],
                stdout=out, stderr=subprocess.STDOUT,
                env={**os.environ, "KVCACHE_CLUSTER_NAME": "demo", "KVCACHE_KV_FORWARDING": "off", **env})

    def __enter__(self):
        try:
            ports = _wait(lambda: re.search(r"listening \(grpc=(\d+) metrics=(\d+)", self.log.read_text()))
            self.grpc, self.metrics = ports[1], ports[2]
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *failed):
        self.process.terminate()
        try:
            code = self.process.wait(timeout=10)
        finally:
            self.process.kill()
            self.process.wait()
        assert any(failed) or code == 0

    def connect(self, cert, **options):
        return Client(f"localhost:{self.grpc}", tls=self.certs.tls(cert), **options)

    def metric(self, pattern):
        text = urllib.request.urlopen(f"http://127.0.0.1:{self.metrics}/metrics").read().decode()
        return re.findall(pattern, text, re.M)

    def ready(self):
        """What Kubernetes asks before it sends clients here or restarts the next node."""
        try:
            return urllib.request.urlopen(f"http://127.0.0.1:{self.metrics}/readyz").status == 200
        except urllib.error.HTTPError as e:
            assert e.code == 503
            return False

    def counts(self):
        found = self.metric(r'^kvcache_identity_check_requests{api="session",result="(\w+)"} (\d+)$')
        return {result: int(n) for result, n in found if n != "0"}

    def age(self):
        return float(self.metric(r"^kvcache_identity_list_age_seconds (\S+)$")[0])

    def version(self):
        return int(self.metric(r"^kvcache_identity_list_version (\d+)$")[0])


def test_compares_and_refuses_nothing(etcd, certs):
    certs.make("acme", "acme")
    certs.make("spiffe", "acme", "DNS:acme", f"URI:{AGENT}")

    def a_list(version, *tenants, more=()):
        return {"schema_version": 2, "namespace": "ns", "version": version, "retired": [],
                "tenants": [{"tenant": t, "data": data, "uid": "u", "name": "n",
                             "identities": [{"cn": "acme", "kind": "tenant"}, *more]} for t, data in tenants]}

    other_cluster = {"/kvcache/identities/demo-2/list": a_list(9, ("0af", "acme"))}
    etcd.up = False
    etcd.hold(other_cluster)
    with Node(etcd, certs) as node, node.connect("acme") as client, node.connect("spiffe") as agent:
        requests = 0

        def two_requests_are(result, client=client):
            nonlocal requests
            for _ in range(2):
                client.append_items("s", [b"x"])
                requests += 1
            assert node.counts() == {result: 2}  # so the numbers start again with each list

        def publish(*args, **more):
            etcd.hold({**other_cluster, LIST: a_list(*args, **more)})
            _wait(lambda: node.version() == args[0])

        assert node.version() == 0 and node.ready()
        two_requests_are("not_read")
        etcd.up = True
        time.sleep(1.5)  # the list of another cluster is not ours
        assert node.version() == 0 and node.counts() == {"not_read": 2}

        publish(1)
        two_requests_are("refused")
        assert "CN 'acme' would be refused: it is not on the list" in node.log.read_text()
        publish(2, ("0af", "acme"))  # the old data, bound to the tenant
        two_requests_are("same")
        publish(3, ("0af", "0af"))
        two_requests_are("other_data")
        assert "CN 'acme' would get the data '0af' of tenant '0af'" in node.log.read_text()
        publish(4, ("0af", "acme"))  # the same CN, but the certificate has a SPIFFE ID too
        two_requests_are("cn_only", agent)
        assert f"'{AGENT}' would be refused: it is not on the list; its CN 'acme' is" in node.log.read_text()
        publish(5, ("0af", "acme"), more=[{"spiffe_id": AGENT, "kind": "tenant"}])
        two_requests_are("same", agent)
        publish(6, ("0af", "acme"))  # withdrawn: that it would be refused is what was asked for
        two_requests_are("cn_only", agent)
        publish(7, ("0af", "acme"))
        two_requests_are("same")
        etcd.hold(other_cluster)  # an etcd that was replaced says nothing yet
        time.sleep(1.5)
        assert node.version() == 7
        assert len(client.get_items("s")) == requests  # nothing was refused
        # Reported within seconds of the last list, although the second client has not called again.
        report = _wait(lambda: next((r for r in etcd.reports.values() if r["list_version"] == 7), None))
        assert not report["last"] and [c["result"] for c in report["calls"]] == ["same", "cn_only"]
    [report] = etcd.reports.values()
    assert report["last"] and [c["live"] for c in report["calls"]] == [True, False]


SAMPLE = Path(__file__).parents[3] / "operator/internal/controller/testdata/calls.json"


def _session_calls(certs):
    sample = json.loads(SAMPLE.read_text())
    calls = [c for c in sample["calls"] if c["api"] == "session"]
    names = {}
    for c in calls:
        who = (c["cn"], *c.get("spiffe_ids", []))
        if who not in names:
            names[who] = f"client{len(names)}"
            certs.make(names[who], c["cn"], *(f"URI:{i}" for i in who[1:]))
    return sample, calls, names


def test_session_calls_get_what_the_operator_says(etcd, certs):
    """The operator works out the same calls from the same file."""
    sample, calls, names = _session_calls(certs)
    etcd.hold({LIST: {**sample["list"], "round": 7}})
    with Node(etcd, certs) as node:
        _wait(lambda: node.version() == 1)
        before = {}
        for n, c in enumerate(calls):
            with node.connect(names[(c["cn"], *c.get("spiffe_ids", []))], tenant=c["tenant"]) as client:
                try:
                    client.append_items(f"s{n}", [b"x"])
                    served = True
                except AgentStateError as e:
                    assert "certificate" in str(e), c
                    served = False
            assert served == (c["today"] is not None), c
            now = node.counts()
            assert {k: v - before.get(k, 0) for k, v in now.items() if v != before.get(k, 0)} == {c["result"]: 1}, c
            before = now
    [report] = etcd.reports.values()
    assert report["last"] and report["complete"] and report["rule"] == sample["rule"]
    assert (report["list_version"], report["round"]) == (1, 7)
    assert report["calls"] == [
        {"api": "session", "cn": c["cn"], "spiffe_ids": c.get("spiffe_ids", []), "tenant": c["tenant"],
         "result": c["result"], "live": True} for c in calls]


def test_only_listed_tenants(etcd, certs):
    """The same calls, and each gets what the list says."""
    sample, calls, names = _session_calls(certs)

    def refused_for_now(why):
        with node.connect(names["acme",], timeout=1.0) as client, pytest.raises(AgentStateError, match=why):
            client.append_items("s", [b"x"])

    def answers(version, questions):
        return {"schema_version": 1, "version": version, "answers": questions}

    etcd.up = False
    with Node(etcd, certs, "--only-listed-tenants", KVCACHE_TENANT_LIST_MAX_AGE_SECONDS="600") as node:
        refused_for_now("has not read the list")
        assert not node.ready()
        old = {**sample["list"], "round": 7}
        etcd.hold({LIST: old, ANSWERS: answers(1, {"another process": "or an earlier one"})})
        etcd.up = True
        _wait(lambda: node.version() == 1 and etcd.questions)
        refused_for_now("is the current one")
        assert node.age() == float("inf") and not node.ready()
        etcd.hold({LIST: old, ANSWERS: answers(1, dict(etcd.questions))})
        _wait(lambda: node.age() < 60)
        assert node.ready()
        written = {}
        for n, c in enumerate(calls):
            with node.connect(names[(c["cn"], *c.get("spiffe_ids", []))], tenant=c["tenant"]) as client:
                try:
                    client.append_items("s", [b"%d" % n])
                    written.setdefault(c["by_list"], []).append(b"%d" % n)
                    assert client.get_items("s") == written[c["by_list"]], c
                except PermissionDenied:
                    assert c["by_list"] is None, c
        assert None not in written and len(written) > 1
        etcd.hold({LIST: {**sample["list"], "version": 2, "tenants": []}, ANSWERS: answers(2, dict(etcd.questions))})
        _wait(lambda: node.version() == 2)
        with node.connect(names["acme",]) as client, pytest.raises(PermissionDenied):
            client.get_items("s")


def test_the_list_counts_for_a_time(etcd, certs):
    certs.make("acme", "acme")
    a_list = {"schema_version": 2, "namespace": "ns", "version": 1, "retired": [],
              "tenants": [{"tenant": "0af", "data": "acme", "uid": "u", "name": "n",
                           "identities": [{"cn": "acme", "kind": "tenant"}]}]}

    def confirm():
        etcd.hold({LIST: a_list, ANSWERS: {"schema_version": 1, "version": 1, "answers": dict(etcd.questions)}})

    with Node(etcd, certs, "--only-listed-tenants", KVCACHE_TENANT_LIST_MAX_AGE_SECONDS="3") as node, \
            node.connect("acme", timeout=1.0) as client:
        def served():
            try:
                client.append_items("s", [b"x"])
                return True
            except PermissionDenied:
                raise
            except AgentStateError as e:
                assert "is the current one" in str(e)
                return False

        _wait(lambda: etcd.questions)
        confirm()
        _wait(lambda: node.version() == 1)
        _wait(served)
        end = time.monotonic() + 6  # twice the limit, with an operator that answers
        while time.monotonic() < end:
            confirm()
            assert served()
            time.sleep(0.1)
        _wait(lambda: not served(), 3.5)  # and without one, although etcd is there
        assert node.age() > 3 and not node.ready()
        confirm()
        _wait(served)
        assert node.ready()


def _cannot_start(flags, **env):
    done = subprocess.run([str(_node_binary()), "--grpc-port", "0", "--metrics-port", "0", *map(str, flags)],
                          env={**os.environ, **env}, capture_output=True, text=True, timeout=20)
    assert done.returncode == 2 and "listening" not in done.stderr, done.stderr
    return re.search("--only-listed-tenants needs (.*)", done.stderr)[1]


def test_only_listed_tenants_needs(certs, monkeypatch):
    if _node_binary() is None:
        pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
    p = certs.path
    flags = ["--only-listed-tenants"]
    assert "--tls-ca" in _cannot_start(flags)
    flags += ["--tls-ca", p / "ca.crt", "--tls-cert", p / "node.crt", "--tls-key", p / "node.key"]
    assert "--etcd-endpoints" in _cannot_start(flags)
    flags += ["--node-id", "n1", "--advertise-host", "127.0.0.1", "--etcd-endpoints", "127.0.0.1:1"]
    assert _cannot_start(flags) == "KVCACHE_CLUSTER_NAME"
    assert _cannot_start(flags, KVCACHE_CLUSTER_NAME="demo") == "KVCACHE_TENANT_LIST_MAX_AGE_SECONDS"
    monkeypatch.setenv("KVCACHE_TENANT_LIST_MAX_AGE_SECONDS", "60")
    assert "loopback" in _cannot_start(flags, KVCACHE_CLUSTER_NAME="demo", KVCACHE_NIXL_BACKEND="tcp")
    # Other nodes would refuse what this one passes on.
    assert "KVCACHE_KV_FORWARDING=off" in _cannot_start(flags, KVCACHE_CLUSTER_NAME="demo")
    certs.make("node", "node", "DNS:localhost", "URI:spiffe://td/kvagent/n1")
    assert "KVCACHE_KV_FORWARDING=off" in _cannot_start(flags, KVCACHE_CLUSTER_NAME="demo")
