"""Checks on the rendered kvcache chart. Needs helm and PyYAML.

    python3 src/deploy/helm/test_chart.py
"""
import pathlib
import subprocess
import unittest

import yaml

CHART = pathlib.Path(__file__).parent / "kvcache"
PLAINTEXT = "node.allowPlaintext=true"


def helm(*settings, release="rel", namespace="ns"):
    cmd = ["helm", "template", release, str(CHART), "--namespace", namespace]
    for s in settings:
        cmd += ["--set", s]
    return subprocess.run(cmd, capture_output=True, text=True)


def rendered(kind, *settings, **where):
    r = helm(PLAINTEXT, *settings, **where)
    assert r.returncode == 0, r.stderr
    return [d for d in yaml.safe_load_all(r.stdout) if d and d["kind"] == kind]


def node_pod(*settings, **where):
    """The pod spec of the node DaemonSet, rendered with `--set` settings."""
    sets = rendered("DaemonSet", *settings, **where)
    assert len(sets) == 1, sets
    return sets[0]["spec"]["template"]["spec"]


def cp_container():
    sets = [d for d in rendered("StatefulSet") if d["metadata"]["name"] == "rel-cp"]
    assert len(sets) == 1, sets
    return sets[0]["spec"]["template"]["spec"]["containers"][0]


def ports(container):
    return {p["name"]: p["containerPort"] for p in container["ports"]}


def flag(pod, name):
    args = pod["containers"][0].get("args", [])
    return args[args.index(name) + 1] if name in args else None


def state_dir(pod):
    return flag(pod, "--state-dir")


def volume_at(pod, path):
    """The volume mounted exactly at `path`, or None."""
    for m in pod["containers"][0].get("volumeMounts") or []:
        if m["mountPath"] == path:
            return next(v for v in pod["volumes"] if v["name"] == m["name"])
    return None


def size(text):
    return int(text[:-2]) << {"Mi": 20, "Gi": 30}[text[-2:]]


class CacheSize(unittest.TestCase):
    NAMES = ["KVCACHE_TIER_PINNED_BYTES", "KVCACHE_TIER_DRAM_BYTES", "KVCACHE_MAX_ENTRY_BYTES"]

    def sizes(self, *settings):
        env = {e["name"]: e.get("value") for e in node_pod(*settings)["containers"][0]["env"]}
        return [env.get(n) for n in self.NAMES]

    def test_the_defaults_fit_the_memory_the_pod_asks_for(self):
        writes, dram, entry = map(size, self.sizes())
        asked = size(node_pod()["containers"][0]["resources"]["requests"]["memory"])
        self.assertEqual(writes % entry, 0)
        # The index and the agent sessions need memory too.
        self.assertLess(writes + dram, asked * 3 // 4)

    def test_can_be_chosen(self):
        self.assertEqual(self.sizes("node.tier.pinnedBytes=1Gi", "node.tier.dramBytes=2Gi",
                                    "node.tier.maxEntryBytes=16Mi"), ["1Gi", "2Gi", "16Mi"])

    def test_values_from_an_older_chart_leave_the_entry_size_to_the_node(self):
        self.assertEqual(self.sizes("node.tier.maxEntryBytes=null")[2], None)


class Cluster(unittest.TestCase):
    """A node registers only if it gets all three flags."""

    def test_nodes_register_in_etcd(self):
        pod = node_pod()
        etcd = flag(pod, "--etcd-endpoints")
        self.assertEqual(etcd, ",".join(f"rel-etcd-{i}.rel-etcd:2379" for i in range(3)))
        # The control plane watches the same etcd for the nodes.
        self.assertIn(f"--etcd-endpoints={etcd}", cp_container()["args"])

        env = {e["name"]: e for e in pod["containers"][0]["env"]}
        for name, field in [("--node-id", "spec.nodeName"), ("--advertise-host", "status.podIP")]:
            value = flag(pod, name)
            self.assertRegex(value or "", r"^\$\(\w+\)$", name)
            source = env[value[2:-1]]["valueFrom"]["fieldRef"]["fieldPath"]
            self.assertEqual(source, field)

    def test_nodes_do_not_forward_cached_kv(self):
        # Most lookups would go to another node than the write did.
        env = {e["name"]: e.get("value") for e in node_pod()["containers"][0]["env"]}
        self.assertEqual(env.get("KVCACHE_KV_FORWARDING"), "off")

    def test_nodes_can_resolve_the_names_of_etcd(self):
        # With the network of the host, the default policy skips the cluster's DNS.
        pod = node_pod()
        self.assertTrue(pod["hostNetwork"])
        self.assertEqual(pod.get("dnsPolicy"), "ClusterFirstWithHostNet")

    def test_nodes_use_an_external_etcd(self):
        pod = node_pod("etcd.byoEtcd=true", "etcd.endpoints={a:2379,b:2379}")
        self.assertEqual(flag(pod, "--etcd-endpoints"), "a:2379,b:2379")


class AgentState(unittest.TestCase):
    def host_dir(self, pod):
        # Without --state-dir the node keeps agent state in memory only.
        self.assertIsNotNone(state_dir(pod), "node runs without --state-dir")
        host = volume_at(pod, state_dir(pod))["hostPath"]
        self.assertEqual(host["type"], "DirectoryOrCreate")
        return host["path"]

    def test_is_kept_on_the_host_by_default(self):
        self.assertEqual(self.host_dir(node_pod()), "/var/lib/kvcache-state/ns/rel")

    def test_other_installs_do_not_get_the_same_directory(self):
        dirs = {
            self.host_dir(node_pod(*custom, release=r, namespace=n))
            for custom in [(), ("node.state.hostPath=/data/agent",)]
            for r, n in [("a", "x"), ("b", "x"), ("a", "y")]
        }
        self.assertEqual(len(dirs), 6, dirs)

    def test_does_not_depend_on_the_nvme_tier(self):
        self.host_dir(node_pod("node.tier.nvme.enabled=false"))

    def test_host_directory_can_be_chosen(self):
        pod = node_pod("node.state.hostPath=/data/agent")
        self.assertEqual(self.host_dir(pod), "/data/agent/ns/rel")

    def test_can_be_turned_off(self):
        pod = node_pod("node.state.enabled=false")
        self.assertIsNone(state_dir(pod))
        self.assertNotIn("agent-state", [v["name"] for v in pod["volumes"]])


class Workloads(unittest.TestCase):
    def test_commands_are_strings(self):
        # The API server refuses the object otherwise; rendering does not notice.
        r = helm(PLAINTEXT)
        self.assertEqual(r.returncode, 0, r.stderr)
        for d in yaml.safe_load_all(r.stdout):
            if not d or d["kind"] not in ("StatefulSet", "DaemonSet", "Deployment"):
                continue
            for c in d["spec"]["template"]["spec"]["containers"]:
                for a in c.get("command", []) + c.get("args", []):
                    with self.subTest(d["metadata"]["name"], arg=a):
                        self.assertIsInstance(a, str)

    def test_etcd_members_know_each_other(self):
        for n in (1, 3):
            with self.subTest(n):
                r = helm(PLAINTEXT, f"etcd.replicaCount={n}")
                c = next(d for d in yaml.safe_load_all(r.stdout)
                         if d and d["kind"] == "StatefulSet" and d["metadata"]["name"] == "rel-etcd"
                         )["spec"]["template"]["spec"]["containers"][0]
                self.assertIn("--initial-cluster=" + ",".join(
                    f"rel-etcd-{i}=http://rel-etcd-{i}.rel-etcd:2380" for i in range(n)), c["args"])
                # The other arguments use both names.
                self.assertEqual([e["name"] for e in c.get("env", [])], ["POD_NAME", "SERVICE_NAME"])


class Transport(unittest.TestCase):
    def test_memory_transport_must_be_asked_for(self):
        # "tcp" has no authentication. "ucx" is not in the image of
        # Dockerfile.kvstore-node, and that node exits with it.
        for settings, backend in [((), "loopback"), (("node.nixlBackend=tcp",), "tcp")]:
            with self.subTest(settings):
                env = {e["name"]: e.get("value")
                       for e in node_pod(*settings)["containers"][0]["env"]}
                self.assertEqual(env["KVCACHE_NIXL_BACKEND"], backend)

    def refused(self, *settings):
        r = helm(*settings)
        self.assertNotEqual(r.returncode, 0, "rendered")
        return r.stderr

    def test_plaintext_must_be_asked_for(self):
        for settings in [(), ("node.allowPlaintext=false",), ("mtls.enabled=false",)]:
            with self.subTest(settings):
                self.assertIn("node.allowPlaintext=true", self.refused(*settings))

    def test_mtls_is_refused_while_the_chart_cannot_provide_it(self):
        for settings in [("mtls.enabled=true",), ("mtls.enabled=true", PLAINTEXT)]:
            with self.subTest(settings):
                self.assertIn("mtls.enabled", self.refused(*settings))

    def test_values_from_an_older_chart_get_the_same_explanation(self):
        # `helm upgrade --reuse-values` keeps old values, without the new keys.
        err = self.refused("node.state=null", "node.allowPlaintext=null", "mtls=null")
        self.assertIn("node.allowPlaintext=true", err)


class Ports(unittest.TestCase):
    """The chart tells each program its ports, so both sides must agree."""

    def test_node(self):
        c = node_pod("node.state.enabled=false")["containers"][0]
        self.assertEqual(ports(c), {"grpc": 7000, "metrics": 9090})
        self.assertEqual(c["args"][:4], ["--grpc-port", "7000", "--metrics-port", "9090"])

    def test_control_plane(self):
        c = cp_container()
        self.assertEqual(ports(c), {"grpc": 7101, "metrics": 7100})
        self.assertIn("--grpc-listen=:7101", c["args"])
        self.assertIn("--listen=:7100", c["args"])

    def test_control_plane_is_ready_once_it_has_reached_etcd(self):
        probe = cp_container()["readinessProbe"]["httpGet"]
        self.assertEqual((probe["path"], probe["port"]), ("/readyz", "metrics"))

    def test_clients_keep_their_ports(self):
        svc = next(s for s in rendered("Service") if s["metadata"]["name"] == "rel-cp")
        self.assertEqual({p["name"]: (p["port"], p["targetPort"]) for p in svc["spec"]["ports"]},
                         {"grpc": (9090, "grpc"), "metrics": (8080, "metrics")})


class Monitoring(unittest.TestCase):
    """The kinds of the Prometheus operator exist only where it is installed."""

    KINDS = ("ServiceMonitor", "PrometheusRule")

    def created(self, *settings, operator):
        cmd = ["helm", "template", "rel", str(CHART), "--set", PLAINTEXT]
        for s in settings:
            cmd += ["--set", s]
        if operator:
            for kind in self.KINDS:
                cmd += ["--api-versions", "monitoring.coreos.com/v1/" + kind]
        r = subprocess.run(cmd, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        kinds = [d["kind"] for d in yaml.safe_load_all(r.stdout) if d]
        return [k for k in self.KINDS if k in kinds]

    def test_installs_without_the_prometheus_operator(self):
        self.assertEqual(self.created(operator=False), [])

    def test_is_on_with_the_prometheus_operator(self):
        self.assertEqual(self.created(operator=True), list(self.KINDS))

    def test_can_be_turned_off(self):
        off = "observability.prometheus.serviceMonitor.enabled=false"
        self.assertEqual(self.created(off, operator=True), [])
        off = "observability.prometheus.rules.enabled=false"
        self.assertEqual(self.created(off, operator=True), ["ServiceMonitor"])


class Operator(unittest.TestCase):
    def test_may_say_which_replica_has_taken_over(self):
        [role] = rendered("ClusterRole")
        verbs = {v for r in role["rules"] if r["apiGroups"] == [""] and "events" in r["resources"] for v in r["verbs"]}
        self.assertEqual(verbs, {"create", "patch"})

    def test_its_types_come_with_the_chart(self):
        """Without them the operator exits every two minutes."""
        source = CHART.parents[2] / "operator" / "config" / "crd"
        wanted = {f.name: f.read_text() for f in source.glob("*.yaml")}
        self.assertEqual(len(wanted), 2)
        shipped = {f.name: f.read_text() for f in (CHART / "crds").glob("*")}
        self.assertEqual(shipped, wanted, "copy src/operator/config/crd to the chart's crds/")


if __name__ == "__main__":
    unittest.main()
