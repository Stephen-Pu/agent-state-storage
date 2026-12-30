"""Checks on the rendered kvcache chart. Needs helm and PyYAML.

    python3 src/deploy/helm/test_chart.py
"""
import pathlib
import subprocess
import unittest

import yaml

CHART = pathlib.Path(__file__).parent / "kvcache"


def node_pod(*settings):
    """The pod spec of the node DaemonSet, rendered with `--set` settings."""
    cmd = ["helm", "template", "t", str(CHART)]
    for s in settings:
        cmd += ["--set", s]
    out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    sets = [d for d in yaml.safe_load_all(out) if d and d["kind"] == "DaemonSet"]
    assert len(sets) == 1, sets
    return sets[0]["spec"]["template"]["spec"]


def state_dir(pod):
    args = pod["containers"][0].get("args", [])
    return args[args.index("--state-dir") + 1] if "--state-dir" in args else None


def volume_at(pod, path):
    """The volume mounted exactly at `path`, or None."""
    for m in pod["containers"][0].get("volumeMounts") or []:
        if m["mountPath"] == path:
            return next(v for v in pod["volumes"] if v["name"] == m["name"])
    return None


class AgentState(unittest.TestCase):
    def test_is_kept_on_the_host_by_default(self):
        # Without --state-dir the node keeps agent state in memory only.
        pod = node_pod()
        self.assertIsNotNone(state_dir(pod), "node runs without --state-dir")
        self.assertEqual(
            volume_at(pod, state_dir(pod))["hostPath"],
            {"path": "/var/lib/kvcache-state", "type": "DirectoryOrCreate"},
        )

    def test_does_not_depend_on_the_nvme_tier(self):
        pod = node_pod("node.tier.nvme.enabled=false")
        self.assertIsNotNone(state_dir(pod), "node runs without --state-dir")
        self.assertIn("hostPath", volume_at(pod, state_dir(pod)))

    def test_host_directory_can_be_chosen(self):
        pod = node_pod("node.state.hostPath=/data/agent")
        self.assertIsNotNone(state_dir(pod), "node runs without --state-dir")
        self.assertEqual(volume_at(pod, state_dir(pod))["hostPath"]["path"], "/data/agent")

    def test_can_be_turned_off(self):
        pod = node_pod("node.state.enabled=false")
        self.assertIsNone(state_dir(pod))
        self.assertNotIn("agent-state", [v["name"] for v in pod["volumes"]])


if __name__ == "__main__":
    unittest.main()
