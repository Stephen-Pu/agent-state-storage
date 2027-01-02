"""A node moves its data to the new format, and older versions stay out of it.

The tests with an older version need one: $KVSTORE_OLD_NODE_BIN, built from any
commit before the new format.
"""

from __future__ import annotations

import hashlib
import os
import pathlib
import subprocess
import time

import grpc
import pytest

from agent_state_storage import Client, Record
from conftest import Node, _node_binary

WORKSPACE = bytes(range(256)) * 9000  # more than two chunks


@pytest.fixture
def start(tmp_path):
    """Starts a node on the one state directory of this test, with these arguments."""
    nodes = []

    def _start(*args: str, binary: pathlib.Path | None = None) -> Node:
        binary = binary or _node_binary()
        if binary is None:
            pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
        for n in nodes:
            n.stop()
        nodes.append(Node(binary, tmp_path / "state", *args))
        nodes[-1].args = list(args)  # only these: each test is about the format
        nodes[-1].start()
        return nodes[-1]

    yield _start
    for n in nodes:
        n.stop()


@pytest.fixture
def old_node():
    path = os.environ.get("KVSTORE_OLD_NODE_BIN")
    if not path:
        pytest.skip("needs an older version, see KVSTORE_OLD_NODE_BIN")
    return pathlib.Path(path)


def _write(node: Node) -> None:
    with Client(node.address, tenant="acme") as c:
        c.append_items("chat", [b"one", b"two", b"three"])
        c.pop_item("chat")
        c.write_records([Record(b"step/1", b"\x00value")])
        c.put_blob("ws", WORKSPACE)


def _check(node: Node) -> None:
    with Client(node.address, tenant="acme") as c:
        assert c.get_items("chat") == [b"one", b"two"]
        assert c.get_records([b"step/1"]) == {b"step/1": b"\x00value"}
        assert c.get_blob("ws") == WORKSPACE


def _digests(state: pathlib.Path) -> dict[str, str]:
    return {
        str(p.relative_to(state)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(state.rglob("*")) if p.is_file()
    }


def test_upgrade_keeps_everything(start, tmp_path):
    _write(start())
    _check(start("--state-format", "2"))  # no upgrade without the flag for it
    assert (tmp_path / "state/records.log").is_file()

    names = tmp_path / "names"
    names.write_text("acme\tws\nacme\tgone\n")
    node = start("--upgrade-state", "--old-blob-names", str(names))
    _check(node)
    assert "1 of 2 blobs" in node.log()
    with Client(node.address, tenant="acme") as c:
        c.append_items("chat", [b"after"])
    for args in (["--upgrade-state"], []):
        with Client(start(*args).address, tenant="acme") as c:
            assert c.get_items("chat") == [b"one", b"two", b"after"]


def test_older_version_does_not_touch_the_new_format(start, old_node, tmp_path):
    _write(start(binary=old_node))
    _check(start())
    _check(start(binary=old_node))  # until the upgrade there is a way back
    _check(start("--upgrade-state"))
    for state in ("upgraded", "new"):
        if state == "new":
            (tmp_path / "state").rename(tmp_path / "upgraded")
            _write(start("--state-format", "2"))
        before = _digests(tmp_path / "state")
        with pytest.raises(RuntimeError, match="records.log") as e:
            start(binary=old_node)
        assert "listening" not in str(e.value)
        assert _digests(tmp_path / "state") == before
        _check(start())


def test_new_store_id_does_not_serve(start, tmp_path):
    node = start("--state-format", "2")
    _write(node)
    run = lambda state: subprocess.run(  # noqa: E731
        [str(node.binary), "--state-dir", str(state), "--new-store-id"], capture_output=True, text=True, timeout=10
    )
    assert run(tmp_path / "state").returncode == 1, "the node is running"
    node.stop()
    done = run(tmp_path / "state")
    assert done.returncode == 0, done.stderr
    assert "store id" in done.stderr
    assert run(tmp_path / "typo").returncode == 1
    assert not (tmp_path / "typo").exists()
    _check(start())


def test_give_up_the_damaged_end_of_the_log(start, tmp_path):
    node = start("--state-format", "2")
    _write(node)
    node.stop()
    log = tmp_path / "state" / "state.log"
    drop = lambda: subprocess.run(  # noqa: E731
        [str(node.binary), "--state-dir", str(tmp_path / "state"), "--drop-damaged-end"],
        capture_output=True, text=True, timeout=10,
    )
    good = log.read_bytes()
    assert drop().returncode == 1, "nothing is damaged"
    assert log.read_bytes() == good
    # The places that tell up to where the log was acknowledged are gone.
    damaged = good[:4096] + bytes(8192) + good[12288:] + b"not a record"
    log.write_bytes(damaged)
    with pytest.raises(RuntimeError, match="--drop-damaged-end"):
        start()
    assert log.read_bytes() == damaged
    done = drop()
    assert done.returncode == 0, done.stderr
    assert "store id" in done.stderr
    _check(start())


def test_what_is_old_is_forgotten(start):
    """The writer over the wire by hand: the SDK does not number its requests yet."""
    def open_writer(node: Node) -> None:
        with grpc.insecure_channel(node.address) as channel:
            call = channel.unary_unary("/agentstate.v1.AgentState/OpenWriter")
            assert call(b"\x0a\x01t\x12\x01s", timeout=10)  # tenant "t", session "s"

    node = start("--state-format", "2")
    open_writer(node)
    with Client(node.address, tenant="t") as c:
        c.put_blob("b", b"x")
        assert c.delete_blob("b")
    time.sleep(0.5)
    node = start()
    time.sleep(0.5)
    assert "are forgotten" not in node.log()  # a day is the default
    node = start("--writer-idle-hours", "0.0001")
    for _ in range(100):
        if "1 writers of sessions were idle" in node.log() and "1 names of deleted blobs are" in node.log():
            return
        time.sleep(0.05)
    pytest.fail(node.log())


@pytest.mark.parametrize("args", [
    ["--state-format", "3", "--state-dir", "x"], ["--upgrade-state"], ["--new-store-id"], ["--old-blob-names", "x"],
    ["--drop-damaged-end"], ["--drop-damaged-end", "--new-store-id", "--state-dir", "x"],
    *(["--writer-idle-hours", bad] for bad in ("", "0", "-1", "nan", "day", "1h", "1e9")),
])
def test_wrong_arguments(args, tmp_path):
    binary = _node_binary()
    if binary is None:
        pytest.skip("kvstore-node binary not built (set KVSTORE_NODE_BIN)")
    done = subprocess.run([str(binary), *args], capture_output=True, text=True, timeout=10, cwd=tmp_path)
    assert done.returncode == 2, done.stderr
    assert not list(tmp_path.iterdir())
