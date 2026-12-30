"""The node is killed again and again while clients write to it.

Everything it confirmed must still be there afterwards: whole, in order and
once. A write whose answer was lost may be there or not. More rounds:

    KVSTORE_CRASH_ROUNDS=100 pytest src/sdk/python/tests/test_crash.py
"""

from __future__ import annotations

import hashlib
import os
import random
import threading
import time

from agent_state_storage import AgentStateError, Client, Record

ROUNDS = int(os.environ.get("KVSTORE_CRASH_ROUNDS", "8"))
WRITERS = 8
SLOTS = 6  # records and blobs per writer, overwritten in turn


def _payload(version: int, size: int) -> bytes:
    data = version.to_bytes(8, "big") + random.Random(version).randbytes(size)
    return data + hashlib.sha256(data).digest()


def _version(data: bytes | None) -> int:
    if data is None:
        return 0
    assert hashlib.sha256(data[:-32]).digest() == data[-32:], "damaged content"
    return int.from_bytes(data[:8], "big")


class Writer:
    def __init__(self, name: str):
        self.name = name
        self.random = random.Random(name)
        self.version = 0
        self.items: dict[int, bool] = {}  # version: was it confirmed?
        self.sent: dict[tuple[str, int], int] = {}
        self.confirmed: dict[tuple[str, int], int] = {}

    def record_key(self, slot: int) -> bytes:
        return f"{self.name}/{slot}".encode()

    def run(self, address: str, tenant: str) -> None:
        """Write until the node is gone."""
        with Client(address, tenant) as client:
            try:
                while True:
                    self.write(client)
            except AgentStateError:
                pass

    def write(self, client: Client) -> None:
        self.version += 1
        v, slot, kind = self.version, self.version % SLOTS, self.random.random()
        if kind < 0.5:
            self.items[v] = False
            client.append_items(self.name, [_payload(v, self.random.randrange(2000))])
            self.items[v] = True
        elif kind < 0.9:  # large enough that the log is compacted now and then
            self.sent["record", slot] = v
            client.write_records([Record(self.record_key(slot), _payload(v, 150_000))])
            self.confirmed["record", slot] = v
        else:
            self.sent["blob", slot] = v
            client.put_blob(f"{self.name}/{slot}", _payload(v, self.random.randrange(400_000)))
            self.confirmed["blob", slot] = v

    def check(self, client: Client) -> None:
        found = [_version(item) for item in client.get_items(self.name)]
        assert found == sorted(set(found)), f"{self.name}: out of order or twice"
        assert set(found) <= set(self.items), f"{self.name}: items that nobody sent"
        lost = [v for v, confirmed in self.items.items() if confirmed and v not in set(found)]
        assert not lost, f"{self.name}: confirmed items are gone: {lost[:5]}"
        for (kind, slot), sent in self.sent.items():
            if kind == "record":
                key = self.record_key(slot)
                now = _version(client.get_records([key]).get(key))
            else:
                now = _version(client.get_blob(f"{self.name}/{slot}"))
            confirmed = self.confirmed.get((kind, slot), 0)
            assert confirmed <= now <= sent, f"{self.name}: {kind} {slot} is version {now}"


def test_confirmed_writes_survive_kill(fresh_node, tenant):
    writers = [Writer(f"w{i}") for i in range(WRITERS)]
    for _ in range(ROUNDS):
        threads = [
            threading.Thread(target=w.run, args=(fresh_node.address, tenant)) for w in writers
        ]
        for t in threads:
            t.start()
        time.sleep(random.uniform(0.2, 1.2))
        fresh_node.kill()
        for t in threads:
            t.join()
        fresh_node.start()
        with Client(fresh_node.address, tenant) as client:
            for w in writers:
                w.check(client)
    assert all(any(w.items.values()) and w.confirmed for w in writers), "nothing was written"
