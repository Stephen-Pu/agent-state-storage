"""A client for the cached-KV calls of a node. The SDK has none.

It knows only what a node tells it, as an engine in another process does. The
messages are in src/core/proto/node.proto, the transport is in
src/kvstore-node/src/transport/tcp_backend.h.
"""

from __future__ import annotations

import hashlib
import socket
import struct
import threading

import grpc

_PUT = 2


class CachedKv:
    def __init__(self, address: str, tenant: str = "t"):
        self._channel = grpc.insecure_channel(address)
        self._tenant = tenant.encode()

    def _call(self, method: str, *fields: bytes) -> dict[int, int | bytes]:
        answer = self._channel.unary_unary(f"/kvcache.proto.NodeData/{method}")(
            b"".join(fields), timeout=10)
        return _parse(answer)

    def reserve(self, entry: int, size: int, ttl: int = 0) -> dict[int, int | bytes]:
        """The ReserveResponse, by field number."""
        locator = (_data(1, hashlib.sha1(self._tenant).digest()[:16]) + _fixed64(2, 7)
                   + _data(3, b"%016d" % entry) + _data(4, _number(6, 32)) + _number(5, 1))
        return self._call("Reserve", _data(1, locator), _number(2, size), _number(4, ttl))

    def write(self, entry: int, size: int, content: bytes | None = None) -> None:
        """Without `content` nothing is sent, and the entry is all zeros."""
        slot = self.reserve(entry, size)
        if content is not None:
            self.put(slot, content)
        self.publish(slot, size)
        self.seal(slot, entry)

    def send(self, slot: dict[int, int | bytes], content: bytes, piece: int = 1 << 20,
             announce: int | None = None) -> None:
        """Send `content` into the slot over gRPC."""
        pieces = [_data(3, content[i:i + piece]) for i in range(0, len(content), piece)] or [b""]
        pieces[0] += _fixed64(1, slot[1]) + _number(2, len(content) if announce is None else announce)
        self.stream(iter(pieces))

    def stream(self, messages) -> None:
        self._channel.stream_unary("/kvcache.proto.NodeData/Write")(messages, timeout=30)

    def seal(self, slot: dict[int, int | bytes], entry: int) -> None:
        self._call("Seal", _fixed64(1, slot[1]), _data(2, self._tokens(entry)))

    def receive(self, entry: int) -> bytes:
        """The entry over gRPC."""
        handle = _fixed64(1, self._lookup(entry)[3])
        answer = self._channel.unary_stream("/kvcache.proto.NodeData/Read")(handle, timeout=30)
        pieces = [_parse(m) for m in answer]
        self._call("Release", handle)
        content = b"".join(p[2] for p in pieces)
        assert [p.get(1) for p in pieces] == [len(content)] + [None] * (len(pieces) - 1)
        assert max(len(p[2]) for p in pieces) <= 1 << 20
        return content

    def publish(self, slot: dict[int, int | bytes], size: int) -> None:
        self._call("Publish", _fixed64(1, slot[1]), _number(2, size))

    @staticmethod
    def put(slot: dict[int, int | bytes], content: bytes) -> None:
        """Send `content` into the slot over the TCP transport."""
        region = slot[5]
        (n,) = struct.unpack_from("<H", region)
        port, key, _ = struct.unpack_from("<HIQ", region, 2 + n)
        with socket.create_connection((region[2:2 + n].decode(), port), timeout=10) as s:
            s.sendall(struct.pack("<BIQQ", _PUT, key, slot[6], len(content)))
            s.sendall(content)
            assert s.recv(1) == b"\0"

    def has(self, entry: int) -> bool:
        return self._lookup(entry).get(1) == 1

    def _lookup(self, entry: int) -> dict[int, int | bytes]:
        return self._call("Lookup", _data(1, self._tenant), _fixed64(2, 7),
                          _data(3, self._tokens(entry)))

    def read(self, entry: int, size: int) -> bytes | None:
        """The node sends the entry in pieces, each over a connection to us."""
        found = self._lookup(entry)
        if found.get(1) != 1:
            return None
        got = bytearray(size)
        with socket.create_server(("127.0.0.1", 0), backlog=64) as server:
            def serve() -> None:
                while True:
                    try:
                        s, _ = server.accept()
                    except OSError:  # closed
                        return
                    with s, s.makefile("rb") as f:
                        op, _, at, n = struct.unpack("<BIQQ", f.read(21))
                        if op != _PUT:  # the wake-up below
                            return
                        got[at:at + n] = f.read(n)
                        s.sendall(b"\0")

            thread = threading.Thread(target=serve)
            thread.start()
            port = server.getsockname()[1]
            here = struct.pack("<H9sHIQ", 9, b"127.0.0.1", port, 1, size)
            try:
                self._call("Fetch", _fixed64(1, found[3]), _number(4, size), _data(7, here))
            finally:
                with socket.create_connection(("127.0.0.1", port)) as s:
                    s.sendall(bytes(21))
                thread.join()
        self._call("Release", _fixed64(1, found[3]))
        return bytes(got)

    def fetch_into(self, entry: int, size: int, address: int = 0, region: int = 0,
                   descriptor: bytes = b"") -> None:
        """Ask for the entry at any place. `address` and `region` are fields that
        the node had once."""
        self._call("Fetch", _fixed64(1, self._lookup(entry)[3]), _number(3, address),
                   _number(4, size), _number(5, region), _data(7, descriptor))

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


def _parse(message: bytes) -> dict[int, int | bytes]:
    fields: dict[int, int | bytes] = {}
    at = 0

    def varint() -> int:
        nonlocal at
        n = shift = 0
        while True:
            byte = message[at]
            at += 1
            n |= (byte & 127) << shift
            shift += 7
            if byte < 128:
                return n

    while at < len(message):
        tag = varint()
        kind = tag & 7
        if kind == 0:
            fields[tag >> 3] = varint()
        else:
            size = {1: 8, 2: None, 5: 4}[kind]
            size = varint() if size is None else size
            value = message[at:at + size]
            fields[tag >> 3] = value if kind == 2 else int.from_bytes(value, "little")
            at += size
    return fields
