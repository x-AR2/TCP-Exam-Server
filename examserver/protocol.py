"""Message framing and encoding (requirement F1, F2).

Frame = 4-byte big-endian length N + N bytes of UTF-8 JSON.

TCP is a byte stream, so one recv() can return half a frame or several frames.
Three helpers cover the three ways the code reads frames:

* FrameDecoder  - incremental, pure-Python (used by tests and any callback style code)
* recv_frame    - blocking sockets (threaded server, simple clients)
* read_frame    - asyncio streams (async server, load generator)
"""

import asyncio
import json
import socket
import struct
import time

HEADER = struct.Struct("!I")
MAX_FRAME = 8 * 1024 * 1024      # absolute limit for any frame
MAX_REQUEST = 64 * 1024          # limit for client -> server frames

REQUEST_TYPES = frozenset(
    {"LOGIN", "GET_PAPER", "SAVE", "HEARTBEAT", "SUBMIT", "RESUME"}
)


class ProtocolError(Exception):
    """Malformed frame or message."""


class ConnectionClosed(Exception):
    """Peer closed the connection (cleanly or in the middle of a frame)."""


class IdleTimeout(Exception):
    """Nothing arrived for the idle period."""


class FrameTimeout(Exception):
    """A frame started but did not finish in time (slow or stalled sender)."""


def encode(msg: dict) -> bytes:
    payload = json.dumps(msg, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_FRAME:
        raise ProtocolError("message too large")
    return HEADER.pack(len(payload)) + payload


def decode(payload: bytes) -> dict:
    try:
        msg = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProtocolError("bad json") from exc
    if not isinstance(msg, dict):
        raise ProtocolError("message must be an object")
    return msg


class FrameDecoder:
    """Feed it arbitrary byte chunks; it returns the complete messages so far."""

    def __init__(self, max_len: int = MAX_FRAME):
        self.buf = bytearray()
        self.max_len = max_len

    def feed(self, data: bytes) -> list:
        self.buf += data
        out = []
        while True:
            if len(self.buf) < HEADER.size:
                break
            (n,) = HEADER.unpack_from(self.buf, 0)
            if n == 0 or n > self.max_len:
                raise ProtocolError("bad frame length %d" % n)
            if len(self.buf) < HEADER.size + n:
                break
            payload = bytes(self.buf[HEADER.size:HEADER.size + n])
            del self.buf[:HEADER.size + n]
            out.append(decode(payload))
        return out


# ---------------------------------------------------------------- blocking sockets

def _recv_exact(sock, n, deadline):
    buf = bytearray()
    while len(buf) < n:
        left = deadline - time.monotonic()
        if left <= 0:
            raise FrameTimeout()
        sock.settimeout(left)
        try:
            chunk = sock.recv(min(n - len(buf), 262144))
        except socket.timeout:
            raise FrameTimeout()
        if not chunk:
            raise ConnectionClosed()
        buf += chunk
    return bytes(buf)


def recv_frame(sock, idle_timeout=None, frame_timeout=10.0, max_len=MAX_FRAME):
    """Read one message from a blocking socket.

    idle_timeout: how long to wait for the first byte (None = forever).
    frame_timeout: once the first byte is in, the whole frame must finish within this.
    """
    sock.settimeout(idle_timeout)
    try:
        first = sock.recv(1)
    except socket.timeout:
        raise IdleTimeout()
    if not first:
        raise ConnectionClosed()
    deadline = time.monotonic() + frame_timeout
    header = first + _recv_exact(sock, HEADER.size - 1, deadline)
    (n,) = HEADER.unpack(header)
    if n == 0 or n > max_len:
        raise ProtocolError("bad frame length %d" % n)
    return decode(_recv_exact(sock, n, deadline))


def send_frame(sock, msg, timeout=30.0):
    """Write one message. sendall() loops over partial writes; timeout bounds the total."""
    data = encode(msg)
    sock.settimeout(timeout)
    sock.sendall(data)


# ---------------------------------------------------------------- asyncio streams

async def read_frame(reader, idle_timeout=None, frame_timeout=10.0, max_len=MAX_FRAME):
    try:
        first = await asyncio.wait_for(reader.readexactly(1), idle_timeout)
    except asyncio.TimeoutError:
        raise IdleTimeout()
    except asyncio.IncompleteReadError:
        raise ConnectionClosed()

    async def rest():
        head = first + await reader.readexactly(HEADER.size - 1)
        (n,) = HEADER.unpack(head)
        if n == 0 or n > max_len:
            raise ProtocolError("bad frame length %d" % n)
        return await reader.readexactly(n)

    try:
        payload = await asyncio.wait_for(rest(), frame_timeout)
    except asyncio.TimeoutError:
        raise FrameTimeout()
    except asyncio.IncompleteReadError:
        raise ConnectionClosed()
    return decode(payload)
