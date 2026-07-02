"""Length-prefixed JSON framing for the TCP data plane.

TCP is a byte stream, so we delimit messages with a 4-byte big-endian length
prefix followed by a UTF-8 JSON body. Every server<->server and client<->server
message on TCP goes through ``send_msg`` / ``recv_msg``.
"""
from __future__ import annotations

import json
import socket
import struct
from typing import Any, Optional

_HEADER = struct.Struct(">I")  # 4-byte unsigned length prefix
MAX_MESSAGE = 16 * 1024 * 1024  # 16 MiB guard against bogus lengths


def send_msg(sock: socket.socket, obj: Any) -> None:
    """Serialize ``obj`` as JSON and send it length-prefixed over ``sock``."""
    body = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    sock.sendall(_HEADER.pack(len(body)) + body)


def _recv_exact(sock: socket.socket, n: int) -> Optional[bytes]:
    """Read exactly ``n`` bytes, or return None if the peer closed cleanly."""
    chunks = bytearray()
    while len(chunks) < n:
        chunk = sock.recv(n - len(chunks))
        if not chunk:
            return None
        chunks.extend(chunk)
    return bytes(chunks)


def recv_msg(sock: socket.socket) -> Optional[Any]:
    """Receive one framed JSON message. Returns None when the peer closed.

    Raises ConnectionError / socket.timeout on a broken or stalled link so
    callers can treat those as a crash signal.
    """
    header = _recv_exact(sock, _HEADER.size)
    if header is None:
        return None
    (length,) = _HEADER.unpack(header)
    if length == 0:
        return {}
    if length > MAX_MESSAGE:
        raise ConnectionError(f"framed message too large: {length} bytes")
    body = _recv_exact(sock, length)
    if body is None:
        return None
    return json.loads(body.decode("utf-8"))
