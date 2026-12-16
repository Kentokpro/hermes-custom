"""Length-prefixed local JSON protocol. No HTTP, public port or bridge dependency."""

from __future__ import annotations

import asyncio
import socket
import struct
from pathlib import Path
from threading import Lock

from .errors import GatewayError
from .diagnostics import diagnostic_step
from .peer import check_systemd_socket
from .schema import MAX_FRAME_BYTES, canonical, json_load


def encoded(value) -> bytes:
    payload = canonical(value).encode("utf-8")
    if len(payload) > MAX_FRAME_BYTES:
        raise GatewayError("frame_too_large", 413)
    return struct.pack("!I", len(payload)) + payload


class Connection:
    def __init__(self, sock: socket.socket):
        self.socket = sock
        self._write_lock = Lock()

    def send(self, value):
        data = encoded(value)
        with self._write_lock:
            self.socket.sendall(data)

    def receive(self):
        def exact(size):
            parts = bytearray()
            while len(parts) < size:
                part = self.socket.recv(size - len(parts))
                if not part:
                    raise EOFError()
                parts.extend(part)
            return bytes(parts)
        size = struct.unpack("!I", exact(4))[0]
        if not 0 < size <= MAX_FRAME_BYTES:
            raise GatewayError("invalid_frame")
        return json_load(exact(size))

    def close(self):
        self.socket.close()


def connect(path: Path, group: int, *, fixture_check=None, timeout=15, diagnostics=None) -> Connection:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        with diagnostic_step(diagnostics, "wire_socket_connect"):
            sock.settimeout(timeout)
            sock.connect(str(path))
        if fixture_check is None:
            check_systemd_socket(path, sock, group, diagnostics=diagnostics)
        else:
            # Constructor injection for isolated tests; production JSON cannot select it.
            fixture_check(path, sock)
        return Connection(sock)
    except BaseException:
        sock.close()
        raise


async def receive(reader: asyncio.StreamReader):
    raw = await asyncio.wait_for(reader.readexactly(4), 5)
    size = struct.unpack("!I", raw)[0]
    if not 0 < size <= MAX_FRAME_BYTES:
        raise GatewayError("invalid_frame")
    return json_load(await asyncio.wait_for(reader.readexactly(size), 10))


async def send(writer: asyncio.StreamWriter, value):
    writer.write(encoded(value))
    await asyncio.wait_for(writer.drain(), 10)


class RPCClient:
    def __init__(self, path: Path, expected_gid: int, *, fixture_check=None):
        self.path, self.expected_gid, self.fixture_check = Path(path), expected_gid, fixture_check

    def call(self, operation: str, actor: dict, body: dict) -> dict:
        connection = None
        transmitted = False
        server_refusal = False
        try:
            connection = connect(self.path, self.expected_gid, fixture_check=self.fixture_check)
            transmitted = True
            connection.send({"version": 1, "op": operation, "actor": actor, "body": body})
            value = connection.receive()
            if not isinstance(value, dict) or type(value.get("ok")) is not bool:
                raise GatewayError("invalid_gateway_reply", 503)
            if value["ok"]:
                if not isinstance(value.get("result"), dict):
                    raise GatewayError("invalid_gateway_reply", 503)
                return value["result"]
            code = value.get("error")
            if not isinstance(code, str) or not code.replace("_", "").isalnum() or len(code) > 80:
                raise GatewayError("invalid_gateway_reply", 503)
            status = value.get("http_status")
            if status not in {400, 403, 404, 409, 413, 423, 429, 503}:
                status = 503
            server_refusal = True
            raise GatewayError(code, status)
        except GatewayError as exc:
            if transmitted and operation == "submit" and not server_refusal:
                raise GatewayError("acceptance_unknown", 503) from exc
            raise
        except (OSError, EOFError, ValueError) as exc:
            code = "acceptance_unknown" if transmitted and operation == "submit" else "gateway_unavailable"
            raise GatewayError(code, 503) from exc
        finally:
            if connection is not None:
                connection.close()

