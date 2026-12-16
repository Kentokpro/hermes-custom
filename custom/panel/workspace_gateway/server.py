"""Private socket-activated Gateway. No public listener and no provider imports."""
from __future__ import annotations

import asyncio
import os
import socket
import stat

from .errors import GatewayError
from .diagnostics import diagnostic_step
from .peer import check_peer
from .wire import receive, send


def inherited_socket(fd: int = 3) -> socket.socket:
    if fd != 3 or os.environ.get("LISTEN_PID") != str(os.getpid()) or os.environ.get("LISTEN_FDS") != "1":
        raise GatewayError("socket_activation_required", 503)
    sock = socket.socket(fileno=fd)
    if sock.family != socket.AF_UNIX or sock.type & socket.SOCK_STREAM != socket.SOCK_STREAM:
        raise GatewayError("invalid_listener", 503)
    if not sock.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN):
        raise GatewayError("invalid_listener", 503)
    if not stat.S_ISSOCK(os.fstat(fd).st_mode):
        raise GatewayError("invalid_listener", 503)
    sock.setblocking(False)
    return sock


class Server:
    def __init__(self, gateway, *, caller_uid: int, caller_cgroup: str, fixture_peer=None, diagnostics=None):
        self.gateway = gateway
        self.diagnostics = diagnostics
        self.caller_uid, self.caller_cgroup = caller_uid, caller_cgroup
        self.peer = fixture_peer or (lambda sock: check_peer(sock, expected_uid=caller_uid, expected_cgroup=caller_cgroup,
                                                          diagnostics=diagnostics))
        self.semaphore = asyncio.Semaphore(32)

    async def connected(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            # Reject the peer before consuming any attacker-controlled application frame.
            with diagnostic_step(self.diagnostics, "gateway_peer_check"):
                self.peer(writer.get_extra_info("socket"))
            async with asyncio.timeout(20):
                async with self.semaphore:
                    with diagnostic_step(self.diagnostics, "gateway_receive"):
                        request = await receive(reader)
                    try:
                        with diagnostic_step(self.diagnostics, "gateway_dispatch"):
                            result = await asyncio.to_thread(self.gateway.handle, request)
                        response = {"ok": True, "result": result}
                    except GatewayError as exc:
                        response = {"ok": False, "error": exc.code, "http_status": exc.http_status}
                    except Exception:
                        code = "acceptance_unknown" if isinstance(request, dict) and request.get("op") == "submit" else "gateway_unavailable"
                        response = {"ok": False, "error": code, "http_status": 503}
                    with diagnostic_step(self.diagnostics, "gateway_send"):
                        await send(writer, response)
        except (Exception, asyncio.CancelledError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def serve(self, sock: socket.socket):
        # start_unix_server() calls listen() even for a listening inherited
        # socket. On Linux that replaces the listener's SO_PEERCRED identity
        # with ours, breaking the client's required PID1/UID0 activation check.
        # Accept the already-listening descriptor without listen/bind/unlink;
        # only accepted connections are handed to asyncio stream transports.
        loop = asyncio.get_running_loop()
        clients = set()

        def accepted(reader, writer):
            task = asyncio.create_task(self.connected(reader, writer))
            clients.add(task)
            task.add_done_callback(clients.discard)

        try:
            if not sock.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN):
                raise GatewayError("invalid_listener", 503)
            sock.setblocking(False)
            while True:
                connection, _address = await loop.sock_accept(sock)
                try:
                    reader = asyncio.StreamReader(limit=1048576)
                    protocol = asyncio.StreamReaderProtocol(reader, client_connected_cb=accepted)
                    await loop.connect_accepted_socket(lambda: protocol, connection)
                except BaseException:
                    connection.close()
                    raise
        finally:
            sock.close()
            pending = tuple(clients)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
