"""Interrupt a superseded reply's local HTTP wait without retrying its request.

The provider's outcome remains unknown after interruption. Only the broker's
confirmed newer-message decision may call ``cancel``. A second model request
starts after the old generate() call has returned, so this does not add model
threads or increase client-side inference concurrency.

This keeps the installed HTTPSOneShotTransport contract (TLS verification,
one request, no redirect/proxy/retry, durable dispatch hook before HTTP bytes).
DNS/TCP establishment cannot always be interrupted before stdlib exposes the
socket; a cancelled connection is checked again before any HTTP submission.
"""
import http.client
import socket
import threading
import time
from urllib.parse import urlsplit

from nscontact.model import DispatchDenied, TransportFailure, _HTTPStream


class ReplyCancellation:
    def __init__(self):
        self._event = threading.Event()
        self._lock = threading.Lock()
        self._connection = None
        self._socket = None

    @property
    def cancelled(self):
        return self._event.is_set()

    def bind(self, connection):
        with self._lock:
            if self._connection is not None:
                raise TransportFailure("reply_transport_already_open", dispatched=False)
            self._connection = connection
            if self.cancelled:
                raise TransportFailure("reply_superseded_before_dispatch", dispatched=False)

    def bind_socket(self, connection, sock):
        with self._lock:
            if self._connection is connection:
                self._socket = sock
                if self.cancelled:
                    self._shutdown(sock)

    def release(self, connection):
        with self._lock:
            if self._connection is connection:
                self._connection = None
                self._socket = None

    @staticmethod
    def _shutdown(sock):
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cancel(self):
        self._event.set()
        with self._lock:
            connection = self._connection
            sock = self._socket or getattr(connection, "sock", None)
            # shutdown wakes a thread blocked in headers/SSE reading. Keep the
            # socket even if HTTPConnection detached it for Connection: close.
            # The owning thread closes the response and connection.
            self._shutdown(sock)

    def check(self, *, dispatched=False):
        if self.cancelled:
            raise TransportFailure(
                "reply_superseded_after_dispatch" if dispatched else "reply_superseded_before_dispatch",
                dispatched=dispatched)


class _ReplyStream:
    def __init__(self, stream, cancellation, connection):
        self._stream, self._cancellation, self._connection = stream, cancellation, connection

    def __getattr__(self, name):
        return getattr(self._stream, name)

    def iter_lines(self):
        try:
            for line in self._stream.iter_lines():
                self._cancellation.check(dispatched=True)
                yield line
            self._cancellation.check(dispatched=True)
        except TransportFailure:
            self._cancellation.check(dispatched=True)
            raise

    def read(self, max_bytes):
        try:
            value = self._stream.read(max_bytes)
            self._cancellation.check(dispatched=True)
            return value
        except TransportFailure:
            self._cancellation.check(dispatched=True)
            raise

    def close(self):
        try:
            self._stream.close()
        finally:
            self._cancellation.release(self._connection)


class InterruptibleReplyTransport:
    def __init__(self, cancellation):
        self.cancellation = cancellation

    def open(self, method, url, headers, body, timeout, before_dispatch=None):
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.username or parsed.password or parsed.fragment:
            raise TransportFailure("transport_route_invalid", dispatched=False)
        deadline = time.monotonic() + timeout
        conn = http.client.HTTPSConnection(parsed.hostname, parsed.port or 443, timeout=timeout)
        dispatched = False
        try:
            self.cancellation.bind(conn)
            conn.connect()
            self.cancellation.bind_socket(conn, conn.sock)
            self.cancellation.check()
            sock = conn.sock
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TransportFailure("transport_deadline", dispatched=False)
            sock.settimeout(remaining)
            if before_dispatch is not None:
                before_dispatch()
            # The broker may have recorded dispatch intent while cancellation
            # arrived. Do not invent a proven non-submission for that race.
            dispatched = True
            self.cancellation.check(dispatched=True)
            target = parsed.path or "/"
            if parsed.query:
                target += "?" + parsed.query
            conn.request(method, target, body=body, headers=dict(headers))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TransportFailure("transport_deadline", dispatched=True)
            sock.settimeout(remaining)
            response = conn.getresponse()
            self.cancellation.check(dispatched=True)
            return _ReplyStream(_HTTPStream(conn, response, sock, deadline), self.cancellation, conn)
        except (DispatchDenied, TransportFailure):
            conn.close()
            self.cancellation.release(conn)
            raise
        except (OSError, http.client.HTTPException, ValueError):
            conn.close()
            self.cancellation.release(conn)
            self.cancellation.check(dispatched=dispatched)
            raise TransportFailure("transport_connection_failed", dispatched=dispatched) from None
        except Exception:
            conn.close()
            self.cancellation.release(conn)
            if not dispatched:
                raise DispatchDenied("dispatch_guard_failed") from None
            self.cancellation.check(dispatched=True)
            raise TransportFailure("transport_failed", dispatched=True) from None
