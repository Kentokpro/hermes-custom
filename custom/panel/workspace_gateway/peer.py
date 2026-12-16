"""Linux peer identity and systemd-created socket validation.

A permitted UID is necessary but insufficient: a different unit of that same UID
must fail. No forwarded PID, actor, process name or socket payload is trusted.
"""

from __future__ import annotations

import os
import socket
import stat
import struct
from pathlib import Path

from .errors import GatewayError
from .diagnostics import diagnostic_step


def process_cgroup(pid: int) -> str:
    if type(pid) is not int or pid < 1:
        raise GatewayError("untrusted_peer", 403)
    try:
        lines = Path(f"/proc/{pid}/cgroup").read_text(encoding="ascii").splitlines()
        values = [line[3:] for line in lines if line.startswith("0::")]
        if len(values) != 1 or not values[0].startswith("/"):
            raise ValueError()
        return values[0]
    except (OSError, UnicodeError, ValueError) as exc:
        raise GatewayError("untrusted_peer", 403) from exc


def credentials(sock: socket.socket) -> tuple[int, int, int]:
    try:
        if sock.family != socket.AF_UNIX or sock.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM:
            raise OSError()
        return struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    except (OSError, ValueError, struct.error) as exc:
        raise GatewayError("untrusted_peer", 403) from exc


def check_peer(sock: socket.socket, expected_uid: int, expected_cgroup: str, *, diagnostics=None) -> dict:
    with diagnostic_step(diagnostics, "peer_credentials"):
        pid, uid, gid = credentials(sock)
    with diagnostic_step(diagnostics, "peer_uid"):
        if type(expected_uid) is not int or uid != expected_uid or pid < 1:
            raise GatewayError("untrusted_peer", 403)
    handle = None
    try:
        # Keep a pidfd open across inspection; don't cache a decision across reconnects.
        with diagnostic_step(diagnostics, "peer_pidfd"):
            handle = os.pidfd_open(pid, 0)
        with diagnostic_step(diagnostics, "peer_cgroup_first"):
            first = process_cgroup(pid)
        with diagnostic_step(diagnostics, "peer_process_owner"):
            info = os.stat(f"/proc/{pid}", follow_symlinks=False)
            if info.st_uid != uid:
                raise GatewayError("untrusted_peer", 403)
        with diagnostic_step(diagnostics, "peer_cgroup_second"):
            second = process_cgroup(pid)
        with diagnostic_step(diagnostics, "peer_cgroup_match"):
            if first != expected_cgroup or second != first:
                raise GatewayError("untrusted_peer", 403)
        # poll(0) reports an exited process without signalling it.
        import select
        with diagnostic_step(diagnostics, "peer_process_alive"):
            poll = select.poll()
            poll.register(handle, select.POLLIN)
            if poll.poll(0):
                raise GatewayError("untrusted_peer", 403)
    except OSError as exc:
        raise GatewayError("untrusted_peer", 403) from exc
    finally:
        if handle is not None:
            os.close(handle)
    return {"pid": pid, "uid": uid, "gid": gid, "cgroup": first}


def check_systemd_socket(path: Path, sock: socket.socket, expected_gid: int, *, diagnostics=None) -> dict:
    """Fail closed unless both inode and connected peer match socket activation.

    PID1/UID0 behavior must be proved on the real target kernel by the root gate.
    """
    path = Path(path)
    with diagnostic_step(diagnostics, "socket_path"):
        if not path.is_absolute():
            raise GatewayError("untrusted_socket", 503)
    try:
        with diagnostic_step(diagnostics, "socket_inode"):
            info = path.lstat()
            if (
                not stat.S_ISSOCK(info.st_mode) or info.st_uid != 0
                or info.st_gid != expected_gid or stat.S_IMODE(info.st_mode) != 0o660
                or info.st_nlink != 1
            ):
                raise GatewayError("untrusted_socket", 503)
        with diagnostic_step(diagnostics, "socket_ancestry"):
            for parent in path.parents:
                meta = parent.lstat()
                if not stat.S_ISDIR(meta.st_mode) or meta.st_uid != 0 or meta.st_mode & 0o022:
                    raise GatewayError("untrusted_socket", 503)
        with diagnostic_step(diagnostics, "socket_server_credentials"):
            pid, uid, gid = credentials(sock)
            if pid != 1 or uid != 0:
                raise GatewayError("untrusted_socket", 503)
        return {"pid": pid, "uid": uid, "gid": gid, "socket_uid": info.st_uid, "socket_gid": info.st_gid}
    except OSError as exc:
        raise GatewayError("untrusted_socket", 503) from exc

