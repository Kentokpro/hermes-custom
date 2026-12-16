#!/usr/bin/env python3
"""Keep native SQLite WAL sidecars available for fresh read-only auth requests.

One idle mode=ro/query_only connection serves the fixed production source or a
strictly marked synthetic systemd fixture. Only SQLite manages WAL/SHM contents.
The production HTTP service retains a read-only mount of the entire source.
No CLI option selects an arbitrary database, owner, mode, or approved code hash.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import socket
import sqlite3
import stat
import threading
from contextlib import ExitStack
from pathlib import Path

_RUN_ROOT = Path("/run")
_SYSTEM_ROOT = Path("/")
_CONFIG_PATH = Path("/etc/hermes_ext-desk/config.json")
_AUTH_DB_PATH = Path("/var/lib/hermes_ext/auth/auth.db")
_AUTH_CODE_PATH = Path("/opt/hermes_ext/auth-gateway/auth.py")
_ROOT_OWNER = (0, 0)
_READER_OWNER = (994, 981)
_FIXTURE_NAME = re.compile(r"hermes_ext-desk-proof-([0-9a-f]{32})\Z")
_MARKER_NAME = "ISOLATED_WAL_PROOF.json"
_MARKER_KIND = "hermes_ext-desk-wal-diagnostic"
_SCHEMA_READS = (
    "SELECT id, username FROM users LIMIT 0",
    "SELECT token_hash, user_id, expires FROM sessions LIMIT 0",
    "SELECT ip, banned_at FROM ip_attempts LIMIT 0",
)
_POLL_SECONDS = 0.25
_CONFIG_KEYS = {
    "schema_version", "environment", "source_origin", "source_origins",
    "desk_origin", "auth_db", "auth_code_path", "auth_code_sha256",
    "state_db", "accounts",
}


class Refused(RuntimeError):
    """Only fixed diagnostic labels, never database values or exception text."""


def _require(condition, label):
    if not condition:
        raise Refused(label)


def _stamp(info):
    # SQLite writers may legitimately change file size, mtime and ctime.
    return (info.st_dev, info.st_ino, info.st_uid, info.st_gid,
            stat.S_IMODE(info.st_mode), info.st_nlink if stat.S_ISREG(info.st_mode) else None,
            stat.S_IFMT(info.st_mode))


def _check_metadata(info, owner, mode, *, directory=False):
    _require((stat.S_ISDIR if directory else stat.S_ISREG)(info.st_mode),
             "unexpected_object_type")
    _require((info.st_uid, info.st_gid) == owner and stat.S_IMODE(info.st_mode) == mode,
             "unexpected_owner_or_mode")
    if not directory:
        _require(info.st_nlink == 1, "hardlink_refused")


def _check_trusted_directory(info):
    _require(stat.S_ISDIR(info.st_mode) and (info.st_uid, info.st_gid) == _ROOT_OWNER
             and not stat.S_IMODE(info.st_mode) & 0o022, "untrusted_parent_directory")


def _read_bounded(fd, limit):
    os.lseek(fd, 0, os.SEEK_SET)
    data = os.read(fd, limit + 1)
    _require(len(data) <= limit, "guarded_file_too_large")
    return data


def _unique_json(pairs):
    value = {}
    for key, item in pairs:
        _require(key not in value, "duplicate_json_key")
        value[key] = item
    return value


class WalReader:
    """Hold the same idle read-only SQLite connection in either guarded mode."""

    def __init__(self, fixture_root: str | None = None, *, config: str | None = None):
        _require((fixture_root is None) != (config is None), "exactly_one_reader_target_required")
        self.fixture_id = None
        if fixture_root is not None:
            path = Path(fixture_root)
            match = _FIXTURE_NAME.fullmatch(path.name)
            _require(fixture_root == str(path) and path.parent == _RUN_ROOT and match is not None,
                     "fixture_path_refused")
            self.path = path
            self.database = path / "source" / "auth.db"
            self.fixture_id = match.group(1)
        else:
            _require(config == str(_CONFIG_PATH), "production_config_path_refused")
            self.path = _SYSTEM_ROOT
            self.database = _AUTH_DB_PATH
        _require((os.geteuid(), os.getegid()) == _READER_OWNER, "reader_identity_refused")
        self._resources = ExitStack()
        self.connection = None
        self._sidecars = {}
        self._objects = []
        try:
            if self.fixture_id is not None:
                self._prepare_fixture()
            else:
                self._prepare_production()
            self._initial = {fd: _stamp(os.fstat(fd)) for _, _, fd in self._objects}
            self._anchor_stamp = _stamp(os.fstat(self._root_fd))
            self._check_files()
            self.connection = sqlite3.connect(
                self.database.as_uri() + "?mode=ro&cache=private", uri=True,
                timeout=0.2, isolation_level=None,
            )
            # ExitStack is LIFO: SQLite closes before the raw pinned DB fd.
            # Closing that fd earlier could release this process's SQLite locks.
            self._resources.callback(self.connection.close)
            self.connection.execute("PRAGMA query_only=ON")
            self.connection.execute("PRAGMA busy_timeout=200")
            self._check_sql()
            # First actual schema reads attach WAL and allow SQLite to create
            # its own files. The helper never touches/chmods sidecar contents.
            self._sidecars = self._read_sidecars()
            self.check()
        except BaseException:
            self.close()
            raise

    def _prepare_fixture(self):
        self._run_fd = self._open(_RUN_ROOT, directory=True)
        _check_trusted_directory(os.fstat(self._run_fd))
        self._root_fd = self._guarded_open(self._run_fd, self.path.name, _ROOT_OWNER,
                                          0o755, directory=True)
        self._marker_fd = self._guarded_open(self._root_fd, _MARKER_NAME, _ROOT_OWNER, 0o644)
        self._source_fd = self._guarded_open(self._root_fd, "source", _READER_OWNER,
                                            0o700, directory=True)
        self._database_fd = self._guarded_open(self._source_fd, "auth.db", _READER_OWNER, 0o600)

    def _prepare_production(self):
        self._root_fd = self._open(_SYSTEM_ROOT, directory=True)
        _check_trusted_directory(os.fstat(self._root_fd))
        config_parent = self._trusted_chain(_CONFIG_PATH.parent.parent)
        config_directory = self._guarded_open(
            config_parent, _CONFIG_PATH.parent.name, (_ROOT_OWNER[0], _READER_OWNER[1]),
            0o750, directory=True,
        )
        self._config_fd = self._guarded_open(config_directory, _CONFIG_PATH.name,
                                            (_ROOT_OWNER[0], _READER_OWNER[1]), 0o640)
        self._config_bytes = _read_bounded(self._config_fd, 65536)
        raw = json.loads(self._config_bytes, object_pairs_hook=_unique_json)
        _require(isinstance(raw, dict) and set(raw) == _CONFIG_KEYS
                 and type(raw.get("schema_version")) is int and raw["schema_version"] == 1
                 and raw.get("environment") == "production"
                 and raw.get("auth_db") == str(_AUTH_DB_PATH)
                 and raw.get("auth_code_path") == str(_AUTH_CODE_PATH)
                 and isinstance(raw.get("auth_code_sha256"), str)
                 and re.fullmatch(r"[0-9a-f]{64}", raw["auth_code_sha256"]) is not None,
                 "production_config_refused")
        self._auth_code_sha256 = raw["auth_code_sha256"]
        code_parent = self._trusted_chain(_AUTH_CODE_PATH.parent)
        self._code_fd = self._guarded_open(code_parent, _AUTH_CODE_PATH.name, _ROOT_OWNER, 0o644)
        source_parent = self._trusted_chain(_AUTH_DB_PATH.parent.parent)
        self._source_fd = self._guarded_open(source_parent, _AUTH_DB_PATH.parent.name,
                                            _READER_OWNER, 0o700, directory=True)
        self._database_fd = self._guarded_open(self._source_fd, _AUTH_DB_PATH.name,
                                              _READER_OWNER, 0o600)

    def _trusted_chain(self, directory):
        current = self._root_fd
        for component in directory.relative_to(_SYSTEM_ROOT).parts:
            fd = self._open(component, directory=True, parent=current)
            _check_trusted_directory(os.fstat(fd))
            self._objects.append((current, component, fd))
            current = fd
        return current

    def _guarded_open(self, parent, name, owner, mode, *, directory=False):
        fd = self._open(name, directory=directory, parent=parent)
        _check_metadata(os.fstat(fd), owner, mode, directory=directory)
        self._objects.append((parent, name, fd))
        return fd

    def _open(self, name, *, directory=False, parent=None):
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        if directory:
            flags |= os.O_DIRECTORY
        fd = os.open(name, flags, dir_fd=parent)
        self._resources.callback(os.close, fd)
        return fd

    def _check_files(self):
        for parent, name, fd in self._objects:
            current = os.stat(name, dir_fd=parent, follow_symlinks=False)
            _require(_stamp(current) == self._initial[fd]
                     and _stamp(os.fstat(fd)) == self._initial[fd],
                     "guarded_object_identity_changed")
        # Also prove the canonical path still reaches the pinned root.
        _require(_stamp(os.stat(self.path, follow_symlinks=False)) == self._anchor_stamp
                 and _stamp(os.fstat(self._root_fd)) == self._anchor_stamp,
                 "guarded_root_identity_changed")
        if self.fixture_id is not None:
            marker = json.loads(_read_bounded(self._marker_fd, 4096), object_pairs_hook=_unique_json)
            _require(isinstance(marker, dict) and type(marker.get("schema")) is int
                     and marker == {"schema": 1, "kind": _MARKER_KIND, "fixture_id": self.fixture_id},
                     "fixture_marker_refused")
        else:
            _require(_read_bounded(self._config_fd, 65536) == self._config_bytes,
                     "production_config_changed")
            _require(hashlib.sha256(_read_bounded(self._code_fd, 1048576)).hexdigest()
                     == self._auth_code_sha256, "auth_code_hash_changed")

    def _read_sidecars(self):
        result = {}
        for suffix in ("-wal", "-shm"):
            name = "auth.db" + suffix
            info = os.stat(name, dir_fd=self._source_fd, follow_symlinks=False)
            _check_metadata(info, _READER_OWNER, 0o600)
            # Never open/close SQLite files behind SQLite's back: a POSIX
            # close() can release this process's SQLite locks on that inode.
            _require(os.access(name, os.R_OK, dir_fd=self._source_fd,
                               effective_ids=True, follow_symlinks=False),
                     "sidecar_not_readable")
            after = os.stat(name, dir_fd=self._source_fd, follow_symlinks=False)
            _require(_stamp(after) == _stamp(info), "sidecar_identity_changed")
            result[suffix] = _stamp(info)
        return result

    def _check_sql(self):
        _require(self.connection.execute("PRAGMA query_only").fetchone() == (1,),
                 "query_only_disabled")
        _require(self.connection.execute("PRAGMA journal_mode").fetchone() == ("wal",),
                 "source_is_not_wal")
        for statement in _SCHEMA_READS:
            self.connection.execute(statement).fetchall()
        # Consume a real table read, not only cached schema/zero-row statements.
        self.connection.execute("SELECT COUNT(*) FROM users").fetchall()
        _require(not self.connection.in_transaction, "read_transaction_left_open")

    def check(self):
        self._check_files()
        _require(self._read_sidecars() == self._sidecars, "sidecar_identity_changed")
        self._check_sql()
        self._check_files()

    def close(self):
        self._resources.close()

    def __enter__(self):
        return self

    def __exit__(self, *_error):
        self.close()


def _notify(message):
    destination = os.environ.get("NOTIFY_SOCKET", "")
    _require(destination.startswith(("/", "@")) and len(destination) <= 256,
             "notify_socket_unavailable")
    if destination.startswith("@"):
        destination = "\0" + destination[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
        sender.settimeout(1)
        sender.sendto(message.encode("ascii"), destination)


def _serve(fixture_root, config, stop, notify):
    with WalReader(fixture_root, config=config) as reader:
        if stop.is_set():
            return
        reader.check()
        notify("READY=1\nSTATUS=Authentication WAL reader ready")
        print(json.dumps({"event": "wal_reader_ready", "read_transaction": False}), flush=True)
        while not stop.wait(_POLL_SECONDS):
            reader.check()
        notify("STOPPING=1\nSTATUS=Closing authentication WAL reader")
    print(json.dumps({"event": "wal_reader_stopped"}), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--config")
    target.add_argument("--fixture-root")
    args = parser.parse_args(argv)
    stop = threading.Event()
    previous = {number: signal.signal(number, lambda _number, _frame: stop.set())
                for number in (signal.SIGTERM, signal.SIGINT)}
    try:
        _serve(args.fixture_root, args.config, stop, _notify)
        return 0
    except Exception as error:
        result = {"event": "wal_reader_failed", "error_type": type(error).__name__}
        if isinstance(error, Refused):
            result["reason"] = str(error)
        if isinstance(error, sqlite3.Error):
            result["sqlite_errorcode"] = getattr(error, "sqlite_errorcode", None)
            result["sqlite_errorname"] = getattr(error, "sqlite_errorname", None)
        print(json.dumps(result), flush=True)
        return 1
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


if __name__ == "__main__":
    raise SystemExit(main())
