"""Durable, resumable payloads for the local HermesExt bridge.

The total size of text, result and binary file payloads has no product quota.
Each operation transfers a bounded chunk;
callers may run final verification asynchronously for very large payloads.

Only UUIDs and content hashes become storage names. User-supplied names are
metadata. Files are fsynced before advancing the durable SQLite cursor. If the
process dies between those two steps, the next write discards only the
uncommitted physical tail and retransmits from the committed cursor.
"""
from __future__ import annotations

import base64
import codecs
import contextlib
import fcntl
import hashlib
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import uuid
from datetime import datetime, timezone


MAX_FILE_BYTES = None  # JSON null in capabilities means no product file-size quota.
MAX_CHUNK_BYTES = 196_608
DEFAULT_READ_BYTES = 65_536
SQLITE_MAX_INT = (1 << 63) - 1
# Compatibility names for the transport's existing constants.
MAX_FILE = MAX_FILE_BYTES
MAX_CHUNK = MAX_CHUNK_BYTES
_READ_FLAGS = os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW
_DIR_FLAGS = _READ_FLAGS | os.O_DIRECTORY


class PayloadError(ValueError):
    """An invalid request or an integrity failure; ``code`` is machine-readable."""

    def __init__(self, code: str, detail: str = ""):
        self.code = code
        super().__init__(code + (": " + detail if detail else ""))


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _uuid(value: str) -> str:
    if not isinstance(value, str):
        raise PayloadError("invalid_uuid")
    try:
        return str(uuid.UUID(value))
    except (ValueError, AttributeError):
        raise PayloadError("invalid_uuid") from None


def _integer(value: int, name: str, minimum: int = 0,
             maximum: int = SQLITE_MAX_INT) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise PayloadError("invalid_" + name)
    return value


def _name(value: str) -> str:
    if (not isinstance(value, str) or not value or value in (".", "..")
            or any(c in value for c in ("/", "\\", "\0"))):
        raise PayloadError("invalid_name")
    try:
        if len(value.encode("utf-8")) > 255:
            raise PayloadError("invalid_name", "maximum 255 UTF-8 bytes")
    except UnicodeEncodeError:
        raise PayloadError("invalid_name", "invalid Unicode") from None
    return value


def _open_directory_tree(path: Path, *, create: bool) -> int:
    """Walk every component with O_NOFOLLOW; never resolve a supplied symlink."""
    if not path.is_absolute() or ".." in path.parts:
        raise PayloadError("invalid_directory")
    fd = os.open("/", _DIR_FLAGS)
    try:
        for component in path.parts[1:]:
            if create:
                try:
                    os.mkdir(component, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
                else:
                    os.fsync(fd)
            child = os.open(component, _DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def _private_directory(parent_fd: int, name: str) -> int:
    try:
        os.mkdir(name, mode=0o700, dir_fd=parent_fd)
    except FileExistsError:
        pass
    else:
        os.fsync(parent_fd)
    fd = os.open(name, _DIR_FLAGS, dir_fd=parent_fd)
    info = os.fstat(fd)
    if info.st_uid != os.geteuid():
        os.close(fd)
        raise PayloadError("foreign_directory_owner")
    os.fchmod(fd, 0o700)
    return fd


def _regular_fd(directory_fd: int, name: str, flags: int,
                *, private: bool = True) -> int:
    fd = os.open(name, flags | os.O_CLOEXEC | os.O_NOFOLLOW,
                 0o600, dir_fd=directory_fd)
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode)
            or (private and (info.st_uid != os.geteuid() or info.st_nlink != 1))):
        os.close(fd)
        raise PayloadError("unsafe_file")
    return fd


def _read_exact(fd: int, size: int, offset: int) -> bytes:
    pieces = []
    remaining = size
    while remaining:
        data = os.pread(fd, remaining, offset)
        if not data:
            raise PayloadError("unexpected_end_of_file")
        pieces.append(data)
        offset += len(data)
        remaining -= len(data)
    return b"".join(pieces)


class PayloadStore:
    """One private storage root; thread-safe and process-safe on a local FS.

    ``get()`` returns None for an unknown ID. Other operations reject an unknown
    ID with PayloadError. Complete metadata contains ``path``, referring to the
    verified immutable-by-convention object. The final hash is verified by
    finish(); readers receive it and a chunk hash for end-to-end validation.
    """

    def __init__(self, root: Path | str):
        raw_root = Path(root)
        if ".." in raw_root.parts:
            raise PayloadError("invalid_directory")
        self.root = raw_root.absolute()
        self.parts_dir = self.root / "parts"
        self.objects_dir = self.root / "objects"
        self.db_path = self.root / "transfers.sqlite3"
        self._mutex = threading.RLock()
        self._lock_depth = 0
        self._closed = False
        self._root_fd = self._parts_fd = self._objects_fd = self._lock_fd = None
        self._db = None
        try:
            self._root_fd = _open_directory_tree(self.root, create=True)
            root_info = os.fstat(self._root_fd)
            if root_info.st_uid != os.geteuid():
                raise PayloadError("foreign_directory_owner")
            os.fchmod(self._root_fd, 0o700)
            self._parts_fd = _private_directory(self._root_fd, "parts")
            self._objects_fd = _private_directory(self._root_fd, "objects")
            self._lock_fd = _regular_fd(self._root_fd, ".store.lock",
                                        os.O_RDWR | os.O_CREAT)
            with self._locked():
                fd = _regular_fd(self._root_fd, "transfers.sqlite3",
                                 os.O_RDWR | os.O_CREAT)
                os.fchmod(fd, 0o600)
                os.close(fd)
                # Reject pre-existing symlink/hardlink sidecars as well.
                for suffix in ("-wal", "-shm", "-journal"):
                    try:
                        fd = _regular_fd(self._root_fd, "transfers.sqlite3" + suffix,
                                         os.O_RDWR)
                    except FileNotFoundError:
                        continue
                    os.close(fd)
                # The directory FD pins the validated directory, even if a path
                # component is subsequently renamed by another same-UID process.
                db_name = f"/proc/self/fd/{self._root_fd}/transfers.sqlite3"
                self._db = sqlite3.connect(db_name, timeout=10,
                                           check_same_thread=False,
                                           isolation_level=None)
                self._db.row_factory = sqlite3.Row
                self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.execute("PRAGMA busy_timeout=10000")
                self._db.execute("""
                    CREATE TABLE IF NOT EXISTS payload_transfers (
                        id TEXT PRIMARY KEY,
                        request_id TEXT NOT NULL UNIQUE,
                        kind TEXT NOT NULL CHECK(kind IN ('text','file','result')),
                        name TEXT NOT NULL,
                        total_bytes INTEGER NOT NULL CHECK(total_bytes >= 0),
                        sha256 TEXT NOT NULL,
                        received INTEGER NOT NULL DEFAULT 0
                            CHECK(received >= 0 AND received <= total_bytes),
                        status TEXT NOT NULL DEFAULT 'receiving'
                            CHECK(status IN ('receiving','complete')),
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        verified_at TEXT
                    )
                """)
                os.fsync(self._root_fd)
        except BaseException:
            if self._db is not None:
                self._db.close()
            for fd in (self._lock_fd, self._objects_fd, self._parts_fd, self._root_fd):
                if fd is not None:
                    os.close(fd)
            self._closed = True
            raise

    @contextlib.contextmanager
    def _locked(self):
        with self._mutex:
            if self._closed:
                raise RuntimeError("payload store is closed")
            first = self._lock_depth == 0
            if first:
                fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
            self._lock_depth += 1
            try:
                yield
            finally:
                self._lock_depth -= 1
                if first:
                    fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    def _row(self, payload_id: str):
        return self._db.execute("SELECT * FROM payload_transfers WHERE id=?",
                                (payload_id,)).fetchone()

    def _required(self, payload_id: str):
        row = self._row(payload_id)
        if row is None:
            raise PayloadError("unknown_payload")
        return row

    def _object_fd(self, row) -> int:
        fd = _regular_fd(self._objects_fd, row["sha256"], os.O_RDONLY)
        if os.fstat(fd).st_size != row["total_bytes"]:
            os.close(fd)
            raise PayloadError("stored_size_mismatch")
        return fd

    def _metadata(self, row) -> dict:
        result = dict(row)
        result["size"] = result["total_bytes"]
        if row["status"] == "complete":
            fd = self._object_fd(row)
            os.close(fd)
            result["path"] = str(self.objects_dir / row["sha256"])
        return result

    def init(self, request_id: str, kind: str, name: str, size: int,
             sha256: str) -> dict:
        request_id = _uuid(request_id)
        if kind not in ("text", "file", "result"):
            raise PayloadError("invalid_kind")
        name = _name(name)
        size = _integer(size, "size")
        if not isinstance(sha256, str) or re.fullmatch(r"[0-9a-f]{64}", sha256) is None:
            raise PayloadError("invalid_sha256")
        with self._locked():
            existing = self._db.execute(
                "SELECT * FROM payload_transfers WHERE request_id=?", (request_id,)
            ).fetchone()
            if existing is not None:
                if (existing["kind"], existing["name"], existing["total_bytes"],
                        existing["sha256"]) != (kind, name, size, sha256):
                    raise PayloadError("request_id_conflict")
                return self._metadata(existing)
            payload_id, now = str(uuid.uuid4()), _now()
            self._db.execute("""
                INSERT INTO payload_transfers
                (id,request_id,kind,name,total_bytes,sha256,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?)
            """, (payload_id, request_id, kind, name, size, sha256, now, now))
            return self._metadata(self._required(payload_id))

    def get(self, payload_id: str) -> dict | None:
        payload_id = _uuid(payload_id)
        with self._locked():
            row = self._row(payload_id)
            return self._metadata(row) if row is not None else None

    def put(self, payload_id: str, offset: int, data: bytes) -> dict:
        payload_id = _uuid(payload_id)
        offset = _integer(offset, "offset")
        if not isinstance(data, bytes) or not 0 < len(data) <= MAX_CHUNK_BYTES:
            raise PayloadError("invalid_chunk", "expected 1..196608 bytes")
        with self._locked():
            row = self._required(payload_id)
            end = offset + len(data)
            if end > row["total_bytes"]:
                raise PayloadError("chunk_exceeds_payload")
            if row["status"] == "complete":
                fd = self._object_fd(row)
                try:
                    if _read_exact(fd, len(data), offset) != data:
                        raise PayloadError("chunk_conflict")
                finally:
                    os.close(fd)
                return self._metadata(row)
            received = row["received"]
            if offset > received:
                raise PayloadError("offset_mismatch", f"expected {received}")
            try:
                fd = _regular_fd(self._parts_fd, payload_id + ".part", os.O_RDWR)
            except FileNotFoundError:
                if received:
                    # finish() may have moved the part just before a crash.
                    # A duplicate of the last acknowledged chunk must remain
                    # idempotent in that state, without creating an empty part.
                    if received == row["total_bytes"] and end <= received:
                        try:
                            object_fd = self._object_fd(row)
                        except FileNotFoundError:
                            raise PayloadError("committed_bytes_missing") from None
                        try:
                            if _read_exact(object_fd, len(data), offset) != data:
                                raise PayloadError("chunk_conflict")
                        finally:
                            os.close(object_fd)
                        return self._metadata(row)
                    raise PayloadError("committed_bytes_missing") from None
                fd = _regular_fd(self._parts_fd, payload_id + ".part",
                                 os.O_RDWR | os.O_CREAT | os.O_EXCL)
            try:
                actual = os.fstat(fd).st_size
                if actual < received:
                    raise PayloadError("committed_bytes_missing")
                if actual > received:
                    # These bytes never received a durable acknowledgement.
                    os.ftruncate(fd, received)
                    os.fsync(fd)
                if offset < received:
                    if end > received:
                        raise PayloadError("chunk_crosses_committed_cursor")
                    if _read_exact(fd, len(data), offset) != data:
                        raise PayloadError("chunk_conflict")
                    return self._metadata(row)
                written = 0
                while written < len(data):
                    count = os.pwrite(fd, data[written:], offset + written)
                    if count <= 0:
                        raise OSError("short payload write")
                    written += count
                os.fsync(fd)
                # fsync the directory before acknowledging the first part too.
                if received == 0:
                    os.fsync(self._parts_fd)
                self._db.execute("""
                    UPDATE payload_transfers SET received=?,updated_at=? WHERE id=?
                """, (end, _now(), payload_id))
            finally:
                os.close(fd)
            return self._metadata(self._required(payload_id))

    @staticmethod
    def _verify(fd: int, row) -> None:
        size = row["total_bytes"]
        if os.fstat(fd).st_size != size:
            raise PayloadError("stored_size_mismatch")
        decoder = (codecs.getincrementaldecoder("utf-8")("strict")
                   if row["kind"] in ("text", "result") else None)
        digest, offset = hashlib.sha256(), 0
        while offset < size:
            chunk = os.pread(fd, min(1_048_576, size - offset), offset)
            if not chunk:
                raise PayloadError("unexpected_end_of_file")
            digest.update(chunk)
            if decoder is not None:
                try:
                    decoder.decode(chunk, final=False)
                except UnicodeDecodeError:
                    raise PayloadError("invalid_utf8") from None
            offset += len(chunk)
        if decoder is not None:
            try:
                decoder.decode(b"", final=True)
            except UnicodeDecodeError:
                raise PayloadError("invalid_utf8") from None
        if digest.hexdigest() != row["sha256"]:
            raise PayloadError("checksum_mismatch")

    def finish(self, payload_id: str) -> dict:
        payload_id = _uuid(payload_id)
        with self._locked():
            row = self._required(payload_id)
            if row["status"] == "complete":
                fd = self._object_fd(row)
                try:
                    self._verify(fd, row)
                finally:
                    os.close(fd)
                return self._metadata(row)
            if row["received"] != row["total_bytes"]:
                raise PayloadError("incomplete_payload",
                                   f"received {row['received']} of {row['total_bytes']}")
            part_name = payload_id + ".part"
            part_exists = True
            try:
                part_fd = _regular_fd(self._parts_fd, part_name, os.O_RDONLY)
            except FileNotFoundError:
                part_exists = False
                part_fd = None
            target_fd = None
            try:
                try:
                    target_fd = self._object_fd(row)
                except FileNotFoundError:
                    pass
                if part_fd is None and target_fd is None and row["total_bytes"] == 0:
                    part_fd = _regular_fd(self._parts_fd, part_name,
                                          os.O_RDWR | os.O_CREAT | os.O_EXCL)
                    os.fsync(part_fd)
                    os.fsync(self._parts_fd)
                    part_exists = True
                if part_fd is None and target_fd is None:
                    raise PayloadError("payload_file_missing")
                if part_fd is not None:
                    self._verify(part_fd, row)
                if target_fd is not None:
                    # A previous finish may have moved this same content before
                    # the database update, or another payload shares its hash.
                    self._verify(target_fd, row)
                    if part_exists:
                        os.unlink(part_name, dir_fd=self._parts_fd)
                        os.fsync(self._parts_fd)
                else:
                    os.rename(part_name, row["sha256"], src_dir_fd=self._parts_fd,
                              dst_dir_fd=self._objects_fd)
                    os.fsync(self._objects_fd)
                    os.fsync(self._parts_fd)
                now = _now()
                self._db.execute("""
                    UPDATE payload_transfers
                    SET status='complete',updated_at=?,verified_at=? WHERE id=?
                """, (now, now, payload_id))
            finally:
                if part_fd is not None:
                    os.close(part_fd)
                if target_fd is not None:
                    os.close(target_fd)
            return self._metadata(self._required(payload_id))

    def read(self, payload_id: str, offset: int = 0,
             limit: int = DEFAULT_READ_BYTES) -> dict:
        payload_id = _uuid(payload_id)
        offset = _integer(offset, "offset")
        limit = _integer(limit, "limit", minimum=1, maximum=MAX_CHUNK_BYTES)
        with self._locked():
            row = self._required(payload_id)
            if row["status"] != "complete":
                raise PayloadError("payload_not_complete")
            if offset > row["total_bytes"]:
                raise PayloadError("offset_out_of_range")
            fd = self._object_fd(row)
            try:
                data = _read_exact(fd, min(limit, row["total_bytes"] - offset), offset)
            finally:
                os.close(fd)
            next_offset = offset + len(data)
            return {
                "id": payload_id, "data_b64": base64.b64encode(data).decode("ascii"),
                "offset": offset, "next_offset": next_offset,
                "eof": next_offset == row["total_bytes"],
                "total_bytes": row["total_bytes"], "sha256": row["sha256"],
                "chunk_sha256": hashlib.sha256(data).hexdigest(),
            }

    def import_file(self, path: Path | str, request_id: str, kind: str,
                    name: str | None = None) -> dict:
        """Ingest a server-owned source, with bounded memory and the same protocol.

        This is a trusted internal API, not an RPC accepting arbitrary paths.
        All components are opened without following symlinks. The caller retains
        ownership of the source file; it is never moved or deleted here.
        """
        raw_path = Path(path)
        if ".." in raw_path.parts:
            raise PayloadError("invalid_source_path")
        source = raw_path.absolute()
        parent_fd = _open_directory_tree(source.parent, create=False)
        try:
            fd = _regular_fd(parent_fd, source.name, os.O_RDONLY, private=False)
        finally:
            os.close(parent_fd)
        try:
            initial = os.fstat(fd)
            size = initial.st_size
            digest, offset = hashlib.sha256(), 0
            while chunk := os.pread(fd, 1_048_576, offset):
                digest.update(chunk)
                offset += len(chunk)
            if offset != size:
                raise PayloadError("source_changed")
            record = self.init(request_id, kind, name or source.name,
                               size, digest.hexdigest())
            if record["status"] != "complete":
                offset = record["received"]
                while offset < size:
                    chunk = os.pread(fd, min(MAX_CHUNK_BYTES, size - offset), offset)
                    if not chunk:
                        raise PayloadError("source_changed")
                    record = self.put(record["id"], offset, chunk)
                    offset = record["received"]
            current = os.fstat(fd)
            if (current.st_size, current.st_mtime_ns, current.st_ctime_ns) != (
                    initial.st_size, initial.st_mtime_ns, initial.st_ctime_ns):
                raise PayloadError("source_changed")
            return self.finish(record["id"])
        finally:
            os.close(fd)

    def close(self) -> None:
        with self._mutex:
            if self._closed:
                return
            with self._locked():
                self._db.close()
            self._closed = True
            for fd in (self._lock_fd, self._objects_fd, self._parts_fd, self._root_fd):
                os.close(fd)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
