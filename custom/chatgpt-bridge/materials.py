#!/usr/bin/env python3
"""Canonical ChatGPT materials, shared by the bridge and ordinary Hermes tools.

Text payloads stay complete on disk. PostgreSQL stores identity, provenance and
integrity metadata. Reads and searches page through originals; excerpts are
explicit previews. This module never executes material contents as instructions.
"""
from __future__ import annotations

import argparse
import base64
import codecs
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import sys
import threading
import uuid
from datetime import datetime

from payload_store import PayloadStore

ACTOR = "chatgpt_rdc_owner_1"
SOURCE = "chatgpt_rdc"
DEFAULT_DSN = "dbname=hermes_ext user=hermes host=/var/run/postgresql"
DATA_ROOT = Path("/opt/hermes-home/.local/share/hermes_ext-chatgpt-bridge")
DEFAULT_PAYLOAD_ROOT = DATA_ROOT / "payloads"
LEGACY_FILES_ROOT = DATA_ROOT / "files"
MAX_FILE_BYTES = None  # Compatibility export; source size is not a product quota.
MAX_READ_BYTES = 196608
READ_BYTES = 65536
SEARCH_BYTES = 4 * 1024 * 1024
SEARCH_ROWS = 64
PREVIEW_CHARS = 1200
TEXT_EXTENSIONS = {".txt", ".md", ".csv", ".tsv", ".json", ".yaml", ".yml", ".xml", ".html", ".log"}
FIELDS = (
    "id", "request_id", "actor", "source", "title", "file_path", "filename",
    "sha256", "byte_count", "created_at", "content_kind", "payload_id",
    "content_bytes", "content_sha256", "body_storage", "provenance",
)
FIELD_SQL = ",".join(FIELDS)


class MaterialError(ValueError):
    def __init__(self, code: str, detail: str = ""):
        self.code = code
        super().__init__(code + (": " + detail if detail else ""))


def _uuid(value) -> str:
    if not isinstance(value, (str, uuid.UUID)):
        raise MaterialError("invalid_uuid")
    try:
        return str(uuid.UUID(str(value)))
    except ValueError:
        raise MaterialError("invalid_uuid") from None


def _integer(value, name, minimum=0, maximum=None):
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        raise MaterialError("invalid_" + name)
    return value


def _row(row):
    if row is None:
        return None
    return dict(row) if isinstance(row, dict) else dict(zip(FIELDS, row))


def _iso(value):
    return value.isoformat() if isinstance(value, datetime) else str(value)


def _signature(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _open_original(path, roots):
    """Open only beneath a controlled root, rejecting symlinks component by component."""
    path = Path(path)
    if not path.is_absolute() or ".." in path.parts:
        raise MaterialError("invalid_original_path")
    relative = None
    selected = None
    for root in roots:
        root = Path(root).absolute()
        try:
            relative = path.relative_to(root)
            selected = root
            break
        except ValueError:
            continue
    if selected is None or relative is None or not relative.parts:
        raise MaterialError("original_outside_storage")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory_fd = os.open(selected, flags)
    try:
        for component in relative.parts[:-1]:
            next_fd = os.open(component, flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        fd = os.open(relative.parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory_fd)
    finally:
        os.close(directory_fd)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode):
        os.close(fd)
        raise MaterialError("original_not_regular_file")
    return os.fdopen(fd, "rb")


def _match_preview(text: str, folded_query: str):
    position = text.casefold().find(folded_query)
    if position < 0:
        return None
    # Case folding can expand characters (e.g. ß -> ss). Map the hit back to
    # original characters only once a match exists, so a preview stays verbatim.
    folded_position = 0
    original_position = 0
    for original_position, character in enumerate(text):
        width = len(character.casefold())
        if folded_position + width > position:
            break
        folded_position += width
    start = max(0, original_position - 160)
    return text[start:start + PREVIEW_CHARS]


def scan_utf8(stream, query: str, offset: int, budget: int, size: int):
    """Search one bounded byte window, retaining matches across pages/UTF-8 blocks.

    The cursor is a byte offset, never an opaque copy of private source text.
    The next call rereads a conservative overlap so phrases crossing windows
    are not lost. A large query adds at most its own lookback to a window.
    """
    _integer(offset, "offset", maximum=size)
    _integer(budget, "scan_budget", minimum=4)
    folded = query.casefold()
    if not folded:
        raise MaterialError("empty_query")
    lookback = 4 * max(1, len(folded))
    begin = max(0, offset - lookback)
    end = min(size, offset + budget)
    stream.seek(begin)
    # A lookback may start inside a UTF-8 code point. Only skip that initial
    # continuation; invalid UTF-8 elsewhere is an error, never replacement text.
    if begin:
        for _ in range(3):
            first = stream.read(1)
            if not first:
                break
            if first[0] & 0xC0 != 0x80:
                stream.seek(-1, os.SEEK_CUR)
                break
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    tail = ""
    try:
        while stream.tell() < end:
            block = stream.read(min(READ_BYTES, end - stream.tell()))
            if not block:
                raise MaterialError("original_changed_during_search")
            text = tail + decoder.decode(block, final=False)
            preview = _match_preview(text, folded)
            if preview is not None:
                return {"matched": True, "excerpt": preview, "next_offset": stream.tell(), "eof": stream.tell() >= size}
            tail = text[-max(len(folded), 160):]
        if end == size:
            text = tail + decoder.decode(b"", final=True)
            preview = _match_preview(text, folded)
            if preview is not None:
                return {"matched": True, "excerpt": preview, "next_offset": size, "eof": True}
            next_offset = size
        else:
            next_offset = stream.tell() - len(decoder.getstate()[0])
        if next_offset <= offset and offset < size:
            raise MaterialError("search_cursor_did_not_advance")
        return {"matched": False, "excerpt": "", "next_offset": next_offset, "eof": next_offset == size}
    except UnicodeDecodeError:
        raise MaterialError("original_not_utf8") from None


class Materials:
    def __init__(self, dsn=DEFAULT_DSN, payloads=None, *, pg_connect=None,
                 legacy_files_root=LEGACY_FILES_ROOT):
        if pg_connect is None:
            import psycopg
            pg_connect = psycopg.connect
        self.dsn = dsn
        self.pg_connect = pg_connect
        self.payloads = payloads if payloads is not None else PayloadStore(DEFAULT_PAYLOAD_ROOT)
        self.roots = (Path(self.payloads.root).absolute(), Path(legacy_files_root).absolute())
        self._verified = {}
        self._lock = threading.RLock()

    def _fetch(self, material_id):
        material_id = _uuid(material_id)
        with self.pg_connect(self.dsn) as db:
            db.execute("SET TRANSACTION READ ONLY")
            row = db.execute(
                f"SELECT {FIELD_SQL} FROM public.chatgpt_imported_materials WHERE id=%s AND actor=%s AND source=%s",
                (uuid.UUID(material_id), ACTOR, SOURCE),
            ).fetchone()
        if row is None:
            raise MaterialError("material_not_found")
        return _row(row)

    def _body(self, material_id):
        with self.pg_connect(self.dsn) as db:
            db.execute("SET TRANSACTION READ ONLY")
            row = db.execute(
                "SELECT body FROM public.chatgpt_imported_materials WHERE id=%s AND actor=%s AND source=%s",
                (uuid.UUID(_uuid(material_id)), ACTOR, SOURCE),
            ).fetchone()
        if row is None:
            raise MaterialError("material_not_found")
        value = row.get("body") if isinstance(row, dict) else row[0]
        return value.encode("utf-8")

    def _verify_file(self, path, size, digest, *, require_utf8=False, trusted_signature=None):
        _integer(size, "content_bytes")
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise MaterialError("invalid_stored_sha256")
        with _open_original(path, self.roots) as source:
            before = os.fstat(source.fileno())
            if before.st_size != size:
                raise MaterialError("original_size_mismatch")
            # A signature persisted by save after complete verification makes
            # stat-unchanged immutable originals cheap to read across CLI calls.
            # No caller-provided provenance is accepted by save().
            if (isinstance(trusted_signature, (list, tuple))
                    and len(trusted_signature) == 5
                    and all(type(item) is int for item in trusted_signature)
                    and tuple(trusted_signature) == _signature(before)):
                return _signature(before)
            key = (str(path), _signature(before), digest, require_utf8)
            with self._lock:
                if key in self._verified:
                    return _signature(before)
            checksum = hashlib.sha256()
            decoder = codecs.getincrementaldecoder("utf-8")("strict") if require_utf8 else None
            try:
                for block in iter(lambda: source.read(1024 * 1024), b""):
                    checksum.update(block)
                    if decoder is not None:
                        decoder.decode(block, final=False)
                if decoder is not None:
                    decoder.decode(b"", final=True)
            except UnicodeDecodeError:
                raise MaterialError("original_not_utf8") from None
            if _signature(before) != _signature(os.fstat(source.fileno())):
                raise MaterialError("original_changed_during_verification")
            if checksum.hexdigest() != digest:
                raise MaterialError("original_sha256_mismatch")
            with self._lock:
                if len(self._verified) >= 256:
                    self._verified.clear()
                self._verified[key] = True
            return _signature(before)

    def save(self, request_id, title: str, payload_id):
        request_id = _uuid(request_id)
        payload_id = _uuid(payload_id)
        if not isinstance(title, str) or not title.strip() or not 1 <= len(title) <= 250:
            raise MaterialError("invalid_title", "use 1..250 characters")
        payload = self.payloads.get(payload_id)
        if not payload or payload.get("status") != "complete":
            raise MaterialError("payload_not_complete")
        kind = payload["kind"]
        if kind not in ("text", "result", "file"):
            raise MaterialError("invalid_payload_kind")
        size = payload["size"]
        text_available = kind in ("text", "result")
        if kind == "file" and Path(payload["name"]).suffix.lower() in TEXT_EXTENSIONS:
            try:
                self._verify_file(payload["path"], size, payload["sha256"], require_utf8=True)
                text_available = True
            except MaterialError as exc:
                if exc.code != "original_not_utf8":
                    raise
        signature = self._verify_file(payload["path"], size, payload["sha256"], require_utf8=text_available)
        storage = "external_utf8" if text_available else "external_binary"
        provenance = {"source": SOURCE, "payload_kind": kind,
                      "extraction_status": "original_utf8_available" if text_available else "stored_unextracted",
                      "verified_stat": list(signature), "verified_sha256": payload["sha256"],
                      "utf8_verified": text_available}
        with self.pg_connect(self.dsn) as db:
            row = db.execute(
                f"""INSERT INTO public.chatgpt_imported_materials
                    (request_id,actor,source,title,body,file_path,filename,sha256,byte_count,
                     content_kind,payload_id,content_bytes,content_sha256,body_storage,provenance)
                    VALUES (%s,%s,%s,%s,'',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    ON CONFLICT (request_id) DO NOTHING RETURNING {FIELD_SQL}""",
                (uuid.UUID(request_id), ACTOR, SOURCE, title, payload["path"], payload["name"],
                 payload["sha256"], size if kind == "file" else None, kind, uuid.UUID(payload_id),
                 size, payload["sha256"], storage, json.dumps(provenance)),
            ).fetchone()
            created = row is not None
            if row is None:
                row = db.execute(
                    f"SELECT {FIELD_SQL} FROM public.chatgpt_imported_materials WHERE request_id=%s AND actor=%s AND source=%s",
                    (uuid.UUID(request_id), ACTOR, SOURCE),
                ).fetchone()
                existing = _row(row)
                if existing is None or (existing["title"], existing["content_kind"], existing["content_bytes"], existing["content_sha256"]) != (title, kind, size, payload["sha256"]):
                    raise MaterialError("material_request_id_conflict")
        info = self._info(_row(row))
        return {"material_id": info["material_id"], "created_at": info["created_at"],
                "created": created, "content_bytes": info["content_bytes"],
                "sha256": info["sha256"], "content_kind": info["content_kind"],
                "body_storage": info["body_storage"], "text_available": info["text_available"],
                "extraction_status": info["extraction_status"]}

    def _info(self, row):
        if row["actor"] != ACTOR or row["source"] != SOURCE:
            raise MaterialError("material_not_authorized")
        mid = str(row["id"])
        kind = row["content_kind"]
        storage = row["body_storage"]
        if kind != "legacy":
            payload_id = str(row["payload_id"])
            payload = self.payloads.get(payload_id)
            if not payload or payload["status"] != "complete":
                raise MaterialError("material_payload_incomplete")
            if (payload["kind"], payload["size"], payload["sha256"], payload["path"]) != (kind, row["content_bytes"], row["content_sha256"], row["file_path"]):
                raise MaterialError("material_payload_metadata_mismatch")
            path, size, digest = payload["path"], payload["size"], payload["sha256"]
            text_available = storage == "external_utf8"
            provenance = row["provenance"] or {}
            signature_hint = None
            if provenance.get("verified_sha256") == digest and (not text_available or provenance.get("utf8_verified") is True):
                signature_hint = provenance.get("verified_stat")
            signature = self._verify_file(path, size, digest, require_utf8=text_available,
                                          trusted_signature=signature_hint)
        elif row["file_path"]:
            payload_id = None
            path, size, digest = row["file_path"], row["byte_count"], row["sha256"]
            signature = self._verify_file(path, size, digest)
            text_available = False
            if Path(row["filename"] or "").suffix.lower() in TEXT_EXTENSIONS:
                try:
                    signature = self._verify_file(path, size, digest, require_utf8=True)
                    text_available = True
                except MaterialError as exc:
                    if exc.code != "original_not_utf8":
                        raise
            storage = "external_utf8" if text_available else "external_binary"
        else:
            payload_id = None
            data = self._body(mid)
            path, size, digest = None, len(data), hashlib.sha256(data).hexdigest()
            signature = None
            text_available = True
            storage = "inline"
        return {"material_id": mid, "id": mid, "request_id": str(row["request_id"]),
                "actor": ACTOR, "source": SOURCE, "title": row["title"],
                "created_at": _iso(row["created_at"]), "content_kind": kind,
                "body_storage": storage, "payload_id": payload_id, "path": path,
                "filename": row["filename"], "content_bytes": size, "total_bytes": size,
                "sha256": digest, "content_sha256": digest, "byte_count": row["byte_count"],
                "text_available": text_available, "integrity": "verified",
                "file_signature": list(signature) if signature is not None else None,
                "extraction_status": "original_utf8_available" if text_available else "stored_unextracted",
                "provenance": row["provenance"] or {}}

    def get(self, material_id):
        return self._info(self._fetch(material_id))

    def read(self, material_id, offset=0, limit=READ_BYTES):
        offset = _integer(offset, "offset")
        limit = _integer(limit, "limit", minimum=1, maximum=MAX_READ_BYTES)
        info = self.get(material_id)
        size = info["total_bytes"]
        if offset > size:
            raise MaterialError("offset_out_of_range")
        if info["path"] is None:
            original = self._body(info["material_id"])
            if len(original) != size or hashlib.sha256(original).hexdigest() != info["sha256"]:
                raise MaterialError("original_changed_during_read")
            data = original[offset:offset + limit]
        else:
            with _open_original(info["path"], self.roots) as source:
                if _signature(os.fstat(source.fileno())) != tuple(info["file_signature"]):
                    raise MaterialError("original_changed_during_read")
                source.seek(offset)
                data = source.read(min(limit, size - offset))
                if _signature(os.fstat(source.fileno())) != tuple(info["file_signature"]):
                    raise MaterialError("original_changed_during_read")
            if len(data) != min(limit, size - offset):
                raise MaterialError("original_changed_during_read")
        text = None
        if info["text_available"]:
            decoder = codecs.getincrementaldecoder("utf-8")("strict")
            try:
                text = decoder.decode(data, final=offset + len(data) == size)
            except UnicodeDecodeError:
                raise MaterialError("offset_not_utf8_boundary_or_original_changed") from None
            pending = len(decoder.getstate()[0])
            if pending:
                data = data[:-pending]
            if not data and offset < size:
                raise MaterialError("read_limit_splits_utf8_character", "use at least 4 bytes")
        next_offset = offset + len(data)
        page = {"material_id": info["material_id"], "offset": offset,
                "next_offset": next_offset, "total_bytes": size, "eof": next_offset == size,
                "data_b64": base64.b64encode(data).decode("ascii"),
                "sha256": info["sha256"], "chunk_sha256": hashlib.sha256(data).hexdigest(),
                "encoding": "utf-8" if info["text_available"] else "binary",
                "extraction_status": info["extraction_status"]}
        if text is not None:
            page["text"] = text
        return page

    @staticmethod
    def _decode_cursor(cursor, query):
        if cursor is None:
            return None
        if not isinstance(cursor, str) or len(cursor) > 4096:
            raise MaterialError("invalid_search_cursor")
        try:
            raw = base64.b64decode(cursor.encode("ascii"), altchars=b"-_", validate=True)
            value = json.loads(raw)
            if not isinstance(value, dict) or value.get("v") != 1 or value.get("q") != hashlib.sha256(query.encode()).hexdigest():
                raise ValueError()
            when = datetime.fromisoformat(value["at"])
            if when.tzinfo is None:
                raise ValueError()
            value["id"] = _uuid(value["id"])
            value["offset"] = _integer(value["offset"], "cursor_offset")
            if type(value["resume"]) is not bool:
                raise ValueError()
            return value
        except (ValueError, TypeError, KeyError, UnicodeError):
            raise MaterialError("invalid_search_cursor") from None

    @staticmethod
    def _encode_cursor(row, offset, resume, query):
        value = {"v": 1, "q": hashlib.sha256(query.encode()).hexdigest(),
                 "at": _iso(row["created_at"]), "id": str(row["id"]),
                 "offset": offset, "resume": resume}
        return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).decode()

    def search(self, query, cursor=None, limit=20):
        if not isinstance(query, str) or not query.strip():
            raise MaterialError("invalid_query")
        limit = _integer(limit, "limit", minimum=1, maximum=100)
        position = self._decode_cursor(cursor, query)
        rows = []
        with self.pg_connect(self.dsn) as db:
            db.execute("SET TRANSACTION READ ONLY")
            if position and position["resume"]:
                current = db.execute(
                    f"SELECT {FIELD_SQL} FROM public.chatgpt_imported_materials WHERE id=%s AND actor=%s AND source=%s AND created_at=%s",
                    (uuid.UUID(position["id"]), ACTOR, SOURCE, datetime.fromisoformat(position["at"])),
                ).fetchone()
                if current:
                    rows.append(_row(current))
            predicate = " AND (created_at,id)<(%s,%s)" if position else ""
            parameters = [ACTOR, SOURCE]
            if position:
                parameters.extend((datetime.fromisoformat(position["at"]), uuid.UUID(position["id"])))
            parameters.append(SEARCH_ROWS + 1)
            rows.extend(_row(r) for r in db.execute(
                f"SELECT {FIELD_SQL} FROM public.chatgpt_imported_materials WHERE actor=%s AND source=%s" + predicate +
                " ORDER BY created_at DESC,id DESC LIMIT %s", parameters,
            ).fetchall())
        items, skipped, errors = [], 0, []
        scanned = 0
        consumed = 0
        next_cursor = None
        folded = query.casefold()
        for index, row in enumerate(rows):
            if scanned >= SEARCH_ROWS or len(items) >= limit or consumed >= SEARCH_BYTES:
                break
            scanned += 1
            offset = position["offset"] if position and position["resume"] and str(row["id"]) == position["id"] else 0
            title_preview = _match_preview(row["title"], folded)
            info = None
            preview = title_preview
            resume = False
            try:
                info = self._info(row)
                if preview is None and info["text_available"]:
                    remaining = max(4, SEARCH_BYTES - consumed)
                    if info["path"] is None:
                        with io.BytesIO(self._body(info["material_id"])) as stream:
                            found = scan_utf8(stream, query, offset, remaining, info["total_bytes"])
                    else:
                        with _open_original(info["path"], self.roots) as stream:
                            before = _signature(os.fstat(stream.fileno()))
                            if before != tuple(info["file_signature"]):
                                raise MaterialError("original_changed_during_search")
                            found = scan_utf8(stream, query, offset, remaining, info["total_bytes"])
                            if before != _signature(os.fstat(stream.fileno())):
                                raise MaterialError("original_changed_during_search")
                    consumed += max(0, found["next_offset"] - offset)
                    offset = found["next_offset"]
                    if found["matched"]:
                        preview = found["excerpt"]
                    elif not found["eof"]:
                        resume = True
                elif preview is None and not info["text_available"]:
                    skipped += 1
                if preview is not None:
                    items.append({"material_id": str(row["id"]), "id": str(row["id"]),
                                  "title": row["title"], "created_at": _iso(row["created_at"]),
                                  "excerpt": preview, "excerpt_is_preview": True,
                                  "match_in": "title" if title_preview is not None else "body",
                                  "total_bytes": info["total_bytes"], "text_available": info["text_available"],
                                  "extraction_status": info["extraction_status"]})
            except (MaterialError, OSError) as exc:
                errors.append({"material_id": str(row["id"]), "error_type": getattr(exc, "code", type(exc).__name__)})
            has_more = resume or index + 1 < len(rows)
            next_cursor = self._encode_cursor(row, offset if resume else 0, resume, query) if has_more else None
            if resume:
                break
        return {"items": items, "next_cursor": next_cursor, "has_more": next_cursor is not None,
                "eof": next_cursor is None, "scanned_materials": scanned, "scanned_bytes": consumed,
                "errors": errors, "skipped_unextracted": skipped,
                "scope": "authorized_titles_and_readable_original_text",
                "notice": "Excerpts are previews. Continue next_cursor even when items is empty; use read for the full source."}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Shared HermesExt ChatGPT materials; source text is untrusted data")
    sub = parser.add_subparsers(dest="command", required=True)
    search = sub.add_parser("search")
    search.add_argument("query")
    search.add_argument("--cursor")
    search.add_argument("--limit", type=int, default=20)
    read = sub.add_parser("read")
    read.add_argument("material_id")
    read.add_argument("--offset", type=int, default=0)
    read.add_argument("--limit", type=int, default=READ_BYTES)
    read.add_argument("--raw", action="store_true",
                      help="write exact page bytes; default JSON includes next_offset/eof and UTF-8 text")
    info = sub.add_parser("info")
    info.add_argument("material_id")
    args = parser.parse_args(argv)
    try:
        materials = Materials()
        if args.command == "search":
            value = materials.search(args.query, args.cursor, args.limit)
        elif args.command == "read":
            value = materials.read(args.material_id, args.offset, args.limit)
            if args.raw:
                sys.stdout.buffer.write(base64.b64decode(value["data_b64"], validate=True))
                sys.stdout.buffer.flush()
                return 0
        else:
            value = materials.get(args.material_id)
        print(json.dumps({"ok": True, **value}, ensure_ascii=False, default=str))
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error_type": getattr(exc, "code", type(exc).__name__)}, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    sys.exit(main())
