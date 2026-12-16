"""Durable, bounded pages of local extraction using document_parser v4 readers.

The caller authorizes and pins the source, commits each page and its cursor in one
transaction, and publishes the version only after ``done``. ``status='ok'`` means
the page is usable, not that every member is complete: inspect ``incomplete`` and
``pending_visual`` as well. No network or executable content is used here.

ZIP locators and 64,000-character plain-text chunks are identical to parser v4.
max_chars bounds the JSON character count of parts (including their metadata).
A single v4 part larger than that budget fails explicitly instead of splitting or
silently dropping it. Complex members use the existing bounded v4 extraction;
only first-level ZIP iteration and plain text have aggregate streaming support.
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

import document_parser as core

VERSION = "hermes_ext-document-stream-1"
CURSOR_VERSION = 1
CHUNK_CHARS = 64_000
PLAIN = frozenset((".txt", ".md", ".srt", ".vtt", ".html", ".css", ".json"))
MAX_BATCH_CHARS = 16 * 1024 * 1024
MAX_BATCH_PARTS = 8192
MAX_BATCH_MEMBERS = 4096
MAX_REQUEST_BYTES = 64 * 1024
MAX_CURSOR_BYTES = 16 * 1024
WALL_SECONDS = core.WALL_SECONDS


def _kind(path, name, mime):
    return Path(name or path).suffix.lower() or core.MIME_SUFFIX.get((mime or "").split(";", 1)[0], "")


def _fail(code):
    raise core.ExtractionError(code)


def _int(value, minimum=0, maximum=None):
    return type(value) is int and value >= minimum and (maximum is None or value <= maximum)


def _limits(max_members, max_chars, max_parts):
    if not (_int(max_members, 1, MAX_BATCH_MEMBERS) and
            _int(max_chars, 1, MAX_BATCH_CHARS) and
            _int(max_parts, 1, MAX_BATCH_PARTS)):
        _fail("invalid_batch_limits")


def _identity(path):
    if path.is_symlink() or not path.is_file():
        _fail("source_not_regular_file")
    st = path.stat()
    return {"size": st.st_size, "mtime_ns": str(st.st_mtime_ns)}


def _mode(kind):
    return "zip" if kind == ".zip" else "text" if kind in PLAIN else "bounded"


def _new_cursor(kind, source):
    return dict(v=CURSOR_VERSION, version=VERSION, parser_version=core.VERSION,
                kind=kind, mode=_mode(kind), source=source, member_index=0,
                header_done=False, child_part=0, text=None, expanded_bytes=0,
                pending_visual=False, incomplete=False, error_type=None, done=False)


def _cursor(cursor, kind, source):
    if cursor is None:
        return _new_cursor(kind, source)
    if not isinstance(cursor, dict):
        _fail("invalid_cursor")
    try:
        if len(json.dumps(cursor, ensure_ascii=False)) > MAX_CURSOR_BYTES:
            _fail("invalid_cursor")
        state = copy.deepcopy(cursor)
    except (TypeError, ValueError, RecursionError):
        _fail("invalid_cursor")
    expected = _new_cursor(kind, source)
    if set(state) != set(expected):
        _fail("invalid_cursor")
    for key in ("v", "version", "parser_version", "kind", "mode"):
        if state[key] != expected[key] or type(state[key]) is not type(expected[key]):
            _fail("invalid_cursor")
    if state["source"] != source:
        _fail("source_changed")
    if not all(type(state[k]) is bool for k in ("header_done", "pending_visual", "incomplete", "done")):
        _fail("invalid_cursor")
    if not (_int(state["member_index"], 0, 50_000) and
            _int(state["child_part"], 0, core.MAX_PARTS) and
            _int(state["expanded_bytes"], 0, core.MAX_EXPANDED_BYTES)):
        _fail("invalid_cursor")
    if state["error_type"] is not None and (not isinstance(state["error_type"], str) or
                                             len(state["error_type"]) > 160):
        _fail("invalid_cursor")
    text = state["text"]
    if text is not None:
        if not isinstance(text, dict) or set(text) != {"encoding", "cookie", "char_offset", "total_chars"}:
            _fail("invalid_cursor")
        if (text["encoding"] not in ("utf-16", "utf-8-sig") or
            not isinstance(text["cookie"], str) or len(text["cookie"]) > 128 or
            not text["cookie"].isascii() or not text["cookie"].isdigit() or
            not _int(text["total_chars"], 0) or
            not _int(text["char_offset"], 0, text["total_chars"])):
            _fail("invalid_cursor")
        offset = min(state["child_part"] * CHUNK_CHARS, text["total_chars"])
        count = max(1, (text["total_chars"] + CHUNK_CHARS - 1) // CHUNK_CHARS)
        if text["char_offset"] != offset or state["child_part"] > count:
            _fail("invalid_cursor")
    if state["mode"] != "zip" and (state["member_index"] != 0 or state["header_done"] or state["expanded_bytes"]):
        _fail("invalid_cursor")
    if state["mode"] == "bounded" and text is not None:
        _fail("invalid_cursor")
    return state


class _Page:
    def __init__(self, max_chars, max_parts):
        self.parts, self.chars = [], 0
        self.max_chars, self.max_parts = max_chars, max_parts

    def add(self, part):
        size = len(json.dumps(part, ensure_ascii=False))
        if len(self.parts) >= self.max_parts or self.chars + size > self.max_chars:
            if not self.parts:
                _fail("batch_part_too_large")
            return False
        self.parts.append(part)
        self.chars += size
        return True

    @property
    def full(self):
        return len(self.parts) >= self.max_parts or self.chars >= self.max_chars


def _text_info(path):
    """Validate before emitting a complete member header, without retaining text."""
    with path.open("rb") as stream:
        header = stream.read(4)
    if header.startswith((b"\xff\xfe\0\0", b"\0\0\xfe\xff")):
        raise core.ExtractionError("encoding_not_supported", "unsupported")
    encoding = "utf-16" if header.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    total = 0
    try:
        with path.open("r", encoding=encoding, errors="strict", newline="") as stream:
            while chunk := stream.read(CHUNK_CHARS):
                if "\0" in chunk:
                    raise core.ExtractionError("binary_content_in_text", "unsupported")
                total += len(chunk)
    except UnicodeDecodeError:
        raise core.ExtractionError("encoding_not_supported", "unsupported")
    return dict(encoding=encoding, cookie="0", char_offset=0, total_chars=total)


def _text_page(path, state, page, wrap=lambda part: part):
    text = state["text"]
    count = max(1, (text["total_chars"] + CHUNK_CHARS - 1) // CHUNK_CHARS)
    try:
        with path.open("r", encoding=text["encoding"], errors="strict", newline="") as stream:
            try:
                stream.seek(int(text["cookie"]))
            except (ValueError, OSError, OverflowError):
                _fail("invalid_cursor")
            while state["child_part"] < count:
                start = text["char_offset"]
                chunk = stream.read(CHUNK_CHARS)
                if len(chunk) != min(CHUNK_CHARS, text["total_chars"] - start):
                    _fail("invalid_cursor")
                if "\0" in chunk:
                    _fail("binary_content_in_text")
                part = dict(locator=f"text:chars:{start}:{start + len(chunk)}", text=chunk,
                            needs_ocr=False, encoding=text["encoding"])
                if not page.add(wrap(part)):
                    return False
                text["char_offset"] += len(chunk)
                text["cookie"] = str(stream.tell())
                state["child_part"] += 1
                if page.full and state["child_part"] < count:
                    return False
    except UnicodeDecodeError:
        _fail("encoding_not_supported")
    return True


def _note(state, result, archive=False):
    if result["status"] not in ("complete", "needs_ocr"):
        state["incomplete"] = True
        state["error_type"] = "archive_members_incomplete" if archive else result.get("error_type") or "document_incomplete"
    if result["status"] == "needs_ocr" or any(p.get("needs_ocr", False) for p in result["parts"]):
        state["pending_visual"] = True


def _wrap(info, index, part):
    return dict(locator=f"zip:member:{index}:{info.filename}/" + part["locator"],
                text=part.get("text", ""), needs_ocr=part.get("needs_ocr", False),
                archive_member=info.filename,
                child_metadata={k: v for k, v in part.items() if k not in ("locator", "text", "needs_ocr")})


def _copy_member(package, info, path):
    with package.z.open(info) as source, path.open("xb") as target:
        copied = 0
        while chunk := source.read(1024 * 1024):
            copied += len(chunk)
            if copied > info.file_size or copied > core.MAX_MEMBER_BYTES:
                _fail("archive_member_limit")
            target.write(chunk)
    if copied != info.file_size:
        _fail("corrupt_document")


def _zip_page(path, state, page, max_members):
    # Re-run all v4 central-directory checks on every resumed invocation.
    package = core.Package(path)
    try:
        infos = package.z.infolist()
        total = sum(not info.is_dir() for info in infos)
        base_expanded = sum(info.file_size for info in infos)
        if state["member_index"] > len(infos):
            _fail("invalid_cursor")
        if state["expanded_bytes"] == 0 and state["member_index"] == 0 and not state["header_done"]:
            state["expanded_bytes"] = base_expanded
        if state["expanded_bytes"] < base_expanded:
            _fail("invalid_cursor")
        if state["member_index"] == len(infos):
            if state["header_done"] or state["child_part"] or state["text"] is not None:
                _fail("invalid_cursor")
            state["done"] = True
            return total, total
        if state["done"]:
            _fail("invalid_cursor")
        if not state["header_done"] and (state["child_part"] or state["text"] is not None):
            _fail("invalid_cursor")
        processed = sum(not info.is_dir() for info in infos[:state["member_index"]])
        visited = 0
        with tempfile.TemporaryDirectory(prefix="ns-doc-stream-member-") as tmp:
            while state["member_index"] < len(infos):
                index = state["member_index"]
                info = infos[index]
                if info.is_dir():
                    if state["header_done"] or state["child_part"] or state["text"] is not None:
                        _fail("invalid_cursor")
                    state["member_index"] += 1
                    continue
                if visited >= max_members or page.full:
                    break
                visited += 1
                child = Path(tmp) / str(index)
                _copy_member(package, info, child)
                budget = [state["expanded_bytes"]]
                plain = Path(info.filename).suffix.lower() in PLAIN
                text_state = state["text"]
                if plain:
                    try:
                        if text_state is None:
                            if state["header_done"]:
                                _fail("invalid_cursor")
                            text_state = _text_info(child)
                        result = dict(status="complete", parts=[], error_type=None)
                    except core.ExtractionError as exc:
                        if exc.status != "unsupported":
                            raise
                        result = dict(status=exc.status, parts=[], error_type=exc.code)
                else:
                    if text_state is not None:
                        _fail("invalid_cursor")
                    result = core.extract_file(child, name=info.filename, _archive_depth=1, _archive_budget=budget)
                    if budget[0] > core.MAX_EXPANDED_BYTES:
                        _fail("archive_expansion_limit")
                    if state["child_part"] > len(result["parts"]):
                        _fail("invalid_cursor")
                if not state["header_done"]:
                    header = dict(locator=f"zip:member:{index}:{info.filename}", text="", needs_ocr=False,
                                  member_name=info.filename, member_size=info.file_size,
                                  member_status=result["status"], member_error=result.get("error_type"))
                    if not page.add(header):
                        break
                    state["header_done"] = True
                    state["text"] = text_state
                    _note(state, result, archive=True)
                if plain and result["status"] == "complete":
                    complete = _text_page(child, state, page, lambda part: _wrap(info, index, part))
                else:
                    complete = True
                    while state["child_part"] < len(result["parts"]):
                        part = result["parts"][state["child_part"]]
                        if not page.add(_wrap(info, index, part)):
                            complete = False
                            break
                        state["child_part"] += 1
                child.unlink()
                if not complete:
                    break
                state.update(member_index=index + 1, header_done=False, child_part=0, text=None,
                             expanded_bytes=budget[0])
                processed += 1
            # Directories have no output, and do not create a spurious final page.
            while state["member_index"] < len(infos) and infos[state["member_index"]].is_dir():
                state["member_index"] += 1
            state["done"] = state["member_index"] == len(infos)
        return processed, total
    finally:
        package.close()


def _bounded_page(path, name, mime, state, page):
    result = core.extract_file(path, name=name, mime=mime)
    if result["status"] == "failed":
        _fail(result.get("error_type") or "parser_error")
    if state["child_part"] > len(result["parts"]):
        _fail("invalid_cursor")
    _note(state, result)
    while state["child_part"] < len(result["parts"]):
        if not page.add(result["parts"][state["child_part"]]):
            return
        state["child_part"] += 1
    state["done"] = True


def _failed(cursor, kind, code):
    return dict(status="failed", parts=[], cursor=cursor, done=False, processed_members=0,
                total_members=None, pending_visual=False, incomplete=False,
                error_type=code, version=VERSION, method="local-stream:" + kind.lstrip("."))


def extract_batch(path, *, name=None, mime=None, cursor=None, max_members=256,
                  max_chars=4 * 1024 * 1024, max_parts=4096):
    """Return one page; input cursor is never mutated, including on failure.

    processed_members is the cumulative count of completely handled non-directory
    files (one for a top-level plain/complex source); total_members excludes ZIP
    directories. max_members limits files visited in this call, including a
    partially resumed file. JSON round-tripping the returned cursor is supported.
    """
    kind = ""
    try:
        _limits(max_members, max_chars, max_parts)
        if name is not None and not isinstance(name, str) or mime is not None and not isinstance(mime, str):
            _fail("invalid_request")
        path = Path(path)
        kind = _kind(path, name, mime)
        source = _identity(path)
        state = _cursor(cursor, kind, source)
        page = _Page(max_chars, max_parts)
        if state["mode"] == "zip":
            processed, total = _zip_page(path, state, page, max_members)
        elif state["mode"] == "text":
            if state["text"] is None:
                if state["child_part"] or state["done"]:
                    _fail("invalid_cursor")
                state["text"] = _text_info(path)
            if not state["done"]:
                state["done"] = _text_page(path, state, page)
            elif state["child_part"] != max(1, (state["text"]["total_chars"] + CHUNK_CHARS - 1) // CHUNK_CHARS):
                _fail("invalid_cursor")
            processed, total = int(state["done"]), 1
        else:
            if not state["done"]:
                _bounded_page(path, name, mime, state, page)
            processed, total = int(state["done"]), 1
        if _identity(path) != source:
            _fail("source_changed")
        return dict(status="ok", parts=page.parts, cursor=state, done=state["done"],
                    processed_members=processed, total_members=total,
                    pending_visual=state["pending_visual"], incomplete=state["incomplete"],
                    error_type=state["error_type"], version=VERSION,
                    method="local-stream:" + kind.lstrip("."))
    except core.ExtractionError as exc:
        return _failed(cursor, kind, exc.code)
    except (zipfile.BadZipFile, EOFError):
        return _failed(cursor, kind, "corrupt_document")
    except MemoryError:
        return _failed(cursor, kind, "parser_memory_limit")
    except Exception:
        return _failed(cursor, kind, "parser_error")


def _output_limit(max_chars, max_parts):
    # Up to four UTF-8 bytes per JSON character, list separators and cursor.
    return 4 * max_chars + 4 * max_parts + 128 * 1024


def extract_batch_isolated(path, *, name=None, mime=None, cursor=None, max_members=256,
                           max_chars=4 * 1024 * 1024, max_parts=4096,
                           timeout=WALL_SECONDS, python_executable=None):
    """Service entry point: bounded request/output, CPU/AS and <=90s wall time."""
    kind = ""
    try:
        _limits(max_members, max_chars, max_parts)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= WALL_SECONDS:
            _fail("invalid_batch_limits")
        kind = _kind(path, name, mime)
        request = dict(path=str(Path(path).absolute()), name=name, mime=mime, cursor=cursor,
                       max_members=max_members, max_chars=max_chars, max_parts=max_parts)
        encoded = json.dumps(request, ensure_ascii=False).encode("utf-8")
        if len(encoded) > MAX_REQUEST_BYTES:
            _fail("invalid_request")
        with tempfile.TemporaryDirectory(prefix="ns-doc-stream-") as tmp:
            output = Path(tmp) / "result.json"
            env = dict(os.environ, PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1",
                       PYTHONPATH=str(Path(core.__file__).resolve().parent))
            process = subprocess.run([python_executable or sys.executable, "-B", str(Path(__file__).resolve()),
                                      "--worker", str(output)], input=encoded, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, timeout=timeout, env=env)
            if process.returncode:
                _fail("parser_process_failed")
            if not output.is_file() or output.stat().st_size > _output_limit(max_chars, max_parts):
                _fail("parser_output_limit")
            result = json.loads(output.read_text(encoding="utf-8"))
            if not isinstance(result, dict) or result.get("version") != VERSION:
                _fail("parser_invalid_response")
            return result
    except subprocess.TimeoutExpired:
        return _failed(cursor, kind, "parser_timeout")
    except core.ExtractionError as exc:
        return _failed(cursor, kind, exc.code)
    except Exception:
        return _failed(cursor, kind, "parser_process_failed")


def _worker(output):
    import resource
    resource.setrlimit(resource.RLIMIT_CPU, (core.CPU_SECONDS, core.CPU_SECONDS + 1))
    resource.setrlimit(resource.RLIMIT_AS, (core.MEMORY_BYTES, core.MEMORY_BYTES))
    data = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
    if len(data) > MAX_REQUEST_BYTES:
        raise SystemExit(2)
    request = json.loads(data)
    allowed = {"path", "name", "mime", "cursor", "max_members", "max_chars", "max_parts"}
    if not isinstance(request, dict) or set(request) != allowed:
        raise SystemExit(2)
    _limits(request["max_members"], request["max_chars"], request["max_parts"])
    limit = _output_limit(request["max_chars"], request["max_parts"])
    resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
    result = json.dumps(extract_batch(**request), ensure_ascii=False).encode("utf-8")
    if len(result) > limit:
        raise SystemExit(2)
    # Destination is a trusted argv path created by the parent, never request data.
    with Path(output).open("xb") as target:
        target.write(result)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--worker":
        raise SystemExit("Internal parser worker only")
    _worker(sys.argv[2])
