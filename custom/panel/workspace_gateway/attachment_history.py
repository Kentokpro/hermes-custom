"""Keep Workspace attachment results in the current request; persist short catalogue receipts."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import threading
import uuid
from contextlib import contextmanager


RECEIPT = "hermes_ext_file_tool_v1"
_ADAPTERS = {
    "bot_cas",
    "workspace_cas",
    "mtproto_broker",
    "chatgpt_bridge",
    "workspace_media_temp",
}
_STATES = {"ok", "partial", "unsupported", "failed", "error"}
_HASH = re.compile(r"[0-9a-f]{64}")
_TURNS = {}
_LOCK = threading.RLock()


def _id(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _digest(value):
    return isinstance(value, str) and _HASH.fullmatch(value) is not None


def _number(value):
    return type(value) is int and value >= 0


def _receipt(name, value, args):
    status = value.get("status", "error")
    record = {
        "receipt": RECEIPT,
        "tool": name,
        "status": status if isinstance(status, str) and status in _STATES else "error",
    }
    if record["status"] == "error":
        return record
    card = value.get("file") if name == "hermes_ext_file_info" else value
    if not isinstance(card, dict):
        return {**record, "status": "error"}
    ident = card.get("occurrence_id") or args.get("occurrence_id")
    if _id(ident):
        record["occurrence_id"] = ident
    if _digest(card.get("sha256")):
        record["sha256"] = card["sha256"]
    if isinstance(card.get("adapter"), str) and card["adapter"] in _ADAPTERS:
        record["adapter"] = card["adapter"]
    for field in ("size_bytes", "count", "offset", "next_offset"):
        if _number(card.get(field)):
            record[field] = card[field]
    for field in ("original_verified", "eof"):
        if type(card.get(field)) is bool:
            record[field] = card[field]
    if name in {"hermes_ext_file_search", "hermes_ext_file_conversation"}:
        items = value.get("items")
        if isinstance(items, list):
            record["occurrence_ids"] = [
                i["occurrence_id"]
                for i in items[:100]
                if isinstance(i, dict) and _id(i.get("occurrence_id"))
            ]
    if name == "hermes_ext_file_read" and card.get("representation") == "original":
        record["representation"] = "original"
        try:
            raw = base64.b64decode(card["data_b64"], validate=True)
        except (KeyError, TypeError, ValueError):
            return {**record, "original_verified": False, "status": "error"}
        if (
            not record.get("original_verified")
            or "sha256" not in record
            or "adapter" not in record
            or not all(
                k in record
                for k in ("occurrence_id", "offset", "next_offset", "size_bytes", "eof")
            )
            or record["offset"] + len(raw) != record["next_offset"]
            or record["next_offset"] > record["size_bytes"]
            or record["eof"] != (record["next_offset"] == record["size_bytes"])
        ):
            return {**record, "original_verified": False, "status": "error"}
        record["range_sha256"] = hashlib.sha256(raw).hexdigest()
    if name == "hermes_ext_file_read" and card.get("representation") == "transcript":
        record["representation"] = "transcript"
        if _id(card.get("stt_job_id")):
            record["stt_job_id"] = card["stt_job_id"]
        if card.get("transcript_verified") is True and _digest(
            card.get("transcript_sha256")
        ):
            record["transcript_sha256"] = card["transcript_sha256"]
            record["transcript_verified"] = True
            if isinstance(card.get("text"), str):
                record["range_sha256"] = hashlib.sha256(
                    card["text"].encode("utf-8")
                ).hexdigest()
    return record


class AttachmentTurn:
    def __init__(self):
        self.results = {}
        self.paths = {}
        self.closed = False
        self.lock = threading.RLock()

    def capture(self, name, value, args):
        with self.lock:
            if self.closed:
                raise RuntimeError("workspace_file_turn_closed")
            record = _receipt(name, value, args)
            ref = uuid.uuid4().hex
            record["read_ref"] = ref
            receipt = json.dumps(record, separators=(",", ":"), sort_keys=True)
            self.results[ref] = (name, receipt, json.dumps(value, ensure_ascii=False))
            if record.get("original_verified") and record.get("occurrence_id"):
                path = (
                    value.get("path")
                    if name == "hermes_ext_file_materialize"
                    else value.get("original_path")
                )
                if isinstance(path, str) and path.startswith("/"):
                    self.paths[path] = {
                        k: record[k] for k in ("occurrence_id", "sha256") if k in record
                    }
            return receipt

    def native_read(self, name, args, result):
        # Only a follow-up to a path issued by THIS request for a verified original.
        path = args.get("path") if name == "read_file" else args.get("image_url")
        with self.lock:
            if self.closed or not isinstance(path, str) or path not in self.paths:
                return None
            try:
                payload = json.loads(result) if isinstance(result, str) else result
                ok = isinstance(payload, dict) and not payload.get("error")
            except (TypeError, ValueError):
                ok = False
            record = {
                "receipt": RECEIPT,
                "tool": name,
                "status": "ok" if ok else "error",
                **self.paths[path],
                "read_ref": uuid.uuid4().hex,
            }
            receipt = json.dumps(record, separators=(",", ":"), sort_keys=True)
            self.results[record["read_ref"]] = (name, receipt, result)
            return receipt

    def for_model(self, rows, render=None):
        output = []
        with self.lock:
            for row in rows:
                content = row.get("content") if row.get("role") == "tool" else None
                if (
                    isinstance(content, str)
                    and len(content) < 10000
                    and RECEIPT in content
                ):
                    try:
                        record = json.loads(content)
                    except (ValueError, TypeError):
                        record = {}
                    reference = (
                        record.get("read_ref") if isinstance(record, dict) else None
                    )
                    item = (
                        self.results.get(reference)
                        if isinstance(reference, str) and not self.closed
                        else None
                    )
                    if (
                        item
                        and row.get("name", row.get("tool_name")) == item[0]
                        and content.strip() == item[1]
                    ):
                        full = item[2]
                        if isinstance(full, dict) and render is not None:
                            full = render(item[0], full)
                        row = {**row, "content": full}
                output.append(row)
        return output

    def close(self):
        with self.lock:
            self.closed = True
            self.paths.clear()
            self.results.clear()

    def diagnostic_fields(self):
        with self.lock:
            if self.closed or not self.results:
                return None
            return {"workspace_attachment_result_count": len(self.results)}


def active_turn(request_id, actor_id, conversation_id):
    with _LOCK:
        return _TURNS.get((request_id, actor_id, conversation_id))


@contextmanager
def attachment_turn(agent, request_id, actor_id, conversation_id):
    key = request_id, actor_id, conversation_id
    turn = AttachmentTurn()
    with _LOCK:
        if key in _TURNS:
            raise RuntimeError("workspace_file_turn_exists")
        _TURNS[key] = turn
    agent._workspace_attachment_turn = turn
    try:
        yield turn
    finally:
        with _LOCK:
            _TURNS.pop(key, None)
        turn.close()
        agent._workspace_attachment_turn = None


def attachment_agent_class(base):
    class WorkspaceAgent(base):
        def _sanitize_api_messages(self, messages):
            # Hermes calls this on its outbound copy, after context selection and
            # before building provider-specific requests. The canonical rows remain receipts.
            prepared = super()._sanitize_api_messages(messages)
            turn = getattr(self, "_workspace_attachment_turn", None)
            return (
                turn.for_model(prepared, self._tool_result_content_for_active_model)
                if turn is not None
                else prepared
            )

        def _dump_api_request_debug(self, api_kwargs, *, reason, error=None):
            # Hermes also dumps the outbound provider payload automatically on terminal API
            # errors. An error response may echo that payload in its own message or body.
            turn = getattr(self, "_workspace_attachment_turn", None)
            fields = turn.diagnostic_fields() if turn is not None else None
            if fields is None:
                return super()._dump_api_request_debug(
                    api_kwargs, reason=reason, error=error
                )
            code = getattr(error, "status_code", None)
            if type(code) is int and 100 <= code <= 599:
                fields["provider_http_status"] = code
            known = {"preflight", "non_retryable_client_error", "max_retries_exhausted"}
            return super()._dump_api_request_debug(
                fields, reason=reason if reason in known else "attachment_request"
            )

    return WorkspaceAgent
