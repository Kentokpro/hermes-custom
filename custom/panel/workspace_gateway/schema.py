"""Strict version-1 messages; identities come from a trusted server, never text."""

from __future__ import annotations

import hashlib
import json
import re
import uuid

from .contracts import Actor
from .errors import GatewayError

MAX_TEXT_BYTES = 131072  # Text transport bound only, not a future file-size policy.
MAX_FRAME_BYTES = 8 * 1048576  # Framed replies; text intake remains capped separately.
STATUSES = {
    "accepted", "queued", "running", "clarification", "decision",
    "cancelling", "cancelled", "result", "error", "checking",
}
TERMINAL = {"cancelled", "result", "error"}
ACTIVE = {"running", "clarification", "decision", "cancelling"}
ACTOR = re.compile(r"[^\x00-\x20\x7f]{1,128}\Z")
SAFE_CODES = {
    "provider_failed", "execution_interrupted", "execution_uncertain",
    "native_history_unavailable", "execution_not_authorized",
    "admission_revoked", "output_limit", "worker_restarted",
    "approval_denied", "question_expired", "runtime_incompatible",
    "native_request_already_present", "native_cancel_or_decision_unsettled",
    "native_probe_tool_call_denied", "native_execution_outcome_unknown",
    "native_start_failed", "native_cleanup_failed",
    "native_terminal_proof_unavailable", "native_turn_failed",
    "native_executor_busy",
    "model_choice_unavailable", "model_route_changed",
}


def fields(value, expected: set[str], optional: set[str] = frozenset()) -> dict:
    if not isinstance(value, dict) or set(value) - expected - optional or expected - set(value):
        raise GatewayError("invalid_request")
    return value


def identifier(value) -> str:
    if not isinstance(value, str):
        raise GatewayError("invalid_identifier")
    try:
        if str(uuid.UUID(value)) != value:
            raise ValueError()
    except ValueError as exc:
        raise GatewayError("invalid_identifier") from exc
    return value


def integer(value, *, minimum=0, maximum=2**53 - 1) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise GatewayError("invalid_number")
    return value


def text(value, *, max_bytes=MAX_TEXT_BYTES, empty=False) -> str:
    if not isinstance(value, str) or "\x00" in value or any(
        ord(c) < 32 and c not in "\n\r\t" for c in value
    ):
        raise GatewayError("invalid_text")
    try:
        size = len(value.encode("utf-8", "strict"))
    except UnicodeError as exc:
        raise GatewayError("invalid_text") from exc
    if size > max_bytes:
        raise GatewayError("text_too_large", 413)
    if not empty and not value.strip():
        raise GatewayError("empty_text")
    return value


def principal(value) -> Actor:
    fields(value, {"account_id", "actor_id"})
    account_id = integer(value["account_id"], minimum=1)
    actor_id = value["actor_id"]
    if not isinstance(actor_id, str) or ACTOR.fullmatch(actor_id) is None:
        raise GatewayError("invalid_identity", 403)
    return Actor(account_id, actor_id)


def json_load(data: bytes):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise GatewayError("duplicate_field")
            result[key] = value
        return result

    def invalid_constant(_value):
        raise GatewayError("invalid_json")

    try:
        return json.loads(data.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid_constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise GatewayError("invalid_json") from exc


def canonical(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def attachment_selection(value) -> list[str]:
    if not isinstance(value, list) or len(value) > 100:
        raise GatewayError("invalid_attachment_selection")
    ids = [identifier(item) for item in value]
    if len(set(ids)) != len(ids):
        raise GatewayError("invalid_attachment_selection")
    return ids


def submission_digest(conversation_id: str, value: str, attachment_ids=()) -> str:
    payload = {"conversation_id": conversation_id, "text": value, "type": "text"}
    if attachment_ids:
        payload["attachment_ids"] = list(attachment_ids)
    return hashlib.sha256(canonical(payload).encode()).hexdigest()


def frozen_context(actor: Actor, request_id: str, conversation_id: str) -> dict:
    return {
        "schema": 1, "source": "workspace_web", "execution_scope": "text_chat",
        "verified_account_id": actor.account_id, "verified_actor_id": actor.actor_id,
        "request_id": request_id, "conversation_id": conversation_id,
        "type": "text", "project_id": None, "materials": [], "operations": [],
        "confirmed_states": [],
        "admission_generation": "00000000-0000-0000-0000-000000000001",
        "client_request_id": "00000000-0000-0000-0000-000000000001",
    }

