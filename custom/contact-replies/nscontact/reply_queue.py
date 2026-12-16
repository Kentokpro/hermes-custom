"""Application-role bridge between the existing reply queue and durable attempts.

All functions run inside drafts-cli's short transaction. They do not call a
model, Telegram, the Hermes CLI, or a privilege wrapper.
"""
from __future__ import annotations

from collections.abc import Mapping
import json

from .config import load_config
from .replies import REPLY_PROMPT_VERSION, ReplyContractError, reply_parts, completed_reply_text, stable_json, sha256_text
from .store import Store, StoreError
from .policy import PolicyDenied


def enabled() -> bool:
    cfg = load_config()
    return cfg["enabled"] and cfg["replies_enabled"]


def feature_enabled() -> bool:
    return load_config()["enabled"]


def replies_paused() -> bool:
    cfg = load_config()
    return cfg["enabled"] and not cfg["replies_enabled"]


def retry_limit() -> int:
    return load_config()["retry_limit"]


def _one(db, sql, values=()):
    from psycopg.rows import dict_row
    with db.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, values)
        return cur.fetchone()


def installed(db) -> bool:
    row = _one(db, "SELECT to_regclass('public.nscontact_jobs') IS NOT NULL AS installed")
    return row["installed"]


def uncertain_contact(db, owner, peer) -> bool:
    # This guard remains effective after a configuration rollback. Otherwise an
    # old CLI producer could blindly replay the last independent model attempt.
    if not installed(db):
        return False
    return _one(db, """SELECT id FROM public.nscontact_jobs
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND kind='reply'
          AND state IN ('dispatched','unknown_outcome') LIMIT 1""", (owner, peer)) is not None


def _newer_message(db, row) -> bool:
    """Only a later conversation event supersedes an uncertain reply.

    A deadline, an expired lease or a failed candidate is not proof that the
    original request was never processed. Both incoming and owner outgoing
    messages advance the conversation; imported older history does not.
    """
    return _one(db, """SELECT id FROM public.conversation_messages
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
          AND tg_message_id>%s LIMIT 1""", (row["owner_tg_user_id"],
        row["peer_tg_user_id"], row["trigger_tg_message_id"])) is not None


def _retire_candidate(db, row):
    """Release obsolete reply work, retaining the external outcome evidence.

    The caller holds the candidate row lock. Cancellation is a disposition of
    the job, not a claim that the provider failed or never received a request.
    Existing dispatched/unknown attempts and all receipts remain untouched.
    """
    if not _newer_message(db, row):
        return False
    closed = db.execute("""UPDATE public.nscontact_jobs
        SET state='cancelled',error_type='reply_superseded_by_new_message',
            lease_until=NULL,finished_at=clock_timestamp(),updated_at=clock_timestamp()
        WHERE source_candidate_id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s
          AND kind='reply'
          AND state IN ('pending','leased','dispatched','completed','unknown_outcome')
        RETURNING attempt_id""", (row["id"], row["owner_tg_user_id"],
        row["peer_tg_user_id"])).fetchall()
    for item in closed:
        attempt_id = item["attempt_id"] if isinstance(item, Mapping) else item[0]
        if attempt_id:
            db.execute("""UPDATE public.nscontact_attempts SET state='not_submitted',
                error_type='reply_superseded_before_dispatch',finished_at=clock_timestamp()
                WHERE id=%s AND state='prepared'""", (attempt_id,))
    db.execute("""UPDATE public.reply_candidates SET state='stale',
        wait_reason='superseded_or_disabled',lease_token=NULL,lease_until=NULL,
        retry_after=NULL,updated_at=now()
        WHERE id=%s AND state IN ('pending','generating')""", (row["id"],))
    return True


def retire_superseded(db):
    """Retire only proven obsolete work before the queue chooses new work.

    Candidate-before-job locking matches result/heartbeat transactions. Busy
    candidates are skipped, so a short result commit cannot stall other chats.
    """
    rows = db.execute("""SELECT c.* FROM public.reply_candidates c
        WHERE EXISTS(SELECT 1 FROM public.nscontact_jobs j
          WHERE j.source_candidate_id=c.id AND j.kind='reply'
            AND j.owner_tg_user_id=c.owner_tg_user_id AND j.peer_tg_user_id=c.peer_tg_user_id
            AND j.state IN ('pending','leased','dispatched','completed','unknown_outcome'))
          AND EXISTS(SELECT 1 FROM public.conversation_messages m
            WHERE m.owner_tg_user_id=c.owner_tg_user_id AND m.peer_tg_user_id=c.peer_tg_user_id
              AND m.tg_message_id>c.trigger_tg_message_id)
        ORDER BY c.id FOR UPDATE OF c SKIP LOCKED""").fetchall()
    for row in rows:
        # All broker connections use dict_row, as do the existing queue methods.
        _retire_candidate(db, row)


def maintenance(db):
    if not installed(db):
        return
    # Do this before lease recovery: an obsolete unknown result is evidence,
    # not a reason to block the current conversation or retry the old request.
    retire_superseded(db)
    Store(db).recover_expired(kind='reply')
    # Safe abandonment of work that has no unresolved external operation. The
    # source/candidate state is authoritative; generated text remains in audit.
    closed = db.execute("""UPDATE public.nscontact_jobs j
       SET state='cancelled',error_type='reply_candidate_superseded',lease_until=NULL,
           finished_at=clock_timestamp(),updated_at=clock_timestamp()
       FROM public.reply_candidates c
       WHERE j.source_candidate_id=c.id AND j.kind='reply'
         AND c.state IN ('stale','failed')
         AND j.state IN ('pending','leased','completed') RETURNING j.attempt_id""").fetchall()
    for row in closed:
        attempt_id = row["attempt_id"] if isinstance(row, Mapping) else row[0]
        if attempt_id:
            db.execute("""UPDATE public.nscontact_attempts SET state='not_submitted',
                error_type='reply_candidate_superseded',finished_at=clock_timestamp()
                WHERE id=%s AND state='prepared'""", (attempt_id,))


def _guard(db, row):
    from .policy import guard
    return guard(db, row["owner_tg_user_id"], row["peer_tg_user_id"], "reply")


def prepare(db, candidate) -> dict:
    """Prepare/claim one job, or reuse an exact saved completed response."""
    _guard(db, candidate)
    instructions, input_text, provenance = reply_parts(candidate)
    store = Store(db)
    # A retained response for a different source/style snapshot can no longer
    # become this candidate's answer. Its audit is kept, its slot is released.
    with db.cursor() as cur:
        cur.execute("""SELECT id,lease_token FROM public.nscontact_jobs
            WHERE source_candidate_id=%s AND kind='reply' AND state='completed'
              AND request_metadata->>'request_hash' IS DISTINCT FROM %s""",
            (candidate["id"], provenance["request_hash"]))
        obsolete = cur.fetchall()
    for old in obsolete:
        jid, token = (old["id"], old["lease_token"]) if isinstance(old, Mapping) else old
        store.finish_reply(jid, token, published=False, reason="reply_context_changed")
    existing = _one(db, """SELECT id FROM public.nscontact_jobs
        WHERE source_candidate_id=%s AND kind='reply' AND state='completed'
          AND request_metadata->>'request_hash'=%s
        ORDER BY created_at DESC LIMIT 1""", (candidate["id"], provenance["request_hash"]))
    if existing:
        job = store.get_job(existing["id"])
        # A completed job may have retained a still-valid lease after a broker
        # restart. Publication is guarded again, and never repeats a model call.
        return {"job_id": job["id"], "job_lease": job["lease_token"],
                "request_hash": provenance["request_hash"], "cached": True,
                "cached_text": job["result_text"]}
    manifest = {"version": "reply-input-v1", "reply": provenance,
                "source": candidate["context"]["nscontact"].get("source_manifest")}
    metadata = dict(provenance, instructions=instructions, candidate_lease=candidate["lease_token"],
                    model="gpt-6-luna-900k", wire_model="gpt-6-luna",
                    reasoning_effort="high", provider="openai-codex")
    key = f"reply:{candidate['id']}:{provenance['request_hash']}:{candidate['lease_token']}"
    job = store.enqueue(candidate["owner_tg_user_id"], candidate["peer_tg_user_id"],
        "reply", input_manifest=manifest, input_text=input_text,
        prompt_version=REPLY_PROMPT_VERSION, idempotency_key=key,
        source_candidate_id=candidate["id"], request_metadata=metadata)
    claimed = store.claim_job(job["id"], "reply-candidate:" + str(candidate["id"]), lease_seconds=300)
    if not claimed:
        raise StoreError("reply_job_not_claimable")
    return {"job_id": claimed["id"], "job_lease": claimed["lease_token"],
            "request_hash": provenance["request_hash"], "cached": False}


def _candidate_and_job(db, candidate_id, job_id, job_lease):
    row = _one(db, "SELECT * FROM public.reply_candidates WHERE id=%s FOR UPDATE", (candidate_id,))
    job = Store(db).get_job(job_id)
    if (not row or not job or job["kind"] != "reply" or job["source_candidate_id"] != candidate_id
        or (row["owner_tg_user_id"], row["peer_tg_user_id"]) !=
           (job["owner_tg_user_id"], job["peer_tg_user_id"])
        or job["lease_token"] != job_lease):
        raise StoreError("reply_attempt_identity_mismatch")
    return row, job


def current_request(db, row):
    from .context import build_legacy_context
    from draft_context_policy import allow_incomplete_context
    contact = _one(db, """SELECT auto_send_enabled FROM public.contacts
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s""",
        (row["owner_tg_user_id"], row["peer_tg_user_id"]))
    if not contact:
        raise StoreError("contact_not_allowed")
    chosen = (row.get("context_metadata") or {}).get("nscontact") or {}
    ctx = build_legacy_context(db, row["owner_tg_user_id"], row["peer_tg_user_id"],
        row["trigger_tg_message_id"],
        allow_partial=contact["auto_send_enabled"] is False and allow_incomplete_context(),
        fresh_only=chosen.get("selection_mode") == "fresh_only")
    return reply_parts(dict(row, context=ctx))[2]


def request_still_current(db, row) -> bool:
    expected = (row.get("context_metadata") or {}).get("nscontact_reply")
    if not isinstance(expected, Mapping) or not expected.get("request_hash"):
        return False
    _guard(db, row)
    return current_request(db, row)["request_hash"] == expected["request_hash"]


def fresh_context(db, candidate_id, candidate_lease, job_id, job_lease):
    """Explicit, recorded fallback before HTTP, without cutting a source item."""
    import queue_api
    from .context import build_legacy_context
    from draft_context_policy import allow_incomplete_context
    row, job = _candidate_and_job(db, candidate_id, job_id, job_lease)
    _guard(db, row)
    valid = _one(db, """SELECT id FROM public.reply_candidates WHERE id=%s
        AND state='generating' AND lease_token=%s AND lease_until>now()""", (candidate_id, candidate_lease))
    if not valid or not queue_api.current(db, row):
        raise StoreError("reply_changed_before_fallback")
    contact = _one(db, """SELECT display_name,auto_send_enabled FROM public.contacts
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR SHARE""",
        (row["owner_tg_user_id"], row["peer_tg_user_id"]))
    if not contact or contact["auto_send_enabled"] is not False or not allow_incomplete_context():
        raise PolicyDenied("partial_context_permission_changed")
    if job["state"] != "leased":
        raise StoreError("fallback_requires_not_dispatched_job")
    ctx = build_legacy_context(db, row["owner_tg_user_id"], row["peer_tg_user_id"],
        row["trigger_tg_message_id"], allow_partial=True, fresh_only=True)
    if ctx.get("status") != "partial" or ctx.get("nscontact", {}).get("selection_mode") != "fresh_only":
        raise StoreError("fresh_fallback_contract_invalid")
    closed = _one(db, """UPDATE public.nscontact_jobs SET state='cancelled',
        error_type='fresh_context_fallback',lease_until=NULL,finished_at=clock_timestamp(),
        updated_at=clock_timestamp() WHERE id=%s AND lease_token=%s AND state='leased'
        AND lease_until>clock_timestamp() RETURNING attempt_id""", (job_id, job_lease))
    if not closed:
        raise StoreError("lease_lost")
    db.execute("""UPDATE public.nscontact_attempts SET state='not_submitted',
        error_type='fresh_context_fallback',finished_at=clock_timestamp()
        WHERE id=%s AND state='prepared'""", (closed["attempt_id"],))
    row.update(context=ctx, context_status="partial", context_metadata=queue_api.context_metadata(ctx),
               display_name=contact["display_name"], auto_send_enabled=False)
    model_job = prepare(db, row)
    row["model_job"] = model_job
    row["context_metadata"]["nscontact_reply"] = {k: model_job[k] for k in ("job_id", "job_lease", "request_hash")}
    db.execute("UPDATE public.reply_candidates SET context_status='partial',context_metadata=%s::jsonb,updated_at=now() WHERE id=%s",
               (json.dumps(row["context_metadata"]), candidate_id))
    return {"candidate": row}


def demand_secondary(db, candidate_id, candidate_lease, job_id, job_lease, metadata):
    import queue_api
    row, job = _candidate_and_job(db, candidate_id, job_id, job_lease)
    _guard(db, row)
    valid = _one(db, """SELECT id FROM public.reply_candidates WHERE id=%s
        AND state='generating' AND lease_token=%s AND lease_until>now()""", (candidate_id, candidate_lease))
    if not valid or job["state"] != "leased" or not queue_api.current(db, row):
        raise StoreError("reply_changed_before_secondary_demand")
    if not isinstance(metadata, dict) or type(metadata.get("input_tokens")) is not int:
        raise StoreError("invalid_secondary_budget_evidence")
    request_hash = job["request_metadata"].get("request_hash")
    demand = Store(db).request_secondary(row["owner_tg_user_id"], row["peer_tg_user_id"],
        "reply_near_context_capacity", request_hash, metadata=metadata)
    return {"status": "secondary_requested", "id": candidate_id, "demand_id": demand["id"]}


def dispatch(db, candidate_id, candidate_lease, job_id, job_lease, metadata):
    import queue_api
    row, job = _candidate_and_job(db, candidate_id, job_id, job_lease)
    valid = _one(db, """SELECT id FROM public.reply_candidates WHERE id=%s
        AND state='generating' AND lease_token=%s AND lease_until>now()""", (candidate_id, candidate_lease))
    revision = queue_api.source_revision(db, row)
    if not valid or revision is None or not queue_api.current(db, row) or not request_still_current(db, row):
        raise StoreError("reply_changed_before_dispatch")
    if not isinstance(metadata, dict):
        raise StoreError("invalid_dispatch_metadata")
    if metadata.get("context_request_hash") != job["request_metadata"].get("request_hash"):
        raise StoreError("dispatch_context_hash_mismatch")
    # Preserve the immutable request's trusted instructions and hashes. Client
    # evidence is namespaced and cannot overwrite the request identity.
    from .model import ModelRequest, CodexAdapter
    request = ModelRequest("reply", job["request_metadata"]["instructions"], job["input_text"],
        str(job_id), metadata.get("input_tokens"), metadata.get("input_tokens_method"))
    wire_hash = sha256_text(stable_json(CodexAdapter.wire_payload(request)))
    request_meta = dict(job["request_metadata"], transport=metadata, wire_request_hash=wire_hash)
    Store(db).mark_dispatched(job_id, job_lease, request_metadata=request_meta)
    return {"status": "dispatched", "id": candidate_id}


def heartbeat(db, candidate_id, candidate_lease, job_id, job_lease):
    row, job = _candidate_and_job(db, candidate_id, job_id, job_lease)
    # This check runs while the single model worker is waiting on the network;
    # it does not depend on that worker reaching its next queue polling cycle.
    if _retire_candidate(db, row) or (
        job["state"] == "cancelled" and job.get("error_type") == "reply_superseded_by_new_message"
    ):
        return {"status": "candidate_superseded", "id": candidate_id}
    if job["state"] == "cancelled":
        # E.g. the pre-dispatch fresh-context replacement. This does not mean a
        # newer message arrived, and must not cancel the replacement request.
        return {"status": "job_closed", "id": candidate_id}
    Store(db).heartbeat(job_id, job_lease, lease_seconds=300)
    updated = _one(db, """UPDATE public.reply_candidates SET lease_until=now()+interval '5 minutes',
        updated_at=now() WHERE id=%s AND state='generating' AND lease_token=%s
        AND lease_until>now() RETURNING id""", (candidate_id, candidate_lease))
    return {"status": "renewed" if updated else "candidate_inactive", "id": candidate_id}


def finish_job_for_candidate(db, row, *, published, reason=None):
    meta = (row.get("context_metadata") or {}).get("nscontact_reply")
    if not isinstance(meta, Mapping) or not meta.get("job_id"):
        return
    store = Store(db)
    job = store.get_job(meta["job_id"])
    if not job or job["source_candidate_id"] != row["id"]:
        raise StoreError("reply_attempt_identity_mismatch")
    if job["state"] == "completed":
        if published:
            lease_valid = _one(db, "SELECT lease_until>clock_timestamp() AS valid FROM public.nscontact_jobs WHERE id=%s", (job["id"],))["valid"]
            if not lease_valid:
                job = store.reclaim_completed(job["id"], "reply-publish:" + str(row["id"]))
        store.finish_reply(job["id"], job["lease_token"], published=published, reason=reason)


def assert_publishable_result(db, row, body):
    meta = (row.get("context_metadata") or {}).get("nscontact_reply")
    if not isinstance(meta, Mapping):
        raise StoreError("reply_provenance_missing")
    job = Store(db).get_job(meta.get("job_id"))
    if (not job or job["state"] != "completed" or job["source_candidate_id"] != row["id"]
        or job["request_metadata"].get("request_hash") != meta.get("request_hash")
        or not job["result_metadata"].get("completed")):
        raise StoreError("completed_reply_evidence_missing")
    text = completed_reply_text({"status": "completed", "text": job["result_text"]})
    if body != text:
        raise StoreError("reply_text_differs_from_model_result")


def record_result(db, candidate_id, candidate_lease, job_id, job_lease, result, *, defer_publication=False):
    """Retain model evidence first, then publish only through existing fences."""
    import queue_api
    row, job = _candidate_and_job(db, candidate_id, job_id, job_lease)
    if not isinstance(result, dict) or result.get("status") not in (
        "completed", "incomplete", "failed", "unknown", "not_sent"
    ):
        raise StoreError("invalid_model_result_envelope")
    store = Store(db)
    status = result["status"]
    text = result.get("text")
    metadata = {key: value for key, value in result.items() if key != "text"}
    metadata["completed"] = False
    body = None
    if status == "not_sent" and (result.get("dispatched") is not False or result.get("outcome_known") is not True):
        raise StoreError("not_sent_not_proven")
    if status == "completed":
        try:
            if (result.get("completed") is not True or result.get("finish_reason") != "stop"
                or result.get("request_hash") != job["request_metadata"].get("wire_request_hash")
                or result.get("requested_model") != "gpt-6-luna-900k"
                or result.get("wire_model") != "gpt-6-luna" or result.get("reasoning_effort") != "high"):
                raise ReplyContractError("completed_reply_contract_invalid")
            body = completed_reply_text(result)
            metadata["completed"] = True
        except ValueError as exc:
            status = "incomplete"
            metadata.update(completed=False, error_type=type(exc).__name__)
    if job["state"] == "cancelled":
        # A late response is kept even after the contact's queue slot has been
        # released. Neither the old job/attempt nor the newer draft is changed.
        mapped = {"completed": "completed", "incomplete": "rejected", "failed": "failed",
                  "unknown": "unknown_outcome", "not_sent": "failed"}[status]
        if (metadata.get("outcome_known") is False or metadata.get("status") == "unknown"
                or (mapped == "failed" and metadata.get("outcome_known") is not True)):
            mapped = "unknown_outcome"
        receipt = store.record_late_result(job["attempt_id"], job_lease,
            result_text=text, result_metadata=metadata, status=mapped)
        return {"status": "stale", "id": candidate_id, "receipt_id": receipt["id"]}
    if status == "not_sent" and job["state"] == "leased":
        # Recording non-submission remains permitted after a pause/revocation.
        db.execute("""UPDATE public.nscontact_attempts SET state='not_submitted',
            result_text=%s,result_metadata=%s::jsonb,error_type='model_not_submitted',
            finished_at=clock_timestamp() WHERE id=%s AND state='prepared'""",
            (text, json.dumps(metadata), job["attempt_id"]))
        db.execute("""UPDATE public.nscontact_jobs SET state='failed',result_text=%s,
            result_metadata=%s::jsonb,error_type='model_not_submitted',lease_until=NULL,
            updated_at=clock_timestamp(),finished_at=clock_timestamp()
            WHERE id=%s AND lease_token=%s AND state='leased'""", (text, json.dumps(metadata), job_id, job_lease))
        if defer_publication:
            return {"status": "result_recorded", "id": candidate_id}
        return finalize_recorded_result(db, candidate_id, candidate_lease, job_id, job_lease)
    mapped = {"completed": "completed", "incomplete": "rejected", "failed": "failed",
              "unknown": "unknown_outcome", "not_sent": "failed"}[status]
    store.record_result(job_id, job_lease, result_text=text, result_metadata=metadata, status=mapped)
    if status == "unknown":
        db.execute("""UPDATE public.reply_candidates SET wait_reason='model_outcome_unknown',
            error_type='model_outcome_unknown',updated_at=now()
            WHERE id=%s AND state='generating' AND lease_token=%s""", (candidate_id, candidate_lease))
        return {"status": "model_outcome_unknown", "id": candidate_id}
    if defer_publication:
        return {"status": "result_recorded", "id": candidate_id}
    return finalize_recorded_result(db, candidate_id, candidate_lease, job_id, job_lease)


def finalize_recorded_result(db, candidate_id, candidate_lease, job_id, job_lease):
    """Second transaction: a delivery failure cannot roll back model evidence."""
    import queue_api
    row, job = _candidate_and_job(db, candidate_id, job_id, job_lease)
    if job["state"] == "cancelled":
        # A newer message can retire the job between the broker's two commits.
        # Its completed evidence is already durable; it must never be revived.
        return {"status": "stale", "id": candidate_id}
    if job["state"] not in ("completed", "failed", "rejected"):
        raise StoreError("reply_result_not_finalizable")
    metadata = job["result_metadata"] or {}
    status = "completed" if job["state"] == "completed" else (
        "not_sent" if metadata.get("status") == "not_sent" else "failed")
    body = completed_reply_text({"status": "completed", "text": job["result_text"]}) if status == "completed" else None
    outcome = queue_api.finish(db, candidate_id, candidate_lease, body)
    if status == "not_sent" and metadata.get("error_code") == "model_input_exceeds_budget" and outcome == "pending":
        db.execute("""UPDATE public.reply_candidates SET attempts=greatest(0,attempts-1),
            wait_reason='context_capacity',error_type='model_input_exceeds_budget',
            retry_after=now()+interval '5 minutes' WHERE id=%s AND state='pending'""", (candidate_id,))
        outcome = "waiting_context_capacity"
    if status in ("failed", "incomplete") and outcome == "pending":
        # Only an explicitly known transient HTTP rejection can retry.
        safe_retry = (metadata.get("http_status") == 429 and metadata.get("request_rejected") is True
                      and metadata.get("outcome_known") is True)
        if not safe_retry:
            db.execute("""UPDATE public.reply_candidates SET state='failed',
                error_type='model_result_rejected',retry_after=NULL WHERE id=%s AND state='pending'""", (candidate_id,))
            outcome = "failed"
        else:
            delay = metadata.get("retry_after_seconds")
            if type(delay) in (int, float) and 0 <= delay < float("inf"):
                db.execute("""UPDATE public.reply_candidates SET retry_after=greatest(retry_after,
                    now()+(%s*interval '1 second')) WHERE id=%s AND state='pending'""", (delay, candidate_id))
    if status == "completed" and outcome != "saved" and not (
        outcome == "lease_lost" and row["state"] in ("pending", "generating") and queue_api.current(db, row)
    ):
        # Even a superseded response remains in attempts. No stale completion
        # retains the exclusive reply slot indefinitely.
        finish_job_for_candidate(db, row, published=False, reason=outcome)
    return {"status": outcome, "id": candidate_id}
