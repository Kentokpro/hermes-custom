"""Publish only current managed Telegram drafts; never send contact messages.

Telegram SaveDraft has no compare-and-swap parameter. We serialize this backend
per contact and compare every editable remote field immediately before writing.
A human edit or incoming message in the final read/write network interval cannot
be atomically fenced by PostgreSQL. Post-write observation detects discrepancies;
uncertain writes stay uncertain and are never replayed automatically.
"""
import json
import logging
import time
from collections.abc import Mapping

from psycopg.rows import dict_row
from telethon.errors import FloodWaitError
from telethon.tl.functions.messages import GetPeerDialogsRequest, SaveDraftRequest
from telethon.tl.types import InputDialogPeer
from draft_result import DraftOutputError, recipient_text, remove_legacy_notice
from draft_context_policy import allow_incomplete_context
from nscontact.replies import canonical_cloud_state, intended_cloud_state, cloud_replacement_allowed, cloud_lock_key
from nscontact import reply_queue
from nscontact.policy import PolicyDenied, guard

LOG = logging.getLogger("hermes_ext-cloud-drafts")
OWNER = __HC_ACCOUNT_A__


def _one(db, sql, values=()):
    with db.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, values)
        return cur.fetchone()


def _many(db, sql, values=()):
    with db.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, values)
        return cur.fetchall()


def _finish(db, draft_id, state, error=None):
    db.execute("UPDATE reply_drafts SET cloud_state=%s,cloud_error_type=%s WHERE id=%s", (state, error, draft_id))
    db.commit()


async def _remote_state(tg, entity, peer):
    # custom.Draft/.get_drafts loses entities, rich reply information and flags.
    # Only raw TL DraftMessage is an adequate manual-edit comparison record.
    response = await tg(GetPeerDialogsRequest(peers=[InputDialogPeer(peer=entity)]))
    dialogs = getattr(response, "dialogs", None)
    if not isinstance(dialogs, list) or len(dialogs) != 1:
        raise ValueError("raw_peer_dialog_missing")
    dialog = dialogs[0]
    if getattr(getattr(dialog, "peer", None), "user_id", None) != int(peer):
        raise ValueError("raw_peer_dialog_identity_mismatch")
    return canonical_cloud_state(getattr(dialog, "draft", None))


def _managed(db, peer):
    return _one(db, """SELECT last_body,last_draft_id,last_state FROM managed_cloud_drafts
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s""", (OWNER, peer))


def _contact_guard(db, row):
    ct = _one(db, """SELECT history_enabled,policy,auto_send_enabled FROM contacts
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s""", (OWNER, row["peer_tg_user_id"]))
    if not ct or not ct["history_enabled"] or ct["policy"] != "draft_only":
        return False
    if row.get("context_status") == "partial" and (
        ct["auto_send_enabled"] is not False or not allow_incomplete_context()
    ):
        return False
    meta = row.get("context_metadata") or {}
    independent = isinstance(meta.get("nscontact_reply"), Mapping)
    if independent or reply_queue.feature_enabled():
        guard(db, OWNER, row["peer_tg_user_id"], "delivery")
    return True


def _current(db, row, *, verify_context=False):
    if not _contact_guard(db, row):
        return False
    valid = _one(db, """SELECT c.id FROM reply_candidates c JOIN conversation_messages m
        ON m.owner_tg_user_id=c.owner_tg_user_id AND m.peer_tg_user_id=c.peer_tg_user_id
        AND m.tg_message_id=c.trigger_tg_message_id
        WHERE c.id=%s AND c.state='drafted' AND m.direction='incoming'
          AND c.created_at>now()-interval '24 hours'
          AND NOT EXISTS(SELECT 1 FROM conversation_messages n
            WHERE n.owner_tg_user_id=c.owner_tg_user_id AND n.peer_tg_user_id=c.peer_tg_user_id
              AND n.tg_message_id>c.trigger_tg_message_id)""", (row["candidate_id"],))
    if not valid:
        return False
    meta = (row.get("context_metadata") or {}).get("nscontact_reply")
    if verify_context and isinstance(meta, Mapping):
        # nsbridge has SELECT-only source/contact rights. Do not grant UPDATE
        # merely to obtain row-share locks on these unrelated tables.
        return reply_queue.current_request(db, row)["request_hash"] == meta.get("request_hash")
    return True


def _other_unknown(db, peer, draft_id):
    return _one(db, """SELECT d.id FROM reply_drafts d JOIN reply_candidates c ON c.id=d.candidate_id
        WHERE c.owner_tg_user_id=%s AND c.peer_tg_user_id=%s AND d.id<>%s
          AND d.cloud_state='unknown' LIMIT 1""", (OWNER, peer, draft_id)) is not None


def _record_managed(db, peer, draft_id, body, state, previous):
    payload = json.dumps(state, ensure_ascii=False)
    if previous is None:
        return _one(db, """INSERT INTO managed_cloud_drafts
            (owner_tg_user_id,peer_tg_user_id,last_body,last_draft_id,last_state)
            VALUES(%s,%s,%s,%s,%s::jsonb) ON CONFLICT DO NOTHING RETURNING last_draft_id""",
            (OWNER, peer, body, draft_id, payload))
    return _one(db, """UPDATE managed_cloud_drafts SET last_body=%s,last_draft_id=%s,
        last_state=%s::jsonb,updated_at=now() WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
        AND last_body=%s AND last_draft_id=%s AND last_state IS NOT DISTINCT FROM %s::jsonb
        RETURNING last_draft_id""", (body, draft_id, payload, OWNER, peer,
            previous["last_body"], previous["last_draft_id"],
            json.dumps(previous["last_state"], ensure_ascii=False) if previous["last_state"] is not None else None))


async def _publish(tg, db, row, *, cleanup=False):
    """One serialized, guarded attempt. False asks the batch to stop on flood."""
    draft_id, peer = row["draft_id"], row["peer_tg_user_id"]
    key = cloud_lock_key(OWNER, peer)
    locked = _one(db, "SELECT pg_try_advisory_lock(%s) AS acquired", (key,))["acquired"]
    db.commit()
    if not locked:
        return True
    dispatched = False
    acknowledged = False
    expected_cloud = "saved" if cleanup else "pending"
    try:
        # A second worker or an uncertain earlier write cannot be superseded.
        found = _one(db, "SELECT cloud_state FROM reply_drafts WHERE id=%s FOR UPDATE", (draft_id,))
        if not found or found["cloud_state"] != expected_cloud or _other_unknown(db, peer, draft_id):
            db.commit()
            return True
        if not _contact_guard(db, row) or (not cleanup and not _current(db, row, verify_context=True)):
            _finish(db, draft_id, "stale", "contact_or_context_changed")
            return True
        previous = _managed(db, peer)
        if cleanup:
            if not previous or previous["last_draft_id"] != draft_id:
                db.commit()
                return True
            body = remove_legacy_notice(previous["last_body"])
            if body == previous["last_body"] or body != row["body"]:
                db.commit()
                return True
        else:
            body = row["body"]
        body = recipient_text(body)
        entity = await tg.get_input_entity(peer)
        if not cleanup:
            latest = await tg.get_messages(entity, limit=1)
            if not latest or int(latest[0].id) != int(row["trigger_tg_message_id"]):
                _finish(db, draft_id, "stale", "telegram_trigger_changed")
                return True
        actual = await _remote_state(tg, entity, peer)
        if not cloud_replacement_allowed(actual,
            previous_state=previous["last_state"] if previous else None,
            previous_body=previous["last_body"] if previous else None):
            _finish(db, draft_id, "skipped_manual", "editable_draft_changed")
            return True
        # The last backend check follows the raw remote snapshot. It checks
        # permissions and the latest incoming event, not a stale cached row.
        if (_managed(db, peer) != previous or not _contact_guard(db, row)
            or (not cleanup and not _current(db, row, verify_context=True))):
            _finish(db, draft_id, "stale", "state_changed_before_publish")
            return True
        changed = _one(db, """UPDATE reply_drafts SET cloud_state='unknown',
            cloud_error_type=%s WHERE id=%s AND cloud_state=%s RETURNING id""",
            ("diagnostic_cleanup_in_flight" if cleanup else "publish_in_flight", draft_id, expected_cloud))
        db.commit()
        if not changed:
            return True
        dispatched = True
        ack = await tg(SaveDraftRequest(peer=entity, message=body, no_webpage=True))
        if ack is not True:
            raise RuntimeError("cloud_write_not_acknowledged")
        acknowledged = True
        expected = intended_cloud_state(body)
        observed = await _remote_state(tg, entity, peer)
        if observed != expected:
            # A manual edit in Telegram's unavoidable no-CAS interval is now
            # visible. Do not claim ownership of the observed manual state.
            _finish(db, draft_id, "skipped_manual", "draft_changed_during_publish")
            return True
        if not _record_managed(db, peer, draft_id, body, expected, previous):
            raise RuntimeError("managed_draft_changed_during_publish")
        still_current = _contact_guard(db, row) and (cleanup or _current(db, row))
        db.execute("""UPDATE reply_drafts SET cloud_state=%s,cloud_error_type=%s,
            cloud_saved_at=now() WHERE id=%s AND cloud_state='unknown'""",
            ("saved" if still_current else "stale", None if still_current else "superseded_during_publish", draft_id))
        db.commit()
        LOG.info("Cloud draft observed draft_id=%s current=%s", draft_id, still_current)
    except FloodWaitError as exc:
        db.rollback()
        tg._ns_flood_until = time.monotonic() + exc.seconds + 5
        # Flood rejection is known; unlike a lost acknowledgement it can wait.
        if acknowledged:
            _finish(db, draft_id, "unknown", "post_write_read_FloodWaitError")
        elif dispatched:
            _finish(db, draft_id, expected_cloud, "FloodWaitError")
        return False
    except PolicyDenied:
        db.rollback()
        _finish(db, draft_id, "unknown" if dispatched else "stale", "delivery_policy_denied")
    except DraftOutputError:
        db.rollback()
        _finish(db, draft_id, "unknown" if dispatched else "stale", "invalid_recipient_text")
    except Exception as exc:
        db.rollback()
        if dispatched:
            _finish(db, draft_id, "unknown", type(exc).__name__)
        else:
            db.execute("UPDATE reply_drafts SET cloud_error_type=%s WHERE id=%s AND cloud_state=%s",
                       ("preflight_" + type(exc).__name__, draft_id, expected_cloud))
            db.commit()
        LOG.warning("Cloud draft attempt stopped draft_id=%s dispatched=%s type=%s", draft_id, dispatched, type(exc).__name__)
    finally:
        db.rollback()
        db.execute("SELECT pg_advisory_unlock(%s)", (key,))
        db.commit()
    return True


async def clean_managed_notices(tg, db):
    rows = _many(db, """SELECT d.id AS draft_id,c.id AS candidate_id,c.owner_tg_user_id,
        c.peer_tg_user_id,c.trigger_tg_message_id,c.context_status,c.context_metadata,d.body
        FROM managed_cloud_drafts g JOIN reply_drafts d ON d.id=g.last_draft_id
        JOIN reply_candidates c ON c.id=d.candidate_id
        JOIN contacts ct ON ct.owner_tg_user_id=c.owner_tg_user_id AND ct.peer_tg_user_id=c.peer_tg_user_id
        WHERE g.owner_tg_user_id=%s AND ct.history_enabled AND ct.policy='draft_only'
          AND d.cloud_state='saved' AND strpos(g.last_body,'нормализована')>0
        ORDER BY g.peer_tg_user_id LIMIT 10""", (OWNER,))
    for row in rows:
        if not await _publish(tg, db, row, cleanup=True):
            return


async def process(tg, db):
    if getattr(tg, "_ns_flood_until", 0) > time.monotonic():
        return
    await clean_managed_notices(tg, db)
    if getattr(tg, "_ns_flood_until", 0) > time.monotonic():
        return
    rows = _many(db, """SELECT d.id AS draft_id,c.id AS candidate_id,c.owner_tg_user_id,
        c.peer_tg_user_id,c.trigger_tg_message_id,c.context_status,c.context_metadata,d.body
        FROM reply_drafts d JOIN reply_candidates c ON c.id=d.candidate_id
        JOIN contacts ct ON ct.owner_tg_user_id=c.owner_tg_user_id AND ct.peer_tg_user_id=c.peer_tg_user_id
        JOIN conversation_messages m ON m.owner_tg_user_id=c.owner_tg_user_id
          AND m.peer_tg_user_id=c.peer_tg_user_id AND m.tg_message_id=c.trigger_tg_message_id
        WHERE c.owner_tg_user_id=%s AND d.cloud_state='pending' AND c.state='drafted'
          AND ct.policy='draft_only' AND ct.history_enabled AND m.direction='incoming'
          AND c.created_at>now()-interval '24 hours'
          AND NOT EXISTS(SELECT 1 FROM conversation_messages newer
            WHERE newer.owner_tg_user_id=c.owner_tg_user_id AND newer.peer_tg_user_id=c.peer_tg_user_id
              AND newer.tg_message_id>c.trigger_tg_message_id)
        ORDER BY d.id LIMIT 3""", (OWNER,))
    for row in rows:
        if not await _publish(tg, db, row):
            return
