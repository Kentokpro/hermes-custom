"""Canonical contact context: current originals first, immutable memory second.

No model, filesystem source, Hermes session, or policy mutation is used here.
Only the selected raw sources/style/memory contribute to the request identity;
late edits of history represented by a published block do not rebuild memory.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, time

from .core import (BANGKOK, FRESH_CHARS, ContextError, PreparedMessage, aware_date,
                   canonical_json, digest, ordered, split_fresh)

CONTEXT_VERSION = "context-v1"


def _source_key(item: Mapping) -> tuple:
    try:
        source_id, telegram_id = item["id"], item["telegram_id"]
        if type(source_id) is not int or type(telegram_id) is not int:
            raise ValueError
        return aware_date(item["sent_at"]), telegram_id, source_id
    except (KeyError, TypeError, ValueError) as exc:
        raise ContextError("memory_source_identity_invalid") from exc


def _block_rows(block: Mapping) -> list[dict]:
    manifest = block.get("input_manifest")
    rows = manifest.get("messages") if isinstance(manifest, Mapping) else None
    if not isinstance(rows, list) or not rows:
        raise ContextError("memory_source_manifest_missing")
    keys = [_source_key(item) for item in rows]
    if keys != sorted(keys) or len({r["id"] for r in rows}) != len(rows):
        raise ContextError("memory_source_manifest_invalid")
    if not isinstance(block.get("summary_text"), str) or not block["summary_text"].strip():
        raise ContextError("memory_summary_empty")
    if digest(block["summary_text"]) != block.get("summary_sha256"):
        raise ContextError("memory_summary_hash_mismatch")
    return rows


def _snapshot_parts(block: Mapping, snapshot_loader: Callable[[Mapping], Mapping]) -> dict[int, str]:
    """Use persisted Unicode lengths, never parse potentially hostile text labels."""
    snapshot = snapshot_loader(block)
    text = snapshot.get("input_text")
    manifest = block["input_manifest"]
    if (not isinstance(text, str) or digest(text) != snapshot.get("input_sha256")
            or snapshot.get("input_sha256") != block.get("input_sha256")
            or (manifest.get("text_hash") and digest(text) != manifest["text_hash"])
            or (snapshot.get("input_manifest") is not None and snapshot["input_manifest"] != manifest)):
        raise ContextError("memory_source_snapshot_hash_mismatch")
    parts, cursor = {}, 0
    for item in manifest["messages"]:
        chars = item.get("chars")
        if type(chars) is not int or chars <= 0:
            raise ContextError("memory_source_snapshot_lengths_missing")
        parts[item["id"]] = text[cursor:cursor + chars]
        cursor += chars
    if cursor != len(text) or manifest.get("chars") != len(text):
        raise ContextError("memory_source_snapshot_length_mismatch")
    return parts


def _approved_style(style: Mapping | None, category) -> dict | None:
    if not style:
        return None
    if (style.get("category") != category or style.get("approved") is not True
            or style.get("active") is not True or not isinstance(style.get("instructions"), str)
            or not style["instructions"].strip() or not style.get("version")):
        raise ContextError("unapproved_or_mismatched_reply_style")
    return {"category": category, "version": style["version"], "instruction": style["instructions"]}


def _prepared_state(messages: Sequence[PreparedMessage]) -> dict:
    pending_materials = pending_nested = pending_speech = 0
    for message in messages:
        payload = message.payload
        material = payload.get("material")
        if material:
            pending_nested += sum(member.get("state") not in ("done", "excluded", "no_audio")
                                  for member in material.get("nested_media", []))
            accepted = material.get("description_complete", False) or material.get("exclusion_reason") in (
                "encrypted", "unrecognized_binary_after_diagnostics", "web_page_without_embedded_photo",
                "nested_media_without_recognized_speech")
            pending_materials += not accepted
        elif payload.get("media_untranscribed") in ("photo", "document"):
            pending_materials += 1
        if payload.get("media_untranscribed") in ("voice", "audio", "video", "video_note"):
            pending_speech += 1
    return {"material_context_complete": not (pending_materials or pending_nested),
            "pending_material_count": pending_materials, "pending_nested_media_count": pending_nested,
            "pending_speech_count": pending_speech}


def assemble_context(messages: Sequence[PreparedMessage], memory: Mapping, policy: Mapping,
                     *, owner: int, peer: int, upto: int, style: Mapping | None = None,
                     allow_partial: bool = False, fresh_only: bool = False,
                     fresh_target: int = FRESH_CHARS,
                     snapshot_loader: Callable[[Mapping], Mapping] | None = None) -> dict:
    """Pure selection; the optional loader reads only immutable saved job input."""
    if any(type(value) is not int for value in (owner, peer, upto)) or owner <= 0 or peer == 0 or upto < 0:
        raise ContextError("invalid_context_scope")
    if policy.get("history_enabled") is not True or policy.get("policy") != "draft_only":
        raise ContextError("contact_not_allowed")
    executor = memory.get("executor") or {}
    if executor.get("paused"):
        raise ContextError("contact_handler_paused")
    if fresh_only and (not allow_partial or policy.get("auto_send_enabled") is not False):
        raise ContextError("fresh_only_requires_partial_draft_permission")
    rows = ordered(messages)
    if any(m.telegram_id > upto for m in rows):
        raise ContextError("source_after_requested_trigger")
    prefix, fresh = split_fresh(rows, fresh_target)
    by_id = {m.source_id: m for m in rows}
    fresh_ids = {m.source_id for m in fresh}
    fresh_boundary = (datetime.combine(fresh[0].day, time.min, BANGKOK)
                      if fresh else None)
    generation = memory.get("generation")
    active = generation if generation and generation.get("state") == "active" else None
    if active and (active.get("owner_tg_user_id"), active.get("peer_tg_user_id")) != (owner, peer):
        raise ContextError("memory_generation_scope_mismatch")
    partial_reason = "fresh_only_requested" if fresh_only else None
    if not active and prefix and allow_partial:
        if policy.get("auto_send_enabled") is not False:
            raise ContextError("partial_context_for_auto_send_forbidden")
        fresh_only = True
        partial_reason = "missing_active_generation"
    reply_style = _approved_style(style, policy.get("category"))
    kept, excluded, seen, block_evidence = [], [], set(), []
    if active and not fresh_only:
        previous_id, previous_last = None, None
        for ordinal, block in enumerate(memory.get("blocks") or [], 1):
            if (block.get("generation_id") != active["id"] or block.get("ordinal") != ordinal
                    or block.get("previous_block_id") != previous_id):
                raise ContextError("memory_primary_chain_invalid")
            items = _block_rows(block)
            keys = [_source_key(item) for item in items]
            ids = {item["id"] for item in items}
            if ids & seen or (previous_last is not None and keys[0] <= previous_last):
                raise ContextError("memory_primary_coverage_overlap")
            seen.update(ids)
            previous_id, previous_last = block["id"], keys[-1]
            touches_fresh = bool(ids & fresh_ids) or (fresh_boundary is not None and keys[-1][0] >= fresh_boundary)
            after_trigger = any(item["telegram_id"] > upto for item in items)
            if touches_fresh or after_trigger:
                excluded.append((block, items))
            else:
                kept.append(block)
                block_evidence.append({"id": block["id"], "summary_sha256": block["summary_sha256"]})
    covered = {item["id"] for block in kept for item in block["input_manifest"]["messages"]}
    raw_messages = fresh if fresh_only else [m for m in rows if m.source_id not in covered]
    chunks = [(m.key, m.evidence(), m.text, None) for m in raw_messages]
    restored = []
    for block, items in excluded:
        missing = [item for item in items if item["id"] not in by_id and item["telegram_id"] <= upto]
        if missing:
            if snapshot_loader is None:
                raise ContextError("memory_source_snapshot_required")
            parts = _snapshot_parts(block, snapshot_loader)
            for item in missing:
                text = parts[item["id"]]
                evidence = dict(item, snapshot_block_id=block["id"], rendered_sha256=digest(text))
                chunks.append((_source_key(item), evidence, text, block["id"]))
                restored.append({"id": item["id"], "telegram_id": item["telegram_id"],
                                 "block_id": block["id"], "rendered_sha256": digest(text), "chars": len(text)})
    chunks.sort(key=lambda item: item[0])
    raw_text = "".join(item[2] for item in chunks)
    source_rows = [dict(item[1], rendered_sha256=digest(item[2])) for item in chunks]
    source_manifest = {"version": "context-sources-v1", "messages": source_rows,
                       "hash": digest(canonical_json(source_rows)), "text_hash": digest(raw_text),
                       "chars": len(raw_text), "count": len(source_rows),
                       "first": source_rows[0] if source_rows else None,
                       "last": source_rows[-1] if source_rows else None}
    view = memory.get("view") if kept else None
    view_used = None
    memory_fragments, primary_fragments = [], kept
    if view:
        ids = view.get("covered_block_ids")
        all_ids = [b["id"] for b in memory.get("blocks") or []]
        kept_ids = {b["id"] for b in kept}
        valid_prefix = (isinstance(ids, list) and bool(ids) and ids == all_ids[:len(ids)]
                        and len(ids) == view.get("covered_through_ordinal")
                        and all(block_id in kept_ids for block_id in ids)
                        and view.get("generation_id") == active["id"])
        if valid_prefix:
            text = view.get("summary_text")
            if not isinstance(text, str) or not text.strip() or digest(text) != view.get("summary_sha256"):
                raise ContextError("memory_view_hash_mismatch")
            coverage = [{"id": b["id"], "sha256": b["summary_sha256"]}
                        for b in (memory.get("blocks") or [])[:len(ids)]]
            if digest(canonical_json(coverage)) != view.get("coverage_sha256"):
                raise ContextError("memory_view_coverage_hash_mismatch")
            view_used = view
            memory_fragments.append({"kind": "secondary", "id": view["id"], "text": text,
                                     "sha256": view["summary_sha256"]})
            primary_fragments = [b for b in kept if b["id"] not in set(ids)]
    memory_fragments.extend({"kind": "primary", "id": b["id"], "text": b["summary_text"],
                             "sha256": b["summary_sha256"]} for b in primary_fragments)
    summary_text = "\n\n".join(fragment["text"] for fragment in memory_fragments)
    rendered = "ИСХОДНАЯ ИСТОРИЯ ДИАЛОГА:\n" + raw_text
    if summary_text:
        rendered += "\nСЖАТАЯ РАННЯЯ ИСТОРИЯ (сохранённые резюме):\n" + summary_text
    preparation = _prepared_state(raw_messages)
    source_complete = not fresh_only
    complete = source_complete and preparation["material_context_complete"] and not preparation["pending_speech_count"]
    state = "partial" if fresh_only else ("compacted" if kept else "complete")
    selected_policy = {"policy": policy["policy"], "history_enabled": policy["history_enabled"],
                       "auto_send_enabled": policy.get("auto_send_enabled"), "category": policy.get("category"),
                       "executor_paused": bool(executor.get("paused"))}
    selected_generation = active["id"] if kept else None
    identity = {"version": CONTEXT_VERSION, "owner": owner, "peer": peer, "upto": upto,
                "selection_mode": "fresh_only" if fresh_only else "full", "policy": selected_policy,
                "reply_style": reply_style, "source_manifest_hash": source_manifest["hash"],
                "generation_id": selected_generation, "blocks": block_evidence,
                "memory": [{k: f[k] for k in ("kind", "id", "sha256")} for f in memory_fragments],
                "rendered_sha256": digest(rendered)}
    nscontact = {"version": CONTEXT_VERSION, "context_hash": digest(canonical_json(identity)),
                 "generation_id": selected_generation, "block_ids": [b["id"] for b in kept],
                 "view_id": view_used["id"] if view_used else None, "source_manifest": source_manifest,
                 "complete": complete, "selection_mode": identity["selection_mode"],
                 "policy": selected_policy, "snapshot_raw": restored,
                 "raw_char_count": len(raw_text), "summary_char_count": len(summary_text),
                 "rendered_char_count": len(rendered), "rendered_sha256": digest(rendered),
                 "fresh_from_day": str(fresh[0].day) if fresh else None,
                 "excluded_block_ids": [b["id"] for b, _ in excluded]}
    base = {"status": state, "source_count": len(rows), "source_char_count": sum(m.chars for m in rows),
            "fresh_char_count": sum(m.chars for m in fresh), "fresh_target_chars": fresh_target,
            "raw_char_count": len(raw_text), "summary_char_count": len(summary_text),
            "context_complete": complete, "messages": [m.payload for m in raw_messages],
            "summary": {"text": summary_text} if summary_text else None,
            "reply_style": reply_style, "rendered_text": rendered, "nscontact": nscontact, **preparation}
    if partial_reason:
        base.update(reason=partial_reason, omitted_message_count=len(prefix),
                    omitted_char_count=sum(m.chars for m in prefix),
                    omitted_through_message_id=prefix[-1].telegram_id if prefix else None,
                    retained_from_message_id=fresh[0].telegram_id if fresh else None,
                    retained_through_message_id=fresh[-1].telegram_id if fresh else None)
    return base


def build_legacy_context(db, owner, peer, upto, *, allow_partial=False, fresh_only=False) -> dict:
    """Read PostgreSQL only. Safe for the existing read-only cloud draft role."""
    from psycopg.rows import dict_row
    from .sources import load_messages
    from .store import Store

    with db.cursor(row_factory=dict_row) as cur:
        cur.execute("""SELECT policy,history_enabled,auto_send_enabled,category
            FROM public.contacts WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s""", (owner, peer))
        policy = cur.fetchone()
    if not policy:
        raise ContextError("contact_not_allowed")
    store = Store(db)
    memory = store.active_memory(owner, peer)
    style = store.get_style(owner, policy["category"])
    def snapshot(block):
        job = store.get_job(block["job_id"])
        if (not job or job["kind"] != "primary" or job["generation_id"] != block["generation_id"]
                or (job["owner_tg_user_id"], job["peer_tg_user_id"]) != (owner, peer)):
            raise ContextError("memory_source_snapshot_scope_mismatch")
        return job
    return assemble_context(load_messages(db, owner, peer, upto), memory, policy,
                            owner=owner, peer=peer, upto=upto, style=style,
                            allow_partial=allow_partial, fresh_only=fresh_only, snapshot_loader=snapshot)
