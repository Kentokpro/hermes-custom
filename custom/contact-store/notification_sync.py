"""MTProto validates previews; only the separate bot worker publishes them."""
import json
import time
from pathlib import Path

from telethon.errors import FloodWaitError

DESTINATION = -__HC_GROUP__
TOPIC = 30
PREVIEW_CONFIG = Path('/var/lib/hermes_ext/telegram-bridge/developer_preview_topic.json')


async def verify_previews(tg, db):
    cfg = json.loads(PREVIEW_CONFIG.read_text(encoding='utf-8'))
    if int(cfg.get('peer_id', 0)) != DESTINATION or int(cfg.get('topic_id', 0)) != TOPIC:
        raise RuntimeError('invalid_developer_topic_destination')
    if not cfg.get('preview_enabled', False):
        db.execute("UPDATE reply_drafts SET preview_verified_at=NULL WHERE delivery_state='pending' AND preview_verified_at IS NOT NULL")
        db.commit()
        return
    rows = db.execute("""
      SELECT d.id,c.peer_tg_user_id,c.trigger_tg_message_id FROM reply_drafts d
      JOIN reply_candidates c ON c.id=d.candidate_id
      JOIN contacts ct ON ct.owner_tg_user_id=c.owner_tg_user_id AND ct.peer_tg_user_id=c.peer_tg_user_id
      JOIN conversation_messages m ON m.owner_tg_user_id=c.owner_tg_user_id
        AND m.peer_tg_user_id=c.peer_tg_user_id AND m.tg_message_id=c.trigger_tg_message_id
      WHERE d.delivery_state='pending' AND c.state='drafted'
        AND ct.policy='draft_only' AND ct.history_enabled AND m.direction='incoming'
        AND c.created_at>now()-interval '24 hours'
        AND (d.preview_retry_after IS NULL OR d.preview_retry_after<=now())
        AND NOT EXISTS(SELECT 1 FROM conversation_messages n WHERE n.owner_tg_user_id=c.owner_tg_user_id
          AND n.peer_tg_user_id=c.peer_tg_user_id AND n.tg_message_id>c.trigger_tg_message_id)
      ORDER BY d.id LIMIT 3""").fetchall()
    db.commit()  # Never retain a transaction during the Telegram lookup.
    for draft_id, peer, trigger in rows:
        if getattr(tg, '_ns_flood_until', 0) > time.monotonic():
            return
        try:
            latest = await tg.get_messages(peer, limit=1)
        except FloodWaitError as exc:
            tg._ns_flood_until = time.monotonic() + exc.seconds + 5
            return
        if not latest or int(latest[0].id) != int(trigger):
            db.execute("UPDATE reply_drafts SET delivery_state='disabled',preview_verified_at=NULL WHERE id=%s AND delivery_state='pending'", (draft_id,))
        else:
            db.execute("UPDATE reply_drafts SET preview_verified_at=now() WHERE id=%s AND delivery_state='pending'", (draft_id,))
        db.commit()
