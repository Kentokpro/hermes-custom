"""Close obsolete, unattempted draft deliveries without any Telegram operation.

Generation history and already delivered, saved, failed or unknown outcomes are
preserved. Only pending channels are finalized; these records cannot become
publishable again when a contact is re-enabled later.
"""


def finalize_obsolete(db, owner):
    rows = db.execute(
        """UPDATE reply_drafts d
           SET delivery_state=CASE WHEN d.delivery_state='pending'
                                   THEN 'disabled' ELSE d.delivery_state END,
               cloud_state=CASE WHEN d.cloud_state='pending'
                                THEN 'stale' ELSE d.cloud_state END
           FROM reply_candidates c
           WHERE c.id=d.candidate_id AND c.owner_tg_user_id=%s
             AND (d.delivery_state='pending' OR d.cloud_state='pending')
             AND (
               c.state IN ('stale','failed')
               OR c.created_at<=now()-interval '24 hours'
               OR NOT EXISTS (
                 SELECT 1 FROM contacts ct
                 WHERE ct.owner_tg_user_id=c.owner_tg_user_id
                   AND ct.peer_tg_user_id=c.peer_tg_user_id
                   AND ct.policy='draft_only' AND ct.history_enabled)
               OR NOT EXISTS (
                 SELECT 1 FROM conversation_messages m
                 WHERE m.owner_tg_user_id=c.owner_tg_user_id
                   AND m.peer_tg_user_id=c.peer_tg_user_id
                   AND m.tg_message_id=c.trigger_tg_message_id
                   AND m.direction='incoming')
               OR EXISTS (
                 SELECT 1 FROM conversation_messages n
                 WHERE n.owner_tg_user_id=c.owner_tg_user_id
                   AND n.peer_tg_user_id=c.peer_tg_user_id
                   AND n.tg_message_id>c.trigger_tg_message_id)
             )
           RETURNING d.id,c.id,d.delivery_state,d.cloud_state""", (owner,)
    ).fetchall()
    return [dict(zip(('draft_id', 'candidate_id', 'delivery_state', 'cloud_state'), row))
            for row in rows]
