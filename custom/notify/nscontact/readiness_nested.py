"""Scope the existing nested-media readiness predicate to an unsummarized span."""
from material_nested_stt_access import CURRENT
from collections.abc import Mapping


def inspect(db, owner, peer, through, *, after=None):
    stamp, mid = (after['sent_at'], after['telegram_id']) if after else (None, 0)
    rows = db.execute('''SELECT n.state AS state,count(*) AS count,
        COALESCE(sum(length(n.transcript)),0) AS chars
      FROM public.hermes_ext_nested_stt_members n
      JOIN public.conversation_messages m ON m.id=n.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id
                           AND c.peer_tg_user_id=m.peer_tg_user_id
      WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND m.tg_message_id<=%s
      AND (%s::timestamptz IS NULL OR (m.sent_at,m.tg_message_id)>(%s::timestamptz,%s))
      AND c.history_enabled AND c.policy='draft_only' AND ''' + CURRENT + ' GROUP BY n.state',
      (owner, peer, through, stamp, stamp, mid)).fetchall()
    counts = dict(nested_stt_members=0, nested_stt_done=0, nested_stt_excluded=0,
                  nested_stt_pending=0, nested_stt_transcript_characters=0)
    for row in rows:
        state, count, chars = (row['state'], row['count'], row['chars']) if isinstance(row, Mapping) else row
        counts['nested_stt_members'] += count
        counts['nested_stt_transcript_characters'] += chars
        bucket = 'done' if state == 'done' else 'excluded' if state in ('excluded', 'no_audio') else 'pending'
        counts['nested_stt_' + bucket] += count
    return dict(counts=counts, blockers={'nested_stt_pending': counts['nested_stt_pending']}
                if counts['nested_stt_pending'] else {})
