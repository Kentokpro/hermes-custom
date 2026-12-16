"""Readiness of a fixed dialog snapshot; no model calls or draft-generation gate."""
from collections.abc import Mapping

AUDIO_KINDS = ('voice', 'audio', 'video', 'video_note')


def _value(row, name, position=0):
    return row[name] if isinstance(row, Mapping) else row[position]


def request_boundary(db, owner, peer):
    """Freeze the newest Telegram ID once; later live messages belong to a later request.

    Historical import appends older IDs, so readiness still waits for its final
    page even when this upper boundary was captured before import completed.
    """
    row = db.execute("""INSERT INTO public.memory_requests
        (owner_tg_user_id,peer_tg_user_id,through_message_id)
        SELECT %s,%s,COALESCE(max(tg_message_id),0)
        FROM public.conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
        ON CONFLICT(owner_tg_user_id,peer_tg_user_id) DO UPDATE SET
        through_message_id=COALESCE(memory_requests.through_message_id,EXCLUDED.through_message_id)
        RETURNING through_message_id""", (owner, peer, owner, peer)).fetchone()
    return int(_value(row, 'through_message_id'))


def inspect(db, owner, peer, through=None):
    """Return counts only. Legacy size skips remain visible blockers until reprocessed."""
    import_row = db.execute('SELECT public.hermes_ext_contact_import_state(%s,%s) AS state',
                            (owner, peer)).fetchone()
    import_state = _value(import_row, 'state')
    if import_state == 'disabled':
        return dict(owner=owner,peer=peer,through_message_id=through,status='disabled',
                    import_state=import_state,blockers={},counts={})
    if through is None:
        row = db.execute("""SELECT COALESCE(max(tg_message_id),0) AS through_message_id
            FROM public.conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s""",
                         (owner, peer)).fetchone()
        through = int(_value(row, 'through_message_id'))
    from material_description_readiness import EXCLUSION_SQL
    row = db.execute(f"""WITH source AS (
      SELECT m.direction,m.body,m.media_type,t.transcript,j.state AS stt_state,
             j.last_error_type,a.status AS material_status,a.text_content,
             {EXCLUSION_SQL} AS material_excluded,
              CASE WHEN j.message_id IS NULL AND m.media_type IN ('voice','audio','video','video_note')
                   THEN public.hermes_ext_stt_empty_excluded(m.id) ELSE false END AS stt_empty_excluded,
             CASE WHEN j.state='skipped_no_audio'
                  THEN public.hermes_ext_stt_no_audio_outcome(m.id) END AS verified_no_audio,
             CASE WHEN FALSE /* legacy recipient-specific exemption disabled */
                        AND m.media_type='video'
                  THEN public.hermes_ext_compaction_historical_waived(m.id,'stt')
                  ELSE false END AS historical_stt_waived
      FROM public.conversation_messages m
      LEFT JOIN public.message_transcripts t ON t.message_id=m.id
      LEFT JOIN public.stt_jobs j ON j.message_id=m.id
      LEFT JOIN LATERAL (SELECT a.* FROM public.hermes_ext_contact_materials a
         WHERE a.message_id=m.id AND a.kind=m.media_type ORDER BY a.version DESC LIMIT 1) a ON true
      WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND m.tg_message_id<=%s
    ), classified AS (
      SELECT *,CASE WHEN media_type NOT IN ('voice','audio','video','video_note') OR media_type IS NULL THEN 'not_needed'
          WHEN stt_state='done' AND btrim(COALESCE(transcript,''))<>'' THEN 'complete'
          WHEN stt_state='skipped_no_audio' AND media_type IN ('video','video_note') AND last_error_type='no_audio_stream' THEN 'no_audio'
          WHEN verified_no_audio IS NOT NULL THEN 'no_audio'
          WHEN stt_state='deferred_large' AND last_error_type='media_too_large' THEN 'oversize'
          WHEN stt_empty_excluded THEN 'excluded_empty'
          WHEN historical_stt_waived THEN 'not_needed'
          WHEN stt_state IS NULL THEN 'missing'
          WHEN stt_state IN ('pending','running','retry') THEN 'pending'
          ELSE 'failed' END AS stt_category,
        CASE WHEN media_type NOT IN ('photo','document') OR media_type IS NULL THEN 'not_needed'
          WHEN material_excluded THEN 'excluded'
          WHEN material_status='complete' THEN 'complete'
          WHEN material_status='oversize' THEN 'oversize'
          WHEN material_status IS NULL THEN 'missing'
          WHEN material_status='pending' THEN 'pending'
          ELSE 'failed' END AS material_category
      FROM source
    ) SELECT count(*) AS messages,
      COALESCE(sum(length(COALESCE(body,''))),0) AS text_chars,
      COALESCE(sum(length(COALESCE(body,''))) FILTER(WHERE direction='outgoing'),0) AS outgoing_text_chars,
      COALESCE(sum(length(COALESCE(transcript,''))),0) AS transcript_chars,
      COALESCE(sum(length(COALESCE(transcript,''))) FILTER(WHERE direction='outgoing'),0) AS outgoing_transcript_chars,
      COALESCE(sum(length(COALESCE(text_content,''))),0) AS material_chars,
      count(*) FILTER(WHERE stt_category='complete') AS stt_complete,
      count(*) FILTER(WHERE stt_category='no_audio') AS stt_no_audio,
      count(*) FILTER(WHERE stt_category='oversize') AS stt_oversize,
      count(*) FILTER(WHERE stt_category='missing') AS stt_missing,
      count(*) FILTER(WHERE stt_category='pending') AS stt_pending,
      count(*) FILTER(WHERE stt_category='failed') AS stt_failed,
      count(*) FILTER(WHERE material_category='complete') AS material_complete,
      count(*) FILTER(WHERE material_category='oversize') AS material_oversize,
      count(*) FILTER(WHERE material_category='missing') AS material_missing,
      count(*) FILTER(WHERE material_category='pending') AS material_pending,
      count(*) FILTER(WHERE material_category='failed') AS material_failed,
       count(*) FILTER(WHERE stt_category='excluded_empty') AS stt_excluded_empty
      FROM classified""", (owner, peer, through)).fetchone()
    names = ('messages', 'text_chars', 'outgoing_text_chars', 'transcript_chars',
             'outgoing_transcript_chars', 'material_chars', 'stt_complete', 'stt_no_audio',
             'stt_oversize', 'stt_missing', 'stt_pending', 'stt_failed', 'material_complete',
             'material_oversize', 'material_missing', 'material_pending', 'material_failed', 'stt_excluded_empty')
    counts = {name: int(_value(row, name, i)) for i, name in enumerate(names)}
    blockers = {name: counts[name] for name in ('stt_missing', 'stt_pending', 'stt_failed', 'stt_oversize',
                'material_missing', 'material_pending', 'material_failed', 'material_oversize') if counts[name]}
    status = ('disabled' if import_state == 'disabled' else 'waiting_import' if import_state != 'done'
              else 'waiting_extraction' if blockers else 'ready')
    result = dict(owner=owner, peer=peer, through_message_id=through, status=status,
                  import_state=import_state, blockers=blockers, counts=counts)
    from material_description_readiness import inspect as inspect_descriptions, combine
    return combine(result, inspect_descriptions(db, owner, peer, through))


if __name__ == '__main__':
    import argparse
    import json
    import psycopg
    parser=argparse.ArgumentParser(description='Read-only readiness and character counts; no compaction or model calls.')
    parser.add_argument('--owner',type=int,required=True)
    parser.add_argument('--peer',type=int,required=True)
    args=parser.parse_args()
    with psycopg.connect('dbname=hermes_ext host=/var/run/postgresql',
                        options='-c default_transaction_read_only=on -c statement_timeout=15000') as db:
        print(json.dumps(inspect(db,args.owner,args.peer),ensure_ascii=False))
