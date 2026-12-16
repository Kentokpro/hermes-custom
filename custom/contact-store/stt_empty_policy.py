"""Approved STT exclusions in the existing ledger; no transcript duplication."""
from collections.abc import Mapping
from stt_text_quality import KNOWN_EMPTY_ERRORS, classify

# m is the conversation_messages alias at each canonical reader. Current
# fingerprint and current consent are checked inside the note, even under RLS.
NOTE_SQL = """(SELECT jsonb_build_object(
 'policy',e.policy,'scope',e.scope,'reason',e.reason,
 'segment_count',e.segment_count,
 'excluded_segments',COALESCE((SELECT jsonb_agg(jsonb_build_object(
    'segment_index',s->'segment_index','reason',s->'reason') ORDER BY (s->>'segment_index')::integer)
    FROM jsonb_array_elements(COALESCE(e.evidence->'excluded_segments','[]'::jsonb)) s),'[]'::jsonb),
 'recognized_segment_count',e.evidence->'recognized_segment_count',
 'semantic_source_complete',false,'source_silence_confirmed',false,
 'source_audio_state','not_inferred_from_transcript')
 FROM public.hermes_ext_stt_empty_exclusions e
 JOIN public.contacts ec ON ec.owner_tg_user_id=m.owner_tg_user_id AND ec.peer_tg_user_id=m.peer_tg_user_id
 WHERE e.message_id=m.id AND ec.history_enabled AND ec.policy='draft_only'
 AND e.source_fingerprint=encode(sha256(convert_to(jsonb_build_array(
  m.tg_message_id,m.media_type,m.body,m.direction,extract(epoch from m.sent_at))::text,'UTF8')),'hex'))"""


def exclude_empty(db, message_id, fingerprint, source_sha256, segment_count, *, commit=True):
    row = db.execute(
        'SELECT public.hermes_ext_exclude_empty_stt(%s,%s,%s,%s,true)',
        (message_id, fingerprint, source_sha256, segment_count)).fetchone()
    value = next(iter(row.values())) if isinstance(row, Mapping) else row[0] if row else False
    if value is True:
        if commit:
            db.commit()
        return True
    return False


def segment_exclusions(db, message_id, source_sha256, pipeline, model):
    rows = db.execute("""SELECT segment_index,error_type,transcript,media_evidence
      FROM public.stt_segments WHERE message_id=%s AND source_sha256=%s
      AND pipeline_version=%s AND model=%s AND state='failed' AND error_type=ANY(%s)
      ORDER BY segment_index""", (message_id, source_sha256, pipeline, model, list(KNOWN_EMPTY_ERRORS))).fetchall()
    result = []
    for row in rows:
        if isinstance(row, Mapping):
            index, reason, text, evidence = (row[k] for k in ('segment_index','error_type','transcript','media_evidence'))
        else:
            index, reason, text, evidence = row
        proof = (evidence or {}).get('speech_validation')
        # Legacy empty responses did not have a quality proof. Do not relabel
        # known nonempty results as empty merely because raw text was cleaned.
        if proof is None:
            proof = classify(text or '')
        result.append(dict(segment_index=index, reason=reason, validation=proof))
    return result


def exclusion_note(db, message_id):
    row = db.execute('SELECT '+NOTE_SQL+' AS note FROM public.conversation_messages m WHERE m.id=%s',
                     (message_id,)).fetchone()
    return row.get('note') if isinstance(row, Mapping) else row[0] if row else None


def schema_available(db):
    """Cheap service health capability check; exact ACL/body checks live in installer."""
    return bool(db.execute("""SELECT count(*)=3 FROM pg_attribute
      WHERE attrelid=to_regclass('public.hermes_ext_stt_empty_exclusions')
      AND NOT attisdropped AND attname IN ('reason','evidence','scope')""").fetchone()[0])
