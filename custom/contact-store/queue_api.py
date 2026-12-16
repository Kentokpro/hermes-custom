"""Transactional reply queue, scoped by contact and fenced by a lease token."""
import json
import uuid
from dialog_context import context, MATERIAL_CONTEXT_CHARS
from draft_context_policy import allow_incomplete_context
from nscontact import reply_queue
from nscontact.policy import PolicyDenied
from nscontact.store import StoreError

def context_metadata(ctx):
    """Durable evidence of coverage, without duplicating conversation text."""
    names=('reason','source_count','source_char_count','fresh_char_count',
           'fresh_target_chars','summary_char_count','target_summary_through',
           'omitted_message_count','omitted_char_count',
           'omitted_through_message_id','retained_from_message_id',
           'retained_through_message_id','previous_summary_through')
    value={name:ctx[name] for name in names if name in ctx}
    if isinstance(ctx.get('nscontact'),dict):
        value['nscontact']={key:ctx['nscontact'].get(key) for key in
            ('version','context_hash','generation_id','block_ids','view_id','complete','selection_mode')}
    return value

def alert(db, key, text):
    db.execute('INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s) ON CONFLICT DO NOTHING', (key,text))

def current(db, row):
    return db.execute("""SELECT 1 FROM contacts c
      JOIN conversation_messages m ON m.owner_tg_user_id=c.owner_tg_user_id AND m.peer_tg_user_id=c.peer_tg_user_id
      WHERE c.owner_tg_user_id=%s AND c.peer_tg_user_id=%s AND c.history_enabled AND c.policy='draft_only'
      AND m.tg_message_id=%s AND m.direction='incoming'
      AND NOT EXISTS(SELECT 1 FROM conversation_messages n WHERE n.owner_tg_user_id=c.owner_tg_user_id
        AND n.peer_tg_user_id=c.peer_tg_user_id AND n.tg_message_id>m.tg_message_id)""",
      (row['owner_tg_user_id'],row['peer_tg_user_id'],row['trigger_tg_message_id'])).fetchone() is not None

def maintenance(db):
    # Dispatched independent calls are never requeued as an ordinary crash.
    reply_queue.maintenance(db)
    uncertain_guard=""" AND NOT EXISTS(SELECT 1 FROM public.nscontact_jobs nj
      WHERE nj.source_candidate_id=reply_candidates.id
        AND nj.state IN ('dispatched','unknown_outcome'))""" if reply_queue.installed(db) else ''
    # Crash recovery invalidates the old worker's token before making work available.
    expired=db.execute("""UPDATE reply_candidates SET state='pending',lease_token=NULL,lease_until=NULL,
      retry_after=now(),error_type='generation_interrupted',updated_at=now()
      WHERE state='generating' AND (lease_until IS NULL OR lease_until<now())"""+uncertain_guard+" RETURNING id").fetchall()
    for r in expired: alert(db,'draft-interrupted-'+str(r['id']), 'Прервана генерация задания '+str(r['id'])+'; запланирован повтор.')
    # A model-result transaction may still hold its candidate row. It already
    # has its own current-source publication fence; do not make every other
    # contact wait for that transaction just to mark this row stale.
    db.execute("""WITH obsolete AS (
      SELECT c.id FROM reply_candidates c
      WHERE c.state IN ('pending','generating') AND (
       NOT EXISTS(SELECT 1 FROM contacts ct WHERE ct.owner_tg_user_id=c.owner_tg_user_id
        AND ct.peer_tg_user_id=c.peer_tg_user_id AND ct.policy='draft_only' AND ct.history_enabled)
       OR EXISTS(SELECT 1 FROM conversation_messages n WHERE n.owner_tg_user_id=c.owner_tg_user_id
        AND n.peer_tg_user_id=c.peer_tg_user_id AND n.tg_message_id>c.trigger_tg_message_id))
      ORDER BY c.id FOR UPDATE OF c SKIP LOCKED)
      UPDATE reply_candidates c SET state='stale',wait_reason='superseded_or_disabled',
        lease_token=NULL,lease_until=NULL,updated_at=now()
      FROM obsolete o WHERE c.id=o.id""")
    stopped=db.execute("""UPDATE reply_candidates SET state='failed',error_type=CASE WHEN attempts>=5
      THEN 'generation_retries_exhausted' ELSE 'reply_deadline_expired' END,updated_at=now()
      WHERE state='pending' AND (attempts>=5 OR created_at<now()-interval '24 hours') RETURNING id,error_type""").fetchall()
    for r in stopped: alert(db,'draft-stopped-'+str(r['id']), 'Задание '+str(r['id'])+' остановлено: '+r['error_type'])

def media_readiness(db,row):
    """All unanswered media, not only the last item or its caption, must be usable."""
    items=db.execute("""SELECT m.id,m.media_type,t.transcript,j.state,j.last_error_type,a.status AS material_status,a.has_text AS material_has_text,a.material_chars,
      (public.hermes_ext_material_binary_excluded(m.id,a.version,a.source_sha256)
       OR public.hermes_ext_material_element_excluded(m.id,a.version,a.source_sha256)
       OR public.hermes_ext_nested_stt_excluded(m.id,a.version,a.source_sha256)) AS material_policy_excluded,
      EXISTS(SELECT FROM public.hermes_ext_nested_stt_members n WHERE n.message_id=m.id
       AND n.parent_sha256=a.source_sha256 AND n.state NOT IN ('done','excluded','no_audio')
       AND (n.source_version=a.version OR EXISTS(SELECT FROM public.hermes_ext_material_description_jobs d
         WHERE d.message_id=m.id AND d.source_version=n.source_version AND d.output_version=a.version))) AS nested_stt_pending,
      CASE WHEN j.state='skipped_no_audio' THEN public.hermes_ext_stt_no_audio_outcome(m.id) END AS verified_no_audio,
      CASE WHEN j.message_id IS NULL AND m.media_type IN ('voice','audio','video','video_note')
           THEN public.hermes_ext_stt_empty_excluded(m.id) ELSE false END AS stt_empty_excluded
      FROM conversation_messages m LEFT JOIN message_transcripts t ON t.message_id=m.id
      LEFT JOIN stt_jobs j ON j.message_id=m.id
      LEFT JOIN LATERAL (SELECT version,source_sha256,status,length(trim(text_content))>0 AS has_text,length(text_content) AS material_chars FROM public.hermes_ext_contact_materials
       WHERE message_id=m.id AND kind=m.media_type ORDER BY version DESC LIMIT 1) a ON true
      WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND m.tg_message_id<=%s
      AND m.tg_message_id>COALESCE((SELECT max(o.tg_message_id) FROM conversation_messages o
       WHERE o.owner_tg_user_id=m.owner_tg_user_id AND o.peer_tg_user_id=m.peer_tg_user_id
        AND o.direction='outgoing' AND o.tg_message_id<=%s),0)
      AND m.media_type IS NOT NULL ORDER BY m.tg_message_id""",
      (row['owner_tg_user_id'],row['peer_tg_user_id'],row['trigger_tg_message_id'],row['trigger_tg_message_id'])).fetchall()
    for item in items:
        if item['media_type'] in ('sticker','custom_emoji'): continue
        if item['media_type'] in ('voice','audio','video','video_note'):
            if item['transcript'] and item['transcript'].strip(): continue
            if (item['media_type'] in ('video','video_note') and item['state']=='skipped_no_audio'
                and item['last_error_type']=='no_audio_stream'): continue
            if item['verified_no_audio'] is not None: continue
            if item.get('stt_empty_excluded',False): continue
            if item['state'] in ('failed','deferred_large'): return 'stt_failed'
            return 'waiting_stt'
        if item.get('nested_stt_pending',False): return 'waiting_stt'
        if item.get('material_policy_excluded',item.get('material_binary_excluded',False)): continue
        if item['material_status']=='complete' and item['material_has_text']:
            if item['material_chars']>MATERIAL_CONTEXT_CHARS and not reply_queue.enabled(): return 'waiting_material_context'
            continue
        return 'waiting_media_extraction'
    return None

def source_revision(db, row):
    """Hold the source-version row through the short selection or save transaction."""
    identity=(row['owner_tg_user_id'],row['peer_tg_user_id'])
    found=db.execute("""SELECT revision FROM dialog_source_versions
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR SHARE""",identity).fetchone()
    return found['revision'] if found else None

def next_candidate(db):
    maintenance(db)
    if reply_queue.replies_paused():
        # A pause must never become an implicit Hermes CLI/session fallback.
        return None
    rows=db.execute("""SELECT c.*,ct.display_name,ct.auto_send_enabled,m.sent_at,m.body FROM reply_candidates c
      JOIN contacts ct ON ct.owner_tg_user_id=c.owner_tg_user_id AND ct.peer_tg_user_id=c.peer_tg_user_id
      JOIN conversation_messages m ON m.owner_tg_user_id=c.owner_tg_user_id
        AND m.peer_tg_user_id=c.peer_tg_user_id AND m.tg_message_id=c.trigger_tg_message_id
      WHERE c.state='pending' AND c.created_at<now()-interval '20 seconds'
      AND (c.retry_after IS NULL OR c.retry_after<=now())
      ORDER BY c.created_at LIMIT 10 FOR UPDATE OF c SKIP LOCKED""").fetchall()
    for r in rows:
        if reply_queue.enabled() and r['attempts']>=reply_queue.retry_limit():
            db.execute("UPDATE reply_candidates SET state='failed',error_type='generation_retries_exhausted',updated_at=now() WHERE id=%s",(r['id'],))
            continue
        if reply_queue.uncertain_contact(db,r['owner_tg_user_id'],r['peer_tg_user_id']):
            db.execute("UPDATE reply_candidates SET wait_reason='model_outcome_unresolved',retry_after=now()+interval '30 seconds',updated_at=now() WHERE id=%s",(r['id'],))
            continue
        if not current(db,r):
            db.execute("UPDATE reply_candidates SET state='stale',updated_at=now() WHERE id=%s",(r['id'],)); continue
        revision=source_revision(db,r)
        reason='source_revision_missing' if revision is None else media_readiness(db,r)
        ctx=None
        if not reason:
            permit_partial=(r['auto_send_enabled'] is False and allow_incomplete_context())
            ctx=context(db,r['owner_tg_user_id'],r['peer_tg_user_id'],r['trigger_tg_message_id'],
                        allow_partial=permit_partial)
            if ctx['status'] in ('needs_compaction','partial'):
                db.execute("""INSERT INTO memory_requests(owner_tg_user_id,peer_tg_user_id) VALUES(%s,%s)
                 ON CONFLICT DO NOTHING""",(r['owner_tg_user_id'],r['peer_tg_user_id']))
            if ctx['status']=='needs_compaction':
                reason='waiting_compaction'
            elif not any(m['id']==r['trigger_tg_message_id'] and (m.get('text') or m.get('transcript') or (m.get('material') or {}).get('text')) for m in ctx['messages']):
                if any(m['id']==r['trigger_tg_message_id'] and m.get('media_no_audio')
                       for m in ctx['messages']):
                    # Verified no-speech media with no caption provides nothing
                    # to answer. Finish the candidate without a model or delivery.
                    db.execute("""UPDATE reply_candidates SET state='stale',wait_reason='trigger_no_audio',
                      retry_after=NULL,lease_token=NULL,lease_until=NULL,updated_at=now()
                      WHERE id=%s""",(r['id'],))
                    continue
                reason='trigger_content_missing'
        if reason:
            db.execute("UPDATE reply_candidates SET wait_reason=%s,retry_after=now()+interval '30 seconds',updated_at=now() WHERE id=%s",(reason,r['id']))
            detail=('длинное вложение требует полного чтения управляющим перед подготовкой ответа'
                    if reason=='waiting_material_context' else reason)
            alert(db,'draft-wait-'+str(r['id'])+'-'+reason,'Задание '+str(r['id'])+' ожидает данные: '+detail)
            continue
        token=uuid.uuid4().hex+':'+str(revision)
        db.execute("""UPDATE reply_candidates SET state='generating',attempts=attempts+1,lease_token=%s,
          lease_until=now()+interval '5 minutes',wait_reason=NULL,error_type=NULL,
          context_status=%s,context_metadata=%s::jsonb,updated_at=now() WHERE id=%s""",
          (token,ctx['status'],json.dumps(context_metadata(ctx)),r['id']))
        r['context']=ctx; r['lease_token']=token
        r['attempts']=r['attempts']+1
        r['context_status']=ctx['status']; r['context_metadata']=context_metadata(ctx)
        if reply_queue.enabled():
            model_job=reply_queue.prepare(db,r)
            r['model_job']=model_job
            r['context_metadata']['nscontact_reply']={key:model_job[key] for key in ('job_id','job_lease','request_hash')}
            db.execute("UPDATE reply_candidates SET context_metadata=%s::jsonb WHERE id=%s",
                (json.dumps(r['context_metadata']),r['id']))
        return r
    return None

def finish(db, candidate_id, token, body=None):
    row=db.execute("SELECT * FROM reply_candidates WHERE id=%s AND lease_until>now() FOR UPDATE",(candidate_id,)).fetchone()
    if not row or row['state']!='generating' or not token or row['lease_token']!=token:
        return 'lease_lost'
    revision=source_revision(db,row)
    if not current(db,row):
        reply_queue.finish_job_for_candidate(db,row,published=False,reason='reply_superseded')
        db.execute("UPDATE reply_candidates SET state='stale',lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=%s",(candidate_id,))
        return 'stale'
    # Revoking the permanent fallback permission or enabling automatic delivery while
    # generation is in flight cannot silently turn this into a normal draft.
    if row.get('context_status')=='partial':
        contact=db.execute("""SELECT auto_send_enabled FROM contacts
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR SHARE""",
            (row['owner_tg_user_id'],row['peer_tg_user_id'])).fetchone()
        if (not contact or contact['auto_send_enabled'] is not False
                or not allow_incomplete_context()):
            reply_queue.finish_job_for_candidate(db,row,published=False,reason='partial_context_permission_changed')
            db.execute("""UPDATE reply_candidates SET state='pending',error_type=NULL,
                attempts=greatest(0,attempts-1),wait_reason='partial_context_permission_changed',
                lease_token=NULL,lease_until=NULL,retry_after=now(),updated_at=now() WHERE id=%s""",
                (candidate_id,))
            return 'partial_context_permission_changed'
    is_independent=isinstance((row.get('context_metadata') or {}).get('nscontact_reply'),dict)
    if is_independent:
        try:
            same_source=reply_queue.request_still_current(db,row)
        except (ValueError,PermissionError,PolicyDenied,StoreError):
            same_source=False
    else:
        same_source=revision is not None and token.rsplit(':',1)[-1]==str(revision)
    if not same_source:
        reply_queue.finish_job_for_candidate(db,row,published=False,reason='reply_context_changed')
        db.execute("""UPDATE reply_candidates SET state='pending',error_type=NULL,
          attempts=greatest(0,attempts-1),wait_reason='source_changed_during_generation',lease_token=NULL,
          lease_until=NULL,retry_after=now(),updated_at=now() WHERE id=%s""",(candidate_id,))
        return 'source_changed'
    if body is None:
        reply_queue.finish_job_for_candidate(db,row,published=False,reason='reply_failed')
        maximum=reply_queue.retry_limit() if is_independent else 5
        state='failed' if row['attempts']>=maximum else 'pending'
        db.execute("""UPDATE reply_candidates SET state=%s,error_type='generation_failed',lease_token=NULL,
          lease_until=NULL,retry_after=now()+interval '60 seconds',updated_at=now() WHERE id=%s""",(state,candidate_id))
        alert(db,'draft-error-'+str(candidate_id)+'-'+str(row['attempts']),
              'Ошибка генерации задания '+str(candidate_id)+'; попытка '+str(row['attempts'])+'. Статус: '+state)
        return state
    if not isinstance(body,str) or not 1<=len(body.strip())<=3000: raise ValueError('invalid_draft_body')
    if is_independent:
        reply_queue.assert_publishable_result(db,row,body)
    db.execute('INSERT INTO reply_drafts(candidate_id,body) VALUES(%s,%s) ON CONFLICT(candidate_id) DO NOTHING',(candidate_id,body))
    db.execute("UPDATE reply_candidates SET state='drafted',lease_token=NULL,lease_until=NULL,updated_at=now() WHERE id=%s",(candidate_id,))
    reply_queue.finish_job_for_candidate(db,row,published=True)
    return 'saved'

