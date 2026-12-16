"""Reclassify proved, retained descriptions; never invoke or requeue a model call.

The caller authorizes and locks the current message and verifies its immutable
original. Each modified result is retained losslessly in an append-only ledger.
Partial document cursors remain unchanged: source_complete is not source_done.
"""
from material_description_contract import (ContractError,COMPLETION_POLICY,MODEL,
    REASONING,PIPELINE,validate_result,canonical)

TABLE='hermes_ext_material_description_repairs'
READER_TABLE='hermes_ext_material_description_reader_repairs'
READER_EVENTS='hermes_ext_material_description_reader_repair_events'
READER_REVISION='reader-residual-containers-v4-20261119'
READER_ERRORS=('known_format_requires_adapter','svg_active_content_requires_adapter','unidentified_binary_format','unsupported_format','rar_reader_not_installed','archive_members_incomplete',
    'office_object_requires_visual_adapter','embedded_visual_adapter_required',
    'pdf_inline_image_unreadable','parser_error','source_changed','archive_expansion_limit')


def candidates(db,limit=100,after=0):
    if type(limit) is not int or not 1<=limit<=200 or type(after) is not int or after<0:
        raise ContractError('invalid_repair_window')
    rows=db.execute('''SELECT m.owner_tg_user_id,m.peer_tg_user_id,j.message_id,
      j.source_version,j.source_sha256,
      CASE WHEN j.error_type='description_partial' THEN 'partial'
           WHEN j.error_type IN ('invalid_description_schema','unknown_or_empty_coverage','empty_or_invalid_description') THEN 'technical_fields'
           ELSE 'reader' END,
      (SELECT p.claim_token::text FROM public.hermes_ext_material_description_parts p
       WHERE p.message_id=j.message_id AND p.source_version=j.source_version
         AND p.stage=j.stage AND p.part_index=j.next_part AND p.state='invalid') FROM public.hermes_ext_material_description_jobs j
      JOIN public.hermes_ext_contact_materials a ON a.message_id=j.message_id AND a.version=j.source_version
      JOIN public.conversation_messages m ON m.id=j.message_id
      JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
      WHERE j.state='blocked' AND j.error_type=ANY(%s) AND j.message_id>%s
        AND c.history_enabled AND c.policy='draft_only' AND a.kind=m.media_type
        AND (a.method='original:retained' OR EXISTS(SELECT FROM public.hermes_ext_material_description_backfill_scopes b
          WHERE b.owner_tg_user_id=m.owner_tg_user_id AND b.peer_tg_user_id=m.peer_tg_user_id))
        AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)
      ORDER BY j.message_id LIMIT %s''',(['description_partial','invalid_description_schema','unknown_or_empty_coverage','empty_or_invalid_description',*READER_ERRORS],after,limit)).fetchall()
    items=[dict(zip(('owner','peer','message_id','version','source_sha256','repair_kind','claim_token'),r)) for r in rows]
    return dict(status='ok',items=items,next_after=items[-1]['message_id'] if items else after)


def repair_partial(db,row):
    from psycopg.types.json import Jsonb
    from material_description_store import maintenance_open,allowed_description
    if not maintenance_open(db):return {'status':'draining','model_calls':0}
    if not allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    key=(row['message_id'],row['version'])
    job=db.execute('''SELECT source_sha256,pipeline,model,reasoning,state,error_type,
      source_complete,stage,cursor,next_part,reduce_cursor,stage_done
      FROM public.hermes_ext_material_description_jobs WHERE message_id=%s AND source_version=%s FOR UPDATE''',key).fetchone()
    if not job or job[:4]!=(row['source_sha256'],PIPELINE,MODEL,REASONING):
        raise ContractError('repair_source_or_route_changed')
    prior=db.execute('SELECT count(*) FROM public.'+TABLE+' WHERE message_id=%s AND source_version=%s AND policy=%s',(*key,COMPLETION_POLICY)).fetchone()[0]
    if job[4]!='blocked' or job[5]!='description_partial':
        return dict(status='already_repaired' if prior else 'not_eligible',parts_reused=0,model_calls=0)
    if not job[6]:raise ContractError('repair_source_incomplete')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    parts=db.execute('''SELECT claim_token,state,result,coverage,source_complete,allow_metadata_only
      FROM public.hermes_ext_material_description_parts WHERE message_id=%s AND source_version=%s
      ORDER BY stage,part_index FOR UPDATE''',key).fetchall()
    if not parts or any(p[1]!='done' for p in parts):raise ContractError('repair_unresolved_parts')
    changed=[]
    for token,state,original,coverage,complete,metadata in parts:
        if not complete or not isinstance(original,dict) or original.get('source_complete') is not True:
            raise ContractError('repair_unverified_source')
        if original.get('complete') is True:continue
        if original.get('complete') is not False:raise ContractError('repair_invalid_stored_result')
        required={'description','uncertainties','complete','coverage','scope'}
        if not required<=set(original):raise ContractError('repair_invalid_stored_result')
        result=validate_result({k:original[k] for k in required},locators=coverage,
            extraction_done=True,pending_visual=0,incomplete=False,allow_metadata_only=metadata)
        if not result['complete']:raise ContractError('repair_not_complete')
        saved=db.execute('SELECT original_result,repaired_result,source_sha256 FROM public.'+TABLE+' WHERE claim_token=%s AND policy=%s',(token,COMPLETION_POLICY)).fetchone()
        if saved and (canonical(saved[0])!=canonical(original) or canonical(saved[1])!=canonical(result) or saved[2]!=row['source_sha256']):
            raise ContractError('repair_receipt_conflict')
        changed.append((token,original,result,saved))
    if not changed:raise ContractError('repair_no_partial_evidence')
    for token,original,result,saved in changed:
        if not saved:
            db.execute('''INSERT INTO public.hermes_ext_material_description_repairs
              (claim_token,policy,message_id,source_version,source_sha256,original_result,repaired_result,reason)
              VALUES(%s,%s,%s,%s,%s,%s,%s,'recognized_content_limitations')''',
              (token,COMPLETION_POLICY,*key,row['source_sha256'],Jsonb(original),Jsonb(result)))
        db.execute('UPDATE public.hermes_ext_material_description_parts SET result=%s,updated_at=now() WHERE claim_token=%s',(Jsonb(result),token))
    # The next normal worker pass publishes, merges or continues at the stored
    # cursor; a non-final document part is never mistaken for its whole source.
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s",key)
    return dict(status='repaired',parts_reused=len(changed),model_calls=0,
        next_step='publish_or_merge' if job[11] else 'continue_source',completion_policy=COMPLETION_POLICY)


def repair_technical(db,row,receipt):
    """Recover a retained *completed* reply using persisted supplied-fragment proof.

    The immutable provider outcome remains invalid in the recovery ledger. This
    separate, append-only policy decision records why content is now usable.
    No slot or attempt is retried, released, or reclassified here.
    """
    import uuid
    from psycopg.types.json import Jsonb
    from material_description_outcomes import identity,digest,safe_payload,terminal_core,OutcomeJournalError
    from material_description_store import maintenance_open,allowed_description
    if not maintenance_open(db):return dict(status='draining',model_calls=0)
    if not allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    try:
        ident=receipt['identity'];expected=identity(row,ident)
        if ident!=expected or receipt.get('format')!=1:raise ValueError()
        payload=safe_payload(receipt['retained_terminal'])
        if (receipt.get('terminal_sha256')!=digest(payload) or
            receipt.get('terminal_core_sha256')!=digest(terminal_core(payload)) or
            receipt.get('outcome')!='result' or payload.get('outcome')!='result' or
            payload.get('model')!=MODEL or payload.get('reasoning')!=REASONING):raise ValueError()
        token=uuid.UUID(ident['claim_token'])
    except (KeyError,ValueError,TypeError,OutcomeJournalError):
        raise ContractError('repair_receipt_not_verified') from None
    key=(row['message_id'],row['version'])
    job=db.execute('''SELECT source_sha256,pipeline,model,reasoning,state,error_type,
      source_complete,stage,next_part FROM public.hermes_ext_material_description_jobs
      WHERE message_id=%s AND source_version=%s FOR UPDATE''',key).fetchone()
    if not job or job[:4]!=(row['source_sha256'],PIPELINE,MODEL,REASONING):
        raise ContractError('repair_source_or_route_changed')
    saved=db.execute('SELECT original_result,repaired_result,source_sha256 FROM public.'+TABLE+
        ' WHERE claim_token=%s AND policy=%s',(token,COMPLETION_POLICY)).fetchone()
    if saved:
        if saved[2]!=row['source_sha256'] or canonical(saved[0])!=canonical(receipt):
            raise ContractError('repair_receipt_conflict')
        return dict(status='already_repaired',parts_reused=0,model_calls=0)
    if job[4]!='blocked' or job[5] not in ('invalid_description_schema','unknown_or_empty_coverage','empty_or_invalid_description'):
        return dict(status='not_eligible',parts_reused=0,model_calls=0)
    if not job[6]:raise ContractError('repair_source_incomplete')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    parts=db.execute('''SELECT claim_token,stage,part_index,request_id,input_sha256,state,error_type,
      next_cursor,coverage,source_done,source_complete,allow_metadata_only
      FROM public.hermes_ext_material_description_parts WHERE message_id=%s AND source_version=%s
      ORDER BY stage,part_index FOR UPDATE''',key).fetchall()
    part=next((p for p in parts if p[0]==token),None)
    if (not part or part[1:5]!=(ident['stage'],ident['part_index'],ident['request_id'],ident['input_sha256']) or
        part[1:3]!=job[7:9] or part[5]!='invalid' or part[6]!=job[5]):
        raise ContractError('repair_attempt_changed')
    if any(p[5]!='done' for p in parts if p[0]!=token):raise ContractError('repair_unresolved_parts')
    if not part[10]:raise ContractError('repair_unverified_source')
    raw=payload.get('result')
    if job[5]=='empty_or_invalid_description':
        from material_description_contract import REQUESTED_DESCRIPTION_CHARS,MAX_DESCRIPTION_CHARS
        text=raw.get('description') if isinstance(raw,dict) else None
        if not isinstance(text,str) or not REQUESTED_DESCRIPTION_CHARS<len(text)<=MAX_DESCRIPTION_CHARS:
            raise ContractError('repair_not_length_only_rejection')
    # Scope may be absent; an empty model coverage list may be replaced by the
    # broker's exact supplied-fragment list. No malformed semantic field is fixed.
    if job[5]=='unknown_or_empty_coverage' and (not isinstance(raw,dict) or raw.get('coverage')!=[]):
        raise ContractError('repair_coverage_not_empty')
    result=validate_result(raw,locators=part[8],extraction_done=True,pending_visual=0,
        incomplete=False,allow_metadata_only=part[11])
    db.execute('''INSERT INTO public.hermes_ext_material_description_repairs
      (claim_token,policy,message_id,source_version,source_sha256,original_result,repaired_result,reason)
      VALUES(%s,%s,%s,%s,%s,%s,%s,'technical_fields_from_source')''',
      (token,COMPLETION_POLICY,*key,row['source_sha256'],Jsonb(receipt),Jsonb(result)))
    db.execute("UPDATE public.hermes_ext_material_description_parts SET state='done',result=%s,error_type=NULL,updated_at=now() WHERE claim_token=%s",(Jsonb(result),token))
    cursor=part[7]
    db.execute('''UPDATE public.hermes_ext_material_description_jobs SET
      cursor=CASE WHEN stage=0 THEN %s ELSE cursor END,
      reduce_cursor=CASE WHEN stage>0 THEN %s ELSE reduce_cursor END,
      next_part=next_part+1,stage_done=%s,source_complete=source_complete AND %s,
      state='pending',error_type=NULL,updated_at=now()
      WHERE message_id=%s AND source_version=%s''',
      (Jsonb(cursor),cursor if part[1]>0 else 0,part[9],part[10],*key))
    return dict(status='repaired',parts_reused=1,model_calls=0,
        next_step='publish_or_merge' if part[9] else 'continue_source',completion_policy=COMPLETION_POLICY)


def reader_position(job):
    """Versioned recovery identity; unchanged position/cause cannot loop."""
    import hashlib
    fields=('source_sha256','pipeline','model','reasoning','error_type','stage',
            'cursor','next_part','reduce_cursor','stage_done','source_complete')
    return hashlib.sha256(canonical({k:job[k] for k in fields}).encode()).hexdigest()


def reader_snapshot(db,row):
    """Lock/check the exact reader cursor; unresolved inference is never eligible."""
    from material_description_store import maintenance_open,allowed_description
    if not maintenance_open(db):return dict(status='draining',model_calls=0)
    if not allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    key=(row['message_id'],row['version'])
    values=db.execute('''SELECT source_sha256,pipeline,model,reasoning,state,error_type,
      stage,cursor,next_part,reduce_cursor,stage_done,source_complete FROM
      public.hermes_ext_material_description_jobs WHERE message_id=%s AND source_version=%s FOR UPDATE''',key).fetchone()
    if not values or values[:4]!=(row['source_sha256'],PIPELINE,MODEL,REASONING):
        raise ContractError('repair_source_or_route_changed')
    job=dict(zip(('source_sha256','pipeline','model','reasoning','state','error_type',
        'stage','cursor','next_part','reduce_cursor','stage_done','source_complete'),values))
    prior=db.execute('SELECT source_sha256 FROM public.'+READER_TABLE+
        ' WHERE message_id=%s AND source_version=%s AND policy=%s',(*key,COMPLETION_POLICY)).fetchone()
    if prior and prior[0]!=row['source_sha256']:raise ContractError('reader_repair_history_source_changed')
    events=db.execute('SELECT reader_revision,position_sha256,source_sha256 FROM public.'+READER_EVENTS+
        ' WHERE message_id=%s AND source_version=%s',key).fetchall()
    if any(e[2]!=row['source_sha256'] for e in events):raise ContractError('reader_repair_history_source_changed')
    if job['state']!='blocked' or job['error_type'] not in READER_ERRORS:
        return dict(status='already_repaired' if prior or events else 'not_eligible',model_calls=0)
    position=reader_position(job)
    if any(e[:2]==(READER_REVISION,position) for e in events):
        raise ContractError('reader_repair_already_attempted')
    if job['stage']!=0 or job['stage_done'] or not job['source_complete']:
        raise ContractError('reader_repair_progress_not_supported')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    parts=db.execute('''SELECT stage,part_index,state,result FROM public.hermes_ext_material_description_parts
      WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index FOR UPDATE''',key).fetchall()
    if len(parts)!=job['next_part'] or any(p[0]!=0 or p[1]!=i or p[2]!='done' or not p[3].get('complete') for i,p in enumerate(parts)):
        raise ContractError('repair_unresolved_parts')
    if db.execute('''SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots s
      JOIN public.hermes_ext_material_description_parts p ON p.claim_token=s.claim_token
      WHERE p.message_id=%s AND p.source_version=%s)''',key).fetchone()[0]:
        raise ContractError('repair_active_slot')
    return dict(status='reader_probe',job=job)


def repair_reader(db,row,snapshot,page):
    from psycopg.types.json import Jsonb
    from material_description_contract import HEX
    import hashlib
    current=reader_snapshot(db,row)
    if current['status']!='reader_probe':return current
    if canonical(current['job'])!=canonical(snapshot):raise ContractError('reader_repair_progress_changed')
    if (not isinstance(page,dict) or page.get('stage')!='describe' or page.get('source_complete') is not True or
        type(page.get('done')) is not bool or not isinstance(page.get('parts'),list) or not page['parts'] or
        not isinstance(page.get('input_sha256'),str) or not HEX.fullmatch(page['input_sha256'])):
        raise ContractError('reader_repair_probe_incomplete')
    if hashlib.sha256(canonical({k:v for k,v in page.items() if k!='input_sha256'}).encode()).hexdigest()!=page['input_sha256']:
        raise ContractError('reader_repair_probe_hash_changed')
    # Validate server locators without inventing a model description. This
    # certifies only this bounded page, never all unprocessed document pages.
    coverage=page.get('coverage')
    if not isinstance(coverage,list) or not coverage or any(not isinstance(x,str) or not x for x in coverage) or len(set(coverage))!=len(coverage):
        raise ContractError('reader_repair_probe_incomplete')
    proof={k:page[k] for k in ('coverage','input_sha256','next_cursor','done','source_complete','stage')}
    key=(row['message_id'],row['version'])
    db.execute('''INSERT INTO public.hermes_ext_material_description_reader_repairs
      (message_id,source_version,policy,source_sha256,original_job,reader_proof)
      VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(message_id,source_version,policy) DO NOTHING''',(*key,COMPLETION_POLICY,row['source_sha256'],Jsonb(snapshot),Jsonb(proof)))
    db.execute('''INSERT INTO public.hermes_ext_material_description_reader_repair_events
      (message_id,source_version,reader_revision,position_sha256,source_sha256,original_job,reader_proof)
      VALUES(%s,%s,%s,%s,%s,%s,%s)''',(*key,READER_REVISION,reader_position(snapshot),row['source_sha256'],Jsonb(snapshot),Jsonb(proof)))
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s",key)
    return dict(status='reader_repaired',model_calls=0,parts_reused=snapshot['next_part'],
        next_step='continue_source',completion_policy=COMPLETION_POLICY,
        reader_revision=READER_REVISION,position_sha256=reader_position(snapshot))
