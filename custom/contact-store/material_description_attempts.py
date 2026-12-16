"""Separate immutable attempt identity, local closure and provider evidence.

The authenticated worker supplies proof of local completion only after its owned
thread and transport have stopped. A remote unknown is never relabelled failed.
"""
from __future__ import annotations
import hashlib
import json
import uuid
from material_description_contract import ContractError,canonical,MODEL,REASONING,PIPELINE

TABLES=('hermes_ext_description_attempts','hermes_ext_description_attempt_closures',
        'hermes_ext_description_attempt_receipts','hermes_ext_description_attempt_control')
COMMENTS=('hermes_ext:description-attempt-identities:v1','hermes_ext:description-local-closures:v1',
          'hermes_ext:description-late-receipts:v1','hermes_ext:description-attempt-control:v1')
FUNCTIONS=('public.hermes_ext_close_description_attempt(jsonb,text)',
           'public.hermes_ext_record_closed_description_receipt(jsonb,jsonb,text)')
CANARY_TOKEN=''
IDENTITY_KEYS=('owner','peer','message_id','version','source_sha256','claim_token','request_id','input_sha256','stage','part_index',
               'pipeline','expected_model','expected_reasoning')
FUNCTION_HASHES={'public.hermes_ext_close_description_attempt(jsonb,text)': '427d68e3dd817e5001b182c93edb740f8a70f12c91a81cbde4e5fb61932b0781', 'public.hermes_ext_record_closed_description_receipt(jsonb,jsonb,text)': '6b744b1f0e437d96c9535e2f3d9aeea79e3bb222b1182e8bcbbf9eef5e8ad145'}


def normalized_identity(request):
    from material_description_outcomes import identity,OutcomeJournalError
    try:
        value=identity(request,request)
        if any(request.get(k)!=value[k] for k in IDENTITY_KEYS if k in request):raise ValueError()
        return value
    except (ValueError,TypeError,KeyError,OutcomeJournalError):raise ContractError('invalid_attempt_identity') from None


def remember(db,row,claim):
    from psycopg.types.json import Jsonb
    value=normalized_identity(dict(row,**claim))
    db.execute('''INSERT INTO public.hermes_ext_description_attempts
      (claim_token,message_id,source_version,stage,part_index,identity)
      VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
      (uuid.UUID(value['claim_token']),value['message_id'],value['version'],value['stage'],value['part_index'],Jsonb(value)))
    actual=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',
                      (uuid.UUID(value['claim_token']),)).fetchone()
    if not actual or actual[0]!=value:raise ContractError('attempt_identity_changed')


def close(db,request,*,maintenance=False):
    from psycopg.types.json import Jsonb
    value=normalized_identity(request);reason=request.get('closure_reason')
    if reason not in (('reviewed_maintenance',) if maintenance else ('transport_closed','worker_restarted')):
        raise ContractError('invalid_execution_closure')
    return _sql_function(db,'SELECT public.hermes_ext_close_description_attempt(%s,%s)',(Jsonb(value),reason))


def _sql_function(db,query,parameters):
    from psycopg.errors import RaiseException
    try:return db.execute(query,parameters).fetchone()[0]
    except RaiseException as exc:
        reason=exc.diag.message_primary
        if reason in {'invalid_execution_closure','attempt_identity_changed','attempt_not_current_and_not_closed','attempt_not_unknown','invalid_attempt_outcome','invalid_provider_retry_after'}:
            raise ContractError(reason) from None
        raise


def closed_receipt(db,request):
    from psycopg.types.json import Jsonb
    from material_description_outcomes import safe_payload,OutcomeJournalError
    value=normalized_identity(request)
    try:
        payload=safe_payload({k:v for k,v in request.items() if k in
             ('outcome','model','reasoning','provider','result','error_type','http_status','retry_after')})
    except (ValueError,TypeError,OutcomeJournalError):raise ContractError('invalid_outcome_receipt') from None
    digest=hashlib.sha256(canonical(payload).encode()).hexdigest()
    return _sql_function(db,'SELECT public.hermes_ext_record_closed_description_receipt(%s,%s,%s)',
                         (Jsonb(value),Jsonb(payload),digest))


def control(db,*,lock=False):
    row=db.execute('''SELECT activation_sha256,mode,canary_message_id,canary_source_version,canary_stage,canary_part_index,
      dispatch_hold,hold_reason,pause_reason FROM public.hermes_ext_description_attempt_control WHERE singleton'''+(' FOR UPDATE' if lock else '')).fetchone()
    if row is None:raise ContractError('attempt_control_missing')
    return dict(zip(('activation_sha256','mode','canary_message_id','canary_source_version','canary_stage','canary_part_index',
                     'dispatch_hold','hold_reason','pause_reason'),row))


def refresh_canary(db):
    # A revoked/changed source or reader error cannot pin the global canary gate.
    db.execute('''UPDATE public.hermes_ext_description_attempt_control ac SET mode='paused',
       pause_reason='canary_source_or_job_unavailable',updated_at=now() WHERE singleton AND mode='canary'
       AND NOT EXISTS(SELECT FROM public.hermes_ext_material_description_jobs j
        JOIN public.hermes_ext_contact_materials a ON a.message_id=j.message_id AND a.version=j.source_version
        JOIN public.conversation_messages m ON m.id=a.message_id
        JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE (j.message_id,j.source_version,j.stage,j.next_part)=(ac.canary_message_id,ac.canary_source_version,ac.canary_stage,ac.canary_part_index)
          AND j.state='pending' AND c.history_enabled AND c.policy='draft_only' AND a.kind=m.media_type
          AND a.original_path IS NOT NULL AND a.source_sha256=j.source_sha256
          AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version))''')


def gate(db,row=None,*,stage=None,part_index=None):
    refresh_canary(db)
    c=control(db)
    if c['dispatch_hold']:return {'status':'provider_blocked','error_type':c['hold_reason'],'capacity':0}
    if c['mode']=='canary':
        allowed=row is None or (row['message_id'],row['version'],stage,part_index)==(
            c['canary_message_id'],c['canary_source_version'],c['canary_stage'],c['canary_part_index'])
        return {'status':'permitted' if allowed else 'provider_backoff','capacity':1 if allowed else 0,'retry_after':1}
    if c['mode']=='paused' and row is not None:
        previous=db.execute('''SELECT 1 FROM public.hermes_ext_description_attempt_closures WHERE
          message_id=%s AND source_version=%s AND stage=%s AND part_index=%s AND closure_reason='reviewed_maintenance' ''',
          (row['message_id'],row['version'],stage,part_index)).fetchone()
        if previous:return {'status':'provider_backoff','capacity':0,'retry_after':60}
    return {'status':'permitted','capacity':20}


def on_terminal(db,row,stage,part_index,outcome):
    # Same scheduler -> recovery -> attempt-control lock order as close().
    if outcome in ('rate_limited','provider_overloaded','not_submitted'):return
    mode='ready' if outcome=='result' else 'paused'
    db.execute('''UPDATE public.hermes_ext_description_attempt_control SET mode=%s,pause_reason=CASE WHEN %s='paused' THEN 'canary_terminal_error' ELSE NULL END,updated_at=now()
      WHERE singleton AND mode='canary' AND
      (canary_message_id,canary_source_version,canary_stage,canary_part_index)=(%s,%s,%s,%s)''',
      (mode,mode,row['message_id'],row['version'],stage,part_index))


def maintenance_snapshot(db):
    rows=db.execute('''SELECT s.slot,p.claim_token::text,m.owner_tg_user_id,m.peer_tg_user_id,p.message_id,
      p.source_version,j.source_sha256,p.stage,p.part_index,p.request_id,p.input_sha256
      FROM public.hermes_ext_material_description_slots s JOIN public.hermes_ext_material_description_parts p USING(claim_token)
      JOIN public.hermes_ext_material_description_jobs j USING(message_id,source_version)
      JOIN public.conversation_messages m ON m.id=p.message_id WHERE p.state='unknown' ORDER BY s.slot''').fetchall()
    return [dict(zip(('slot','claim_token','owner','peer','message_id','version','source_sha256','stage','part_index','request_id','input_sha256'),r)) for r in rows]


def reviewed_digest(items):
    return hashlib.sha256(json.dumps(items,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def maintenance_activate(db,reviewed_items,expected_sha):
    """Caller has stopped worker/broker/sync and holds all maintenance fences.

    This helper does not acquire those connection-owned locks again. The exact
    manifest is the owner's scoped approval, not an age-based inference.
    """
    if reviewed_digest(reviewed_items)!=expected_sha:raise ContractError('reviewed_manifest_hash_changed')
    fenced=db.execute('''SELECT EXISTS(SELECT FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
      WHERE l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock' AND l.classid=0 AND l.objsubid=1
        AND l.objid=ANY(%s::oid[]) AND a.usename='nsbridge' AND l.pid<>pg_backend_pid()
        AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
      GROUP BY l.pid HAVING count(DISTINCT l.objid)=3)''',([730303014,730303015,730303016],)).fetchone()[0]
    if not fenced:raise ContractError('maintenance_fences_required')
    c=control(db,lock=True)
    if c['activation_sha256'] is not None:
        if c['activation_sha256']!=expected_sha:raise ContractError('recovery_already_activated_with_other_scope')
        return dict(maintenance_status(db),status='already_activated',model_calls=0)
    actual=maintenance_snapshot(db)
    if actual!=reviewed_items:raise ContractError('unknown_manifest_changed')
    if db.execute("SELECT count(*) FROM public.hermes_ext_material_description_parts WHERE state='dispatched'").fetchone()[0]:
        raise ContractError('live_dispatched_attempts_prevent_maintenance')
    if not reviewed_items:raise ContractError('empty_reviewed_manifest')
    selected=next((r for r in reviewed_items if r['claim_token']==CANARY_TOKEN),None)
    if selected is None:raise ContractError('reviewed_canary_missing')
    results=[]
    for item in reviewed_items:results.append(close(db,dict(item,closure_reason='reviewed_maintenance'),maintenance=True))
    if not results[reviewed_items.index(selected)].get('retry_allowed'):
        raise ContractError('reviewed_canary_not_retryable')
    db.execute('''UPDATE public.hermes_ext_description_attempt_control SET activation_sha256=%s,mode='canary',pause_reason=NULL,
       canary_message_id=%s,canary_source_version=%s,canary_stage=%s,canary_part_index=%s,updated_at=now() WHERE singleton''',
       (expected_sha,selected['message_id'],selected['version'],selected['stage'],selected['part_index']))
    # A single canary starts the route; provider minimums remain in scheduler.
    db.execute('''UPDATE public.hermes_ext_description_recovery_control SET mode='open',failures=0,effective_limit=1,
      successes=0,probe_token=NULL,next_probe_at=now()+interval '60 seconds',generation=generation+1,updated_at=now() WHERE singleton''')
    return dict(maintenance_status(db),status='activated',closed=len(results),model_calls=0)


def maintenance_status(db):
    c=control(db)
    c['activated']=c['activation_sha256'] is not None
    c['attempt_identities']=db.execute('SELECT count(*) FROM public.hermes_ext_description_attempts').fetchone()[0]
    c['local_closures']=db.execute('SELECT count(*) FROM public.hermes_ext_description_attempt_closures').fetchone()[0]
    c['remote_unknown_history']=c['local_closures']
    c['late_receipts']=db.execute('SELECT count(*) FROM public.hermes_ext_description_attempt_receipts').fetchone()[0]
    return c


def status(db):
    c=control(db)
    return dict(control=c,
        closed_unknown_count=db.execute('SELECT count(*) FROM public.hermes_ext_description_attempt_closures').fetchone()[0],
        quarantined_jobs=db.execute("SELECT count(*) FROM public.hermes_ext_material_description_jobs WHERE state='blocked' AND error_type='unknown_retry_exhausted'").fetchone()[0],
        retry_pending=db.execute("SELECT count(*) FROM public.hermes_ext_material_description_jobs WHERE state='pending' AND error_type='unknown_retry_scheduled'").fetchone()[0],
        late_receipts=db.execute('SELECT count(*) FROM public.hermes_ext_description_attempt_receipts').fetchone()[0])


def maintenance_hold(db,reason='installer_recovery_required'):
    if reason!='installer_recovery_required':raise ContractError('invalid_maintenance_hold_reason')
    db.execute('UPDATE public.hermes_ext_description_attempt_control SET dispatch_hold=true,hold_reason=%s,updated_at=now() WHERE singleton',(reason,))
    return maintenance_status(db)


def maintenance_resume(db):
    c=control(db,lock=True)
    if c['dispatch_hold'] and c['hold_reason']!='installer_recovery_required':raise ContractError('different_dispatch_hold')
    db.execute('UPDATE public.hermes_ext_description_attempt_control SET dispatch_hold=false,hold_reason=NULL,updated_at=now() WHERE singleton')
    return maintenance_status(db)


def inspect_schema(db):
    relations=db.execute('''SELECT c.relname,c.relkind,r.rolname,c.relrowsecurity,obj_description(c.oid,'pg_class')
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_roles r ON r.oid=c.relowner
      WHERE n.nspname='public' AND c.relname=ANY(%s) ORDER BY c.relname''',(list(TABLES),)).fetchall()
    functions=[db.execute('SELECT to_regprocedure(%s)',(f,)).fetchone()[0] for f in FUNCTIONS]
    if not relations and not any(functions):return {'state':'before','migration_required':True}
    if len(relations)!=len(TABLES) or not all(functions):raise ContractError('attempt_schema_partial_or_changed')
    for name,kind,owner,rls,comment in relations:
        if kind!='r' or owner!='postgres' or rls!=(name!=TABLES[3]) or comment!=COMMENTS[TABLES.index(name)]:raise ContractError('attempt_schema_contract_changed')
        if db.execute("SELECT EXISTS(SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl,acldefault('r',c.relowner))) a WHERE c.oid=%s::regclass AND a.grantee=0)",('public.'+name,)).fetchone()[0]:
            raise ContractError('attempt_schema_public_permissions_changed')
        for role in ('nsbridge','hermes','hermes_ext_app'):
            expected=(True,role=='nsbridge' and name==TABLES[0],role=='nsbridge' and name==TABLES[3],False)
            actual=db.execute("SELECT has_table_privilege(%s,%s,'SELECT'),has_table_privilege(%s,%s,'INSERT'),has_table_privilege(%s,%s,'UPDATE'),has_table_privilege(%s,%s,'DELETE')",(role,'public.'+name)*4).fetchone()
            if tuple(actual)!=expected:raise ContractError('attempt_schema_permissions_changed')
    for f in FUNCTIONS:
        v=db.execute('''SELECT r.rolname,p.prosecdef,p.proconfig,p.prosrc FROM pg_proc p JOIN pg_roles r ON r.oid=p.proowner WHERE p.oid=%s::regprocedure''',(f,)).fetchone()
        if v[0:3]!=('postgres',True,['search_path=pg_catalog, public']):raise ContractError('attempt_function_contract_changed')
        if FUNCTION_HASHES and hashlib.sha256(v[3].encode()).hexdigest()!=FUNCTION_HASHES[f]:raise ContractError('attempt_function_body_changed')
        if db.execute("SELECT EXISTS(SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) a WHERE p.oid=%s::regprocedure AND a.grantee=0)",(f,)).fetchone()[0]:
            raise ContractError('attempt_function_public_permissions_changed')
        for role in ('nsbridge','hermes','hermes_ext_app'):
            if db.execute('SELECT has_function_privilege(%s,%s,%s)',(role,f,'EXECUTE')).fetchone()[0]!=(role=='nsbridge'):raise ContractError('attempt_function_permissions_changed')
    return {'state':'installed','migration_required':False,'role_permissions_checked':True}


def apply_schema(db,sql_text):
    if getattr(db,'autocommit',False):raise ContractError('attempt_migration_requires_transaction')
    before=inspect_schema(db)
    if before['state']=='installed':return dict(before,migration_count=0)
    db.execute(sql_text)
    return dict(inspect_schema(db),migration_count=1)
