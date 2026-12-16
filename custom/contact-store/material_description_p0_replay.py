"""One reviewed plain-HTTP replay per existing terminal HTTP400 fragment.
The reviewed cohort stays on Hermes; only its aggregate commitment is in code.
No alternate queue, no model calls here, and no copied description text.
"""
import math, uuid, hashlib
from material_description_contract import ContractError, MODEL, REASONING, PIPELINE, canonical, HEX
from material_description_outcomes import identity, digest, safe_payload, terminal_core, OutcomeJournalError

TABLE='hermes_ext_material_description_p0_replays'
NOT_SUBMITTED_TABLE='hermes_ext_description_p0_not_submitted'
POLICY='http400-plain-v2'
COHORT_SHA256=''
COHORT_COUNT=29

# One reviewed local non-submission. This is not a general not-submitted bypass:
# all values bind the immutable acknowledged receipt and original P0 allowance.
REVIEWED_NOT_SUBMITTED={}
NOT_SUBMITTED_PAYLOAD={'outcome':'not_submitted','error_type':'dispatch_not_started'}


def verified_not_submitted(receipt,cohort):
    try:
        ident=receipt['identity'];review=REVIEWED_NOT_SUBMITTED.get(ident['claim_token'])
        if (not review or receipt.get('format')!=1 or ident!=identity(ident,ident)
            or digest(receipt)!=review['receipt_sha256'] or digest(ident)!=review['identity_sha256']
            or receipt.get('outcome')!='not_submitted' or receipt.get('broker_status')!='not_submitted'
            or receipt.get('terminal_sha256')!=digest(NOT_SUBMITTED_PAYLOAD)
            or receipt.get('terminal_core_sha256')!=digest(NOT_SUBMITTED_PAYLOAD)
            or receipt.get('diagnostic')!={}):raise ValueError()
        if (not isinstance(cohort,list) or len(cohort)!=COHORT_COUNT
            or cohort!=sorted(set(cohort)) or any(not isinstance(v,str) or not HEX.fullmatch(v) for v in cohort)
            or hashlib.sha256(canonical(cohort).encode()).hexdigest()!=COHORT_SHA256
            or review['original_receipt_sha256'] not in cohort):raise ValueError()
        ack=receipt['acked_at']
        if type(ack) not in (int,float) or not math.isfinite(ack) or ack<=0:raise ValueError()
        return ident,dict(NOT_SUBMITTED_PAYLOAD)
    except (KeyError,ValueError,TypeError,AttributeError,OutcomeJournalError):
        raise ContractError('p0_http_not_submitted_receipt_not_verified') from None


def _matching_non_submission(db,row,job,event,part):
    if (not part or event['policy']!=POLICY or event['source_sha256']!=row['source_sha256']
        or (event['message_id'],event['source_version'],event['stage'],event['part_index'])!=(
            row['message_id'],row['version'],job['stage'],job['next_part'])
        or (part['state'],part['error_type'],part['result'])!=('rejected','provider_not_submitted',None)
        or (part['message_id'],part['source_version'],part['stage'],part['part_index'])!=(
            row['message_id'],row['version'],job['stage'],job['next_part'])):return False
    expected=dict(event['identity'],claim_token=part['claim_token'])
    if (part['request_id'],part['input_sha256'])!=(expected['request_id'],expected['input_sha256']):return False
    attempt=db.execute('SELECT identity FROM public.hermes_ext_description_attempts'
        ' WHERE claim_token=%s AND created_at>=%s',(uuid.UUID(part['claim_token']),event['repaired_at'])).fetchone()
    if not attempt or attempt[0]!=expected:return False
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots WHERE claim_token=%s)'
        ' OR EXISTS(SELECT FROM public.hermes_ext_description_attempt_closures WHERE claim_token=%s)'
        ' OR EXISTS(SELECT FROM public.hermes_ext_description_attempt_receipts WHERE claim_token=%s)',
        (uuid.UUID(part['claim_token']),)*3).fetchone()[0]:return False
    return True


def _reviewed_non_submission(db,row,job,event,part):
    if not part:return False
    review=REVIEWED_NOT_SUBMITTED.get(part['claim_token'])
    return bool(review and event['claim_token']==review['original_claim_token']
        and event['receipt_sha256']==review['original_receipt_sha256']
        and digest(dict(event['identity'],claim_token=part['claim_token']))==review['identity_sha256']
        and _matching_non_submission(db,row,job,event,part))


def non_submission_available(db):
    return db.execute("SELECT to_regclass('public."+NOT_SUBMITTED_TABLE+"') IS NOT NULL").fetchone()[0]


def _record_non_submission(db,event,part):
    expected=(event['claim_token'],digest(dict(event['identity'],claim_token=part['claim_token'])),digest(NOT_SUBMITTED_PAYLOAD))
    db.execute('INSERT INTO public.'+NOT_SUBMITTED_TABLE+
        ' (claim_token,original_p0_claim_token,identity_sha256,terminal_core_sha256) VALUES(%s,%s,%s,%s)'
        ' ON CONFLICT(claim_token) DO NOTHING',(uuid.UUID(part['claim_token']),uuid.UUID(expected[0]),*expected[1:]))
    stored=db.execute('SELECT original_p0_claim_token,identity_sha256,terminal_core_sha256 FROM public.'+NOT_SUBMITTED_TABLE+
        ' WHERE claim_token=%s',(uuid.UUID(part['claim_token']),)).fetchone()
    if not stored or (str(stored[0]),*stored[1:])!=expected:
        raise ContractError('p0_http_non_submission_proof_conflict')


def recorded_non_submission(db,row,job,event,part):
    if not non_submission_available(db) or not _matching_non_submission(db,row,job,event,part):return False
    proof=db.execute('SELECT original_p0_claim_token,identity_sha256,terminal_core_sha256 FROM public.'+NOT_SUBMITTED_TABLE+
        ' WHERE claim_token=%s',(uuid.UUID(part['claim_token']),)).fetchone()
    return bool(proof and (str(proof[0]),*proof[1:])==(event['claim_token'],
        digest(dict(event['identity'],claim_token=part['claim_token'])),digest(NOT_SUBMITTED_PAYLOAD)))


def _current_length_correction(db,row,job,part,request):
    """A verified correction owns its own budget and must not mint a P0 proof."""
    import material_description_length_policy as length
    if not length.available(db):return False
    entryrow=db.execute('SELECT to_jsonb(c) FROM public.'+length.TABLE+' c'
        ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s'
        ' AND correction_claim_token=%s',
        (row['message_id'],row['version'],request['stage'],request['part_index'],uuid.UUID(request['claim_token']))).fetchone()
    if not entryrow:return False
    entry=entryrow[0]
    if (entry['policy']!=length.POLICY or entry['state']!='issued' or entry['draft'] is None
        or entry['dispatched_token'] is not None or entry['source_sha256']!=row['source_sha256']
        or (job['stage'],job['next_part'])!=(request['stage'],request['part_index'])
        or (part['state'],part['error_type'],part['result'])!=('rejected','provider_not_submitted',None)
        or (part['claim_token'],part['request_id'],part['input_sha256'])!=(
            request['claim_token'],request['request_id'],request['input_sha256'])
        or entry['correction_input_sha256']!=part['input_sha256']):return False
    try:
        page=length.correction_page(entry['draft'],part)
        src=length.Source(row['owner'],row['peer'],row['message_id'],row['version'],row['source_sha256'],row['kind'])
        rid=length.request_identity(src,job['next_part'],dict(stage=job['stage'],cursor=job['cursor'],
            reduce_cursor=job['reduce_cursor'],correction=length.POLICY,
            original_claim_token=entry['original_claim_token']),entry['correction_input_sha256'],
            'describe' if job['stage']==0 else 'reduce')
        if page['input_sha256']!=part['input_sha256'] or rid!=part['request_id']:return False
        expected=identity(row,request)
    except (KeyError,ValueError,TypeError,ContractError,OutcomeJournalError):return False
    attempt=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',
        (uuid.UUID(request['claim_token']),)).fetchone()
    return bool(attempt and attempt[0]==expected)


def record_reconciled_non_submission(db,row,request,payload,response,*,previous_state,current):
    # Only this known worker outcome is emitted before provider invocation.
    # A missing HTTP record, timeout, or a merely expired claim is not proof.
    if (not current or previous_state!='claimed' or payload!=NOT_SUBMITTED_PAYLOAD
        or response.get('status')!='not_submitted' or not available(db)
        or not non_submission_available(db)):return False
    key=(row['message_id'],row['version'],request['stage'],request['part_index'])
    eventrow=db.execute('SELECT to_jsonb(r) FROM public.'+TABLE+' r'
        ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',key).fetchone()
    if not eventrow:return False
    jobrow=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j'
        ' WHERE message_id=%s AND source_version=%s',key[:2]).fetchone()
    partrow=db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p'
        ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',key).fetchone()
    if not jobrow or not partrow or partrow[0]['claim_token']!=request['claim_token']:
        raise ContractError('p0_http_non_submission_progress_changed')
    event,job,part=eventrow[0],jobrow[0],partrow[0]
    if _current_length_correction(db,row,job,part,request):return False
    if not _matching_non_submission(db,row,job,event,part):
        raise ContractError('p0_http_non_submission_identity_changed')
    _record_non_submission(db,event,part)
    return True

def resume_not_submitted(db,row,receipt,cohort,*,apply=False,expected_repair_sha256=None):
    ident,_=verified_not_submitted(receipt,cohort)
    if any(row[k]!=ident[k] for k in ('owner','peer','message_id','version','source_sha256')):
        raise ContractError('p0_http_source_changed')
    if not available(db):raise ContractError('p0_http_schema_required')
    review=REVIEWED_NOT_SUBMITTED[ident['claim_token']];key=(row['message_id'],row['version'])
    eventrow=db.execute('SELECT to_jsonb(r) FROM public.'+TABLE+' r WHERE claim_token=%s',
        (uuid.UUID(review['original_claim_token']),)).fetchone()
    jobrow=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j'
        ' WHERE message_id=%s AND source_version=%s FOR UPDATE',key).fetchone()
    if not eventrow or not jobrow:raise ContractError('p0_http_not_submitted_allowance_missing')
    event,job=eventrow[0],jobrow[0]
    if ((job['source_sha256'],job['pipeline'],job['model'],job['reasoning'],job['stage'],job['next_part'])!=(
        row['source_sha256'],PIPELINE,MODEL,REASONING,ident['stage'],ident['part_index'])
        or job['state'] not in ('pending','blocked')
        or (job['state']=='blocked' and job['error_type']!='diagnostic_replay_budget_exhausted')):
        raise ContractError('p0_http_not_submitted_job_changed')
    parts=[v[0] for v in db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p'
        ' WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index FOR UPDATE',key).fetchall()]
    part=next((p for p in parts if p['claim_token']==ident['claim_token']),None)
    if not _reviewed_non_submission(db,row,job,event,part):
        raise ContractError('p0_http_not_submitted_attempt_changed')
    untouched=[p for p in parts if p['claim_token']!=ident['claim_token']]
    if any(p['state']!='done' for p in untouched):raise ContractError('p0_http_unresolved_parts')
    db.execute('SELECT singleton FROM public.hermes_ext_material_description_scheduler WHERE singleton FOR UPDATE').fetchone()
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_parts WHERE state='unknown')").fetchone()[0]:
        raise ContractError('p0_http_unknown_attempts_present')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots s LEFT JOIN public.hermes_ext_material_description_parts p USING(claim_token) WHERE s.claim_token IS NOT NULL AND p.state IS DISTINCT FROM 'dispatched')").fetchone()[0]:
        raise ContractError('p0_http_unknown_slots_present')
    preserved_sha=digest(untouched)
    plan_sha=digest(dict(policy=POLICY,operation='resume_reviewed_not_submitted',receipt_sha256=digest(receipt),
        event_sha256=digest(event),job_sha256=digest(job),part_sha256=digest(part),preserved_parts_sha256=preserved_sha))
    report=dict(status='eligible',model_calls=0,replay_budget=1,message_id=ident['message_id'],
        preserved_parts_count=len(untouched),preserved_parts_sha256=preserved_sha,repair_sha256=plan_sha,
        repair_scope='reviewed_dispatch_not_started')
    if not non_submission_available(db):raise ContractError('p0_http_non_submission_schema_required')
    if job['state']=='pending' and recorded_non_submission(db,row,job,event,part):return dict(report,status='already_queued')
    if not apply:return report
    if expected_repair_sha256!=plan_sha:raise ContractError('p0_http_plan_changed')
    _record_non_submission(db,event,part)
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=NULL,retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s",key)
    return dict(report,status='queued')

def verified(receipt,cohort):
    try:
        if (not isinstance(cohort,list) or len(cohort)!=COHORT_COUNT
            or cohort!=sorted(set(cohort)) or any(not isinstance(v,str) or not HEX.fullmatch(v) for v in cohort)
            or hashlib.sha256(canonical(cohort).encode()).hexdigest()!=COHORT_SHA256
            or digest(receipt) not in cohort):raise ValueError()
        ident=receipt['identity']
        if receipt.get('format')!=1 or ident!=identity(ident,ident):raise ValueError()
        payload=safe_payload(receipt['retained_terminal']);d=payload.get('diagnostic',{})
        # Pinned legacy receipts predate both deadline and explicit local-close markers.
        # Absence is supported only for that exact historical shape; present false-like
        # values and a missing deadline on a modern receipt remain invalid.
        legacy_markers_absent=('deadline_exceeded' not in d
            and 'local_execution_finished' not in receipt)
        if (receipt.get('outcome')!='invalid' or payload.get('outcome')!='invalid'
            or payload.get('error_type')!='provider_terminal_response_invalid'
            or d.get('http_status')!=400 or d.get('phase')!='transport'
            or not (d.get('deadline_exceeded') is False or legacy_markers_absent)
            or receipt.get('terminal_sha256')!=digest(payload)
            or receipt.get('terminal_core_sha256')!=digest(terminal_core(payload))
            or receipt.get('broker_status') not in ('blocked','already_recorded')):raise ValueError()
        ack=receipt['acked_at']
        if type(ack) not in (int,float) or not math.isfinite(ack) or ack<=0:raise ValueError()
        # Some pinned legacy receipts predate explicit local-close recording.
        # Their terminal HTTP400 is definite; unknown/timeout receipts are excluded.
        closed=receipt.get('local_execution_finished')
        if closed is not None:
            at=closed['at']
            if (closed.get('reason')!='transport_closed' or type(at) not in (int,float)
                or not math.isfinite(at) or at<=0 or at>ack):raise ValueError()
        return ident,payload
    except (KeyError,ValueError,TypeError,AttributeError,OutcomeJournalError):
        raise ContractError('p0_http_receipt_not_verified') from None

def available(db):
    return db.execute("SELECT to_regclass('public."+TABLE+"') IS NOT NULL").fetchone()[0]

def guard_claim(db,row,job):
    """One paid replay; only an exact reviewed non-submission can reclaim once."""
    if not available(db):return None
    eventrow=db.execute('SELECT to_jsonb(r) FROM public.'+TABLE+' r'
      ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',
      (row['message_id'],row['version'],job['stage'],job['next_part'])).fetchone()
    if not eventrow:return None
    partrow=db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p'
      ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',
      (row['message_id'],row['version'],job['stage'],job['next_part'])).fetchone()
    if not partrow:return False
    event,part=eventrow[0],partrow[0]
    return part['claim_token']==event['claim_token'] or recorded_non_submission(db,row,job,event,part)

def repair(db,row,receipt,cohort,*,apply=False,expected_repair_sha256=None):
    import material_description_store as store
    from psycopg.types.json import Jsonb
    if not store.maintenance_open(db):return dict(status='draining',model_calls=0)
    if not store.allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    if isinstance(receipt,dict) and receipt.get('outcome')=='not_submitted':
        return resume_not_submitted(db,row,receipt,cohort,apply=apply,expected_repair_sha256=expected_repair_sha256)
    ident,payload=verified(receipt,cohort)
    if any(row[k]!=ident[k] for k in ('owner','peer','message_id','version','source_sha256')):
        raise ContractError('p0_http_source_changed')
    if not available(db):raise ContractError('p0_http_schema_required')
    key=(row['message_id'],row['version'])
    jobrow=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j'
        ' WHERE message_id=%s AND source_version=%s FOR UPDATE',key).fetchone()
    if not jobrow:raise ContractError('p0_http_job_missing')
    job=jobrow[0]
    old=db.execute('SELECT receipt_sha256,repair_sha256 FROM public.'+TABLE+
        ' WHERE claim_token=%s',(uuid.UUID(ident['claim_token']),)).fetchone()
    if old:
        if old[0]!=digest(receipt):raise ContractError('p0_http_receipt_conflict')
        return dict(status='already_queued',model_calls=0,replay_budget=0,repair_sha256=old[1])
    if (job['source_sha256'],job['pipeline'],job['model'],job['reasoning'],job['state'],job['error_type'],job['stage'],job['next_part'])!=(
        row['source_sha256'],PIPELINE,MODEL,REASONING,'blocked','provider_terminal_response_invalid',ident['stage'],ident['part_index']):
        raise ContractError('p0_http_job_changed')
    parts=[v[0] for v in db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p'
        ' WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index FOR UPDATE',key).fetchall()]
    part=next((p for p in parts if p['claim_token']==ident['claim_token']),None)
    if (not part or any(part[k]!=ident[k] for k in ('stage','part_index','request_id','input_sha256'))
        or part['state']!='invalid' or part['error_type']!='provider_terminal_response_invalid'):
        raise ContractError('p0_http_part_changed')
    untouched=[p for p in parts if p['claim_token']!=ident['claim_token']]
    if any(p['state']!='done' for p in untouched):raise ContractError('p0_http_unresolved_parts')
    attempt=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',
        (uuid.UUID(ident['claim_token']),)).fetchone()
    if not attempt or attempt[0]!=ident:raise ContractError('p0_http_attempt_changed')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    db.execute('SELECT singleton FROM public.hermes_ext_material_description_scheduler WHERE singleton FOR UPDATE').fetchone()
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_parts WHERE state='unknown')").fetchone()[0]:
        raise ContractError('p0_http_unknown_attempts_present')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots s LEFT JOIN public.hermes_ext_material_description_parts p USING(claim_token) WHERE s.claim_token IS NOT NULL AND p.state IS DISTINCT FROM 'dispatched')").fetchone()[0]:
        raise ContractError('p0_http_unknown_slots_present')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots WHERE claim_token=%s)',
        (uuid.UUID(ident['claim_token']),)).fetchone()[0]:raise ContractError('p0_http_slot_not_released')
    canary=db.execute('SELECT r.claim_token,p.claim_token,p.state FROM public.'+TABLE+
        ' r JOIN public.hermes_ext_material_description_parts p ON p.message_id=r.message_id'
        ' AND p.source_version=r.source_version AND p.stage=r.stage AND p.part_index=r.part_index'
        ' ORDER BY r.repaired_at,r.claim_token LIMIT 1').fetchone()
    if canary and not (canary[1]!=canary[0] and canary[2]=='done'):
        raise ContractError('p0_http_canary_not_successful')
    preserved_sha=digest(untouched)
    plan_sha=digest(dict(policy=POLICY,receipt_sha256=digest(receipt),job_sha256=digest(job),
        part_sha256=digest(part),preserved_parts_count=len(untouched),preserved_parts_sha256=preserved_sha))
    report=dict(status='eligible',model_calls=0,replay_budget=1,message_id=ident['message_id'],
        preserved_parts_count=len(untouched),preserved_parts_sha256=preserved_sha,repair_sha256=plan_sha)
    if not apply:return report
    if expected_repair_sha256!=plan_sha:raise ContractError('p0_http_plan_changed')
    db.execute('INSERT INTO public.'+TABLE+' (claim_token,policy,message_id,source_version,stage,part_index,source_sha256,identity,receipt_sha256,terminal_core_sha256,repair_sha256,preserved_parts_count,preserved_parts_sha256)'
        ' VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
        (uuid.UUID(ident['claim_token']),POLICY,*key,ident['stage'],ident['part_index'],row['source_sha256'],
         Jsonb(ident),digest(receipt),digest(terminal_core(payload)),plan_sha,len(untouched),preserved_sha))
    db.execute("UPDATE public.hermes_ext_material_description_parts SET state='rejected',error_type='reviewed_http400_plain_v2',updated_at=now() WHERE claim_token=%s",
        (uuid.UUID(ident['claim_token']),))
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=NULL,retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s",key)
    return dict(report,status='queued')

def historical_receipt(db,request):
    if not available(db):return None
    try:token=uuid.UUID(request['claim_token'])
    except (KeyError,ValueError,TypeError):return None
    saved=db.execute('SELECT identity,terminal_core_sha256 FROM public.'+TABLE+' WHERE claim_token=%s',(token,)).fetchone()
    if not saved:return None
    ident,sha=saved
    if any(request.get(k)!=v for k,v in ident.items()):raise ContractError('p0_http_historical_identity_conflict')
    try:
        payload=safe_payload({k:v for k,v in request.items() if k in
            ('outcome','model','reasoning','provider','result','error_type','http_status','retry_after')})
    except (TypeError,ValueError,OutcomeJournalError):raise ContractError('p0_http_historical_outcome_conflict') from None
    if digest(terminal_core(payload))!=sha:raise ContractError('p0_http_historical_outcome_conflict')
    return dict(status='already_recorded',receipt_accepted=True,result_preserved=False,historical_p0_http=True)
