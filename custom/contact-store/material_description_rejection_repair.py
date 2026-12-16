"""One reviewed HTTP400 diagnostic replay through the ordinary broker queue.

This is not a general retry policy. The immutable original outcome is retained.
"""
import math
import uuid
from material_description_contract import ContractError, MODEL, REASONING, PIPELINE, canonical
from material_description_outcomes import identity, digest, safe_payload, terminal_core, OutcomeJournalError

TABLE = 'hermes_ext_material_description_rejection_repairs'
POLICY = 'http400-diagnostic-v1'
REVIEWED = {}

def verified(receipt):
    try:
        if not isinstance(receipt,dict):raise ValueError()
        ident = receipt['identity']
        if receipt.get('format') != 1 or ident != identity(ident, ident):
            raise ValueError()
        if any(ident.get(k) != v for k,v in REVIEWED.items() if k not in ('terminal_sha256','receipt_sha256')):
            raise ValueError()
        if digest(receipt)!=REVIEWED['receipt_sha256']:raise ValueError()
        payload = safe_payload(receipt['retained_terminal'])
        if (receipt.get('outcome') != 'invalid' or payload.get('outcome') != 'invalid'
            or payload.get('error_type') != 'provider_terminal_response_invalid'
            or payload.get('diagnostic',{}).get('http_status') != 400
            or payload.get('diagnostic',{}).get('phase') != 'transport'
            or payload.get('diagnostic',{}).get('deadline_exceeded') is not False
            or receipt.get('terminal_sha256') != digest(payload)
            or receipt['terminal_sha256'] != REVIEWED['terminal_sha256']
            or receipt.get('terminal_core_sha256') != digest(terminal_core(payload))
            or receipt.get('broker_status') not in ('blocked','already_recorded')
            or receipt.get('local_execution_finished',{}).get('reason') != 'transport_closed'):
            raise ValueError()
        closed = receipt['local_execution_finished']['at']; acked = receipt['acked_at']
        if any(type(v) not in (int,float) or not math.isfinite(v) or v <= 0 for v in (closed,acked)) or closed > acked:
            raise ValueError()
        return ident, payload
    except (KeyError,TypeError,ValueError,AttributeError,OutcomeJournalError):
        raise ContractError('rejection_receipt_not_verified') from None

def repair(db,row,receipt,*,apply=False):
    from psycopg.types.json import Jsonb
    import material_description_store as store
    if not store.maintenance_open(db):
        return dict(status='draining',model_calls=0)
    if not store.allowed_description(db,row):
        raise ContractError('historical_description_not_authorized')
    ident,payload = verified(receipt)
    if any(row[k] != ident[k] for k in ('owner','peer','message_id','version','source_sha256')):
        raise ContractError('rejection_source_changed')
    key=(row['message_id'],row['version'])
    job=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j WHERE message_id=%s AND source_version=%s FOR UPDATE',key).fetchone()
    if not job:raise ContractError('rejection_job_missing')
    job=job[0]
    old=db.execute('SELECT receipt FROM public.'+TABLE+' WHERE claim_token=%s',(uuid.UUID(ident['claim_token']),)).fetchone()
    if old:
        if old[0] != receipt:raise ContractError('rejection_receipt_conflict')
        return dict(status='already_queued',model_calls=0,replay_budget=0)
    if (job['source_sha256'],job['pipeline'],job['model'],job['reasoning'],job['state'],job['error_type'],job['stage'],job['next_part']) != (
        row['source_sha256'],PIPELINE,MODEL,REASONING,'blocked','provider_terminal_response_invalid',ident['stage'],ident['part_index']):
        raise ContractError('rejection_job_changed')
    parts=db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index FOR UPDATE',key).fetchall()
    part=next((p[0] for p in parts if p[0]['claim_token']==ident['claim_token']),None)
    if (not part or any(part[k]!=ident[k] for k in ('stage','part_index','request_id','input_sha256'))
        or part['state']!='invalid' or part['error_type']!='provider_terminal_response_invalid'):
        raise ContractError('rejection_part_changed')
    if any(p[0]['state']!='done' for p in parts if p[0]['claim_token']!=ident['claim_token']):
        raise ContractError('rejection_unresolved_parts')
    attempt=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',(uuid.UUID(ident['claim_token']),)).fetchone()
    if not attempt or attempt[0]!=ident:raise ContractError('rejection_attempt_changed')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    # Same message -> job -> parts -> scheduler lock order as dispatch/finish.
    db.execute('SELECT singleton FROM public.hermes_ext_material_description_scheduler WHERE singleton FOR UPDATE').fetchone()
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_parts WHERE state='unknown')").fetchone()[0]:
        raise ContractError('rejection_unknown_attempts_present')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots s LEFT JOIN public.hermes_ext_material_description_parts p USING(claim_token) WHERE s.claim_token IS NOT NULL AND p.state IS DISTINCT FROM 'dispatched')").fetchone()[0]:
        raise ContractError('rejection_unknown_slots_present')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots WHERE claim_token=%s)',(uuid.UUID(ident['claim_token']),)).fetchone()[0]:
        raise ContractError('rejection_slot_not_released')
    if not apply:return dict(status='eligible',model_calls=0,replay_budget=1,message_id=ident['message_id'])
    db.execute('INSERT INTO public.'+TABLE+' (claim_token,policy,message_id,source_version,source_sha256,receipt,original_job,original_part) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)',
        (uuid.UUID(ident['claim_token']),POLICY,*key,row['source_sha256'],Jsonb(receipt),Jsonb(job),Jsonb(part)))
    db.execute("UPDATE public.hermes_ext_material_description_parts SET state='rejected',error_type='reviewed_http400_diagnostic',updated_at=now() WHERE claim_token=%s",(uuid.UUID(ident['claim_token']),))
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=NULL,retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s",key)
    return dict(status='queued',model_calls=0,replay_budget=1,message_id=ident['message_id'])

def guard_claim(db,row,job):
    """One new claim only; ordinary transport retries cannot multiply the replay."""
    event=db.execute('SELECT claim_token,original_part FROM public.'+TABLE+' WHERE message_id=%s AND source_version=%s',
        (row['message_id'],row['version'])).fetchone()
    if not event or (job['stage'],job['next_part']) != (event[1]['stage'],event[1]['part_index']):
        return True
    token=db.execute('SELECT claim_token FROM public.hermes_ext_material_description_parts WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',
        (row['message_id'],row['version'],job['stage'],job['next_part'])).fetchone()
    if not token or token[0]!=event[0]:
        return False
    return True

def historical_receipt(db,request):
    """Recognize a duplicate OLD terminal ACK without touching its replacement."""
    try:token=uuid.UUID(request['claim_token'])
    except (KeyError,ValueError,TypeError):return None
    saved=db.execute('SELECT receipt FROM public.'+TABLE+' WHERE claim_token=%s',(token,)).fetchone()
    if not saved:return None
    receipt=saved[0];ident,payload=verified(receipt)
    if any(request.get(k)!=v for k,v in ident.items()):
        raise ContractError('rejection_historical_identity_conflict')
    try:
        incoming=safe_payload({k:v for k,v in request.items() if k in
            ('outcome','model','reasoning','provider','result','error_type','http_status','retry_after')})
    except (TypeError,ValueError,OutcomeJournalError):
        raise ContractError('rejection_historical_outcome_conflict') from None
    if incoming!=terminal_core(payload):
        raise ContractError('rejection_historical_outcome_conflict')
    return dict(status='already_recorded',receipt_accepted=True,result_preserved=False,historical_rejection=True)
