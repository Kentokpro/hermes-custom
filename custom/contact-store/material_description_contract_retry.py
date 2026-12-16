"""Durable, broker-owned budget: one initial request plus at most three retries.

The budget belongs to the original source part, including its single semantic
length correction. No payload prose is stored here. A confirmed not_submitted
attempt does not consume a provider call. Confirmed 429/503 keep the existing
provider backoff and do not spend the JSON-repair allowance. Unknown outcomes
remain held.
"""
from __future__ import annotations
import hashlib
import uuid
from material_description_contract import ContractError,canonical

TABLE='hermes_ext_description_contract_attempts'
POLICY='description-contract-retries-v1'
MAX_REQUESTS=4
NON_CONSUMING_STATES=frozenset(('not_submitted','rate_limited','provider_overloaded'))
RETRY_ERROR='contract_retry_queued'
BUDGET_ERROR='contract_request_budget_exhausted'
CONTRACT_ERRORS=frozenset((
    'invalid_model_response','invalid_model_json','duplicate_json_key',
    'nonfinite_json','invalid_description_schema','invalid_uncertainty',
    'empty_or_invalid_description','invalid_description_lists',
))
CLOSED_INCOMPLETE_ERRORS=frozenset(('provider_terminal_not_complete','incomplete_model_response'))
HISTORY_ERRORS=CONTRACT_ERRORS|CLOSED_INCOMPLETE_ERRORS
CLOSED_INCOMPLETE_POLICY='closed-incomplete-contract-v1'
PAYLOAD_FIELDS=frozenset(('outcome','model','reasoning','provider','result','error_type','http_status','retry_after'))


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def available(db):
    return db.execute('SELECT to_regclass(%s)',('public.'+TABLE,)).fetchone()[0] is not None


def _key(row,stage,index):
    return row['message_id'],row['version'],stage,index


def _part(db,row,token):
    item=db.execute("""SELECT stage,part_index,input_sha256,request_id,state,error_type
      FROM public.hermes_ext_material_description_parts
      WHERE message_id=%s AND source_version=%s AND claim_token=%s FOR UPDATE""",
      (row['message_id'],row['version'],uuid.UUID(str(token)))).fetchone()
    if not item:raise ContractError('contract_attempt_part_changed')
    return dict(zip(('stage','part_index','input_sha256','request_id','state','error_type'),item))


def _identity(db,row,token,part):
    import material_description_attempts as attempts
    item=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',
        (uuid.UUID(str(token)),)).fetchone()
    if not item:raise ContractError('contract_attempt_identity_missing')
    value=attempts.normalized_identity(item[0])
    expected=dict(owner=row['owner'],peer=row['peer'],message_id=row['message_id'],
        version=row['version'],source_sha256=row['source_sha256'],claim_token=str(token),
        stage=part['stage'],part_index=part['part_index'],input_sha256=part['input_sha256'],
        request_id=part['request_id'])
    if any(value.get(k)!=v for k,v in expected.items()):
        raise ContractError('contract_attempt_identity_changed')
    return value


def _rows(db,row,stage,index):
    return db.execute('SELECT root_input_sha256,source_sha256,state FROM public.'+TABLE+
        ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',
        _key(row,stage,index)).fetchall()


def consumed(db,row,stage,index):
    if not available(db):return 0
    return sum(state not in NON_CONSUMING_STATES for _,_,state in _rows(db,row,stage,index))


def strict_for(db,token):
    return available(db) and db.execute('SELECT 1 FROM public.'+TABLE+' WHERE claim_token=%s',
        (uuid.UUID(str(token)),)).fetchone() is not None



def _seed_length_history(db,row,token,part):
    """A pre-upgrade queued correction already consumed its original model call."""
    import material_description_attempts as attempts
    record=db.execute("""SELECT to_jsonb(c) FROM public.hermes_ext_material_description_length_corrections c
      WHERE correction_claim_token=%s FOR UPDATE""",(uuid.UUID(str(token)),)).fetchone()
    if not record:raise ContractError('contract_correction_history_missing')
    entry=record[0]
    if (entry['state']!='issued' or entry['draft'] is None or entry['source_sha256']!=row['source_sha256']
            or (entry['stage'],entry['part_index'])!=(part['stage'],part['part_index'])
            or entry['correction_input_sha256']!=part['input_sha256']):
        raise ContractError('contract_correction_history_changed')
    original=uuid.UUID(entry['original_claim_token'])
    record=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',(original,)).fetchone()
    if not record:raise ContractError('contract_correction_original_missing')
    ident=attempts.normalized_identity(record[0])
    expected=dict(owner=row['owner'],peer=row['peer'],message_id=row['message_id'],version=row['version'],
        source_sha256=row['source_sha256'],claim_token=str(original),stage=part['stage'],
        part_index=part['part_index'],input_sha256=entry['original_input_sha256'],
        request_id=entry['original_request_id'])
    if any(ident.get(k)!=v for k,v in expected.items()) or digest(ident)!=entry['original_identity_sha256']:
        raise ContractError('contract_correction_original_changed')
    proof=digest(dict(policy=entry['policy'],original_identity_sha256=entry['original_identity_sha256'],
        original_terminal_sha256=entry['original_terminal_sha256'],repair_sha256=entry['repair_sha256']))
    db.execute('INSERT INTO public.'+TABLE+"""(claim_token,message_id,source_version,stage,part_index,
      source_sha256,root_input_sha256,input_sha256,request_id,identity_sha256,attempt_number,mode,state,
      error_type,terminal_core_sha256,history_evidence_sha256,ack_status)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,1,'source','invalid',
      'description_too_long',%s,%s,'length_correction_queued')""",
      (original,*_key(row,part['stage'],part['part_index']),row['source_sha256'],
       entry['original_input_sha256'],entry['original_input_sha256'],entry['original_request_id'],
       digest(ident),entry['original_terminal_sha256'],proof))


def _mode(db,row,token,part):
    root=part['input_sha256'];mode='source'
    if db.execute("SELECT to_regclass('public.hermes_ext_material_description_length_corrections')").fetchone()[0]:
        entry=db.execute("""SELECT original_input_sha256,correction_input_sha256,source_sha256
          FROM public.hermes_ext_material_description_length_corrections
          WHERE correction_claim_token=%s""",(uuid.UUID(str(token)),)).fetchone()
        if entry:
            if entry[1]!=part['input_sha256'] or entry[2]!=row['source_sha256']:
                raise ContractError('contract_correction_identity_changed')
            root=entry[0];mode='length_correction'
    previous=_rows(db,row,part['stage'],part['part_index'])
    if mode=='length_correction' and not previous:
        _seed_length_history(db,row,token,part)
        previous=_rows(db,row,part['stage'],part['part_index'])
    if any(r!=root or s!=row['source_sha256'] for r,s,_ in previous):
        raise ContractError('contract_retry_input_changed')
    return root,mode


def before_claim(db,row,job):
    if not available(db) or job.get('state')!='pending':return None
    if consumed(db,row,job['stage'],job['next_part'])<MAX_REQUESTS:return None
    active=db.execute('SELECT state FROM public.hermes_ext_material_description_parts'
        ' WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s FOR UPDATE',
        _key(row,job['stage'],job['next_part'])).fetchone()
    # Reservation of the fourth request cannot terminate that in-flight request.
    if active and active[0] in ('claimed','dispatched','unknown','done'):return None
    import material_description_store as store
    return dict(store.block(db,row,BUDGET_ERROR),retry_allowed=False,
        contract_retry_policy=POLICY,attempts_consumed=MAX_REQUESTS,retries_remaining=0)


def allows_claim(db,row,job):
    """Only a recorded rejected contract result may bypass older one-replay gates."""
    if not available(db):return False
    current=db.execute("""SELECT p.claim_token,p.state,p.error_type,p.input_sha256,p.request_id
      FROM public.hermes_ext_material_description_parts p WHERE message_id=%s AND source_version=%s
      AND stage=%s AND part_index=%s FOR UPDATE""",_key(row,job['stage'],job['next_part'])).fetchone()
    if not current or current[1]!='rejected':return False
    proof=db.execute('SELECT state,ack_status,input_sha256,request_id,source_sha256,identity_sha256,root_input_sha256 FROM public.'+TABLE+
        ' WHERE claim_token=%s',(current[0],)).fetchone()
    if not proof:return False
    eligible=((current[2]==RETRY_ERROR and proof[0:2]==('invalid',RETRY_ERROR)) or
              (current[2]=='provider_not_submitted' and proof[0:2]==('not_submitted','not_submitted')) or
              (current[2]=='provider_rate_limited' and proof[0:2]==('rate_limited','rate_limited')) or
              (current[2]=='provider_overloaded' and proof[0:2]==('provider_overloaded','provider_overloaded')))
    if not eligible:return False
    if proof[0]=='not_submitted':
        # Only continue an already authorized contract retry. The separate,
        # historical HTTP400 allowance retains its own strict zero-call proof.
        authorized=db.execute('SELECT 1 FROM public.'+TABLE+
            " WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s"+
            " AND state='invalid' AND ack_status=%s AND root_input_sha256=%s LIMIT 1",
            (*_key(row,job['stage'],job['next_part']),RETRY_ERROR,proof[6])).fetchone()
        if not authorized:return False
    part=dict(stage=job['stage'],part_index=job['next_part'],input_sha256=current[3],request_id=current[4])
    ident=_identity(db,row,current[0],part)
    if (proof[2:4]!=current[3:5] or proof[4]!=row['source_sha256'] or proof[5]!=digest(ident)):
        raise ContractError('contract_retry_identity_changed')
    return consumed(db,row,job['stage'],job['next_part'])<MAX_REQUESTS


def feedback(db,row,job):
    """Return only a safe code and ordinal; never copy a previous response."""
    if not available(db):return None
    used=consumed(db,row,job['stage'],job['next_part'])
    if not 1<=used<MAX_REQUESTS:return None
    previous=db.execute('SELECT state,error_type FROM public.'+TABLE+
        " WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s"+
        " AND state NOT IN ('not_submitted','rate_limited','provider_overloaded') ORDER BY attempt_number DESC LIMIT 1",
        _key(row,job['stage'],job['next_part'])).fetchone()
    if not previous or previous[0]!='invalid' or previous[1] not in HISTORY_ERRORS:return None
    return dict(policy=POLICY,attempt_number=used+1,previous_error=previous[1])


def guard_dispatch(db,row,token):
    """Called under the job/part locks, before dispatching or taking a model slot."""
    if not available(db):raise ContractError('contract_retry_schema_missing')
    part=_part(db,row,token)
    if part['state']!='claimed':raise ContractError('contract_attempt_not_dispatchable')
    previous=db.execute('SELECT state FROM public.'+TABLE+' WHERE claim_token=%s',
        (uuid.UUID(str(token)),)).fetchone()
    if previous:raise ContractError('contract_attempt_already_dispatched')
    ident=_identity(db,row,token,part);root,mode=_mode(db,row,token,part)
    used=consumed(db,row,part['stage'],part['part_index'])
    if used>=MAX_REQUESTS:raise ContractError(BUDGET_ERROR)
    db.execute('INSERT INTO public.'+TABLE+'''(claim_token,message_id,source_version,stage,part_index,
      source_sha256,root_input_sha256,input_sha256,request_id,identity_sha256,attempt_number,mode,state)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'dispatched')''',
      (uuid.UUID(str(token)),*_key(row,part['stage'],part['part_index']),row['source_sha256'],
       root,part['input_sha256'],part['request_id'],digest(ident),used+1,mode))



def validate_incomplete_evidence(proof,*,identity_sha256,core_sha256):
    """A terminal event alone cannot prove that the local request has ended."""
    import re,math
    fields={'policy','identity_sha256','terminal_core_sha256','terminal_sha256',
        'terminal_event','response_status','http_status','incomplete_reason',
        'terminal_event_seen','deadline_exceeded','local_completion_reason','local_finished_at'}
    if not isinstance(proof,dict) or set(proof)!=fields:return False
    if (proof['policy']!=CLOSED_INCOMPLETE_POLICY or proof['identity_sha256']!=identity_sha256
            or proof['terminal_core_sha256']!=core_sha256
            or proof['terminal_event']!='response.incomplete' or proof['response_status']!='incomplete'
            or type(proof['http_status']) is not int or proof['http_status']!=200
            or proof['terminal_event_seen'] is not True or proof['deadline_exceeded'] is not False
            or proof['local_completion_reason']!='transport_closed'):return False
    if any(not isinstance(proof[k],str) or not re.fullmatch('[0-9a-f]{64}',proof[k])
           for k in ('identity_sha256','terminal_core_sha256','terminal_sha256')):return False
    reason=proof['incomplete_reason'];at=proof['local_finished_at']
    return (isinstance(reason,str) and bool(re.fullmatch('[A-Za-z0-9_.:-]{1,160}',reason))
        and type(at) in (int,float) and math.isfinite(at) and at>0)


def _closed_incomplete(db,row,request,proof):
    if request.get('outcome')!='invalid' or request.get('error_type') not in CLOSED_INCOMPLETE_ERRORS:return None
    token=request['claim_token'];part=_part(db,row,token);ident=_identity(db,row,token,part)
    core={k:v for k,v in request.items() if k in PAYLOAD_FIELDS}
    return digest(proof) if validate_incomplete_evidence(proof,
        identity_sha256=digest(ident),core_sha256=digest(core)) else None


def after_finish(db,row,request,response,*,terminal_evidence=None):
    if not available(db):return response
    token=uuid.UUID(request['claim_token'])
    rec=db.execute('SELECT stage,part_index,state FROM public.'+TABLE+
        ' WHERE claim_token=%s FOR UPDATE',(token,)).fetchone()
    payload={k:v for k,v in request.items() if k in PAYLOAD_FIELDS}
    outcome=payload.get('outcome')
    if not rec:
        # A confirmed preflight/dispatch non-submission may have no reservation.
        # Persist only its identity and terminal hash so a prior P0 one-call gate
        # cannot discard the newly authorized contract retry after a restart.
        if outcome!='not_submitted' or response.get('status')!='not_submitted':return response
        part=_part(db,row,token)
        if (part['state'],part['error_type'])!=('rejected','provider_not_submitted'):
            raise ContractError('contract_non_submission_part_changed')
        ident=_identity(db,row,token,part);root,mode=_mode(db,row,token,part)
        used=consumed(db,row,part['stage'],part['part_index'])
        if used>=MAX_REQUESTS:raise ContractError(BUDGET_ERROR)
        db.execute('INSERT INTO public.'+TABLE+'''(claim_token,message_id,source_version,stage,part_index,
          source_sha256,root_input_sha256,input_sha256,request_id,identity_sha256,attempt_number,mode,state)
          VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'not_submitted')''',
          (token,*_key(row,part['stage'],part['part_index']),row['source_sha256'],
           root,part['input_sha256'],part['request_id'],digest(ident),used+1,mode))
        rec=(part['stage'],part['part_index'],'not_submitted')
    stage,index,state=rec
    if outcome=='unknown':
        db.execute('UPDATE public.'+TABLE+" SET state='unknown',error_type=%s,updated_at=now() WHERE claim_token=%s",
            (response.get('error_type'),token))
        return response
    if outcome not in ('result','invalid','provider_rejected','rate_limited','provider_overloaded','not_submitted'):
        raise ContractError('contract_attempt_invalid_outcome')
    reason=response.get('error_type')
    terminal_state='invalid' if response.get('status')=='blocked' and outcome in ('result','invalid') else outcome
    preserved=response.get('status')=='part_saved'
    retry_proof=_closed_incomplete(db,row,request,terminal_evidence) if terminal_state=='invalid' else None
    retry=terminal_state=='invalid' and (reason in CONTRACT_ERRORS or retry_proof is not None)
    used=consumed(db,row,stage,index)
    if outcome=='not_submitted' and state!='not_submitted':used=max(0,used-1)
    if retry and used<MAX_REQUESTS:
        db.execute("""UPDATE public.hermes_ext_material_description_parts
          SET state='rejected',error_type=%s,updated_at=now() WHERE claim_token=%s""",(RETRY_ERROR,token))
        db.execute("""UPDATE public.hermes_ext_material_description_jobs
          SET state='pending',error_type=%s,retry_after=NULL,updated_at=now()
          WHERE message_id=%s AND source_version=%s""",(RETRY_ERROR,row['message_id'],row['version']))
        response=dict(status=RETRY_ERROR,error_type=reason,retry_allowed=True,
            contract_retry_policy=POLICY,attempts_consumed=used,retries_remaining=MAX_REQUESTS-used)
    elif retry:
        db.execute("""UPDATE public.hermes_ext_material_description_jobs
          SET error_type=%s,updated_at=now() WHERE message_id=%s AND source_version=%s""",
          (BUDGET_ERROR,row['message_id'],row['version']))
        response=dict(response,error_type=BUDGET_ERROR,last_contract_error=reason,
            retry_allowed=False,contract_retry_policy=POLICY,
            attempts_consumed=used,retries_remaining=0,contract_budget_exhausted=True)
    db.execute('UPDATE public.'+TABLE+''' SET state=%s,error_type=%s,terminal_core_sha256=%s,
      retry_evidence_sha256=%s,ack_status=%s,result_preserved=%s,updated_at=now() WHERE claim_token=%s''',
      (terminal_state,reason,digest(payload),retry_proof,response['status'],preserved,token))
    return response


def historical_receipt(db,request):
    """Lost receipt ACK after retry claim rotation must never overwrite a new attempt."""
    if not available(db):return None
    import material_description_attempts as attempts
    ident=attempts.normalized_identity(request)
    record=db.execute('SELECT identity_sha256,terminal_core_sha256,result_preserved FROM public.'+TABLE+
        ' WHERE claim_token=%s',(uuid.UUID(ident['claim_token']),)).fetchone()
    if not record or record[1] is None:return None
    if record[0]!=digest(ident):raise ContractError('contract_historical_identity_changed')
    payload={k:v for k,v in request.items() if k in PAYLOAD_FIELDS}
    if payload.get('outcome')=='unknown':return None
    if record[1]!=digest(payload):raise ContractError('contract_historical_outcome_changed')
    return dict(status='already_recorded',receipt_accepted=True,result_preserved=record[2],
        contract_retry_policy=POLICY)


def seed_history(db,row,identity,*,reason,evidence_sha256,terminal_core_sha256=None):
    """Caller must first verify reviewed closed evidence; never fabricate missing raw."""
    import re
    if not available(db):raise ContractError('contract_retry_schema_missing')
    if reason not in HISTORY_ERRORS:raise ContractError('contract_history_reason_not_allowed')
    if not isinstance(evidence_sha256,str) or not re.fullmatch('[0-9a-f]{64}',evidence_sha256):
        raise ContractError('contract_history_evidence_missing')
    if terminal_core_sha256 is not None and not re.fullmatch('[0-9a-f]{64}',terminal_core_sha256):
        raise ContractError('contract_history_terminal_invalid')
    token=uuid.UUID(identity['claim_token']);part=_part(db,row,token)
    ident=_identity(db,row,token,part)
    if canonical(ident)!=canonical(identity):raise ContractError('contract_history_identity_changed')
    previous=db.execute('SELECT history_evidence_sha256 FROM public.'+TABLE+' WHERE claim_token=%s',(token,)).fetchone()
    if previous:
        if previous[0]!=evidence_sha256:raise ContractError('contract_history_evidence_changed')
        return dict(status='already_queued',model_calls=0,contract_retry_policy=POLICY)
    if _rows(db,row,part['stage'],part['part_index']):raise ContractError('contract_history_budget_exists')
    if part['state']!='invalid' or part['error_type']!=reason:
        raise ContractError('contract_history_part_changed')
    job=db.execute("""SELECT state,stage,next_part,source_sha256 FROM public.hermes_ext_material_description_jobs
      WHERE message_id=%s AND source_version=%s FOR UPDATE""",(row['message_id'],row['version'])).fetchone()
    if job!=('blocked',part['stage'],part['part_index'],row['source_sha256']):
        raise ContractError('contract_history_job_changed')
    if db.execute('SELECT 1 FROM public.hermes_ext_material_description_slots WHERE claim_token=%s',(token,)).fetchone():
        raise ContractError('contract_history_slot_occupied')
    db.execute('INSERT INTO public.'+TABLE+'''(claim_token,message_id,source_version,stage,part_index,
      source_sha256,root_input_sha256,input_sha256,request_id,identity_sha256,attempt_number,mode,state,
      error_type,terminal_core_sha256,history_evidence_sha256,ack_status)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,1,'source','invalid',%s,%s,%s,%s)''',
      (token,*_key(row,part['stage'],part['part_index']),row['source_sha256'],part['input_sha256'],
       part['input_sha256'],part['request_id'],digest(ident),reason,terminal_core_sha256,evidence_sha256,RETRY_ERROR))
    db.execute("UPDATE public.hermes_ext_material_description_parts SET state='rejected',error_type=%s,updated_at=now() WHERE claim_token=%s",
        (RETRY_ERROR,token))
    db.execute("""UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=%s,
      retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s""",
      (RETRY_ERROR,row['message_id'],row['version']))
    return dict(status=RETRY_ERROR,model_calls=0,contract_retry_policy=POLICY,
        attempts_consumed=1,retries_remaining=3)
