"""Explicitly reviewed adoption of old contract failures into durable retry policy.

No provider calls. No invented HTTP outcome for the three legacy JPEG failures.
Broker invokes this inside the source lock and after original verification.
"""
from __future__ import annotations
import hashlib
import json
import math
import os
import subprocess
import time
import uuid
from datetime import datetime,timezone
from pathlib import Path
from material_description_contract import ContractError,MODEL,REASONING,PIPELINE,HEX,canonical
from material_description_outcomes import identity,digest,safe_payload,terminal_core

TABLE='hermes_ext_material_description_legacy_recoveries'
POLICY='reviewed-contract-recovery-v1'
# owner,version are fixed; the remaining identity is reviewed and code-hash gated.
_CASES={}
PINS={mid:dict(zip(('peer','stage','part_index','claim_token','source_sha256','request_id','input_sha256','error_type','receipt_sha256','job_updated_at'),data),
               owner=__HC_ACCOUNT_A__,message_id=mid,version=1) for mid,data in _CASES.items()}


def _epoch(value):
    if isinstance(value,datetime):return value.timestamp()
    if isinstance(value,str):return datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()
    raise ValueError('invalid_time')


def service_proof():
    """Trusted local liveness observation; never accepted as an RPC parameter."""
    result=subprocess.run(['systemctl','show','hermes_ext-descriptions.service',
        '-p','ActiveState','-p','SubState','-p','MainPID','-p','ExecMainStartTimestampMonotonic',
        '-p','User','-p','KillMode'],capture_output=True,text=True,timeout=5,check=True)
    fields=dict(line.split('=',1) for line in result.stdout.splitlines() if '=' in line)
    pid=int(fields['MainPID']);monotonic=int(fields['ExecMainStartTimestampMonotonic'])/1_000_000
    boot=int(next(line.split()[1] for line in Path('/proc/stat').read_text().splitlines() if line.startswith('btime ')))
    if (fields['ActiveState']!='active' or fields['SubState']!='running' or fields['User']!='hermes'
        or fields['KillMode']!='control-group' or pid<=0 or monotonic<=0
        or Path('/proc/'+str(pid)).stat().st_uid!=1000):
        raise ContractError('legacy_worker_lifecycle_not_verified')
    return dict(kind='managed_worker_lifecycle',unit='hermes_ext-descriptions.service',
                worker_user='hermes',main_pid=pid,kill_mode='control-group',
                started_at_epoch=boot+monotonic,checked_at_epoch=time.time())


def reviewed_identity(row,part,recorded):
    pin=PINS.get(row.get('message_id'))
    if not pin:raise ContractError('legacy_recovery_not_reviewed')
    if any(row.get(k)!=pin[k] for k in ('owner','peer','message_id','version','source_sha256')):
        raise ContractError('legacy_recovery_source_changed')
    if any(part.get(k)!=pin[k] for k in ('stage','part_index','claim_token','request_id','input_sha256','error_type')):
        raise ContractError('legacy_recovery_part_changed')
    if (part.get('state')!='invalid' or part.get('result') is not None or part.get('attempts')!=1):
        raise ContractError('legacy_recovery_part_changed')
    ident=identity(recorded,recorded)
    if any(ident.get(k)!=pin[k] for k in ('owner','peer','message_id','version','source_sha256','stage','part_index','claim_token','request_id','input_sha256')):
        raise ContractError('legacy_recovery_attempt_changed')
    return pin,ident


def retained_evidence(pin,ident,receipt):
    if not isinstance(receipt,dict) or digest(receipt)!=pin['receipt_sha256']:
        raise ContractError('legacy_recovery_receipt_changed')
    payload=safe_payload(receipt.get('retained_terminal'))
    diag=payload.get('diagnostic',{})
    expected_event='response.incomplete' if pin['error_type']=='provider_terminal_not_complete' else 'response.completed'
    if (receipt.get('format')!=1 or receipt.get('identity')!=ident or receipt.get('outcome')!='invalid'
        or payload.get('outcome')!='invalid' or payload.get('error_type')!=pin['error_type']
        or diag.get('http_status')!=200 or diag.get('terminal_event_seen') is not True
        or diag.get('last_event_type')!=expected_event or diag.get('deadline_exceeded') is not False
        or receipt.get('terminal_sha256')!=digest(payload)
        or receipt.get('terminal_core_sha256')!=digest(terminal_core(payload))
        or receipt.get('local_execution_finished',{}).get('reason')!='transport_closed'
        or receipt.get('broker_status') not in ('blocked','already_recorded')):
        raise ContractError('legacy_recovery_terminal_not_verified')
    closed=receipt['local_execution_finished'].get('at');acked=receipt.get('acked_at')
    if any(type(x) not in (int,float) or not math.isfinite(x) or x<=0 for x in (closed,acked)) or closed>acked:
        raise ContractError('legacy_recovery_terminal_not_verified')
    return dict(kind='retained_terminal_response',receipt_sha256=digest(receipt),
                terminal_core_sha256=digest(terminal_core(payload)),http_status=200,
                terminal_event=expected_event,local_execution_finished=True)


def missing_evidence(pin,row,job,part,worker_proof):
    if row.get('kind')!='photo' or row.get('mime_type')!='image/jpeg':
        raise ContractError('legacy_recovery_missing_receipt_scope')
    if _epoch(job['updated_at'])!=_epoch(pin['job_updated_at']):
        raise ContractError('legacy_recovery_old_failure_changed')
    now=time.time()
    if (not isinstance(worker_proof,dict) or worker_proof.get('kind')!='managed_worker_lifecycle'
        or worker_proof.get('unit')!='hermes_ext-descriptions.service' or worker_proof.get('worker_user')!='hermes'
        or worker_proof.get('kill_mode')!='control-group' or type(worker_proof.get('main_pid')) is not int
        or worker_proof['main_pid']<=0):
        raise ContractError('legacy_worker_lifecycle_not_verified')
    checked=worker_proof.get('checked_at_epoch');started=worker_proof.get('started_at_epoch')
    if any(type(x) not in (int,float) or not math.isfinite(x) for x in (checked,started)):
        raise ContractError('legacy_worker_lifecycle_not_verified')
    stopped_by=max(_epoch(job['updated_at']),_epoch(part['claimed_until']))
    if not (0<=now-checked<=30 and started>stopped_by and now-stopped_by>86400):
        raise ContractError('legacy_worker_lifecycle_not_verified')
    # checked_at is a freshness guard, not part of the stable preflight hash.
    stable_worker={k:v for k,v in worker_proof.items() if k!='checked_at_epoch'}
    return dict(kind='legacy_terminal_contract_failure',receipt_present=False,
                historical_error='invalid_description_schema',historical_job_updated_at=pin['job_updated_at'],
                immutable_attempt_sha256=digest({k:pin[k] for k in ('claim_token','request_id','input_sha256','source_sha256')}),
                worker_lifecycle=stable_worker,prior_provider_calls_conservatively_counted=1)


def preserved(db,key,token):
    hasher=hashlib.sha256();count=0
    for found in db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index',key):
        part=found[0]
        if part['claim_token']==token:continue
        if part['state']!='done':raise ContractError('legacy_recovery_unresolved_parts')
        raw=canonical(part).encode();hasher.update(len(raw).to_bytes(8,'big'));hasher.update(raw);count+=1
    return count,hasher.hexdigest()


def repair(db,row,receipt=None,*,worker_proof=None,apply=False,expected_repair_sha256=None):
    from psycopg.types.json import Jsonb
    import material_description_store as store
    import material_description_contract_retry as retries
    if type(apply) is not bool:raise ContractError('invalid_legacy_recovery_apply')
    if not store.maintenance_open(db):return dict(status='draining',model_calls=0)
    if not store.allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    pin=PINS.get(row.get('message_id'))
    if not pin or any(row.get(k)!=pin[k] for k in ('owner','peer','message_id','version','source_sha256')):
        raise ContractError('legacy_recovery_source_not_reviewed')
    current=db.execute('''SELECT a.source_sha256
        FROM public.hermes_ext_contact_materials a JOIN public.conversation_messages m ON m.id=a.message_id
        JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE a.message_id=%s AND a.version=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
          AND c.history_enabled AND c.policy='draft_only' AND a.original_path IS NOT NULL
          AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)''',
        (row['message_id'],row['version'],row['owner'],row['peer'])).fetchone()
    if current!=(row['source_sha256'],):raise ContractError('legacy_recovery_source_changed')
    key=(row['message_id'],row['version']);token=uuid.UUID(pin['claim_token'])
    found=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j WHERE message_id=%s AND source_version=%s FOR UPDATE',key).fetchone()
    if not found:raise ContractError('legacy_recovery_job_missing')
    job=found[0]
    prior=db.execute('SELECT identity,repair_sha256 FROM public.'+TABLE+' WHERE claim_token=%s',(token,)).fetchone()
    if prior:
        if any(prior[0].get(k)!=pin[k] for k in ('message_id','version','source_sha256','claim_token','input_sha256')):
            raise ContractError('legacy_recovery_saved_conflict')
        if apply and expected_repair_sha256!=prior[1]:raise ContractError('legacy_recovery_preflight_changed')
        return dict(status='already_queued',message_id=key[0],version=key[1],repair_sha256=prior[1],model_calls=0)
    if (job['source_sha256'],job['pipeline'],job['model'],job['reasoning'],job['state'],job['error_type'],job['stage'],job['next_part'])!=(
        row['source_sha256'],PIPELINE,MODEL,REASONING,'blocked',pin['error_type'],pin['stage'],pin['part_index']):
        raise ContractError('legacy_recovery_job_changed')
    if job['source_complete'] is not True or job['stage_done'] is not False:
        raise ContractError('legacy_recovery_source_incomplete')
    found=db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p WHERE claim_token=%s FOR UPDATE',(token,)).fetchone()
    if not found:raise ContractError('legacy_recovery_part_missing')
    part=found[0]
    record=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',(token,)).fetchone()
    if not record:raise ContractError('legacy_recovery_attempt_missing')
    pin,ident=reviewed_identity(row,part,record[0])
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_description_attempt_closures WHERE claim_token=%s)',(token,)).fetchone()[0]:
        raise ContractError('legacy_recovery_attempt_closed_elsewhere')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_recovery_visual_unresolved')
    db.execute('SELECT singleton FROM public.hermes_ext_material_description_scheduler WHERE singleton FOR UPDATE').fetchone()
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots WHERE claim_token=%s)',(token,)).fetchone()[0]:
        raise ContractError('legacy_recovery_slot_not_released')
    count,parts_sha=preserved(db,key,pin['claim_token'])
    saved_terminal=db.execute('SELECT payload,receipt_sha256 FROM public.hermes_ext_description_attempt_receipts WHERE claim_token=%s',(token,)).fetchone()
    if pin['receipt_sha256'] is None:
        if receipt is not None or saved_terminal:raise ContractError('legacy_recovery_receipt_requires_review')
        evidence=missing_evidence(pin,row,job,part,worker_proof)
        terminal_sha=None
    else:
        evidence=retained_evidence(pin,ident,receipt);terminal_sha=evidence['terminal_core_sha256']
        if saved_terminal and (digest(saved_terminal[0])!=terminal_sha or saved_terminal[1]!=terminal_sha):
            raise ContractError('legacy_recovery_database_receipt_conflict')
    evidence_sha=digest(evidence)
    candidate=dict(policy=POLICY,identity=ident,evidence=evidence,original_job=job,original_part=part,
                   preserved_parts_count=count,preserved_parts_sha256=parts_sha)
    repair_sha=digest(candidate)
    report=dict(message_id=key[0],version=key[1],stage=pin['stage'],part_index=pin['part_index'],
                claim_token=pin['claim_token'],policy=POLICY,evidence_kind=evidence['kind'],
                preserved_parts_count=count,preserved_parts_sha256=parts_sha,
                repair_sha256=repair_sha,model_calls=0,prior_calls_counted=1,max_additional_calls=3)
    if not apply:return dict(report,status='eligible')
    if not isinstance(expected_repair_sha256,str) or not HEX.fullmatch(expected_repair_sha256) or expected_repair_sha256!=repair_sha:
        raise ContractError('legacy_recovery_preflight_changed')
    db.execute('INSERT INTO public.'+TABLE+'''(claim_token,policy,message_id,source_version,stage,part_index,
      source_sha256,identity,evidence_kind,evidence,evidence_sha256,terminal_core_sha256,
      original_job,original_part,preserved_parts_count,preserved_parts_sha256,repair_sha256)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
      (token,POLICY,*key,pin['stage'],pin['part_index'],row['source_sha256'],Jsonb(ident),
       evidence['kind'],Jsonb(evidence),evidence_sha,terminal_sha,Jsonb(job),Jsonb(part),count,parts_sha,repair_sha))
    outcome=retries.seed_history(db,row,ident,reason=pin['error_type'],evidence_sha256=evidence_sha,
                                 terminal_core_sha256=terminal_sha)
    if outcome.get('status')!='contract_retry_queued':raise ContractError('legacy_recovery_retry_seed_failed')
    if preserved(db,key,pin['claim_token'])!=(count,parts_sha):
        raise ContractError('legacy_recovery_preserved_parts_changed')
    return dict(report,status='contract_retry_queued')


def historical_receipt(db,request):
    try:token=uuid.UUID(request['claim_token'])
    except (KeyError,ValueError,TypeError):return None
    if db.execute('SELECT to_regclass(%s)',('public.'+TABLE,)).fetchone()[0] is None:return None
    saved=db.execute('SELECT identity,evidence_kind,terminal_core_sha256 FROM public.'+TABLE+' WHERE claim_token=%s',(token,)).fetchone()
    if not saved:return None
    ident,kind,terminal_sha=saved
    if any(request.get(k)!=v for k,v in ident.items()):raise ContractError('legacy_recovery_historical_identity_conflict')
    if kind=='legacy_terminal_contract_failure':
        raise ContractError('legacy_missing_receipt_cannot_be_reconciled')
    incoming=safe_payload({k:v for k,v in request.items() if k in
        ('outcome','model','reasoning','provider','result','error_type','http_status','retry_after')})
    if digest(terminal_core(incoming))!=terminal_sha:raise ContractError('legacy_recovery_historical_outcome_conflict')
    return dict(status='already_recorded',receipt_accepted=True,result_preserved=False,historical_contract_recovery=True)


def main():
    import argparse
    from material_description_protocol import call
    from material_description_repair import load_receipt
    parser=argparse.ArgumentParser(description='Adopt one reviewed historical failure into the ordinary retry budget.')
    for name in ('owner','peer','message-id','version'):parser.add_argument('--'+name,type=int,required=True)
    parser.add_argument('--claim-token',required=True)
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--expected-repair-sha256')
    args=parser.parse_args()
    item={k:getattr(args,k) for k in ('owner','peer','message_id','version','claim_token')}
    pin=PINS.get(item['message_id'])
    if not pin or any(item[k]!=pin[k] for k in item):raise ContractError('legacy_recovery_not_reviewed')
    receipt=load_receipt(item) if pin['receipt_sha256'] is not None else None
    result=call(dict(item,action='repair_legacy_contract_description',receipt=receipt,apply=args.apply,
                     expected_repair_sha256=args.expected_repair_sha256))
    print(json.dumps(result,ensure_ascii=False))
    return 0 if result.get('status') in ('eligible','contract_retry_queued','already_queued') else 2

if __name__=='__main__':raise SystemExit(main())