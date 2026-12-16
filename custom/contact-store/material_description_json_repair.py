"""Addressed recovery of a retained, terminal invalid JSON response.

Only the broker may call repair after current source authorization and immutable
original verification. No model is called and no old provider outcome is changed.
Dry-run produces a hash of the exact candidate; apply requires that same hash.
"""
from __future__ import annotations
import hashlib
import math
import uuid
from material_description_contract import (ContractError,MODEL,REASONING,PIPELINE,
    canonical,validate_result,HEX)
from material_description_outcomes import (identity,digest,safe_payload,terminal_core,
    OutcomeJournalError)
from material_description_json import decode,verify,POLICY,DescriptionJSONError
from material_description_json_reviewed import decode_reviewed

TABLE='hermes_ext_material_description_json_repairs'
# Reviewed immutable OLD receipts only. This map is code-hash gated by the
# release; RPC requests cannot authorize another receipt or replace its digest.
# Future ordinary responses use the generic, durable transport codec instead.
REVIEWED={}


# Historical records are intentionally absent.
REVIEWED_ENVELOPES={}

def _decode_retained(ident,payload):
    raw=payload.get('raw_content')
    try:
        return decode(raw,allow_repair=True)
    except DescriptionJSONError:
        spec=REVIEWED_ENVELOPES.get(ident['claim_token'])
        if not isinstance(spec,dict) or set(spec)!={'expected_raw_sha256','expected_kind'}:
            raise
        return decode_reviewed(raw,**spec)


def verified(receipt):
    try:
        if not isinstance(receipt,dict):raise ValueError()
        ident=receipt['identity']
        if receipt.get('format')!=1 or ident!=identity(ident,ident):raise ValueError()
        if REVIEWED.get(ident['claim_token'])!=digest(receipt):raise ValueError()
        payload=safe_payload(receipt['retained_terminal'])
        diagnostic=payload.get('diagnostic',{})
        if (receipt.get('outcome')!='invalid' or payload.get('outcome')!='invalid'
            or payload.get('error_type')!='invalid_model_response'
            or diagnostic.get('http_status')!=200 or diagnostic.get('phase')!='parse'
            or diagnostic.get('terminal_event_seen') is not True
            or diagnostic.get('last_event_type')!='response.completed'
            or diagnostic.get('deadline_exceeded') is not False
            or receipt.get('terminal_sha256')!=digest(payload)
            or receipt.get('terminal_core_sha256')!=digest(terminal_core(payload))
            or receipt.get('broker_status') not in ('blocked','already_recorded')
            or receipt.get('local_execution_finished',{}).get('reason')!='transport_closed'):
            raise ValueError()
        closed=receipt['local_execution_finished']['at'];acked=receipt['acked_at']
        if any(type(v) not in (int,float) or not math.isfinite(v) or v<=0 for v in (closed,acked)) or closed>acked:
            raise ValueError()
        value,proof=_decode_retained(ident,payload)
        if proof is None:raise ValueError()
        return ident,payload,value,proof
    except (KeyError,ValueError,TypeError,AttributeError,UnicodeError,OutcomeJournalError):
        raise ContractError('json_repair_receipt_not_verified') from None


def preserved_digest(parts,token):
    """Hash every untouched row, including result, cursor, attempts and timestamp."""
    hasher=hashlib.sha256();count=0
    for part in parts:
        if part['claim_token']==token:continue
        raw=canonical(part).encode('utf-8')
        hasher.update(len(raw).to_bytes(8,'big'));hasher.update(raw);count+=1
    return count,hasher.hexdigest()


def _report(status,ident,proof,repair_sha,preserved_count,preserved_sha,**extra):
    return dict(status=status,model_calls=0,message_id=ident['message_id'],
        version=ident['version'],stage=ident['stage'],part_index=ident['part_index'],
        claim_token=ident['claim_token'],policy=POLICY,syntax_repair=proof['kind'],
        raw_sha256=proof['raw_sha256'],repair_sha256=repair_sha,
        preserved_parts_count=preserved_count,preserved_parts_sha256=preserved_sha,**extra)


def repair(db,row,receipt,*,apply=False,expected_repair_sha256=None):
    from psycopg.types.json import Jsonb
    import material_description_store as store
    if type(apply) is not bool:raise ContractError('invalid_json_repair_apply')
    if not store.maintenance_open(db):return dict(status='draining',model_calls=0)
    if not store.allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    ident,payload,raw_result,proof=verified(receipt)
    if any(row[k]!=ident[k] for k in ('owner','peer','message_id','version','source_sha256')):
        raise ContractError('json_repair_source_changed')
    token=uuid.UUID(ident['claim_token']);key=(row['message_id'],row['version'])
    record=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j WHERE message_id=%s AND source_version=%s FOR UPDATE',key).fetchone()
    if not record:raise ContractError('json_repair_job_missing')
    job=record[0]
    saved=db.execute('SELECT receipt,repaired_result,syntax_proof,preserved_parts_count,preserved_parts_sha256,repair_sha256 FROM public.'+TABLE+' WHERE claim_token=%s AND policy=%s',(token,POLICY)).fetchone()
    if saved:
        if saved[0]!=receipt or saved[2]!=proof:raise ContractError('json_repair_receipt_conflict')
        part=db.execute('SELECT state,result FROM public.hermes_ext_material_description_parts WHERE claim_token=%s',(token,)).fetchone()
        if not part or part!=('done',saved[1]):raise ContractError('json_repair_saved_result_conflict')
        if apply and expected_repair_sha256!=saved[5]:raise ContractError('json_repair_preflight_changed')
        return _report('already_repaired',ident,proof,saved[5],saved[3],saved[4],parts_reused=0)
    if (job['source_sha256'],job['pipeline'],job['model'],job['reasoning'],job['state'],job['error_type'],job['stage'],job['next_part'])!=(
        row['source_sha256'],PIPELINE,MODEL,REASONING,'blocked','invalid_model_response',ident['stage'],ident['part_index']):
        raise ContractError('json_repair_job_changed')
    if job['source_complete'] is not True or job['stage_done'] is not False:
        raise ContractError('json_repair_source_incomplete')
    parts=[r[0] for r in db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index FOR UPDATE',key)]
    part=next((p for p in parts if p['claim_token']==ident['claim_token']),None)
    if (not part or any(part[k]!=ident[k] for k in ('stage','part_index','request_id','input_sha256'))
        or part['state']!='invalid' or part['error_type']!='invalid_model_response' or part['result'] is not None):
        raise ContractError('json_repair_part_changed')
    if any(p['state']!='done' for p in parts if p['claim_token']!=ident['claim_token']):
        raise ContractError('json_repair_unresolved_parts')
    if part['source_complete'] is not True:raise ContractError('json_repair_source_incomplete')
    cursor=part['next_cursor']
    if ident['stage']>0:
        if type(cursor) is not int or cursor<=job['reduce_cursor']:
            raise ContractError('json_repair_cursor_not_advancing')
    elif (cursor is not None and not isinstance(cursor,dict)) or (not part['source_done'] and (cursor is None or cursor==job['cursor'])):
        raise ContractError('json_repair_cursor_not_advancing')
    attempt=db.execute('SELECT identity FROM public.hermes_ext_description_attempts WHERE claim_token=%s',(token,)).fetchone()
    if not attempt or attempt[0]!=ident:raise ContractError('json_repair_attempt_changed')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_description_attempt_closures WHERE claim_token=%s)',(token,)).fetchone()[0]:
        raise ContractError('json_repair_attempt_closed_elsewhere')
    recorded=db.execute('SELECT payload,receipt_sha256 FROM public.hermes_ext_description_attempt_receipts WHERE claim_token=%s',(token,)).fetchone()
    if recorded and (recorded[0]!=terminal_core(payload) or recorded[1]!=digest(terminal_core(payload))):
        raise ContractError('json_repair_database_receipt_conflict')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    db.execute('SELECT singleton FROM public.hermes_ext_material_description_scheduler WHERE singleton FOR UPDATE').fetchone()
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots WHERE claim_token=%s)',(token,)).fetchone()[0]:
        raise ContractError('json_repair_slot_not_released')
    result=validate_result(raw_result,locators=part['coverage'],extraction_done=True,
        pending_visual=0,incomplete=False,allow_metadata_only=part['allow_metadata_only'])
    count,preserved_sha=preserved_digest(parts,ident['claim_token'])
    candidate=dict(policy=POLICY,receipt_sha256=digest(receipt),original_job=job,
        original_part=part,syntax_proof=proof,repaired_result=result,
        preserved_parts_count=count,preserved_parts_sha256=preserved_sha)
    repair_sha=digest(candidate)
    if not apply:
        return _report('eligible',ident,proof,repair_sha,count,preserved_sha,
                       description_chars=len(result['description']),parts_reused=1)
    if not isinstance(expected_repair_sha256,str) or not HEX.fullmatch(expected_repair_sha256) or expected_repair_sha256!=repair_sha:
        raise ContractError('json_repair_preflight_changed')
    db.execute('INSERT INTO public.'+TABLE+''' (claim_token,policy,message_id,source_version,
      source_sha256,receipt,original_job,original_part,repaired_result,syntax_proof,
      preserved_parts_count,preserved_parts_sha256,repair_sha256)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
      (token,POLICY,*key,row['source_sha256'],Jsonb(receipt),Jsonb(job),Jsonb(part),
       Jsonb(result),Jsonb(proof),count,preserved_sha,repair_sha))
    changed=db.execute("UPDATE public.hermes_ext_material_description_parts SET state='done',result=%s,error_type=NULL,updated_at=now() WHERE claim_token=%s AND state='invalid'",(Jsonb(result),token))
    if changed.rowcount!=1:raise ContractError('json_repair_part_changed')
    changed=db.execute('''UPDATE public.hermes_ext_material_description_jobs SET
      cursor=CASE WHEN stage=0 THEN %s ELSE cursor END,
      reduce_cursor=CASE WHEN stage>0 THEN %s ELSE reduce_cursor END,
      next_part=next_part+1,stage_done=%s,source_complete=source_complete AND %s,
      state='pending',error_type=NULL,retry_after=NULL,updated_at=now()
      WHERE message_id=%s AND source_version=%s AND state='blocked'
        AND stage=%s AND next_part=%s''',
      (Jsonb(cursor),cursor if ident['stage']>0 else 0,part['source_done'],part['source_complete'],*key,ident['stage'],ident['part_index']))
    if changed.rowcount!=1:raise ContractError('json_repair_job_changed')
    after=[r[0] for r in db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p WHERE message_id=%s AND source_version=%s ORDER BY stage,part_index',key)]
    if preserved_digest(after,ident['claim_token'])!=(count,preserved_sha):
        raise ContractError('json_repair_preserved_parts_changed')
    return _report('repaired',ident,proof,repair_sha,count,preserved_sha,parts_reused=1,
        next_step='publish_or_merge' if part['source_done'] else 'continue_source')


def historical_receipt(db,request):
    """A duplicate old invalid receipt cannot downgrade the recovered part."""
    try:token=uuid.UUID(request['claim_token'])
    except (KeyError,ValueError,TypeError):return None
    # During a code rollback/preflight fixture there cannot be a repair in an
    # absent ledger. Runtime health separately requires the installed schema.
    if db.execute('SELECT to_regclass(%s)',('public.'+TABLE,)).fetchone()[0] is None:
        return None
    saved=db.execute('SELECT receipt,repaired_result,syntax_proof FROM public.'+TABLE+' WHERE claim_token=%s AND policy=%s',(token,POLICY)).fetchone()
    if not saved:return None
    receipt,result,proof=saved
    ident,payload,decoded,expected=verified(receipt)
    if proof!=expected or any(request.get(k)!=v for k,v in ident.items()):
        raise ContractError('json_repair_historical_identity_conflict')
    try:
        incoming=safe_payload({k:v for k,v in request.items() if k in
            ('outcome','model','reasoning','provider','result','error_type','http_status','retry_after')})
    except (ValueError,TypeError,OutcomeJournalError):
        raise ContractError('json_repair_historical_outcome_conflict') from None
    if incoming!=terminal_core(payload):raise ContractError('json_repair_historical_outcome_conflict')
    part=db.execute('SELECT state,result FROM public.hermes_ext_material_description_parts WHERE claim_token=%s',(token,)).fetchone()
    if not part or part!=('done',result):raise ContractError('json_repair_saved_result_conflict')
    return dict(status='already_recorded',receipt_accepted=True,result_preserved=False,historical_json_repair=True)


def main():
    import argparse
    import json
    from material_description_protocol import call
    from material_description_repair import load_receipt
    parser=argparse.ArgumentParser(description='Address one retained JSON response; never invoke a model.')
    for name in ('owner','peer','message-id','version'):parser.add_argument('--'+name,type=int,required=True)
    parser.add_argument('--claim-token',required=True)
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--expected-repair-sha256')
    args=parser.parse_args()
    item={k:getattr(args,k) for k in ('owner','peer','message_id','version','claim_token')}
    receipt=load_receipt(item)
    request=dict(item,action='repair_json_description',receipt=receipt,apply=args.apply,
        expected_repair_sha256=args.expected_repair_sha256)
    result=call(request)
    print(json.dumps(result))
    return 0 if result.get('status') in ('eligible','repaired','already_repaired') else 2


if __name__=='__main__':raise SystemExit(main())
