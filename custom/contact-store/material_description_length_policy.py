"""One durable length correction per source part, through the normal model slots.

The queued draft is transient processing input, never a published material.
It is cleared after a known correction outcome. Unknown outcomes are not retried.
"""
from __future__ import annotations

import hashlib
import math
import uuid

from material_description_contract import (MODEL, REASONING, PIPELINE, MAX_DESCRIPTION_CHARS,
    REQUESTED_DESCRIPTION_CHARS, ContractError, Source, canonical, request_identity,
    validate_result)

TABLE = 'hermes_ext_material_description_length_corrections'
POLICY = 'length-correction-v1'
REVIEWED = {}
PAYLOAD_KEYS = ('outcome', 'model', 'reasoning', 'provider', 'result', 'error_type',
                'http_status', 'retry_after')


def sha(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def available(db):
    """Keep pre-migration deployments readable; installer verifies the new schema."""
    return db.execute('SELECT to_regclass(%s) IS NOT NULL', ('public.' + TABLE,)).fetchone()[0] is True


def listing_claim_tokens(db):
    """Expose only an exact, unspent queued correction to the ordinary scheduler.

    No claim is taken here. The normal plan/claim/dispatch path repeats its
    guards under the job lock before changing the part or spending a slot.
    """
    if not available(db):
        return []
    from material_description_outcomes import identity
    rows=db.execute('''SELECT c.original_claim_token,c.original_identity_sha256,
        a.identity,m.owner_tg_user_id,m.peer_tg_user_id,c.message_id,c.source_version,
        c.source_sha256,p.request_id,p.input_sha256,p.stage,p.part_index
      FROM public.hermes_ext_material_description_length_corrections c
      JOIN public.hermes_ext_material_description_parts p
        ON (p.message_id,p.source_version,p.stage,p.part_index)=
           (c.message_id,c.source_version,c.stage,c.part_index)
      JOIN public.hermes_ext_material_description_jobs j
        ON (j.message_id,j.source_version)=(c.message_id,c.source_version)
      JOIN public.hermes_ext_contact_materials material
        ON (material.message_id,material.version)=(c.message_id,c.source_version)
      JOIN public.conversation_messages m ON m.id=c.message_id
      JOIN public.hermes_ext_description_attempts a ON a.claim_token=c.original_claim_token
      WHERE c.state='queued' AND c.policy=%s AND c.draft IS NOT NULL
        AND c.correction_claim_token IS NULL AND c.dispatched_token IS NULL
        AND p.state='invalid' AND p.error_type='description_too_long' AND p.result IS NULL
        AND p.claim_token=c.original_claim_token AND p.request_id=c.original_request_id
        AND p.input_sha256=c.original_input_sha256
        AND j.state='pending' AND j.error_type IS NULL AND NOT j.stage_done
        AND (j.stage,j.next_part)=(p.stage,p.part_index)
        AND c.source_sha256=j.source_sha256 AND c.source_sha256=material.source_sha256
        AND (j.pipeline,j.model,j.reasoning)=(%s,%s,%s)''',
        (POLICY,PIPELINE,MODEL,REASONING)).fetchall()
    eligible=[]
    for token,identity_sha,recorded,owner,peer,mid,version,source_sha,rid,input_sha,stage,index in rows:
        try:
            expected=identity(dict(owner=owner,peer=peer,message_id=mid,version=version,
                source_sha256=source_sha),dict(claim_token=str(token),request_id=rid,
                input_sha256=input_sha,stage=stage,part_index=index))
            if recorded==expected and sha(recorded)==identity_sha:
                eligible.append(token)
        except (ValueError,TypeError,KeyError):
            continue
    return eligible


def payload_core(request):
    from material_description_outcomes import safe_payload, terminal_core
    return terminal_core(safe_payload({k: request[k] for k in PAYLOAD_KEYS if k in request}))


def _notify(db, row, request, state=None):
    import material_description_store as store
    token = uuid.UUID(request['claim_token'])
    found = db.execute('SELECT stage,part_index FROM public.hermes_ext_description_attempts '
        'WHERE claim_token=%s', (token,)).fetchone()
    if found:
        store.queue_description_length_alert(db, row, token, found[0], found[1], request,
            correction_state=state)


def draft_from_result(value, part):
    """Validate the whole ordinary result except its already-proven excess length."""
    if not isinstance(value, dict):
        raise ContractError('length_correction_invalid_draft')
    text = value.get('description')
    if not isinstance(text, str) or len(text) <= MAX_DESCRIPTION_CHARS:
        raise ContractError('length_correction_not_overlong')
    if not text.strip() or '\0' in text:
        raise ContractError('length_correction_invalid_draft')
    probe = dict(value, description='Проверка структуры ответа.')
    validate_result(probe, locators=part['coverage'], extraction_done=True,
        pending_visual=0, incomplete=not part['source_complete'],
        allow_metadata_only=part['allow_metadata_only'])
    return {'description': text, 'uncertainties': value.get('uncertainties',
        ['Ограничения распознавания в сохранённом ответе модели не указаны.'])}


def correction_page(draft, part):
    page = dict(parts=[dict(locator='length-correction:draft',
        text=draft['description'], uncertainties=draft['uncertainties'])],
        coverage=part['coverage'], source_complete=part['source_complete'],
        allow_metadata_only=part['allow_metadata_only'], stage='length_correction',
        done=part['source_done'], next_cursor=part['next_cursor'])
    page['input_sha256'] = sha(page)
    return page


def _part(db, row, stage, index):
    result = db.execute('SELECT to_jsonb(p) FROM public.hermes_ext_material_description_parts p '
        'WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s FOR UPDATE',
        (row['message_id'], row['version'], stage, index)).fetchone()
    if not result:
        raise ContractError('length_correction_part_missing')
    return result[0]


def _entry(db, row, stage, index):
    result = db.execute('SELECT to_jsonb(c) FROM public.' + TABLE + ' c '
        'WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s FOR UPDATE',
        (row['message_id'], row['version'], stage, index)).fetchone()
    return result[0] if result else None


def queue(db, row, request, *, apply=True, expected_repair_sha256=None):
    """External/historical admission must respect the maintenance fence."""
    return _queue(db,row,request,apply=apply,
        expected_repair_sha256=expected_repair_sha256)


def _queue(db, row, request, *, apply=True, expected_repair_sha256=None,
           completing_known_attempt=False):
    """Persist a proved terminal overlength result; never run a model here.

    Only after_finish passes completing_known_attempt=True. The already-known
    terminal result may finish its durable bookkeeping while a maintenance
    fence prevents all new claims and dispatch. Every identity/source/result/
    slot check below still applies. External repair never selects this path.
    """
    from psycopg.types.json import Jsonb
    import material_description_store as store
    if type(apply) is not bool:
        raise ContractError('invalid_length_repair_apply')
    if not available(db):
        raise ContractError('length_correction_schema_not_installed')
    if not completing_known_attempt and not store.maintenance_open(db):
        return {'status': 'draining', 'model_calls': 0}
    if not store.allowed_description(db, row):
        raise ContractError('historical_description_not_authorized')
    core = payload_core(request)
    if (core.get('outcome'), core.get('model'), core.get('reasoning')) != ('result', MODEL, REASONING):
        raise ContractError('length_correction_result_not_verified')
    token = uuid.UUID(request['claim_token'])
    attempt = db.execute('SELECT identity FROM public.hermes_ext_description_attempts '
        'WHERE claim_token=%s', (token,)).fetchone()
    if not attempt:
        raise ContractError('length_correction_attempt_missing')
    ident = attempt[0]
    if any(ident.get(k) != row[k] for k in ('owner', 'peer', 'message_id', 'version', 'source_sha256')):
        raise ContractError('length_correction_source_changed')
    key = (row['message_id'], row['version'])
    record = db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j '
        'WHERE message_id=%s AND source_version=%s FOR UPDATE', key).fetchone()
    if not record:
        raise ContractError('length_correction_job_missing')
    job = record[0]
    existing = _entry(db, row, ident['stage'], ident['part_index'])
    if existing:
        if (existing['original_claim_token'] != str(token)
                or existing['original_terminal_sha256'] != sha(core)):
            raise ContractError('length_correction_budget_exhausted')
        if apply and expected_repair_sha256 is not None and expected_repair_sha256 != existing['repair_sha256']:
            raise ContractError('length_correction_preflight_changed')
        return dict(status='already_queued', model_calls=0, policy=POLICY,
            correction_state=existing['state'], repair_sha256=existing['repair_sha256'])
    if (job['source_sha256'], job['pipeline'], job['model'], job['reasoning'], job['state'],
            job['error_type'], job['stage'], job['next_part']) != (
            row['source_sha256'], PIPELINE, MODEL, REASONING, 'blocked', 'description_too_long',
            ident['stage'], ident['part_index']):
        raise ContractError('length_correction_job_changed')
    part = _part(db, row, ident['stage'], ident['part_index'])
    if (part['claim_token'], part['state'], part['error_type'], part['result']) != (
            str(token), 'invalid', 'description_too_long', None):
        raise ContractError('length_correction_part_changed')
    if any(part[k] != ident[k] for k in ('request_id', 'input_sha256')):
        raise ContractError('length_correction_input_changed')
    db.execute('SELECT singleton FROM public.hermes_ext_material_description_scheduler '
        'WHERE singleton FOR UPDATE').fetchone()
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots '
            'WHERE claim_token=%s)', (token,)).fetchone()[0]:
        raise ContractError('length_correction_slot_not_released')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s "
            "AND version=%s AND state IN ('claimed','dispatched','unknown'))", key).fetchone()[0]:
        raise ContractError('legacy_visual_outcome_unresolved')
    draft = draft_from_result(core['result'], part)
    page = correction_page(draft, part)
    proof = dict(policy=POLICY, original_identity=ident, terminal_sha256=sha(core),
        correction_input_sha256=page['input_sha256'], job=job, part=part)
    repair_sha = sha(proof)
    if not apply:
        return dict(status='eligible', policy=POLICY, repair_sha256=repair_sha,
            description_chars=len(draft['description']), model_calls=0,
            stage=ident['stage'], part_index=ident['part_index'])
    if expected_repair_sha256 is not None and expected_repair_sha256 != repair_sha:
        raise ContractError('length_correction_preflight_changed')
    db.execute('INSERT INTO public.' + TABLE + '''
        (message_id,source_version,stage,part_index,source_sha256,policy,
         original_claim_token,original_request_id,original_input_sha256,
         original_identity_sha256,original_terminal_sha256,original_chars,
         correction_input_sha256,draft,repair_sha256)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
        (*key, ident['stage'], ident['part_index'], row['source_sha256'], POLICY, token,
         ident['request_id'], ident['input_sha256'], sha(ident), sha(core),
         len(draft['description']), page['input_sha256'], Jsonb(draft), repair_sha))
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='pending',error_type=NULL,"
        "retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s", key)
    _notify(db, row, request, 'queued')
    return dict(status='length_correction_queued', policy=POLICY, model_calls=0,
        repair_sha256=repair_sha, max_new_model_calls=1)


def plan(db, row):
    """A correction uses a saved result; no archive reread or second work queue."""
    import material_description_store as store
    if not available(db):
        return None
    job = store.begin(db, row)
    entry = _entry(db, row, job['stage'], job['next_part'])
    if not entry:
        return None
    if entry['source_sha256'] != row['source_sha256']:
        raise ContractError('length_correction_source_changed')
    if entry['state'] not in ('queued', 'issued') or entry['draft'] is None:
        raise ContractError('length_correction_budget_exhausted')
    part = _part(db, row, job['stage'], job['next_part'])
    page = correction_page(entry['draft'], part)
    if page['input_sha256'] != entry['correction_input_sha256']:
        raise ContractError('length_correction_input_changed')
    return dict(status='length_correction', job=job, page=page)


def claim(db, row, expected_job, page):
    import material_description_store as store
    import material_description_attempts as attempts
    job = store.begin(db, row)
    if canonical(job) != canonical(expected_job):
        raise ContractError('description_progress_changed')
    entry = _entry(db, row, job['stage'], job['next_part'])
    if not entry or entry['draft'] is None or entry['dispatched_token'] is not None:
        raise ContractError('length_correction_budget_exhausted')
    part = _part(db, row, job['stage'], job['next_part'])
    expected_page = correction_page(entry['draft'], part)
    if canonical(page) != canonical(expected_page) or page['input_sha256'] != entry['correction_input_sha256']:
        raise ContractError('length_correction_input_changed')
    if entry['state'] == 'queued':
        if (part['claim_token'], part['state'], part['error_type'], part['result']) != (
                entry['original_claim_token'], 'invalid', 'description_too_long', None):
            raise ContractError('length_correction_part_changed')
        token = uuid.uuid4()
        src = Source(row['owner'], row['peer'], row['message_id'], row['version'], row['source_sha256'], row['kind'])
        rid = request_identity(src, job['next_part'], dict(stage=job['stage'], cursor=job['cursor'],
            reduce_cursor=job['reduce_cursor'], correction=POLICY,
            original_claim_token=entry['original_claim_token']), page['input_sha256'],
            'describe' if job['stage'] == 0 else 'reduce')
        db.execute("UPDATE public.hermes_ext_material_description_parts SET claim_token=%s,request_id=%s,"
            "input_sha256=%s,state='claimed',error_type=NULL,claimed_until=now()+interval '5 minutes',"
            "attempts=attempts+1,updated_at=now() WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s",
            (token, rid, page['input_sha256'], row['message_id'], row['version'], job['stage'], job['next_part']))
        claimed = dict(status='claimed', claim_token=str(token), request_id=rid,
            input_sha256=page['input_sha256'], stage=job['stage'], part_index=job['next_part'])
        attempts.remember(db, row, claimed)
    elif entry['state'] == 'issued':
        # No provider dispatch happened. Preserve stable correction request identity.
        if part['state'] not in ('rejected', 'claimed'):
            raise ContractError('length_correction_attempt_unresolved')
        token = uuid.uuid4()
        updated = db.execute("UPDATE public.hermes_ext_material_description_parts SET claim_token=%s,"
            "state='claimed',error_type=NULL,claimed_until=now()+interval '5 minutes',attempts=attempts+1,updated_at=now() "
            "WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s "
            "AND ((state='claimed' AND claimed_until<now()) OR (state='rejected' AND error_type IN "
            "('provider_not_submitted','released_before_dispatch','contract_retry_queued','provider_rate_limited','provider_overloaded'))) RETURNING request_id,input_sha256",
            (token, row['message_id'], row['version'], job['stage'], job['next_part'])).fetchone()
        if not updated:
            raise ContractError('already_claimed_or_source_changed')
        claimed = dict(status='claimed', claim_token=str(token), request_id=updated[0],
            input_sha256=updated[1], stage=job['stage'], part_index=job['next_part'])
        attempts.remember(db, row, claimed)
    else:
        raise ContractError('length_correction_budget_exhausted')
    db.execute('UPDATE public.' + TABLE + " SET state='issued',correction_claim_token=%s,updated_at=now() "
        'WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s',
        (uuid.UUID(claimed['claim_token']), row['message_id'], row['version'], job['stage'], job['next_part']))
    return claimed


def guard_dispatch(db, row, token):
    if not available(db):
        return
    record = db.execute('SELECT state,dispatched_token FROM public.' + TABLE +
        ' WHERE correction_claim_token=%s FOR UPDATE', (token,)).fetchone()
    if not record:
        return
    if record[0] != 'issued' or record[1] is not None:
        raise ContractError('length_correction_budget_exhausted')
    db.execute('UPDATE public.' + TABLE + ' SET dispatched_token=%s,updated_at=now() '
        'WHERE correction_claim_token=%s', (token, token))


def after_finish(db, row, request, response):
    """One accepted part. No stored second publication or hidden paid loop."""
    if not available(db):
        return response
    token = uuid.UUID(request['claim_token'])
    record = db.execute('SELECT state FROM public.' + TABLE +
        ' WHERE correction_claim_token=%s FOR UPDATE', (token,)).fetchone()
    if not record:
        if (response.get('error_type') == 'description_too_long'
                and request.get('outcome') == 'result'):
            import material_description_contract_retry as contract_retry
            part=_part(db,row,*db.execute('SELECT stage,part_index FROM public.hermes_ext_material_description_parts WHERE claim_token=%s',(token,)).fetchone())
            if contract_retry.consumed(db,row,part['stage'],part['part_index'])>=contract_retry.MAX_REQUESTS:
                _notify(db,row,request)
                return dict(response,contract_budget_exhausted=True,retries_remaining=0)
            try:
                return _queue(db, row, request, completing_known_attempt=True)
            except ContractError as error:
                # An overlength string can also carry invalid secondary fields.
                # Keep the original terminal block; never roll back known delivery.
                _notify(db, row, request)
                return dict(response, length_correction_rejected=str(error))
        return response
    if response.get('status') == 'unknown':
        return response
    if response.get('status') == 'contract_retry_queued':
        db.execute('UPDATE public.' + TABLE + ' SET dispatched_token=NULL,updated_at=now() WHERE correction_claim_token=%s',(token,))
        return response
    if response.get('status') in ('not_submitted','rate_limited','provider_overloaded'):
        db.execute('UPDATE public.' + TABLE + ' SET dispatched_token=NULL,updated_at=now() '
            'WHERE correction_claim_token=%s', (token,))
        return response
    if response.get('status') == 'part_saved':
        raw = request['result']
        db.execute('UPDATE public.' + TABLE + " SET state='completed',draft=NULL,"
            'final_chars=%s,final_result_sha256=%s,updated_at=now() WHERE correction_claim_token=%s',
            (len(raw['description']), sha(raw), token))
        return dict(response, length_correction=POLICY, correction_complete=True)
    db.execute('UPDATE public.' + TABLE + " SET state='failed',draft=NULL,updated_at=now() "
        'WHERE correction_claim_token=%s', (token,))
    reason = response.get('error_type') or 'length_correction_failed'
    db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='blocked',error_type=%s,"
        "retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s",
        (reason, row['message_id'], row['version']))
    if reason == 'description_too_long':
        _notify(db, row, request, 'exhausted')
    return dict(response, status='blocked', error_type=reason, retry_allowed=False,
        length_correction=POLICY, correction_budget_exhausted=True)


def historical_receipt(db, request):
    """ACK the exact original overlength outcome after its part acquired a new claim."""
    from material_description_outcomes import identity
    if not available(db):
        return None
    token = uuid.UUID(request['claim_token'])
    record = db.execute('SELECT original_identity_sha256,original_terminal_sha256 FROM public.' + TABLE +
        ' WHERE original_claim_token=%s', (token,)).fetchone()
    if not record:
        return None
    ident = identity(request, request)
    if sha(ident) != record[0] or sha(payload_core(request)) != record[1]:
        raise ContractError('length_correction_historical_receipt_changed')
    return dict(status='already_recorded', receipt_accepted=True, result_preserved=False,
        correction_queued=True)


def repair(db, row, receipt, *, apply=False, expected_repair_sha256=None):
    from material_description_outcomes import identity, safe_payload, digest, terminal_core, OutcomeJournalError
    if apply and not expected_repair_sha256:
        raise ContractError('length_correction_preflight_required')
    try:
        ident = receipt['identity']
        payload = safe_payload(receipt['retained_terminal'])
        if (receipt.get('format') != 1 or ident != identity(ident, ident)
                or REVIEWED.get(ident['claim_token']) != digest(receipt)
                or receipt.get('outcome') != 'result' or payload.get('outcome') != 'result'
                or receipt.get('terminal_sha256') != digest(payload)
                or receipt.get('terminal_core_sha256') != digest(terminal_core(payload))
                or receipt.get('broker_status') not in ('blocked', 'already_recorded')
                or receipt.get('local_execution_finished', {}).get('reason') != 'transport_closed'):
            raise ValueError()
        finished = receipt['local_execution_finished']['at']; acked = receipt['acked_at']
        if any(type(x) not in (int, float) or not math.isfinite(x) or x <= 0 for x in (finished, acked)) or finished > acked:
            raise ValueError()
    except (KeyError, ValueError, TypeError, AttributeError, OutcomeJournalError, UnicodeError):
        raise ContractError('length_correction_receipt_not_verified') from None
    return queue(db, row, dict(ident, **payload), apply=apply,
        expected_repair_sha256=expected_repair_sha256)


def main(argv=None):
    import argparse
    import json
    from material_description_repair import load_receipt
    from material_description_protocol import call
    parser = argparse.ArgumentParser()
    for flag in ('owner', 'peer', 'message-id', 'version'):
        parser.add_argument('--' + flag, required=True, type=int)
    parser.add_argument('--claim-token', required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--expected-repair-sha256')
    args = vars(parser.parse_args(argv))
    if args['apply'] and not args['expected_repair_sha256']:
        parser.error('--apply requires --expected-repair-sha256 from a fresh preflight')
    receipt = load_receipt(args)
    print(json.dumps(call(dict(args, action='repair_length_description', receipt=receipt)), ensure_ascii=False))


if __name__ == '__main__':
    main()
