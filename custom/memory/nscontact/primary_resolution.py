"""Explicit owner decisions for unresolved primary computations.

Preview is read-only. Apply appends one owner decision and one successor, while
retaining the unknown job, attempt and receipts. It never calls a model. The
caller must separately verify the approved plan hash and obtain an explicit
acknowledgement of possible duplicate provider computation. Ordinary Hermes
cannot insert an owner decision; business guards still execute as Hermes.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import uuid

from psycopg.pq import TransactionStatus

from .compression_config import policy_hash, profile_snapshot
from .core import canonical_json, digest
from .original_proofs import OriginalProofs, _key
from .policy import guard
from .prompts import PRIMARY, PRIMARY_VERSION
from .store import Store, StoreError, _json, compression_retry_policy
from .worker import Engine, one, rows, source_lock


OPERATION = 'primary_unknown_successor'
ENTRY_KEYS = frozenset({
    'version', 'operation', 'request_id', 'original_job_id', 'original_attempt_id',
    'owner_tg_user_id', 'peer_tg_user_id', 'generation_id', 'reason', 'observed_at',
    'original_job_sha256', 'attempts', 'receipts', 'generation_sha256', 'executor_revision',
    'handler_config_sha256', 'compression_policy_sha256', 'compression_profile',
    'prompt_version', 'instructions_sha256', 'input_sha256', 'input_manifest_sha256',
    'input_chars', 'message_count', 'expected_previous_block_id', 'after_key',
    'through_message_id', 'selected_manifest_hash',
})


def _object_hash(value):
    return digest(canonical_json(value))


def _uuid(value, code):
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError, AttributeError):
        raise StoreError(code) from None


def _arguments(job_id, request_id, reason):
    job_id = _uuid(job_id, 'primary_resolution_invalid_job_id')
    request_id = _uuid(request_id, 'primary_resolution_invalid_request_id')
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 4000:
        raise StoreError('primary_resolution_reason_required')
    return job_id, request_id, reason.strip()


def plan_sha256(entry):
    """Hash the sanitized immutable plan, excluding only its acknowledgement."""
    if not isinstance(entry, dict) or set(entry) - {'approval'} != ENTRY_KEYS:
        raise StoreError('primary_resolution_invalid_plan')
    plan = {k: v for k, v in entry.items() if k != 'approval'}
    if type(plan.get('version')) is not int or plan['version'] != 1 or plan.get('operation') != OPERATION:
        raise StoreError('primary_resolution_invalid_plan')
    _arguments(plan['original_job_id'], plan['request_id'], plan['reason'])
    return _object_hash(plan)


def serialize_original_proofs(proofs):
    """Ephemeral pipe payload: verified identities only, never original text."""
    if not isinstance(proofs, OriginalProofs):
        raise StoreError('primary_resolution_original_proofs_required')
    fields = ('owner', 'peer', 'message_id', 'version', 'source_sha256')
    return [{'identity': dict(zip(fields, key)), 'proof': dict(proof)}
            for key, proof in sorted(proofs._proofs.items())]


def deserialize_original_proofs(value):
    """Accept only an exact proof envelope supplied by the trusted owner pipe."""
    if not isinstance(value, list):
        raise StoreError('primary_resolution_invalid_original_proofs')
    mapping = {}
    for item in value:
        if not isinstance(item, dict) or set(item) != {'identity', 'proof'}:
            raise StoreError('primary_resolution_invalid_original_proofs')
        try:
            key = _key(item['identity'])
        except (ValueError, TypeError):
            raise StoreError('primary_resolution_invalid_original_proofs') from None
        proof = item['proof']
        expected = {'status': 'ok', 'original_verified': True,
                    'version': item['identity']['version'],
                    'source_sha256': item['identity']['source_sha256']}
        if (proof != expected or type(proof.get('original_verified')) is not bool
                or type(proof.get('version')) is not int or key in mapping):
            raise StoreError('primary_resolution_invalid_original_proofs')
        mapping[key] = expected
    return OriginalProofs(mapping)


def _snapshot(db, job_id, *, lock=False):
    suffix = ' FOR UPDATE' if lock else ''
    job = one(db, '''SELECT j.*,
      encode(sha256(convert_to((to_jsonb(j)-'superseded_by_job_id')::text,'UTF8')),'hex') AS preserved_sha256,
      (j.lease_until IS NULL OR j.lease_until<=clock_timestamp()) AS lease_expired
      FROM public.nscontact_jobs j WHERE id=%s''' + suffix, (job_id,))
    if not job:
        raise StoreError('primary_resolution_job_not_found')
    attempts = rows(db, '''SELECT a.*,
      encode(sha256(convert_to(to_jsonb(a)::text,'UTF8')),'hex') AS preserved_sha256
      FROM public.nscontact_attempts a WHERE a.job_id=%s ORDER BY ordinal,id''', (job_id,))
    receipts = rows(db, '''SELECT r.*,
      encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') AS preserved_sha256
      FROM public.nscontact_attempt_receipts r JOIN public.nscontact_attempts a ON a.id=r.attempt_id
      WHERE a.job_id=%s ORDER BY a.ordinal,r.received_at,r.id''', (job_id,))
    return job, attempts, receipts


def _validate_unknown(job, attempts, receipts):
    if job['kind'] != 'primary' or job['state'] != 'unknown_outcome':
        raise StoreError('primary_resolution_requires_unknown_primary')
    if job.get('superseded_by_job_id'):
        raise StoreError('primary_resolution_already_has_successor')
    if not job['lease_expired']:
        raise StoreError('primary_resolution_original_lease_active')
    meta = job['request_metadata']
    if meta.get('owner_successor_of') or meta.get('manual_retry_of'):
        raise StoreError('primary_resolution_successor_chain_forbidden')
    if (not attempts or attempts[-1]['id'] != job['attempt_id']
            or attempts[-1]['ordinal'] != job['attempt_count']
            or attempts[-1]['state'] != 'unknown_outcome'
            or any(a['state'] in ('prepared', 'dispatched') for a in attempts)):
        raise StoreError('primary_resolution_attempt_evidence_inconsistent')
    if digest(job['input_text']) != job['input_sha256']:
        raise StoreError('primary_resolution_input_snapshot_corrupt')
    if (type(meta.get('through_message_id')) is not int or meta['through_message_id'] <= 0
            or not isinstance(meta.get('batch'), dict)):
        raise StoreError('primary_resolution_input_metadata_missing')
    if not receipts or not any(r['attempt_id'] == job['attempt_id'] for r in receipts):
        raise StoreError('primary_resolution_receipt_evidence_missing')
    for receipt in receipts:
        payload = {k: receipt[k] for k in ('source', 'status', 'result_text', 'metadata')}
        actual = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':'),
                                           ensure_ascii=False).encode()).hexdigest()
        if actual != receipt['receipt_sha256']:
            raise StoreError('primary_resolution_receipt_integrity_error')
        # A complete response attached to the current attempt deserves explicit
        # reconciliation or identity investigation, never another computation.
        if (receipt['attempt_id'] == job['attempt_id'] and receipt['status'] == 'completed'
                and Store._complete(receipt['result_text'], receipt['metadata'])):
            raise StoreError('primary_resolution_complete_receipt_requires_review')


def _generation(db, job, *, lock=False):
    value = one(db, '''SELECT * FROM public.nscontact_generations WHERE id=%s
       AND owner_tg_user_id=%s AND peer_tg_user_id=%s''' + (' FOR UPDATE' if lock else ''),
        (job['generation_id'], job['owner_tg_user_id'], job['peer_tg_user_id']))
    if not value or value['state'] not in ('building', 'ready', 'active'):
        raise StoreError('primary_resolution_generation_not_writable')
    if (value['last_block_id'] != job['expected_previous_block_id']
            or canonical_json(value['through_key']) != canonical_json(job['request_metadata'].get('after_key'))):
        raise StoreError('primary_resolution_cursor_changed')
    return value


def _generation_hash(generation):
    fields = ('id', 'owner_tg_user_id', 'peer_tg_user_id', 'reason', 'state', 'source_snapshot',
              'through_key', 'last_block_id', 'active_view_id', 'block_count', 'source_char_count')
    return _object_hash({k: generation[k] for k in fields})


def _evidence(job, attempts, receipts, generation, permission, engine):
    cfg = engine.configuration()
    policy = engine.compression_configuration()
    return {
        'original_job_id': job['id'], 'original_attempt_id': job['attempt_id'],
        'owner_tg_user_id': job['owner_tg_user_id'], 'peer_tg_user_id': job['peer_tg_user_id'],
        'generation_id': job['generation_id'], 'original_job_sha256': job['preserved_sha256'],
        'attempts': [{'id': a['id'], 'sha256': a['preserved_sha256']} for a in attempts],
        'receipts': [{'id': r['id'], 'attempt_id': r['attempt_id'], 'sha256': r['preserved_sha256'],
                      'receipt_sha256': r['receipt_sha256']} for r in receipts],
        'generation_sha256': _generation_hash(generation),
        'executor_revision': permission['executor_revision'],
        'handler_config_sha256': _object_hash(cfg),
        'compression_policy_sha256': policy_hash(policy),
        'compression_profile': profile_snapshot(policy, 'primary'),
        'prompt_version': PRIMARY_VERSION, 'instructions_sha256': digest(PRIMARY),
        'input_sha256': job['input_sha256'], 'input_manifest_sha256': _object_hash(job['input_manifest']),
        'input_chars': len(job['input_text']), 'message_count': len(job['input_manifest']['messages']),
        'expected_previous_block_id': job['expected_previous_block_id'],
        'after_key': job['request_metadata'].get('after_key'),
        'through_message_id': job['request_metadata']['through_message_id'],
        'selected_manifest_hash': job['input_manifest']['hash'],
    }


def _resolution(db, job_id, request_id, *, allow_missing=False):
    if allow_missing and one(db, "SELECT to_regclass('public.nscontact_primary_resolutions') AS relation")['relation'] is None:
        return None
    return one(db, '''SELECT * FROM public.nscontact_primary_resolutions
        WHERE id=%s OR original_job_id=%s ORDER BY id LIMIT 1''', (request_id, job_id))


def _result(db, resolution, *, replayed):
    child = Store(db).get_job(resolution['successor_job_id'])
    if not child:
        raise StoreError('primary_resolution_successor_missing')
    # No input, source manifest or model output crosses the owner helper pipe.
    return {'status': 'primary_successor_already_scheduled' if replayed else 'primary_successor_scheduled',
            'resolution_id': resolution['id'], 'original_job_id': resolution['original_job_id'],
            'old_outcome': 'unknown_outcome', 'job_id': child['id'],
            'job': {k: child[k] for k in ('id', 'kind', 'state', 'generation_id', 'attempt_count', 'input_sha256')},
            'model_calls': 0, 'automatic_retry_of_unknown': False, 'idempotent_replay': replayed}


def preview_primary(db, job_id, request_id, reason, *, engine=None):
    """Two read-only snapshots around original I/O; no lock spans that I/O."""
    job_id, request_id, reason = _arguments(job_id, request_id, reason)
    if not db.autocommit:
        raise StoreError('primary_resolution_requires_autocommit_connection')
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise StoreError('primary_resolution_preview_requires_idle_connection')
    engine = engine if engine is not None else Engine()
    with db.transaction():
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        db.execute("SET LOCAL TIME ZONE 'UTC'")
        existing = _resolution(db, job_id, request_id, allow_missing=True)
        if existing:
            saved = existing['approval']['plan']
            if (existing['id'] != request_id or existing['original_job_id'] != job_id
                    or saved['reason'] != reason):
                raise StoreError('primary_resolution_request_conflict')
            guard(db, existing['owner_tg_user_id'], existing['peer_tg_user_id'], 'primary', config=engine.configuration())
            return {'entry': saved, 'original_proofs': OriginalProofs({}), 'replayed': True,
                    'result': _result(db, existing, replayed=True)}
        job, attempts, receipts = _snapshot(db, job_id)
        _validate_unknown(job, attempts, receipts)
        permission = guard(db, job['owner_tg_user_id'], job['peer_tg_user_id'], 'primary', config=engine.configuration())
        generation = _generation(db, job)
        expected = _evidence(job, attempts, receipts, generation, permission, engine)
    proofs = engine.prepare_source_readiness(db, job)
    if not isinstance(proofs, OriginalProofs):
        raise StoreError('primary_resolution_original_proofs_required')
    with db.transaction():
        db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        db.execute("SET LOCAL TIME ZONE 'UTC'")
        current, attempts, receipts = _snapshot(db, job_id)
        _validate_unknown(current, attempts, receipts)
        permission = guard(db, current['owner_tg_user_id'], current['peer_tg_user_id'], 'primary', config=engine.configuration())
        generation = _generation(db, current)
        observed = _evidence(current, attempts, receipts, generation, permission, engine)
        if observed != expected:
            raise StoreError('primary_resolution_changed_during_preflight')
        selected = engine.selected_current(db, current, original_proofs=proofs)
        if selected['hash'] != current['input_manifest']['hash']:
            raise StoreError('primary_resolution_source_changed')
        plan = dict(version=1, operation=OPERATION, request_id=request_id, reason=reason,
                    observed_at=datetime.now(timezone.utc).isoformat(), **observed)
    plan_sha256(plan)
    return {'entry': plan, 'original_proofs': proofs, 'replayed': False}


def apply_primary(db, approved_entry, *, original_proofs, engine=None):
    """Apply an exact, explicitly acknowledged plan in one owner transaction.

    Caller obtains proofs immediately before this call from ordinary OS Hermes.
    Session must be an owner/superuser session able to SET LOCAL ROLE hermes.
    Source/policy/queue work always uses that restricted effective role. Only
    the immutable decision INSERT uses the owning session role.
    """
    checksum = plan_sha256(approved_entry)
    authorization = approved_entry.get('approval')
    if (not isinstance(authorization, dict)
            or set(authorization) != {'plan_sha256', 'possible_duplicate_provider_compute_acknowledged'}
            or authorization.get('plan_sha256') != checksum
            or authorization.get('possible_duplicate_provider_compute_acknowledged') is not True):
        raise StoreError('primary_resolution_explicit_acknowledgement_required')
    plan = {k: v for k, v in approved_entry.items() if k != 'approval'}
    if not db.autocommit:
        raise StoreError('primary_resolution_requires_autocommit_connection')
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise StoreError('primary_resolution_apply_requires_idle_connection')
    actor = one(db, '''SELECT current_user AS effective_role,session_user AS session_role,
        (SELECT rolsuper FROM pg_roles WHERE rolname=session_user) AS owner_session''')
    if actor['effective_role'] != actor['session_role'] or actor['owner_session'] is not True:
        raise StoreError('primary_resolution_owner_session_required')
    if not isinstance(original_proofs, OriginalProofs):
        raise StoreError('primary_resolution_original_proofs_required')
    engine = engine if engine is not None else Engine()
    with db.transaction():
        db.execute("SET LOCAL TIME ZONE 'UTC'")
        db.execute('SET LOCAL ROLE hermes')
        for key in ('nscontact-primary-resolution:' + plan['request_id'],
                    f"nscontact:{plan['owner_tg_user_id']}:{plan['peer_tg_user_id']}"):
            if not one(db, 'SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0)) AS acquired', (key,))['acquired']:
                raise StoreError('primary_resolution_contact_or_request_busy')
        existing = _resolution(db, plan['original_job_id'], plan['request_id'])
        if existing:
            if (existing['id'] != plan['request_id'] or existing['original_job_id'] != plan['original_job_id']
                    or existing['plan_sha256'] != checksum or existing['approval']['plan'] != plan):
                raise StoreError('primary_resolution_request_conflict')
            guard(db, existing['owner_tg_user_id'], existing['peer_tg_user_id'], 'primary', config=engine.configuration())
            return _result(db, existing, replayed=True)
        owner, peer = plan['owner_tg_user_id'], plan['peer_tg_user_id']
        source_lock(db, owner, peer)
        store = Store(db)
        store._policy(owner, peer)
        store._executor(owner, peer)
        job, attempts, receipts = _snapshot(db, plan['original_job_id'], lock=True)
        _validate_unknown(job, attempts, receipts)
        if (job['owner_tg_user_id'], job['peer_tg_user_id']) != (owner, peer):
            raise StoreError('primary_resolution_scope_conflict')
        generation = _generation(db, job, lock=True)
        permission = guard(db, owner, peer, 'primary', config=engine.configuration())
        observed = _evidence(job, attempts, receipts, generation, permission, engine)
        if any(plan.get(key) != value for key, value in observed.items()):
            raise StoreError('primary_resolution_approved_snapshot_changed')
        if one(db, '''SELECT id FROM public.nscontact_jobs WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
             AND kind IN ('primary','secondary') AND id<>%s AND superseded_by_job_id IS NULL
             AND state IN ('pending','leased','dispatched','completed','unknown_outcome') LIMIT 1''',
             (owner, peer, job['id'])):
            raise StoreError('primary_resolution_other_compression_unresolved')
        selected = engine.selected_current(db, job, original_proofs=original_proofs)
        if selected['hash'] != plan['selected_manifest_hash']:
            raise StoreError('primary_resolution_source_changed')
        cfg = engine.configuration()
        compression = engine.compression_configuration()
        if (_object_hash(cfg) != plan['handler_config_sha256']
                or policy_hash(compression) != plan['compression_policy_sha256']):
            raise StoreError('primary_resolution_configuration_changed')
        guard(db, owner, peer, 'primary', config=cfg)
        metadata = {
            'through_message_id': job['request_metadata']['through_message_id'],
            'after_key': job['request_metadata'].get('after_key'),
            'batch': job['request_metadata']['batch'],
            'format': job['request_metadata'].get('format', 'prepared-v1'),
            'instructions': PRIMARY, 'instructions_sha256': digest(PRIMARY),
            'owner_successor_of': job['id'], 'owner_resolution_id': plan['request_id'],
            'compression_policy': compression, 'compression_policy_sha256': policy_hash(compression),
            'compression_profile': profile_snapshot(compression, 'primary'),
            'compression_retry_policy': compression_retry_policy(),
        }
        child = store.enqueue(owner, peer, 'primary', generation_id=job['generation_id'],
            input_manifest=job['input_manifest'], input_text=job['input_text'], prompt_version=PRIMARY_VERSION,
            idempotency_key='owner-primary-successor:' + job['id'],
            expected_previous_block_id=job['expected_previous_block_id'], request_metadata=metadata)
        if (child['state'] != 'pending' or child['attempt_count'] != 0
                or child['request_metadata'] != metadata):
            raise StoreError('primary_resolution_successor_identity_conflict')
        audit = {'plan': plan, 'authorization': authorization,
                 'actor': {'session_role': actor['session_role'], 'effective_guard_role': 'hermes'}}
        db.execute('RESET ROLE')
        resolution = one(db, '''INSERT INTO public.nscontact_primary_resolutions
          (id,original_job_id,original_attempt_id,successor_job_id,owner_tg_user_id,peer_tg_user_id,
           generation_id,plan_sha256,approval)
          VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *''',
          (plan['request_id'], job['id'], job['attempt_id'], child['id'], owner, peer,
           job['generation_id'], checksum, _json(audit)))
        db.execute('SET LOCAL ROLE hermes')
        db.execute('UPDATE public.nscontact_jobs SET superseded_by_job_id=%s WHERE id=%s', (child['id'], job['id']))
        # Force the deferred relation checks before returning a successful
        # receipt; they also protect direct SQL and older runtimes at commit.
        db.execute('SET CONSTRAINTS nscontact_primary_resolution_decision_integrity_trg, '
                   'nscontact_primary_resolution_child_integrity_trg, '
                   'nscontact_superseded_primary_successor_fk IMMEDIATE')
        return _result(db, resolution, replayed=False)
