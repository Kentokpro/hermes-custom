"""Explicit recovery after a proven terminal PRIMARY failure.

This module only schedules one bounded child job. It never contacts a model,
resets attempts, changes a cursor, or retries an uncertain external action.
The operator must first diagnose the failure and provide an audit reason.
"""
from __future__ import annotations

from datetime import datetime, timezone

from .core import canonical_json, digest
from .policy import guard
from .store import Store, StoreError, compression_retry_policy
from .worker import Engine, one, source_lock


def retry_primary(db, job_id, reason: str, *, engine=None) -> dict:
    """Return the unique manual child, creating it only after current guards.

    Repeating the command is an observation of the same child, even if that
    child has since completed, failed, or become uncertain. A child cannot be
    used to manufacture an unlimited chain of fresh automatic retry budgets.
    All original jobs, attempts and response receipts remain unchanged.
    """
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 4000:
        raise StoreError('primary_retry_reason_required')
    engine = engine if engine is not None else Engine()
    prepared=_retry_primary_checked(db,job_id,reason,engine=engine)
    if 'existing' in prepared:return prepared['existing']
    proofs=engine.prepare_source_readiness(db,prepared['preflight'])
    return _retry_primary_checked(db,job_id,reason,engine=engine,original_proofs=proofs)['existing']


def _retry_primary_checked(db,job_id,reason,*,engine,original_proofs=None):
    # Run all terminal-outcome/cursor/policy checks again after original I/O.
    # The first transaction is read/lock-only and releases every row lock
    # before proof collection. The second is the only phase that may enqueue.
    store = Store(db, max_attempts=3)
    with db.transaction():
        original = store.get_job(job_id)
        if not original or original['kind'] != 'primary':
            raise StoreError('primary_retry_requires_primary_job')
        owner, peer = original['owner_tg_user_id'], original['peer_tg_user_id']
        lock = one(db, 'SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0)) AS acquired',
                   (f'nscontact:{owner}:{peer}',))
        if not lock['acquired']:
            raise StoreError('contact_executor_busy')
        original = one(db, 'SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE',
                       (original['id'],))
        if not original:
            raise StoreError('primary_retry_requires_primary_job')
        key = 'manual-primary:' + original['id']
        existing = one(db, '''SELECT * FROM public.nscontact_jobs
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND kind='primary'
              AND idempotency_key=%s''', (owner, peer, key))
        if existing:
            if (existing['request_metadata'].get('manual_retry_of') != original['id']
                    or any(existing[field] != original[field] for field in (
                        'generation_id', 'input_manifest', 'input_sha256', 'expected_previous_block_id'))):
                raise StoreError('manual_primary_retry_identity_conflict')
            # No new work is scheduled. Current source/policy may legitimately
            # differ after this child was queued; dispatch/publication guard it.
            return {'existing':existing}
        if original['request_metadata'].get('manual_retry_of'):
            raise StoreError('primary_manual_retry_child_exhausted')
        if original['request_metadata'].get('owner_successor_of'):
            raise StoreError('primary_owner_successor_requires_operator_review')
        if original['state'] not in ('failed', 'rejected'):
            raise StoreError('primary_retry_requires_known_terminal_failure')

        latest = one(db, '''SELECT * FROM public.nscontact_attempts
            WHERE job_id=%s ORDER BY ordinal DESC LIMIT 1 FOR UPDATE''', (original['id'],))
        if (not latest or latest['id'] != original['attempt_id']
                or latest['ordinal'] != original['attempt_count']):
            raise StoreError('primary_retry_attempt_evidence_missing')
        unresolved = one(db, '''SELECT id FROM public.nscontact_attempts
            WHERE job_id=%s AND state IN ('prepared','dispatched','unknown_outcome') LIMIT 1''',
            (original['id'],))
        result = original.get('result_metadata') or {}
        proven_not_submitted = (latest['state'] == 'not_submitted'
                                and latest['dispatched_at'] is None)
        if (unresolved or result.get('status') == 'unknown'
                or not (result.get('outcome_known') is True or proven_not_submitted)):
            raise StoreError('primary_retry_outcome_not_proven')

        competing = one(db, '''SELECT id FROM public.nscontact_jobs
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND kind='primary'
              AND superseded_by_job_id IS NULL
              AND id<>%s AND state IN ('pending','leased','dispatched','completed','unknown_outcome')
            LIMIT 1 FOR UPDATE''', (owner, peer, original['id']))
        if competing:
            raise StoreError('primary_retry_other_job_unresolved')

        # Use the same policy and source locks as normal publication. The
        # contact scheduler holds the matching advisory session lock, so it
        # cannot progress this contact while the manual decision is checked.
        store._policy(owner, peer)
        store._executor(owner, peer)
        guard(db, owner, peer, 'primary', config=engine.configuration())
        if original_proofs is not None:source_lock(db, owner, peer)
        generation = one(db, '''SELECT * FROM public.nscontact_generations
            WHERE id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE''',
            (original['generation_id'], owner, peer))
        if not generation or generation['state'] not in ('building', 'ready', 'active'):
            raise StoreError('generation_not_writable')
        metadata = original['request_metadata']
        if (generation['last_block_id'] != original['expected_previous_block_id']
                or canonical_json(generation['through_key']) != canonical_json(metadata.get('after_key'))):
            raise StoreError('primary_retry_cursor_changed')
        if (type(metadata.get('through_message_id')) is not int
                or metadata['through_message_id'] <= 0 or not isinstance(metadata.get('batch'), dict)):
            raise StoreError('primary_retry_input_metadata_missing')
        if digest(original['input_text']) != original['input_sha256']:
            raise StoreError('primary_retry_input_snapshot_corrupt')
        if original_proofs is None:return {'preflight':original}
        evidence = engine.selected_current(db, original,original_proofs=original_proofs)

        # Deliberately construct a fresh transport envelope from an allowlist.
        # Old request IDs, wire hashes, limits, tokens and model observations
        # belong to their original attempts and must not contaminate this one.
        from .prompts import PRIMARY, PRIMARY_VERSION
        from .compression_config import policy_hash, profile_snapshot
        compression = engine.compression_configuration()
        when = datetime.now(timezone.utc).isoformat()
        actor = one(db, 'SELECT current_user AS effective_role, session_user AS session_role')
        child_metadata = {
            'through_message_id': metadata['through_message_id'],
            'after_key': metadata.get('after_key'),
            'batch': metadata['batch'],
            'format': metadata.get('format', 'prepared-v1'),
            'instructions': PRIMARY,
            'instructions_sha256': digest(PRIMARY),
            'manual_retry_of': original['id'],
            'manual_retry_reason': reason.strip(),
            'manual_retry_at': when,
            'manual_retry_actor': actor,
            'manual_retry_previous_attempt_count': original['attempt_count'],
            'manual_retry_max_attempts': 4,
            'compression_policy': compression,
            'compression_policy_sha256': policy_hash(compression),
            'compression_profile': profile_snapshot(compression, 'primary'),
            'compression_retry_policy': compression_retry_policy(),
            'manual_retry_evidence': {
                'kind': 'last_attempt_not_submitted' if proven_not_submitted else 'known_terminal_result',
                'attempt_id': latest['id'], 'state': original['state'],
                'error_type': original['error_type'],
            },
            'manual_retry_source_checked_at': when,
            'manual_retry_input_hash': evidence['hash'],
        }
        child=store.enqueue(owner, peer, 'primary', generation_id=original['generation_id'],
            input_manifest=original['input_manifest'], input_text=original['input_text'],
            prompt_version=PRIMARY_VERSION, idempotency_key=key,
            expected_previous_block_id=original['expected_previous_block_id'],
            request_metadata=child_metadata)
        return {'existing':child}
