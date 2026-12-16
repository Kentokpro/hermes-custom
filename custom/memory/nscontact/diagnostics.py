"""Read-only acceptance and attempt evidence. Never retry or expose source text.

These projections separate a new structural check from an older review record.
A saved review attestation is evidence of that recorded scope, not a new semantic
assessment. Receipt eligibility is advisory; the existing reconciliation backend
must repeat its authorization, identity and publication guards before any write.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from collections.abc import Mapping
from datetime import datetime

from psycopg.rows import dict_row

from .store import Store, _metadata_matches_request
from .model import _returned_model_matches
from .activation_approvals import recorded_activation_approval


def _hash(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def _object(value):
    return value if isinstance(value, Mapping) else {}


def _code(value):
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_.:/+-]{1,200}', value) else None


def _count(value):
    return value if type(value) is int and value >= 0 else None


def _timestamp(value):
    # Only stored timestamps, never an arbitrary free-text note.
    if isinstance(value, str) and re.fullmatch(r'[0-9TZ:+. -]{10,40}', value):
        try:
            if datetime.fromisoformat(value).tzinfo is not None:
                return value
        except ValueError:
            pass
    return None


def _delay(value):
    if type(value) not in (int, float):
        return None
    try:
        return value if math.isfinite(value) and value >= 0 else None
    except OverflowError:
        return None


def acceptance_evidence(generation):
    """Project persisted acceptance separately from current structural validity.

    Blocks are immutable and append-only in a generation; the saved block count
    identifies a reviewed prefix. Do not promote a truthy string to confirmation,
    or a review of an older prefix to review of all currently published blocks.
    """
    report = _object(generation.get('validation_report'))
    activation = _object(report.get('activation'))
    note = activation.get('owner_review_note')
    note = note if isinstance(note, str) and note.strip() else None
    confirmed = activation.get('owner_review_confirmed') is True and note is not None
    owner_approval = recorded_activation_approval(generation)
    recorded_count = _count(activation.get('block_count'))
    current_count = _count(generation.get('block_count'))
    valid_scope = (recorded_count is not None and current_count is not None
                   and recorded_count <= current_count)
    recorded = bool(activation)
    if not recorded:
        status = 'no_saved_activation'
    elif not valid_scope:
        status = 'saved_activation_scope_inconsistent'
    elif confirmed:
        status = 'saved_activation_with_review_attestation'
    elif owner_approval is not None:
        status = 'saved_activation_with_owner_preapproval'
    elif generation.get('reason') == 'initial_import':
        status = 'saved_initial_activation_without_manual_review'
    else:
        status = 'saved_activation_without_review_attestation'
    return {
        'status': status,
        'generation_id': str(generation['id']),
        'generation_state': _code(generation.get('state')),
        'activation_recorded': recorded,
        'review_attestation_recorded': confirmed,
        'owner_activation_preapproval_recorded': owner_approval is not None,
        'owner_activation_authorization_id': owner_approval['authorization_id'] if owner_approval else None,
        'owner_activation_scope_sha256': owner_approval['scope_sha256'] if owner_approval else None,
        'recorded_scope_block_count': recorded_count,
        'current_block_count': current_count,
        'scope_consistent': valid_scope if recorded else None,
        'current_scope_matches_recorded': valid_scope and recorded_count == current_count,
        'blocks_added_since_recorded': current_count - recorded_count if valid_scope else None,
        'recorded_accepted_at': _timestamp(activation.get('accepted_at')),
        'recorded_checked_at': _timestamp(activation.get('checked_at')),
        'recorded_coverage_complete': activation.get('coverage_complete') is True,
        'recorded_source_readiness_checked': activation.get('source_readiness_checked') is True,
        'review_note_sha256': _hash(note) if note is not None else None,
        'review_note_chars': len(note) if note is not None else 0,
        'semantic_quality_checked_now': False,
        'scope_note': 'saved_attestation_only_not_a_new_or_exhaustive_semantic_review',
    }


def _metadata_evidence(value):
    value = _object(value)
    result = {k: _code(value.get(k)) for k in (
        'status', 'finish_reason', 'error_code', 'requested_model', 'returned_model',
        'reasoning_effort', 'response_id', 'provider_request_id', 'request_hash')}
    result.update({k: value.get(k) if type(value.get(k)) is bool else None for k in (
        'completed', 'dispatched', 'outcome_known', 'request_rejected', 'retryable')})
    result['http_status'] = _count(value.get('http_status'))
    result['retry_after_seconds'] = _delay(value.get('retry_after_seconds'))
    result['usage'] = {k: _count(_object(value.get('usage')).get(k)) for k in (
        'input_tokens', 'output_tokens', 'reasoning_tokens', 'cached_input_tokens', 'total_tokens')}
    events = value.get('protocol_events')
    result['protocol_event_count'] = len(events) if isinstance(events, list) else _count(events)
    return result


def _completed_binding(request, metadata, mode):
    """An inspection must not infer identity from missing legacy evidence."""
    expected_hash = request.get('wire_request_hash')
    if not isinstance(expected_hash, str) or not re.fullmatch(r'[0-9a-f]{64}', expected_hash):
        return False, 'wire_request_identity_missing'
    if metadata.get('request_hash') != expected_hash:
        return False, 'wire_request_identity_mismatch'
    profile = _object(request.get('compression_profile')) if 'compression_policy' in request else request
    expected = {
        'requested_model': profile.get('model'),
        'wire_model': profile.get('wire_model'),
        'reasoning_effort': profile.get('reasoning_effort'),
    }
    if any(not isinstance(v, str) or not v for v in expected.values()):
        return False, 'requested_profile_evidence_missing'
    if (not _metadata_matches_request(request, metadata, mode)
            or any(metadata.get(k) != v for k, v in expected.items())):
        return False, 'requested_profile_identity_mismatch'
    returned_model = metadata.get('returned_model')
    if ((returned_model is not None and not isinstance(returned_model, str))
            or not _returned_model_matches(returned_model, expected['wire_model'])):
        return False, 'returned_model_identity_mismatch'
    return True, None


def _rows(db, sql, args=()):
    with db.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def inspect_job(db, job_id):
    """Read one coherent snapshot. Caller must start a read-only transaction."""
    try:
        job_id = str(uuid.UUID(str(job_id)))
    except (ValueError, TypeError, AttributeError):
        raise ValueError('invalid_job_id') from None
    state = _rows(db, "SELECT current_setting('transaction_read_only') AS readonly, "
                     "current_setting('transaction_isolation') AS isolation, now() AS captured_at")[0]
    if state['readonly'] != 'on' or state['isolation'] not in ('repeatable read', 'serializable'):
        raise ValueError('diagnostics_requires_repeatable_read_only_transaction')
    found = _rows(db, '''SELECT id,owner_tg_user_id,peer_tg_user_id,generation_id,kind,state,
        attempt_id,attempt_count,error_type,input_sha256,request_metadata,result_metadata,superseded_by_job_id,
        length(result_text) AS result_chars,created_at,updated_at
        FROM public.nscontact_jobs WHERE id=%s''', (job_id,))
    if not found:
        raise ValueError('job_not_found')
    job = found[0]
    resolution_rows = _rows(db, '''SELECT r.id,r.original_job_id,r.original_attempt_id,
        r.successor_job_id,r.plan_sha256,r.created_at,j.state AS successor_state
        FROM public.nscontact_primary_resolutions r
        JOIN public.nscontact_jobs j ON j.id=r.successor_job_id
        WHERE r.original_job_id=%s OR r.successor_job_id=%s''',(job_id,job_id))
    resolution = ({k: str(v) if v is not None else None for k,v in resolution_rows[0].items()}
                  if resolution_rows else None)
    attempts = _rows(db, '''SELECT id,ordinal,state,error_type,created_at,dispatched_at,finished_at,
        length(result_text) AS result_chars,result_metadata
        FROM public.nscontact_attempts WHERE job_id=%s ORDER BY ordinal''', (job_id,))
    receipts = _rows(db, '''SELECT r.id,r.attempt_id,r.source,r.status,r.result_text,r.metadata,
        r.receipt_sha256,r.received_at FROM public.nscontact_attempt_receipts r
        JOIN public.nscontact_attempts a ON a.id=r.attempt_id WHERE a.job_id=%s
        ORDER BY a.ordinal,r.received_at,r.id''', (job_id,))
    eligible, receipt_output, corrupt = [], [], []
    for r in receipts:
        payload = {k: r[k] for k in ('source', 'status', 'result_text', 'metadata')}
        actual_hash = _hash(json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False))
        hash_valid = actual_hash == r['receipt_sha256']
        current_attempt = r['attempt_id'] == job['attempt_id']
        complete = r['status'] == 'completed' and Store._complete(r['result_text'], _object(r['metadata']))
        bound, identity_blocker = _completed_binding(
            _object(job['request_metadata']), _object(r['metadata']), job['kind'])
        bound = complete and bound
        candidate = (job['state'] == 'unknown_outcome' and job['superseded_by_job_id'] is None
                     and current_attempt and hash_valid and bound)
        if candidate:
            eligible.append(str(r['id']))
        if not hash_valid:
            corrupt.append(str(r['id']))
        receipt_output.append({
            'id': str(r['id']), 'attempt_id': str(r['attempt_id']),
            'source': _code(r['source']), 'status': _code(r['status']),
            'received_at': str(r['received_at']), 'result_chars': len(r['result_text'] or ''),
            'receipt_sha256': r['receipt_sha256'], 'receipt_hash_valid': hash_valid,
            'current_attempt': current_attempt, 'completed_identity_matches': bool(bound),
            'identity_blocker': identity_blocker,
            'eligible_for_explicit_reconciliation': bool(candidate),
            'evidence': _metadata_evidence(r['metadata']),
        })
    if corrupt:
        next_step = 'investigate_receipt_integrity_before_any_reconciliation'
        eligible = []
        for r in receipt_output:
            r['eligible_for_explicit_reconciliation'] = False
    elif job['superseded_by_job_id'] is not None:
        next_step = 'original_outcome_unknown_follow_owner_successor_late_receipts_for_review_only'
    elif job['state'] != 'unknown_outcome':
        next_step = 'job_is_not_an_unknown_outcome'
    elif eligible:
        next_step = 'explicit_reconcile_saved_receipt_then_repeat_publication_guards'
    else:
        next_step = 'operator_decision_required_no_proven_outcome_do_not_repeat_http'
    attempt_output = []
    for a in attempts:
        attempt_output.append({
            **{k: str(a[k]) if a[k] is not None else None for k in (
                'id', 'created_at', 'dispatched_at', 'finished_at')},
            'ordinal': a['ordinal'], 'state': _code(a['state']), 'error_type': _code(a['error_type']),
            'result_chars': a['result_chars'], 'evidence': _metadata_evidence(a['result_metadata']),
        })
    report = {
        'status': 'inspected', 'captured_at': str(state['captured_at']),
        'read_only': True, 'isolation': state['isolation'], 'model_calls': 0,
        'job': {**{k: str(job[k]) if job[k] is not None else None for k in (
            'id', 'generation_id', 'attempt_id', 'created_at', 'updated_at','superseded_by_job_id')},
            **{k: job[k] for k in ('owner_tg_user_id', 'peer_tg_user_id', 'kind', 'state',
                'attempt_count', 'input_sha256', 'result_chars')},
            'error_type': _code(job['error_type']),
            'result_evidence': _metadata_evidence(job['result_metadata'])},
        'attempts': attempt_output, 'receipts': receipt_output,
        'owner_resolution': resolution,
        'old_outcome_proven_by_owner_decision': False,
        'completed_receipts_for_explicit_reconciliation': eligible,
        'receipt_integrity_errors': corrupt, 'next_step': next_step,
        'automatic_retry_authorized': False,
        'policy_and_source_publication_guards_checked': False,
    }
    from .adaptive_diagnostics import attach_job_recovery
    return attach_job_recovery(db, report)
