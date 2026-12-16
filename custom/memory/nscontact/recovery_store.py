"""Bounded compression recovery, immutable historical jobs and one winner.

All model work is performed by the worker. A slot admits one adapter execution;
it never inherits the legacy four-attempt retry loop. Historical unknown jobs,
attempts, owner decisions and receipts remain unchanged. New attempts use the
unsuperseded anchor as their immutable input template and a separate slot lease.
"""
from __future__ import annotations

from datetime import datetime, timezone, timedelta
import re
import uuid

from .adaptive_policy import (load_recovery_policy, validate_recovery_policy,
    recovery_policy_hash, recovery_retry_delay)
from .compression_config import model_profile, validate_secondary_size
from .core import canonical_json, digest, validate_summary, ContextError
from .model import CodexAdapter, ModelRequest
from .store import (Store, StoreError, _json, _ident, _bound_result_metadata,
    _metadata_matches_request, safely_retryable_compression_result)


_TRANSIENT_UNKNOWN = frozenset({
    'transport_connection_failed','transport_failed','transport_deadline',
    'stream_interrupted','stream_truncated_event','stream_final_response_missing',
    'stream_done_without_final','lease_expired_after_dispatch',
    'stream_line_too_large','stream_event_too_large','response_interrupted','response_too_large',
    'stream_invalid_json','stream_invalid_utf8','stream_invalid_event','stream_invalid_sse',
    'stream_sequence_invalid','stream_sequence_gap_or_duplicate','stream_output_item_invalid',
    'stream_output_item_duplicate','stream_text_delta_invalid','stream_multiple_final_events',
    'stream_output_items_missing','response_invalid_json','response_terminal_status_missing',
    'response_terminal_status_mismatch','response_content_encoding_unsupported',
})
# A bounded duplicate-compute authorization does not authorize another route,
# model identity or bypass a failed permission/source/configuration contract.
_NONRETRYABLE_RESULT_CODES = frozenset({
    'stream_response_id_changed','stream_model_changed','provider_model_mismatch',
    'model_unexpected_error','transport_route_invalid','input_token_accounting_mismatch',
    'model_limits_profile_mismatch','model_limits_route_mismatch','model_limits_stale',
    'model_input_exceeds_budget','model_credentials_invalid','model_catalog_invalid',
    'dispatch_guard_denied','dispatch_guard_failed','source_snapshot_changed',
    'selected_source_snapshot_changed','protected_fresh_boundary_changed',
    'compression_policy_snapshot_missing_or_changed','compression_mode_profile_snapshot_missing_or_changed',
    'instruction_snapshot_missing_or_changed','recovery_input_identity_changed',
})
_FAIL_REASONS = frozenset({
    'source_snapshot_changed','selected_source_snapshot_changed','protected_fresh_boundary_changed',
    'compression_policy_snapshot_missing_or_changed','compression_mode_profile_snapshot_missing_or_changed',
    'instruction_snapshot_missing_or_changed','secondary_view_changed','secondary_capacity_changed',
    'model_input_exceeds_budget','model_credentials_invalid','model_catalog_invalid',
    'secondary_size_invalid','summary_format_invalid','nonretryable_model_result',
    'generation_not_writable','memory_chain_changed','recovery_input_identity_changed',
    'publication_database_contract_invalid','dispatch_database_contract_invalid',
})


def _stamp(value):
    if isinstance(value,str):value=datetime.fromisoformat(value.replace('Z','+00:00'))
    if not isinstance(value,datetime) or value.tzinfo is None:
        raise StoreError('recovery_timestamp_invalid')
    return value


def _error(metadata, default='unresolved_model_outcome'):
    for key in ('error_code','error_type'):
        value=metadata.get(key)
        if isinstance(value,str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}',value):return value
    return default


def retry_authorized(metadata):
    if not isinstance(metadata,dict):return False
    if _error(metadata) in _NONRETRYABLE_RESULT_CODES:return False
    if safely_retryable_compression_result(metadata):return True
    if (metadata.get('outcome_known') is not False or metadata.get('dispatched') is not True
            or metadata.get('status')!='unknown'):
        return False
    code=_error(metadata)
    return (code in _TRANSIENT_UNKNOWN or bool(re.fullmatch(r'provider_http_(408|409|5[0-9][0-9])',code)))


def request_identity(job):
    """Bind every field that can change the selected input or wire request."""
    if job.get('kind') not in ('primary','secondary'):
        raise StoreError('recovery_requires_compression')
    meta=job.get('request_metadata') or {}
    instructions=meta.get('instructions')
    if (not isinstance(instructions,str) or not instructions.strip()
            or digest(instructions)!=meta.get('instructions_sha256')
            or digest(job['input_text'])!=job['input_sha256']):
        raise StoreError('recovery_input_identity_changed')
    try:
        profile=model_profile(meta['compression_policy'],job['kind'])
        request=ModelRequest(job['kind'],instructions,job['input_text'],'recovery-identity',1,'identity-only')
        wire=digest(canonical_json(CodexAdapter.wire_payload(request,profile)))
    except (ValueError,KeyError,TypeError):
        raise StoreError('recovery_input_identity_changed') from None
    probe={'request_hash':wire,'requested_model':profile.model,'wire_model':profile.wire_model,
           'reasoning_effort':profile.reasoning}
    if not _metadata_matches_request(dict(meta,wire_request_hash=wire),probe,job['kind']):
        raise StoreError('recovery_input_identity_changed')
    if meta.get('wire_request_hash') not in (None,wire):
        raise StoreError('recovery_input_identity_changed')
    fields={key:job.get(key) for key in ('owner_tg_user_id','peer_tg_user_id','generation_id','kind',
        'input_manifest','input_sha256','prompt_version','expected_previous_block_id')}
    fields['request']={key:meta.get(key) for key in ('instructions_sha256','compression_policy_sha256',
        'compression_profile','through_message_id','after_key','batch','format')}
    fields['wire_request_hash']=wire
    return digest(canonical_json(fields)),wire


class FamilyStore:
    def __init__(self, conn, *, clock=None):
        self.conn=conn;self.store=Store(conn);self.clock=clock

    def _now(self):
        # The test seam supplies only an aware clock, never a budget/policy
        # override. Production callers use the database's clock_timestamp().
        return _stamp(self.clock() if self.clock is not None else
            self.store._one('SELECT clock_timestamp() AS now')['now'])

    def get(self,family_id):
        return self.store._one('SELECT * FROM public.nscontact_recovery_families WHERE id=%s',(family_id,))

    def is_managed_job(self,job_id):
        return self.store._one('SELECT job_id FROM public.nscontact_recovery_members WHERE job_id=%s',(job_id,)) is not None

    def for_contact(self,owner,peer):
        return self.store._rows('''SELECT * FROM public.nscontact_recovery_families
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s ORDER BY created_at,id''',(owner,peer))

    def local_status(self,family_id):
        return self.store._rows("""SELECT phase,work_id,state,attempt,started_at,deadline,next_due_at,last_stage,last_diagnostics
            FROM public.nscontact_pg_recovery WHERE family_id=%s AND state IN ('waiting','stopped','running')
            ORDER BY phase""",(family_id,))

    def has_candidate_evidence(self,family_id):
        return bool(self.store._one("""SELECT 1 WHERE
            EXISTS(SELECT 1 FROM public.nscontact_recovery_candidates WHERE family_id=%s AND status='pending')
            OR EXISTS(SELECT 1 FROM public.nscontact_recovery_slots s JOIN public.nscontact_attempt_receipts r
               ON r.attempt_id=s.attempt_id AND r.status='completed' WHERE s.family_id=%s
               AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_candidates c WHERE c.receipt_id=r.id))""",
            (family_id,family_id)))

    def is_due(self,family_id):
        family=self.get(family_id)
        return bool(family and family['state']=='active' and not family['publication_blocked']
            and family['winner_receipt_id'] is None and family['next_due_at'] is not None
            and _stamp(family['next_due_at'])<=self._now())

    def _locked(self,family_id):
        result=self.store._one('SELECT * FROM public.nscontact_recovery_families WHERE id=%s FOR UPDATE',(family_id,))
        if not result:raise StoreError('recovery_family_missing')
        validate_recovery_policy(result['policy'])
        if result['policy_sha256']!=recovery_policy_hash(result['policy']):
            raise StoreError('recovery_policy_identity_changed')
        return result

    def _resolve(self,job):
        family=job.get('recovery_family_id')
        if family:return family
        row=self.store._one('SELECT family_id FROM public.nscontact_recovery_members WHERE job_id=%s',(job['id'],))
        if not row:raise StoreError('recovery_family_missing')
        return row['family_id']

    def _projection(self,slot,receipt=None):
        job=self.store.get_job(slot['job_id'])
        if not job:raise StoreError('recovery_input_job_missing')
        job=dict(job,attempt_id=slot['attempt_id'],lease_token=slot['lease_token'],lease_epoch=slot['lease_epoch'],
            lease_until=slot['lease_until'],worker_id=slot['worker_id'],state=slot['state'],
            request_metadata=dict(slot['request_metadata']),recovery_family_id=slot['family_id'],
            recovery_slot_id=slot['id'],recovery_ordinal=slot['ordinal'])
        if receipt:
            job.update(receipt_id=receipt['id'],result_text=receipt['result_text'],result_metadata=receipt['metadata'])
        return job

    def _slot(self,job,*,lock=False):
        slot=self.store._one('SELECT * FROM public.nscontact_recovery_slots WHERE id=%s'+(' FOR UPDATE' if lock else ''),
                             (job.get('recovery_slot_id'),))
        if (not slot or slot['family_id']!=job.get('recovery_family_id') or slot['job_id']!=str(job['id'])
                or slot['attempt_id']!=str(job.get('attempt_id')) or slot['lease_token']!=job.get('lease_token')):
            raise StoreError('recovery_attempt_identity_mismatch')
        return slot

    def ensure_family(self,anchor_job_id,policy=None):
        policy=validate_recovery_policy(load_recovery_policy() if policy is None else policy)
        policy_sha=recovery_policy_hash(policy)
        with self.conn.transaction():
            existing=self.store._one('SELECT * FROM public.nscontact_recovery_families WHERE anchor_job_id=%s',(anchor_job_id,))
            if existing:
                if existing['policy']!=policy:raise StoreError('recovery_family_policy_conflict')
                return existing
            anchor=self.store._one('SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE',(anchor_job_id,))
            if not anchor:raise StoreError('recovery_input_job_missing')
            # Another consumer can have created the family while this caller
            # waited for the immutable anchor. Recheck under that same lock.
            existing=self.store._one('SELECT * FROM public.nscontact_recovery_families WHERE anchor_job_id=%s',(anchor_job_id,))
            if existing:
                if existing['policy']!=policy:raise StoreError('recovery_family_policy_conflict')
                return existing
            if anchor['kind'] not in policy['kinds'] or anchor.get('superseded_by_job_id'):
                raise StoreError('recovery_requires_unsuperseded_compression')
            identity,_=request_identity(anchor)
            self.store._policy(anchor['owner_tg_user_id'],anchor['peer_tg_user_id'])
            self.store._executor(anchor['owner_tg_user_id'],anchor['peer_tg_user_id'])
            auth=self.store._one('SELECT * FROM public.nscontact_recovery_authorizations WHERE anchor_job_id=%s',(anchor_job_id,))
            if anchor['state']=='pending' and anchor['attempt_count']==0 and not auth:
                if (anchor['request_metadata'].get('recovery_policy')!=policy
                        or anchor['request_metadata'].get('recovery_policy_sha256')!=policy_sha):
                    raise StoreError('recovery_new_job_policy_snapshot_required')
                ids=[anchor['id']]
            elif anchor['state']=='unknown_outcome' and auth and auth['policy']==policy:
                ids=auth['historical_job_ids']
            else:
                raise StoreError('recovery_historical_authorization_required')
            jobs=self.store._rows('SELECT * FROM public.nscontact_jobs WHERE id=ANY(%s::uuid[]) ORDER BY id FOR UPDATE',(ids,))
            if len(jobs)!=len(ids):raise StoreError('recovery_member_missing')
            if auth:
                self._verify_authorized_history(auth,anchor,policy)
            attempts=self.store._rows('''SELECT a.* FROM public.nscontact_attempts a
                WHERE job_id=ANY(%s::uuid[]) ORDER BY created_at,id''',(ids,))
            if len(attempts)>8 or any(a['state'] in ('prepared','dispatched') for a in attempts):
                raise StoreError('recovery_historical_attempts_invalid')
            family_id=str(uuid.uuid5(uuid.NAMESPACE_URL,'urn:hermes_ext:recovery-family:v1:'+anchor['id']+':'+policy_sha))
            now=self._now()
            self.store._rows('''INSERT INTO public.nscontact_recovery_families
                (id,anchor_job_id,owner_tg_user_id,peer_tg_user_id,generation_id,kind,policy,policy_sha256,
                 identity_sha256,used_slots,created_at,updated_at)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                (family_id,anchor['id'],anchor['owner_tg_user_id'],anchor['peer_tg_user_id'],anchor['generation_id'],
                 anchor['kind'],_json(policy),policy_sha,identity,len(attempts),now,now))
            for job in jobs:
                try:member_identity,_=request_identity(job)
                except StoreError:member_identity=digest(canonical_json({'ineligible_historical_job':job['id']}))
                self.store._rows('''INSERT INTO public.nscontact_recovery_members(job_id,family_id,eligible_winner,identity_sha256)
                    VALUES(%s,%s,%s,%s)''',(job['id'],family_id,member_identity==identity,member_identity))
            for ordinal,attempt in enumerate(attempts,1):
                metadata=attempt.get('result_metadata') or {}
                if not metadata:
                    receipt=self.store._one('SELECT metadata FROM public.nscontact_attempt_receipts WHERE attempt_id=%s '
                        'ORDER BY received_at DESC,id DESC LIMIT 1',(attempt['id'],))
                    metadata=receipt['metadata'] if receipt else {}
                state={'not_submitted':'not_sent','rejected':'failed'}.get(attempt['state'],attempt['state'])
                self.store._rows('''INSERT INTO public.nscontact_recovery_slots
                    (id,family_id,ordinal,job_id,attempt_id,is_legacy,state,due_at,lease_token,lease_epoch,
                     request_metadata,result_metadata,created_at,dispatched_at,ended_at)
                    VALUES(%s,%s,%s,%s,%s,true,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                    (attempt['id'],family_id,ordinal,attempt['job_id'],attempt['id'],state,attempt['created_at'],
                     attempt['lease_token'],attempt['lease_epoch'],_json(attempt['request_metadata']),_json(metadata),
                     attempt['created_at'],attempt['dispatched_at'],attempt['finished_at'] or now))
            family=self._locked(family_id)
            self._ingest_locked(family)
            self._schedule_locked(self._locked(family_id))
            return self.get(family_id)

    def _verify_authorized_history(self,auth,anchor,policy):
        """Honor the owner's frozen history while accepting appended receipts.

        Existing jobs, attempts and receipts must be byte-identical to the
        approved snapshot. A late append-only receipt may add a candidate;
        it cannot change the packet identity or create another retry budget.
        The caller holds the historical job locks before this check.
        """
        from .recovery_authorization import OPERATION,preview_authorization
        approval=auth.get('approval') or {};entry=approval.get('entry')
        if (auth['policy']!=policy or auth['policy_sha256']!=recovery_policy_hash(policy)
                or approval.get('operation')!=OPERATION
                or approval.get('policy_sha256')!=auth['policy_sha256']
                or approval.get('possible_duplicate_provider_compute_acknowledged') is not True
                or not isinstance(entry,dict)
                or entry.get('anchor_job_id')!=anchor['id']
                or entry.get('historical_job_ids')!=auth['historical_job_ids']):
            raise StoreError('recovery_authorization_snapshot_invalid')
        current=preview_authorization(self.conn,anchor['id'],auth['historical_job_ids'])
        if any(current[key]!=entry.get(key) for key in ('anchor_job_id','historical_job_ids','jobs','attempts')):
            raise StoreError('recovery_authorization_snapshot_changed')
        current_receipts={row['id']:row for row in current['receipts']}
        if (not isinstance(entry.get('receipts'),list)
                or any(current_receipts.get(row.get('id'))!=row for row in entry['receipts'])):
            raise StoreError('recovery_authorization_snapshot_changed')

    def adopt_authorized_contact(self,owner,peer,policy=None):
        """Consume exact owner registrations before legacy unknown-job checks.

        This schedules saved approved work only. It does not claim a slot,
        perform HTTP or alter the historical rows. New contacts still enter
        atomically through enqueue_compression; unapproved unknowns stay held.
        """
        policy=validate_recovery_policy(load_recovery_policy() if policy is None else policy)
        registrations=self.store._rows('''SELECT a.anchor_job_id
            FROM public.nscontact_recovery_authorizations a
            JOIN public.nscontact_jobs j ON j.id=a.anchor_job_id
            LEFT JOIN public.nscontact_recovery_families f ON f.anchor_job_id=a.anchor_job_id
            WHERE j.owner_tg_user_id=%s AND j.peer_tg_user_id=%s AND f.id IS NULL
            ORDER BY a.created_at,a.anchor_job_id''',(owner,peer))
        return [self.ensure_family(row['anchor_job_id'],policy) for row in registrations]

    def _pending_candidate(self,family_id):
        return self.store._one('SELECT * FROM public.nscontact_recovery_candidates WHERE family_id=%s AND status=\'pending\' ORDER BY id LIMIT 1',(family_id,))

    def _valid_receipt(self,slot,receipt):
        member=self.store._one('SELECT eligible_winner FROM public.nscontact_recovery_members WHERE job_id=%s',(slot['job_id'],))
        if not member or not member['eligible_winner']:return False,'historical_member_identity_differs'
        job=self._projection(slot,receipt)
        try:
            _,wire=request_identity(job)
            metadata=dict(job['request_metadata'],wire_request_hash=wire)
            if (receipt['status']!='completed' or not Store._complete(receipt['result_text'],receipt['metadata'])
                    or not _metadata_matches_request(metadata,receipt['metadata'],job['kind'])):
                return False,'model_response_identity_mismatch'
            validate_summary(receipt['result_text'])
            if job['kind']=='secondary':validate_secondary_size(job['input_text'],receipt['result_text'])
        except (StoreError,ContextError,ValueError,KeyError,TypeError):
            return False,'model_result_acceptance_failed'
        payload={k:receipt[k] for k in ('source','status','result_text','metadata')}
        if digest(canonical_json(payload))!=receipt['receipt_sha256']:
            return False,'receipt_integrity_mismatch'
        return True,None

    def reassess_secondary_receipt(self,family_id,receipt_id,*,reason,apply=False):
        """Append a new assessment of one saved, previously rejected response.

        The old receipt, candidate, attempt and slot remain immutable. This is
        deliberately limited to the former upper size bound: a complete HTTP
        200 result that is shorter, but retained more than 78% of its input.
        It never dispatches a provider request or publishes a memory view.
        Normal candidate publication performs all current permission, model,
        generation and capacity checks again.
        """
        if (type(apply) is not bool or not isinstance(reason,str)
                or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}',reason)):
            raise StoreError('secondary_reassessment_reason_required')
        with self.conn.transaction():
            family=self._locked(family_id)
            if family['kind']!='secondary' or family['publication_blocked']:
                raise StoreError('secondary_reassessment_not_allowed')
            original=self.store._one('SELECT * FROM public.nscontact_attempt_receipts WHERE id=%s',(receipt_id,))
            slot=self.store._one('''SELECT * FROM public.nscontact_recovery_slots
                WHERE family_id=%s AND attempt_id=%s''',
                (family['id'],original['attempt_id'] if original else None))
            prior=self.store._one('''SELECT * FROM public.nscontact_recovery_candidates
                WHERE family_id=%s AND receipt_id=%s''',(family['id'],receipt_id))
            if (not original or not slot or not prior or prior['status']!='rejected'
                    or prior['reason']!='model_result_acceptance_failed'
                    or original['source'] not in ('model_result','late_result')
                    or original['metadata'].get('http_status')!=200):
                raise StoreError('secondary_reassessment_requires_saved_size_rejection')
            valid,error=self._valid_receipt(slot,original)
            if not valid:raise StoreError(error)
            job=self._projection(slot,original)
            if request_identity(job)[0]!=family['identity_sha256']:
                raise StoreError('recovery_input_identity_changed')
            size=validate_secondary_size(job['input_text'],original['result_text'])
            if len(original['result_text'])<=len(job['input_text'])*78//100:
                raise StoreError('secondary_reassessment_not_weak_reduction')
            assessment={'version':1,'policy':'secondary-positive-reduction-v1',
                'original_receipt_id':original['id'],
                'original_receipt_sha256':original['receipt_sha256'],'reason':reason}
            metadata=dict(original['metadata'],secondary_acceptance_reassessment=assessment)
            payload={'source':'reconciliation','status':'completed',
                'result_text':original['result_text'],'metadata':metadata}
            checksum=digest(canonical_json(payload))
            existing=self.store._one('''SELECT id FROM public.nscontact_attempt_receipts
                WHERE attempt_id=%s AND receipt_sha256=%s''',(original['attempt_id'],checksum))
            result={'family_id':family['id'],'original_receipt_id':original['id'],
                'attempts_used':family['used_slots'],'input_chars':len(job['input_text']),
                'output_chars':len(original['result_text']),'size_acceptance':size,
                'model_calls':0,'old_evidence_changed':False}
            if family['state']=='published':
                if existing and family['winner_receipt_id']==existing['id']:
                    return dict(result,status='already_published',receipt_id=existing['id'],
                        result_view_id=family['result_view_id'])
                raise StoreError('secondary_reassessment_family_already_published')
            if family['state'] not in ('blocked','candidate'):
                raise StoreError('secondary_reassessment_family_state_changed')
            generation=self.store._one('SELECT * FROM public.nscontact_generations WHERE id=%s FOR UPDATE',
                                      (family['generation_id'],))
            if not generation or generation['state'] not in ('building','ready','active'):
                raise StoreError('generation_not_writable')
            if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                raise StoreError('secondary_view_changed')
            from .secondary_segments import compose_secondary_view
            base_view=self.store._one('SELECT * FROM public.nscontact_views WHERE id=%s',
                (generation['active_view_id'],)) if generation['active_view_id'] else None
            try:
                compose_secondary_view(self.store.list_blocks(family['generation_id']),base_view,
                    job['input_manifest'],original['result_text'],expected_input_text=job['input_text'])
            except ContextError as exc:
                raise StoreError(str(exc)) from None
            self.store._policy(family['owner_tg_user_id'],family['peer_tg_user_id'])
            self.store._executor(family['owner_tg_user_id'],family['peer_tg_user_id'])
            if not apply:
                return dict(result,status='eligible_saved_result',receipt_id=existing['id'] if existing else None)
            receipt=self.store._append_receipt(original['attempt_id'],'reconciliation',
                original['result_text'],metadata,'completed')
            self._ingest_locked(family)
            refreshed=self._locked(family['id'])
            if refreshed['state']!='candidate':
                raise StoreError('secondary_reassessment_candidate_not_registered')
            return dict(result,status='candidate_registered',receipt_id=receipt['id'])

    def _restorable_secondary_reasons(self,family,job):
        reasons=['recovery_exhausted:family='+family['id']]
        review=(job.get('result_metadata') or {}).get('secondary_acceptance_reassessment')
        if isinstance(review,dict) and review.get('version')==1 and review.get('policy')=='secondary-positive-reduction-v1':
            original=self.store._one('SELECT * FROM public.nscontact_attempt_receipts WHERE id=%s',
                                    (review.get('original_receipt_id'),))
            if (not original or original['attempt_id']!=job['attempt_id']
                    or original['receipt_sha256']!=review.get('original_receipt_sha256')
                    or original['result_text']!=job['result_text']):
                raise StoreError('secondary_reassessment_provenance_invalid')
            reasons.append('recovery_blocked:family='+family['id'])
        return reasons

    def _ingest_locked(self,family):
        receipts=self.store._rows('''SELECT r.* FROM public.nscontact_attempt_receipts r
            JOIN public.nscontact_recovery_slots s ON s.attempt_id=r.attempt_id
            WHERE s.family_id=%s AND r.status='completed'
              AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_candidates c WHERE c.receipt_id=r.id)
            ORDER BY r.received_at,r.id''',(family['id'],))
        for receipt in receipts:
            slot=self.store._one('SELECT * FROM public.nscontact_recovery_slots WHERE attempt_id=%s',(receipt['attempt_id'],))
            valid,reason=self._valid_receipt(slot,receipt)
            if family['state']=='published':valid=False;reason='family_already_published'
            if family['publication_blocked']:valid=False;reason='family_requires_review'
            self.store._rows('''INSERT INTO public.nscontact_recovery_candidates(family_id,slot_id,receipt_id,status,reason)
                VALUES(%s,%s,%s,%s,%s) ON CONFLICT(receipt_id) DO NOTHING''',
                (family['id'],slot['id'],receipt['id'],'pending' if valid else 'rejected',reason))
        if family['state']!='published' and not family['publication_blocked'] and self._pending_candidate(family['id']):
            self.store._rows("UPDATE public.nscontact_recovery_families SET state='candidate',next_due_at=NULL,updated_at=%s WHERE id=%s",
                             (self._now(),family['id']))

    def _schedule_locked(self,family):
        if family['state'] in ('published','blocked') or self._pending_candidate(family['id']):return
        existing=self.store._one("SELECT * FROM public.nscontact_recovery_slots WHERE family_id=%s AND state IN ('pending','leased','dispatched') LIMIT 1",(family['id'],))
        if existing:
            if family['state']=='candidate':
                self.store._rows("UPDATE public.nscontact_recovery_families SET state='active',next_due_at=%s,updated_at=%s WHERE id=%s",
                    (existing['due_at'] if existing['state']=='pending' else None,self._now(),family['id']))
            return
        now=self._now();used=family['used_slots']
        credit=self.store._one('SELECT slot_id FROM public.nscontact_pg_slot_credits WHERE family_id=%s',(family['id'],))
        last=self.store._one("""SELECT * FROM public.nscontact_recovery_slots WHERE family_id=%s
            AND id IS DISTINCT FROM %s::uuid ORDER BY ordinal DESC LIMIT 1""",
            (family['id'],credit['slot_id'] if credit else None))
        evidence=(last or {}).get('result_metadata') or {}
        if used>=8:
            self.store._rows("""UPDATE public.nscontact_recovery_families SET state='exhausted',next_due_at=NULL,
                last_error_type=%s,last_result_metadata=%s,finished_at=coalesce(finished_at,%s),updated_at=%s WHERE id=%s""",
                (_error(evidence),_json(evidence),now,now,family['id']));return
        if last and not retry_authorized(evidence):
            self.store._rows("""UPDATE public.nscontact_recovery_families SET state='blocked',next_due_at=NULL,
                last_error_type=%s,last_result_metadata=%s,finished_at=%s,updated_at=%s WHERE id=%s""",
                (_error(evidence,'nonretryable_model_result'),_json(evidence),now,now,family['id']));return
        ended=_stamp(last['ended_at']) if last else now
        due=now if not last else ended+timedelta(seconds=recovery_retry_delay(used,evidence,now=ended))
        slot_id=str(uuid.uuid4())
        self.store._rows('''INSERT INTO public.nscontact_recovery_slots(id,family_id,ordinal,job_id,state,due_at,created_at)
            VALUES(%s,%s,%s,%s,'pending',%s,%s)''',(slot_id,family['id'],used+1+int(bool(credit)),family['anchor_job_id'],due,now))
        self.store._rows("""UPDATE public.nscontact_recovery_families SET state='active',next_due_at=%s,
            last_error_type=%s,last_result_metadata=%s,updated_at=%s WHERE id=%s""",
            (due,_error(evidence) if last else None,_json(evidence) if last else None,now,family['id']))

    def _finish_live_locked(self,slot,text,metadata):
        if slot['is_legacy'] or slot['state'] not in ('leased','dispatched'):return
        now=self._now()
        if metadata.get('outcome_known') is False:state='unknown_outcome';attempt_state='unknown_outcome'
        elif metadata.get('status')=='not_sent' and metadata.get('dispatched') is False:state='not_sent';attempt_state='not_submitted'
        elif metadata.get('status')=='completed' and Store._complete(text,metadata):state='completed';attempt_state='completed'
        else:state='failed';attempt_state='failed'
        self.store._rows('''UPDATE public.nscontact_attempts SET state=%s,result_text=%s,result_metadata=%s,
            error_type=%s,finished_at=%s WHERE id=%s''',(attempt_state,text,_json(metadata),_error(metadata) if state!='completed' else None,now,slot['attempt_id']))
        self.store._rows('''UPDATE public.nscontact_recovery_slots SET state=%s,result_metadata=%s,ended_at=%s,
            lease_until=NULL WHERE id=%s''',(state,_json(metadata),now,slot['id']))

    def _recover_locked(self,family):
        counts={'expired_not_sent':0,'expired_unknown':0}
        now=self._now()
        # A durable model receipt wins over crash/lease inference. Finish its
        # slot before considering the lease expired, even after a restart.
        saved=self.store._rows("""SELECT s.*,r.result_text AS saved_text,r.metadata AS saved_metadata
            FROM public.nscontact_recovery_slots s CROSS JOIN LATERAL (
                SELECT result_text,metadata FROM public.nscontact_attempt_receipts
                WHERE attempt_id=s.attempt_id AND source='model_result' ORDER BY received_at,id LIMIT 1
            ) r WHERE s.family_id=%s AND s.state IN ('leased','dispatched') FOR UPDATE OF s""",(family['id'],))
        for slot in saved:
            self._finish_live_locked(slot,slot['saved_text'],slot['saved_metadata'])
        slots=self.store._rows("SELECT * FROM public.nscontact_recovery_slots WHERE family_id=%s AND state IN ('leased','dispatched') AND lease_until<=%s FOR UPDATE",(family['id'],now))
        for slot in slots:
            sent=slot['state']=='dispatched'
            metadata=dict(status='unknown' if sent else 'not_sent',outcome_known=not sent,completed=False,
                dispatched=sent,retryable=not sent,error_code='lease_expired_after_dispatch' if sent else 'lease_expired_before_dispatch')
            self.store._append_receipt(slot['attempt_id'],'reconciliation',None,
                _bound_result_metadata(slot['request_metadata'],metadata),'unknown_outcome' if sent else 'not_sent')
            self._finish_live_locked(slot,None,metadata)
            counts['expired_unknown' if sent else 'expired_not_sent']+=1
        self._ingest_locked(family)
        self._schedule_locked(self._locked(family['id']))
        return counts

    def reconcile_contact(self,owner,peer):
        total={'expired_not_sent':0,'expired_unknown':0,'scheduled':0,'exhausted':0}
        # Do not take historical family locks on every scheduler tick. A
        # finished family can still have a draining older request.
        recoverable=self.store._rows("""SELECT f.id FROM public.nscontact_recovery_families f
            WHERE f.owner_tg_user_id=%s AND f.peer_tg_user_id=%s AND (
              EXISTS(SELECT 1 FROM public.nscontact_recovery_slots s WHERE s.family_id=f.id
                AND s.state IN ('leased','dispatched') AND (s.lease_until<=%s OR EXISTS(
                    SELECT 1 FROM public.nscontact_attempt_receipts r WHERE r.attempt_id=s.attempt_id
                    AND r.source='model_result')))
              OR EXISTS(SELECT 1 FROM public.nscontact_recovery_slots s JOIN public.nscontact_attempt_receipts r
                ON r.attempt_id=s.attempt_id AND r.status='completed' WHERE s.family_id=f.id AND
                NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_candidates c WHERE c.receipt_id=r.id))
              OR (f.state='active'
                  AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_slots s WHERE s.family_id=f.id
                             AND s.state IN ('pending','leased','dispatched'))))
            ORDER BY f.created_at,f.id""",(owner,peer,self._now()))
        for current in recoverable:
            with self.conn.transaction():
                if not self.store._one('SELECT id FROM public.nscontact_recovery_families WHERE id=%s FOR UPDATE SKIP LOCKED',
                                       (current['id'],)):
                    continue
                family=self._locked(current['id'])
                outcome=self._recover_locked(family)
                for name,value in outcome.items():total[name]+=value
                refreshed=self.get(family['id'])
                total['scheduled']+=int(refreshed['next_due_at'] is not None)
                total['exhausted']+=int(refreshed['state']=='exhausted')
        return total

    def preview_due(self,family_id):
        # A read-only projection lets the adapter identify its eventual wire
        # request without creating a physical attempt before the final guard.
        row=self.store._one("""SELECT s.* FROM public.nscontact_recovery_slots s
            JOIN public.nscontact_recovery_families f ON f.id=s.family_id
            WHERE s.family_id=%s AND s.state='pending' AND s.due_at<=%s
            AND f.state='active' AND NOT f.publication_blocked AND f.winner_receipt_id IS NULL""",
            (family_id,self._now()))
        if not row or self.has_candidate_evidence(family_id):
            return None
        job=self.store.get_job(row['job_id'])
        return dict(job,attempt_id=row['id'],recovery_family_id=row['family_id'],recovery_slot_id=row['id'],
            recovery_ordinal=row['ordinal'],recovery_preview=True,state='pending',
            request_metadata=dict(job['request_metadata'],recovery_family_id=row['family_id'],
                                  recovery_slot_id=row['id'],recovery_ordinal=row['ordinal']))

    def claim_preview(self,job,worker_id,lease_seconds=300):
        with self.conn.transaction():
            if job.get('recovery_preview') is not True:
                raise StoreError('recovery_preview_required')
            actual=self.claim_due(job['recovery_family_id'],worker_id,lease_seconds)
            if (not actual or actual['id']!=job['id'] or actual['recovery_slot_id']!=job['recovery_slot_id']
                    or actual['attempt_id']!=job['attempt_id']):
                raise StoreError('recovery_preview_no_longer_current')
            return actual

    def claim_due(self,family_id,worker_id,lease_seconds=300):
        if not isinstance(worker_id,str) or not worker_id or type(lease_seconds) not in (int,float) or lease_seconds<=0:
            raise StoreError('recovery_lease_arguments_invalid')
        with self.conn.transaction():
            family=self._locked(family_id);self._recover_locked(family);family=self._locked(family_id)
            if family['state']!='active' or family['winner_receipt_id'] is not None:return None
            if self._pending_candidate(family_id):return None
            self.store._policy(family['owner_tg_user_id'],family['peer_tg_user_id'])
            self.store._executor(family['owner_tg_user_id'],family['peer_tg_user_id'],shared=True)
            now=self._now()
            slot=self.store._one("SELECT * FROM public.nscontact_recovery_slots WHERE family_id=%s AND state='pending' AND due_at<=%s FOR UPDATE",(family_id,now))
            if not slot:return None
            credit=self.store._one('SELECT slot_id FROM public.nscontact_pg_slot_credits WHERE family_id=%s',(family_id,))
            if slot['ordinal']!=family['used_slots']+1+int(bool(credit)) or family['used_slots']>=8:
                raise StoreError('recovery_attempt_budget_invalid')
            anchor=self.store.get_job(family['anchor_job_id'])
            if request_identity(anchor)[0]!=family['identity_sha256']:raise StoreError('recovery_input_identity_changed')
            token=str(uuid.uuid4());epoch=slot['ordinal']
            metadata=dict(anchor['request_metadata'],recovery_family_id=family_id,recovery_slot_id=slot['id'],recovery_ordinal=slot['ordinal'])
            self.store._rows("""UPDATE public.nscontact_recovery_slots SET state='leased',attempt_id=id,worker_id=%s,
                lease_token=%s,lease_epoch=%s,lease_until=%s,request_metadata=%s WHERE id=%s""",
                (worker_id,token,epoch,now+timedelta(seconds=lease_seconds),_json(metadata),slot['id']))
            ordinal=self.store._one('SELECT coalesce(max(ordinal),0)+1 AS ordinal FROM public.nscontact_attempts WHERE job_id=%s',(anchor['id'],))['ordinal']
            self.store._rows('''INSERT INTO public.nscontact_attempts(id,job_id,ordinal,lease_token,lease_epoch,request_metadata,created_at)
                VALUES(%s,%s,%s,%s,%s,%s,%s)''',(slot['id'],anchor['id'],ordinal,token,epoch,_json(metadata),now))
            self.store._rows('''UPDATE public.nscontact_recovery_families SET used_slots=used_slots+1,next_due_at=NULL,updated_at=%s WHERE id=%s''',(now,family_id))
            return self._projection(self.store._one('SELECT * FROM public.nscontact_recovery_slots WHERE id=%s',(slot['id'],)))

    def heartbeat(self,job,lease_seconds=300):
        if type(lease_seconds) not in (int,float) or lease_seconds<=0:raise StoreError('invalid_lease_seconds')
        with self.conn.transaction():
            family=self._locked(self._resolve(job));slot=self._slot(job,lock=True);now=self._now()
            if (slot['state'] not in ('leased','dispatched') or _stamp(slot['lease_until'])<=now
                    or family['state'] in ('published','blocked')):raise StoreError('lease_lost')
            self.store._policy(family['owner_tg_user_id'],family['peer_tg_user_id'])
            self.store._executor(family['owner_tg_user_id'],family['peer_tg_user_id'],shared=True)
            self.store._rows('UPDATE public.nscontact_recovery_slots SET lease_until=%s WHERE id=%s',
                             (now+timedelta(seconds=lease_seconds),slot['id']))
            return True

    def mark_dispatched(self,job,request_metadata=None):
        with self.conn.transaction():
            family=self._locked(self._resolve(job));self._ingest_locked(family);family=self._locked(family['id'])
            slot=self._slot(job,lock=True);now=self._now()
            if (family['state']!='active' or family['winner_receipt_id'] is not None or self._pending_candidate(family['id'])):
                raise StoreError('recovery_family_not_dispatchable')
            if slot['state']!='leased' or _stamp(slot['lease_until'])<=now:raise StoreError('lease_lost')
            self.store._policy(family['owner_tg_user_id'],family['peer_tg_user_id'])
            self.store._executor(family['owner_tg_user_id'],family['peer_tg_user_id'],shared=True)
            generation=self.store._one('SELECT * FROM public.nscontact_generations WHERE id=%s FOR SHARE',(family['generation_id'],))
            if not generation or generation['state'] not in ('building','ready','active'):raise StoreError('generation_not_writable')
            metadata=dict(slot['request_metadata'] if request_metadata is None else request_metadata)
            projection=dict(self._projection(slot),request_metadata=metadata)
            if request_identity(projection)[0]!=family['identity_sha256']:raise StoreError('recovery_input_identity_changed')
            if job['kind']=='primary' and (generation['last_block_id']!=job['expected_previous_block_id']
                    or generation['through_key']!=metadata.get('after_key')):raise StoreError('memory_chain_changed')
            if job['kind']=='secondary' and generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                raise StoreError('secondary_view_changed')
            self.store._rows("UPDATE public.nscontact_attempts SET state='dispatched',dispatched_at=%s,request_metadata=%s WHERE id=%s AND state='prepared'",
                (now,_json(metadata),slot['attempt_id']))
            self.store._rows("UPDATE public.nscontact_recovery_slots SET state='dispatched',dispatched_at=%s,request_metadata=%s WHERE id=%s",
                (now,_json(metadata),slot['id']))
            return self._projection(self.store._one('SELECT * FROM public.nscontact_recovery_slots WHERE id=%s',(slot['id'],)))

    def record_result(self,job,*,result_text,result_metadata,status):
        if not isinstance(result_metadata,dict) or status not in ('completed','unknown_outcome','unknown','not_sent','rejected','failed','incomplete'):
            raise StoreError('recovery_result_invalid')
        # Persist the immutable receipt independently before waiting for
        # mutable family, generation or publication locks. A later tick can
        # reconcile its state without resending a request.
        with self.conn.transaction():
            slot=self._slot(job)
            metadata=_bound_result_metadata(slot['request_metadata'],result_metadata)
            if metadata.get('outcome_known') is False or metadata.get('status')=='unknown':
                status='unknown_outcome'
            receipt=self.store._append_receipt(slot['attempt_id'],'model_result',result_text,metadata,status)
        with self.conn.transaction():
            family=self._locked(self._resolve(job));slot=self._slot(job,lock=True)
            self._finish_live_locked(slot,result_text,metadata)
            self._ingest_locked(family)
            self._schedule_locked(self._locked(family['id']))
            current=self.get(family['id'])
            candidate=self.store._one('SELECT status FROM public.nscontact_recovery_candidates WHERE receipt_id=%s',(receipt['id'],))
            return dict(receipt_id=receipt['id'],family_id=family['id'],candidate=bool(candidate and candidate['status']=='pending'),
                        winner=current['winner_receipt_id']==receipt['id'],terminal=current['state'] in ('published','exhausted','blocked'))

    def candidate(self,family_id):
        with self.conn.transaction():
            family=self._locked(family_id);self._ingest_locked(family);family=self._locked(family_id)
            if family['state']=='published' or family['publication_blocked']:return None
            value=self._pending_candidate(family_id)
            if not value:return None
            slot=self.store._one('SELECT * FROM public.nscontact_recovery_slots WHERE id=%s',(value['slot_id'],))
            receipt=self.store._one('SELECT * FROM public.nscontact_attempt_receipts WHERE id=%s',(value['receipt_id'],))
            return self._projection(slot,receipt)

    def reject_candidate(self,job,receipt_id,reason):
        if reason not in ('summary_format_invalid','secondary_size_invalid','model_response_identity_mismatch','receipt_integrity_mismatch'):
            raise StoreError('recovery_candidate_rejection_reason_invalid')
        with self.conn.transaction():
            family=self._locked(self._resolve(job))
            self.store._rows("UPDATE public.nscontact_recovery_candidates SET status='rejected',reason=%s WHERE family_id=%s AND receipt_id=%s AND status='pending'",
                             (reason,family['id'],receipt_id))
            self._schedule_locked(self._locked(family['id']))
            return self.get(family['id'])

    def fail_family(self,job,reason):
        if reason not in _FAIL_REASONS:raise StoreError('recovery_failure_reason_invalid')
        with self.conn.transaction():
            family=self._locked(self._resolve(job))
            if family['state']=='published':return family
            now=self._now()
            self.store._rows("UPDATE public.nscontact_recovery_slots SET state='cancelled',ended_at=%s WHERE family_id=%s AND state='pending'",(now,family['id']))
            self.store._rows("UPDATE public.nscontact_recovery_families SET state='blocked',publication_blocked=true,next_due_at=NULL,last_error_type=%s,finished_at=%s,updated_at=%s WHERE id=%s",
                             (reason,now,now,family['id']))
            return self.get(family['id'])

    def _publication(self,job,receipt_id,kind):
        family=self._locked(self._resolve(job));self._ingest_locked(family);family=self._locked(family['id'])
        if family['kind']!=kind:raise StoreError('recovery_publication_kind_mismatch')
        if family['state']=='published':
            field='result_block_id' if kind=='primary' else 'result_view_id'
            table='nscontact_blocks' if kind=='primary' else 'nscontact_views'
            return family,None,self.store._one('SELECT * FROM public.'+table+' WHERE id=%s',(family[field],))
        if family['publication_blocked']:raise StoreError('recovery_family_requires_review')
        first=self._pending_candidate(family['id'])
        if not first or first['receipt_id']!=str(receipt_id):raise StoreError('recovery_earlier_candidate_required')
        slot=self.store._one('SELECT * FROM public.nscontact_recovery_slots WHERE id=%s',(first['slot_id'],))
        receipt=self.store._one('SELECT * FROM public.nscontact_attempt_receipts WHERE id=%s',(receipt_id,))
        if not self._valid_receipt(slot,receipt)[0]:raise StoreError('recovery_candidate_invalid')
        selected=self._projection(slot,receipt)
        if selected['id']!=str(job['id']) or selected['attempt_id']!=str(job['attempt_id']):raise StoreError('recovery_candidate_identity_mismatch')
        if request_identity(selected)[0]!=family['identity_sha256']:raise StoreError('recovery_input_identity_changed')
        self.store._policy(family['owner_tg_user_id'],family['peer_tg_user_id'])
        self.store._executor(family['owner_tg_user_id'],family['peer_tg_user_id'])
        self.store._rows("UPDATE public.nscontact_recovery_families SET state='candidate',winner_receipt_id=%s,winner_slot_id=%s WHERE id=%s",
                         (receipt_id,slot['id'],family['id']))
        return family,selected,None

    def _published(self,family,job,receipt_id,row):
        now=self._now();field='result_block_id' if family['kind']=='primary' else 'result_view_id'
        self.store._rows("UPDATE public.nscontact_recovery_candidates SET status='accepted' WHERE family_id=%s AND receipt_id=%s AND status='pending'",
                         (family['id'],receipt_id))
        self.store._rows("UPDATE public.nscontact_recovery_candidates SET status='rejected',reason='family_already_published' WHERE family_id=%s AND status='pending'",(family['id'],))
        self.store._rows("UPDATE public.nscontact_recovery_slots SET state='cancelled',ended_at=%s WHERE family_id=%s AND state='pending'",(now,family['id']))
        self.store._rows("UPDATE public.nscontact_recovery_families SET state='published',"+field+"=%s,next_due_at=NULL,finished_at=%s,updated_at=%s WHERE id=%s",
                         (row['id'],now,now,family['id']))
        if family['kind']=='secondary':
            for demand_id in job['request_metadata'].get('demand_ids',[]):
                demand=self.store._one('SELECT * FROM public.nscontact_secondary_demands WHERE id=%s FOR UPDATE',(demand_id,))
                own_reasons=self._restorable_secondary_reasons(family,job)
                if (demand and demand['state']=='blocked' and demand['completion_reason'] in own_reasons
                        and (demand['owner_tg_user_id'],demand['peer_tg_user_id'])==
                            (family['owner_tg_user_id'],family['peer_tg_user_id'])):
                    # The immutable view metadata retains the old state/reason.
                    # A blocked demand owned by any other operation stays put.
                    self.store._rows("""UPDATE public.nscontact_secondary_demands SET state='completed',
                        result_view_id=%s,completion_reason='accepted_secondary_recovery',completed_at=%s
                        WHERE id=%s AND state='blocked' AND completion_reason=%s""",
                        (row['id'],now,demand_id,demand['completion_reason']))
                else:
                    self.store.finish_secondary_request(demand_id,view_id=row['id'],reason='accepted_secondary_recovery')
        from .adaptive_alerts import suppress_pending_after_success
        suppress_pending_after_success(self.conn,{'id':family['id']})

    def publish_block_candidate(self,job,receipt_id,*,current_input_hash,metadata=None):
        with self.conn.transaction():
            family,selected,published=self._publication(job,receipt_id,'primary')
            if published:return published
            provenance=dict(metadata or {},recovery=dict(family_id=family['id'],receipt_id=str(receipt_id),
                slot_id=selected['recovery_slot_id'],ordinal=selected['recovery_ordinal'],
                winning_job_id=selected['id'],winning_attempt_id=selected['attempt_id']))
            return self.store._publish_block_locked(selected,expected_previous_block_id=selected['expected_previous_block_id'],
                current_input_hash=current_input_hash,metadata=provenance,
                finish=lambda row:self._published(family,selected,receipt_id,row))

    def publish_view_candidate(self,job,receipt_id,*,covered_block_ids,metadata=None):
        with self.conn.transaction():
            family,selected,published=self._publication(job,receipt_id,'secondary')
            if published:return published
            generation=self.store._one('SELECT active_view_id FROM public.nscontact_generations WHERE id=%s FOR UPDATE',(family['generation_id'],))
            if generation['active_view_id']!=selected['input_manifest'].get('input_view_id'):raise StoreError('secondary_view_changed')
            provenance=dict(metadata or {},recovery=dict(family_id=family['id'],receipt_id=str(receipt_id),
                slot_id=selected['recovery_slot_id'],ordinal=selected['recovery_ordinal'],
                winning_job_id=selected['id'],winning_attempt_id=selected['attempt_id']))
            restored=self.store._rows("""SELECT id,state,completion_reason,completed_at
                FROM public.nscontact_secondary_demands WHERE id=ANY(%s::uuid[])
                AND owner_tg_user_id=%s AND peer_tg_user_id=%s AND state='blocked'
                AND completion_reason=ANY(%s::text[]) ORDER BY id FOR UPDATE""",
                (selected['request_metadata'].get('demand_ids',[]),family['owner_tg_user_id'],
                 family['peer_tg_user_id'],self._restorable_secondary_reasons(family,selected)))
            if restored:provenance['recovery']['restored_secondary_demands']=restored
            return self.store._publish_view_locked(selected,covered_block_ids=covered_block_ids,metadata=provenance,
                finish=lambda row:self._published(family,selected,receipt_id,row))
