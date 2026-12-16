"""Independent contact compression: durable jobs, fresh model calls, no Hermes Agent.

The daemon drains in-flight requests on SIGTERM. A contact's uncertain request is
never retried automatically and does not hold another contact's executor.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
import json
import logging
import os
import signal
import threading
import time
import uuid

import psycopg
from psycopg.rows import dict_row
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from .config import load_config, ConfigurationError
from .compression_config import (load_compression_config, validate_compression_config,
    model_profile, policy_hash, profile_snapshot, secondary_bounds, secondary_instructions, validate_secondary_size)
from .core import (BANGKOK, ContextError, aware_date, canonical_json, choose_batch, digest,
                   day_segments, manifest, split_fresh, validate_summary)
from .model import CodexAdapter, DispatchDenied, ModelProfile, ModelRequest, count_input_tokens
from .original_proofs import OriginalProofRecorder
from .policy import PolicyDenied, guard
from .prompts import PRIMARY, PRIMARY_VERSION, SECONDARY, SECONDARY_VERSION, REPLY
from .readiness import inspect as inspect_readiness
from .sources import load_messages
from .secondary_planning import CAPACITY_REASONS, limit_identity, plan_secondary_text
from .store import (Store, StoreError, COMPRESSION_RETRY_POLICY,
    compression_retry_policy, has_compression_retries, valid_compression_retry_policy)

DSN = 'dbname=hermes_ext user=hermes host=/var/run/postgresql'
LOG = logging.getLogger('hermes_ext-contact-memory')
# Context-specific capacity findings are automatically rechecked after source or
# limit changes; they must not permanently disable all later secondary work.
SECONDARY_FRESH_CAPACITY_REASON = 'fresh_context_at_secondary_threshold'


def connect():
    return psycopg.connect(DSN, autocommit=True, row_factory=dict_row,
        options='-c statement_timeout=60000 -c lock_timeout=15000 -c application_name=nscontact-memory')


def _plain(value):
    if isinstance(value, (uuid.UUID, datetime)):
        return value.isoformat() if isinstance(value, datetime) else str(value)
    if isinstance(value, dict): return {k:_plain(v) for k,v in value.items()}
    if isinstance(value, (tuple,list)): return [_plain(v) for v in value]
    return value


def one(db, sql, args=()):
    with db.cursor(row_factory=dict_row) as cur:
        cur.execute(sql,args)
        row=cur.fetchone()
        return _plain(row) if row else None


def rows(db, sql, args=()):
    with db.cursor(row_factory=dict_row) as cur:
        cur.execute(sql,args)
        return [_plain(row) for row in cur.fetchall()]


def chronological_key(value):
    return aware_date(value['sent_at']), int(value['telegram_id'])


def source_lock(db, owner, peer):
    # Existing source triggers take this same row lock, so the hash below and
    # publication observe one protected source state. No lock spans model HTTP.
    db.execute('''INSERT INTO public.dialog_source_versions(owner_tg_user_id,peer_tg_user_id)
        VALUES(%s,%s) ON CONFLICT DO NOTHING''',(owner,peer))
    db.execute('''SELECT revision FROM public.dialog_source_versions
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE''',(owner,peer)).fetchone()


def memory_units(blocks, view=None):
    """Every current unit carries the exact primary block IDs it represents."""
    units=[];covered=0
    if view:
        ids=[str(x) for x in view['covered_block_ids']]
        if ids != [str(b['id']) for b in blocks[:len(ids)]]:
            raise ContextError('secondary_view_not_prefix')
        units.append({'ids':ids,'text':view['summary_text'],'view_id':str(view['id'])})
        covered=len(ids)
    for block in blocks[covered:]:
        units.append({'ids':[str(block['id'])],'text':block['summary_text'],'view_id':None})
    return units


def select_secondary(blocks, view, limits):
    """Largest fitting prefix, extending a prior compact view without losing tail blocks."""
    units=memory_units(blocks,view);selected=[];ids=[];capacity=None
    for unit in units:
        proposal='\n\n'.join(x['text'] for x in selected+[unit])
        # A one-character old view cannot shrink on its own, but must not
        # prevent combining that intact prefix with a later primary block.
        if len(proposal)<2:
            selected.append(unit);ids.extend(unit['ids']);continue
        proposal_capacity=plan_secondary_text(proposal,limits)
        if not proposal_capacity['fits']:
            if not selected:
                raise ContextError('memory_unit_exceeds_secondary_output_budget'
                    if proposal_capacity['input_fits'] else 'memory_unit_exceeds_model_window')
            break
        selected.append(unit);ids.extend(unit['ids']);capacity=proposal_capacity
    if not selected: return None
    if capacity is None: raise ContextError('memory_unit_exceeds_secondary_output_budget')
    text='\n\n'.join(x['text'] for x in selected)
    covered=blocks[:len(ids)]
    evidence={'version':'memory-view-v1','block_ids':ids,
        'blocks':[{'id':str(b['id']),'summary_sha256':b['summary_sha256']} for b in covered],
        'input_view_id':str(view['id']) if view else None,
        'input_view_sha256':view['summary_sha256'] if view else None,
        'text_hash':digest(text),'chars':len(text),'capacity_plan':capacity}
    return text,evidence


class LeaseHeartbeat:
    def __init__(self, connection_factory, job, seconds):
        self.factory=connection_factory;self.job=job;self.seconds=seconds
        self.stopped=threading.Event();self.lost=threading.Event();self.thread=None

    def __enter__(self):
        def beat():
            while not self.stopped.wait(min(30,max(1,self.seconds/3))):
                try:
                    with self.factory() as db:
                        Store(db).heartbeat(self.job['id'],self.job['lease_token'],self.seconds)
                except Exception:
                    self.lost.set()
                    # Continue receiving a submitted response as evidence. A lost
                    # lease removes publication rights, not the value of a receipt.
                    return
        self.thread=threading.Thread(target=beat,name='contact-lease',daemon=True)
        self.thread.start();return self

    def __exit__(self,*_):
        self.stopped.set();self.thread.join(timeout=20)


class Engine:
    def __init__(self, connection_factory=connect, *, config_loader=load_config,
                 adapter_factory=None, source_loader=load_messages, readiness=inspect_readiness,
                 stopping=None, compression_config_loader=load_compression_config):
        self.factory=connection_factory;self.config_loader=config_loader
        self.adapter_factory=adapter_factory;self.load=source_loader;self.readiness=readiness
        self.stopping=stopping if stopping is not None else threading.Event()
        self.worker_id='contact-memory-'+str(uuid.uuid4())
        self.compression_config_loader=compression_config_loader

    def configuration(self): return self.config_loader()

    def compression_configuration(self):
        return validate_compression_config(self.compression_config_loader())

    def job_policy(self,job):
        try:current=self.compression_configuration()
        except ConfigurationError:
            raise ContextError('compression_policy_snapshot_missing_or_changed') from None
        saved=job['request_metadata'].get('compression_policy')
        if (saved!=current or job['request_metadata'].get('compression_policy_sha256')!=policy_hash(current)):
            raise ContextError('compression_policy_snapshot_missing_or_changed')
        if job['request_metadata'].get('compression_profile')!=profile_snapshot(current,job['kind']):
            raise ContextError('compression_mode_profile_snapshot_missing_or_changed')
        saved_retry=job['request_metadata'].get('compression_retry_policy')
        if saved_retry is not None and not valid_compression_retry_policy(saved_retry):
            raise ContextError('compression_retry_policy_snapshot_invalid')
        return current

    def adapter(self,cfg,*,mode):
        profile=(ModelProfile(cfg['model'],cfg['reasoning']) if mode=='reply'
                 else model_profile(self.compression_configuration(),mode))
        profile.validate()
        if self.adapter_factory:
            return self.adapter_factory(dict(cfg,model=profile.model,reasoning=profile.reasoning))
        return CodexAdapter.from_config(dict(model=profile.model,provider=cfg['provider'],
            reasoning_effort=profile.reasoning,timeout_seconds=cfg['model_timeout_seconds']))

    def latest(self,db,owner,peer):
        return int(one(db,'''SELECT COALESCE(max(tg_message_id),0) AS through
            FROM public.conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',
            (owner,peer))['through'])

    def generation(self,db,owner,peer,*,rebuild=False):
        store=Store(db);compression=self.compression_configuration()
        with db.transaction():
            acquired=one(db,'SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0)) AS acquired',
                (f'nscontact:{owner}:{peer}',))
            if not acquired['acquired']:raise StoreError('contact_executor_busy')
            guard(db,owner,peer,'primary',config=self.configuration())
            executor=store.ensure_executor(owner,peer)
            building=one(db,'''SELECT * FROM public.nscontact_generations
                WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND state IN ('building','ready')
                ORDER BY created_at DESC LIMIT 1 FOR UPDATE''',(owner,peer))
            if building: return building,None
            if executor['active_generation_id'] and not rebuild:
                return one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s',
                           (executor['active_generation_id'],)),None
            legacy=one(db,'''SELECT 1 AS present FROM public.dialog_context_summaries
                WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',(owner,peer))
            if legacy and not rebuild and not executor['active_generation_id']:
                return None,'legacy_rebuild_requires_explicit_start'
            imported=one(db,'SELECT public.hermes_ext_contact_import_state(%s,%s) AS state',(owner,peer))
            if imported['state']!='done': return None,'waiting_import'
            through=self.latest(db,owner,peer)
            if not through: return None,'waiting_initial_messages'
            snapshot=dict(version='generation-source-v1',through_message_id=through,
                frozen_at=datetime.now(timezone.utc).isoformat(),timezone='Asia/Bangkok',
                format='prepared-v1',compression_policy_at_creation=compression,
                compression_policy_sha256_at_creation=policy_hash(compression),
                compression_profiles_at_creation={mode:profile_snapshot(compression,mode) for mode in ('primary','secondary')})
            return store.create_generation(owner,peer,snapshot,
                'legacy_rebuild' if rebuild else 'initial_import'),None

    def replace_ready_generation(self,db,owner,peer,*,expected_candidate,request_id,reason):
        """Explicit owner operation; schedules a new candidate without accepting it."""
        if db.info.transaction_status != TransactionStatus.IDLE:
            raise ContextError('original_verification_requires_idle_connection')
        if self.stopping.is_set():raise PolicyDenied('worker_draining')
        cfg=self.configuration();compression=self.compression_configuration()
        guard(db,owner,peer,'primary',config=cfg)
        store=Store(db)
        prior=store.inspect_ready_replacement(owner,peer,expected_candidate=expected_candidate,
            request_id=request_id,reason=reason,handler_config=cfg)
        if prior['replayed']:
            return dict(status='rebuild_replacement_already_scheduled',generation=prior['generation'],
                superseded_generation_id=prior['generation']['source_snapshot']['rebuild_replacement']['expected_candidate_id'],
                idempotent_replay=True,model_calls=0)
        through=self.latest(db,owner,peer)
        if not through:raise StoreError('rebuild_source_scope_invalid')
        # Full source readiness and original I/O run without row locks. Store
        # repeats the gate under the source lock using only exact cached proofs.
        proofs=self.prepare_source_readiness(db,dict(owner_tg_user_id=owner,peer_tg_user_id=peer,
            request_metadata=dict(through_message_id=through,after_key=None)))
        current_cfg=self.configuration();current_compression=self.compression_configuration()
        if current_cfg!=cfg or current_compression!=compression:
            raise StoreError('rebuild_configuration_changed_during_preflight')
        if self.stopping.is_set():raise PolicyDenied('worker_draining')
        saved=store.replace_ready_generation(owner,peer,expected_candidate=expected_candidate,
            request_id=request_id,reason=reason,expected_snapshot=prior['generation'],
            through_message_id=through,original_proofs=proofs,compression_policy=current_compression,
            handler_config=current_cfg,expected_executor_revision=prior['executor_revision'])
        return dict(status=('rebuild_replacement_already_scheduled' if saved['replayed'] else 'rebuild_replacement_scheduled'),
            generation=saved['generation'],superseded_generation_id=prior['generation']['id'],
            idempotent_replay=saved['replayed'],model_calls=0)

    def freeze_initial_target(self,db,generation,source):
        if generation['state']=='active' or 'initial_target_ids' in generation['source_snapshot']:
            return generation
        prefix,fresh=split_fresh(source)
        with db.transaction():
            current=one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s FOR UPDATE',(generation['id'],))
            snapshot=current['source_snapshot']
            if 'initial_target_ids' not in snapshot:
                snapshot=dict(snapshot,initial_target_ids=[m.source_id for m in prefix],
                    initial_target_hash=manifest(prefix)['hash'],
                    initial_fresh_boundary=fresh[0].evidence() if fresh else None)
                db.execute('UPDATE public.nscontact_generations SET source_snapshot=%s WHERE id=%s',
                    (Jsonb(snapshot),generation['id']))
                current['source_snapshot']=snapshot
            return current

    def eligible(self,source,generation):
        prefix,_=split_fresh(source)
        if generation['through_key']:
            after=chronological_key(generation['through_key'])
            prefix=[m for m in prefix if (m.sent_at,m.telegram_id)>after]
        if generation['state']!='active' and 'initial_target_ids' in generation['source_snapshot']:
            wanted=set(generation['source_snapshot']['initial_target_ids'])
            prefix=[m for m in prefix if m.source_id in wanted]
        return prefix

    def cancel_obsolete(self,db,job,reason,*,failed=False):
        with db.transaction():
            current=one(db,'SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE',(job['id'],))
            if (current['lease_token']!=job['lease_token'] or
                    current['state'] not in ('leased','completed')):
                raise StoreError('cannot_cancel_uncertain_or_superseded_job')
            db.execute('''UPDATE public.nscontact_jobs SET state=%s,error_type=%s,lease_until=NULL,
                finished_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=%s''',
                ('failed' if failed else 'cancelled',reason,job['id']))

    def queue_terminal_alerts(self,db,owner,peer):
        # The model receipt/terminal job already committed. Notification failure
        # is retried by the next cycle without repeating a model operation.
        try:
            return Store(db).reconcile_compression_alerts(owner_id=owner,peer_id=peer)
        except psycopg.Error as exc:
            LOG.error('compression_alert_queue_failed contact=%s error_type=%s',
                (owner,peer),type(exc).__name__)
            return {'status':'alert_queue_deferred','error_type':type(exc).__name__}

    def block_terminal_secondary(self,db,job,reason):
        if job['kind']!='secondary': return
        current=Store(db).get_job(job['id'])
        if current['state'] not in ('failed','rejected','cancelled'): return
        for demand_id in current['request_metadata'].get('demand_ids',[]):
            Store(db).finish_secondary_request(demand_id,blocked=True,
                reason=reason+':job='+job['id'])

    def prepare_source_readiness(self,db,job):
        # No source/job/policy row locks may span broker file verification.
        # Injected readiness implementations must accept verify_original just
        # like the production inspector; there is no fallback to a ready flag.
        if db.info.transaction_status != TransactionStatus.IDLE:
            raise ContextError('original_verification_requires_idle_connection')
        meta=job['request_metadata'];owner=job['owner_tg_user_id'];peer=job['peer_tg_user_id']
        guard(db,owner,peer,'primary',config=self.configuration())
        recorder=OriginalProofRecorder()
        ready=self.readiness(db,owner,peer,meta['through_message_id'],after=meta.get('after_key'),
            verify_original=recorder.verify)
        if ready['status']!='ready': raise ContextError('sources_not_ready:'+ready['status'])
        return recorder.finish()

    def selected_current(self,db,job,*,original_proofs):
        meta=job['request_metadata'];owner=job['owner_tg_user_id'];peer=job['peer_tg_user_id']
        # Repeat all current SQL readiness checks under the source lock. Only
        # the exact original identities proved immediately before this short
        # transaction may reuse their proof; no broker or file I/O occurs here.
        ready=self.readiness(db,owner,peer,meta['through_message_id'],after=meta.get('after_key'),
            verify_original=original_proofs.verify)
        if ready['status']!='ready': raise ContextError('sources_not_ready:'+ready['status'])
        source=self.load(db,owner,peer,meta['through_message_id'])
        prefix,_=split_fresh(source)
        first=chronological_key(job['input_manifest']['first'])
        last=chronological_key(job['input_manifest']['last'])
        selected=[m for m in source if first<=(m.sent_at,m.telegram_id)<=last]
        if not set(m.source_id for m in selected).issubset({m.source_id for m in prefix}):
            raise ContextError('protected_fresh_boundary_changed')
        evidence=manifest(selected)
        if evidence['hash']!=job['input_manifest']['hash'] or evidence['text_hash']!=job['input_sha256']:
            raise ContextError('selected_source_snapshot_changed')
        return evidence

    def dispatch_guard(self,db,job,*,original_proofs=None):
        if self.stopping.is_set(): raise DispatchDenied('worker_draining',retryable=True)
        self.job_policy(job)
        if job['kind']=='primary' and original_proofs is None:
            raise ContextError('dispatch_original_proofs_missing')
        with db.transaction():
            guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            if job['kind']=='primary':
                source_lock(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                self.selected_current(db,job,original_proofs=original_proofs)
            else:
                generation=one(db,'SELECT active_view_id FROM public.nscontact_generations WHERE id=%s FOR UPDATE',
                    (job['generation_id'],))
                if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                    raise ContextError('secondary_view_changed_before_dispatch')
            if self.stopping.is_set(): raise DispatchDenied('worker_draining',retryable=True)
            Store(db).mark_dispatched(job['id'],job['lease_token'],job['request_metadata'])
        return True

    def publish(self,db,job):
        validate_summary(job['result_text'])
        self.job_policy(job)
        original_proofs=self.prepare_source_readiness(db,job) if job['kind']=='primary' else None
        with db.transaction():
            guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            if job['kind']=='primary':
                source_lock(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                evidence=self.selected_current(db,job,original_proofs=original_proofs)
                block=Store(db).publish_block(job['id'],job['lease_token'],
                    expected_previous_block_id=job['expected_previous_block_id'],current_input_hash=evidence['hash'],
                    metadata={'batch':job['request_metadata']['batch']})
                return dict(status='block_published',id=block['id'],chars=len(block['summary_text']))
            generation=one(db,'SELECT active_view_id FROM public.nscontact_generations WHERE id=%s FOR UPDATE',
                (job['generation_id'],))
            if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                raise ContextError('secondary_view_changed_before_publication')
            # The complete model receipt has already been saved. A result
            # outside the agreed reduction range must not replace accepted
            # memory or trigger a blind regeneration on the next poll.
            size_evidence=validate_secondary_size(job['input_text'],job['result_text'])
            view=Store(db).publish_view(job['id'],job['lease_token'],
                covered_block_ids=job['input_manifest']['block_ids'],
                metadata={'retained_ratio':size_evidence['retained_ratio'],
                    'requested_retained_ratio':[0.5,0.75],'size_acceptance':size_evidence})
            for demand_id in job['request_metadata'].get('demand_ids',[]):
                Store(db).finish_secondary_request(demand_id,view_id=view['id'],
                    reason='accepted_secondary_round')
            return dict(status='view_published',id=view['id'],chars=len(view['summary_text']))

    def perform(self,db,job,adapter,limits):
        cfg=self.configuration();store=Store(db,max_attempts=cfg['retry_limit'])
        try:
            compression_policy=self.job_policy(job)
        except ContextError as exc:
            self.cancel_obsolete(db,job,str(exc),failed=True)
            self.block_terminal_secondary(db,job,str(exc))
            return {'status':'compression_policy_snapshot_invalid','job_id':job['id']}
        profile=model_profile(compression_policy,job['kind'])
        if getattr(adapter,'profile',profile)!=profile:
            self.cancel_obsolete(db,job,'compression_adapter_profile_changed',failed=True)
            self.block_terminal_secondary(db,job,'compression_adapter_profile_changed')
            return {'status':'compression_adapter_profile_changed','job_id':job['id']}
        instructions=job['request_metadata'].get('instructions')
        if (not isinstance(instructions,str) or not instructions.strip()
                or digest(instructions)!=job['request_metadata'].get('instructions_sha256')):
            self.cancel_obsolete(db,job,'instruction_snapshot_missing_or_changed',failed=True)
            self.block_terminal_secondary(db,job,'instruction_snapshot_missing_or_changed')
            return {'status':'instruction_snapshot_invalid','job_id':job['id']}
        if job['kind']=='secondary':
            capacity=plan_secondary_text(job['input_text'],limits)
            if not capacity['fits']:
                reason=('memory_unit_exceeds_secondary_output_budget' if capacity['input_fits']
                    else 'memory_unit_exceeds_model_window')
                metadata=dict(status='not_sent',outcome_known=True,completed=False,
                    dispatched=False,retryable=False,error_code=reason,secondary_capacity_plan=capacity)
                # Keep the new catalogue proof without sending an oversized
                # request or consuming a retry loop. The unchanged source/view
                # remains available; a later capacity change can be replanned.
                with db.transaction():
                    current=one(db,'SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE',(job['id'],))
                    if (not current or current['state']!='leased'
                            or current['lease_token']!=job['lease_token']
                            or current['attempt_id']!=job['attempt_id']):
                        raise StoreError('secondary_capacity_attempt_changed')
                    store.record_late_result(job['attempt_id'],job['lease_token'],result_text=None,
                        result_metadata=metadata,status='not_sent')
                    db.execute("""UPDATE public.nscontact_attempts SET state='not_submitted',
                        error_type=%s,finished_at=clock_timestamp() WHERE id=%s AND state='prepared'""",
                        (reason,job['attempt_id']))
                    db.execute("""UPDATE public.nscontact_jobs SET state='failed',error_type=%s,
                        result_metadata=%s,lease_token=NULL,lease_until=NULL,retry_after=NULL,
                        worker_id=NULL,finished_at=clock_timestamp(),updated_at=clock_timestamp()
                        WHERE id=%s""",(reason,Jsonb(metadata),job['id']))
                    for demand_id in job['request_metadata'].get('demand_ids',[]):
                        store.finish_secondary_request(demand_id,blocked=True,reason=reason)
                return {'status':'secondary_capacity_changed','reason':reason,'job_id':job['id']}
            job['request_metadata']=dict(job['request_metadata'],actual_secondary_capacity_plan=capacity)
        count,method=count_input_tokens(instructions,job['input_text'])
        request=ModelRequest(job['kind'],instructions,job['input_text'],job['attempt_id'],count,method)
        expected_wire_hash=digest(canonical_json(CodexAdapter.wire_payload(request,profile)))
        job['request_metadata']=dict(job['request_metadata'],wire_request_hash=expected_wire_hash,
            actual_input_tokens=count,actual_input_tokens_method=method,actual_limits=asdict(limits))
        with LeaseHeartbeat(self.factory,job,cfg['lease_seconds']):
            try:
                # Broker/file verification can take minutes. Collect its exact
                # one-attempt identities before opening TLS, without row locks.
                # The callback still rechecks current SQL identities, OFF and
                # lease after TLS, immediately before the first HTTP byte.
                preflight_started=time.monotonic()
                original_proofs=self.prepare_source_readiness(db,job) if job['kind']=='primary' else None
                if job['kind']=='primary':
                    job['request_metadata']=dict(job['request_metadata'],
                        source_readiness_preflight_seconds=round(max(0.0,time.monotonic()-preflight_started),6),
                        originals_verified_before_model_connection=True)
                result=adapter.generate(request,limits,
                    before_dispatch=lambda:self.dispatch_guard(db,job,original_proofs=original_proofs))
            except Exception as exc:
                # Adapter bugs must not turn an already recorded dispatch into a
                # blind repeat. No exception strings (or payloads) enter logs.
                current=store.get_job(job['id'])
                uncertain=current['state'] in ('dispatched','unknown_outcome')
                metadata=dict(status='unknown' if uncertain else 'not_sent',
                    outcome_known=not uncertain,completed=False,dispatched=uncertain,
                    retryable=(not uncertain and (not isinstance(exc,(ContextError,PolicyDenied,DispatchDenied))
                        or (isinstance(exc,DispatchDenied) and exc.retryable))),error_type=type(exc).__name__)
                if uncertain:
                    store.record_result(job['id'],job['lease_token'],result_text=None,
                        result_metadata=metadata,status='unknown_outcome')
                else:
                    store.record_late_result(job['attempt_id'],job['lease_token'],result_text=None,
                        result_metadata=metadata,status='not_sent')
                    store.retry_not_submitted(job['id'],job['lease_token'],'adapter_pre_dispatch_error',60)
                    self.queue_terminal_alerts(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                return {'status':metadata['status'],'job_id':job['id']}
            metadata=result.to_dict();current=store.get_job(job['id'])
            if current['state']=='leased':
                # The adapter refused before calling the durable dispatch hook.
                store.record_late_result(job['attempt_id'],job['lease_token'],result_text=result.text,
                    result_metadata=metadata,status=result.status)
                if not (result.status=='not_sent' and result.dispatched is False
                        and metadata.get('outcome_known') is True):
                    # Defend the backend even against a faulty adapter contract.
                    # The remote action may have happened without its hook.
                    with db.transaction():
                        db.execute("UPDATE public.nscontact_jobs SET state='unknown_outcome',error_type='dispatch_hook_contract_violation' WHERE id=%s AND lease_token=%s AND state='leased'",
                            (job['id'],job['lease_token']))
                        db.execute("UPDATE public.nscontact_attempts SET state='unknown_outcome',error_type='dispatch_hook_contract_violation' WHERE id=%s AND state='prepared'",(job['attempt_id'],))
                    return {'status':'unknown_outcome','reason':'dispatch_hook_contract_violation','job_id':job['id']}
                store.retry_not_submitted(job['id'],job['lease_token'],result.error_code or 'not_submitted',60)
                self.block_terminal_secondary(db,job,'pre_dispatch_attempts_exhausted')
                self.queue_terminal_alerts(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                return {'status':'not_submitted','job_id':job['id']}
            if result.publishable and (result.request_hash!=expected_wire_hash
                    or result.requested_model!=profile.model or result.wire_model!=profile.wire_model
                    or result.reasoning_effort!=profile.reasoning):
                metadata.update(completed=False,publishable=False,outcome_known=False,
                    error_type='completed_response_identity_mismatch')
                saved=store.record_result(job['id'],job['lease_token'],result_text=result.text,
                    result_metadata=metadata,status='unknown_outcome')
                return {'status':'unknown_outcome','reason':'completed_response_identity_mismatch','job_id':job['id']}
            state=('completed' if result.publishable else 'unknown_outcome' if result.status=='unknown'
                else 'rejected' if metadata.get('request_rejected') else 'failed')
            try:
                saved=store.record_result(job['id'],job['lease_token'],result_text=result.text,
                    result_metadata=metadata,status=state)
            except StoreError:
                store.record_late_result(job['attempt_id'],job['lease_token'],result_text=result.text,
                    result_metadata=metadata,status=state)
                return {'status':'late_result_retained','job_id':job['id']}
            if saved['state']!='completed':
                # New compression jobs schedule safe retries atomically with the
                # durable result receipt. Do not repeat that transition here or
                # widen the legacy reply/recovery contract.
                if not has_compression_retries(saved):
                    if saved['state']=='rejected' and metadata.get('http_status')==429:
                        saved=store.retry_rejected(job['id'],'provider_rate_limit',delay_seconds=60)
                    elif result.status=='not_sent':
                        saved=store.retry_not_sent(job['id'],'transport_proved_not_sent',delay_seconds=60)
                self.block_terminal_secondary(db,job,'secondary_model_result_not_accepted')
                self.queue_terminal_alerts(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                return {'status':saved['state'],'job_id':job['id']}
            try: return self.publish(db,saved)
            except PolicyDenied as exc:
                return {'status':'completed_waiting_permission','reason':str(exc),'job_id':job['id']}
            except ContextError as exc:
                if str(exc).startswith('sources_not_ready:'):
                    return {'status':'completed_waiting_sources','reason':str(exc),'job_id':job['id']}
                self.cancel_obsolete(db,saved,str(exc),failed=str(exc).startswith(('summary_','secondary_result','empty_summary')))
                self.block_terminal_secondary(db,saved,str(exc))
                return {'status':'completed_result_not_published','reason':str(exc),'job_id':job['id']}

    def resume(self,db,owner,peer):
        cfg=self.configuration();store=Store(db,max_attempts=cfg['retry_limit'])
        store.recover_expired(kind='primary');store.recover_expired(kind='secondary')
        self.queue_terminal_alerts(db,owner,peer)
        jobs=rows(db,'''SELECT * FROM public.nscontact_jobs WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
            AND kind IN ('primary','secondary') AND state IN ('pending','leased','dispatched','completed','unknown_outcome')
            ORDER BY CASE WHEN kind='secondary' THEN 0 ELSE 1 END,created_at''',(owner,peer))
        for job in jobs:
            if job['state']=='unknown_outcome': return {'status':'unknown_outcome_requires_reconciliation','job_id':job['id']}
            if job['state']=='completed':
                valid=one(db,'SELECT lease_until>clock_timestamp() AS valid FROM public.nscontact_jobs WHERE id=%s',(job['id'],))['valid']
                if valid: return {'status':'completed_lease_active','job_id':job['id']}
                job=store.reclaim_completed(job['id'],self.worker_id,lease_seconds=cfg['lease_seconds'])
                try: return self.publish(db,job)
                except PolicyDenied as exc:
                    return {'status':'completed_waiting_permission','reason':str(exc),'job_id':job['id']}
                except ContextError as exc:
                    if str(exc).startswith('sources_not_ready:'):
                        return {'status':'completed_waiting_sources','reason':str(exc),'job_id':job['id']}
                    self.cancel_obsolete(db,job,str(exc),failed=True)
                    self.block_terminal_secondary(db,job,str(exc))
                    return {'status':'saved_response_rejected','reason':str(exc)}
            if job['state']=='pending':
                adapter=self.adapter(cfg,mode=job['kind'])
                limits=adapter.fetch_limits(output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
                claimed=store.claim_job(job['id'],self.worker_id,lease_seconds=cfg['lease_seconds'])
                if claimed: return self.perform(db,claimed,adapter,limits)
                return {'status':'waiting_job_retry','job_id':job['id']}
            return {'status':'job_in_flight','job_id':job['id']}
        return None

    def validation(self,db,generation):
        target_ids=generation['source_snapshot'].get('initial_target_ids')
        if (not isinstance(target_ids,list) or any(type(x) is not int or x<=0 for x in target_ids)
                or len(target_ids)!=len(set(target_ids))
                or not generation['source_snapshot'].get('initial_target_hash')):
            return dict(passed=False,coverage_complete=False,errors=['initial_target_not_frozen'],
                validation_scope='stored_blocks_and_source_coverage',source_readiness_checked=False,
                checked_at=datetime.now(timezone.utc).isoformat(),block_count=generation['block_count'])
        blocks=Store(db).list_blocks(generation['id']);covered=[];previous=None;errors=[]
        for ordinal,block in enumerate(blocks,1):
            job=Store(db).get_job(block['job_id'])
            if block['ordinal']!=ordinal or block['previous_block_id']!=previous: errors.append('block_chain')
            if digest(job['input_text'])!=block['input_sha256']: errors.append('snapshot_hash')
            if digest(block['summary_text'])!=block['summary_sha256']: errors.append('summary_hash')
            if sum(m['chars'] for m in block['input_manifest']['messages'])!=len(job['input_text']): errors.append('snapshot_segments')
            try: validate_summary(block['summary_text'])
            except ContextError: errors.append('summary_format')
            covered.extend(m['id'] for m in block['input_manifest']['messages']);previous=block['id']
        source=self.load(db,generation['owner_tg_user_id'],generation['peer_tg_user_id'],
            generation['source_snapshot']['through_message_id'])
        _,fresh=split_fresh(source);fresh_ids={m.source_id for m in fresh}
        target=set(target_ids)
        missing=target-set(covered)-fresh_ids
        if len(covered)!=len(set(covered)): errors.append('duplicate_source_coverage')
        if missing: errors.append('initial_coverage_gap')
        return dict(passed=not errors,coverage_complete=not missing,errors=sorted(set(errors)),
            validation_scope='stored_blocks_and_source_coverage',source_readiness_checked=False,
            checked_at=datetime.now(timezone.utc).isoformat(),initial_target_messages=len(target),
            covered_messages=len(covered),still_fresh_messages=len(target&fresh_ids),block_count=len(blocks),
            semantic_acceptance='pending_owner_review' if generation['reason']=='legacy_rebuild' else 'format_and_provenance_checks')

    def activate_generation(self,db,generation_id,*,review_note=None):
        """Activate one reviewed generation after full frozen-source readiness.

        This path is shared by explicit owner acceptance and the initial-import
        scheduler. Original I/O runs without row locks; Store then repeats the
        current SQL gate using only exact ephemeral proofs in the activation
        transaction. Accepted old memory is not periodically revalidated.
        """
        if db.info.transaction_status != TransactionStatus.IDLE:
            raise ContextError('original_verification_requires_idle_connection')
        generation=one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s',(generation_id,))
        if not generation:raise StoreError('generation_not_found')
        if generation['state'] not in ('building','ready'):raise StoreError('generation_not_building')
        if review_note is not None and (not isinstance(review_note,str) or not review_note.strip() or len(review_note)>4000):
            raise StoreError('review_note_required')
        if generation['reason']!='initial_import' and review_note is None:
            raise StoreError('generation_owner_review_required')
        if 'initial_target_ids' not in generation['source_snapshot']:
            raise StoreError('generation_validation_required')
        if self.stopping.is_set():raise PolicyDenied('worker_draining')
        owner,peer=generation['owner_tg_user_id'],generation['peer_tg_user_id']
        through=generation['source_snapshot'].get('through_message_id')
        if type(through) is not int or through<=0:raise StoreError('generation_source_scope_invalid')
        proofs=self.prepare_source_readiness(db,dict(owner_tg_user_id=owner,peer_tg_user_id=peer,
            request_metadata=dict(through_message_id=through,after_key=None)))
        with db.transaction():
            acquired=one(db,'SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0)) AS acquired',
                (f'nscontact:{owner}:{peer}',))
            if not acquired['acquired']:raise StoreError('contact_executor_busy')
            guard(db,owner,peer,'primary',config=self.configuration())
            if self.stopping.is_set():raise PolicyDenied('worker_draining')
            source_lock(db,owner,peer)
            current=one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s FOR UPDATE',(generation_id,))
            fields=('owner_tg_user_id','peer_tg_user_id','state','source_snapshot','block_count','last_block_id','active_view_id')
            if not current or any(current[k]!=generation[k] for k in fields):
                raise StoreError('generation_activation_snapshot_changed')
            report=self.validation(db,current)
            if review_note is not None:
                report.update(owner_review_confirmed=True,owner_review_note=review_note,
                    accepted_at=datetime.now(timezone.utc).isoformat())
            store=Store(db)
            store.mark_generation_ready(generation_id,validation_report=report)
            store.activate_generation(owner,peer,generation_id,validation_report=report,original_proofs=proofs)
            return one(db,'SELECT validation_report FROM public.nscontact_generations WHERE id=%s',
                (generation_id,))['validation_report']['activation']

    def maybe_secondary(self,db,generation,source,reply_limits):
        store=Store(db);owner=generation['owner_tg_user_id'];peer=generation['peer_tg_user_id']
        blocked=one(db,'''SELECT id,completion_reason FROM public.nscontact_secondary_demands
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND state='blocked'
              AND NOT (COALESCE(completion_reason,'')=ANY(%s::text[]))
            ORDER BY created_at DESC LIMIT 1''',(owner,peer,list(CAPACITY_REASONS)))
        if blocked: return {'blocked':blocked['completion_reason'],'demand_id':blocked['id']}
        blocks=store.list_blocks(generation['id'])
        if not blocks: return None
        view=one(db,'SELECT * FROM public.nscontact_views WHERE id=%s',(generation['active_view_id'],)) if generation['active_view_id'] else None
        representation='\n\n'.join(x['text'] for x in memory_units(blocks,view))
        _,fresh=split_fresh(source)
        from .replies import REPLY_INSTRUCTIONS,reply_parts
        style=store.get_style(owner,generation and one(db,'''SELECT category FROM public.contacts
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',(owner,peer))['category'])
        instructions=REPLY_INSTRUCTIONS+ ('\nПОДТВЕРЖДЁННЫЙ СТИЛЬ КАТЕГОРИИ\n'+style['instructions']+'\n' if style else '')
        projected=''.join(m.text for m in fresh)+'\n\nСжатая память:\n'+representation
        input_memory_text=representation
        # While a large raw backlog is still being compacted, assess the eventual
        # fresh+memory size. Actual reply demands below are still honored once;
        # repeated compression must not starve primary processing of that backlog.
        if generation['state']=='active' and not self.eligible(source,generation):
            from .context import assemble_context
            policy=one(db,'''SELECT policy,history_enabled,auto_send_enabled,category FROM public.contacts
                WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',(owner,peer))
            memory={'executor':one(db,'''SELECT * FROM public.nscontact_executors
                    WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',(owner,peer)),
                'generation':generation,'blocks':blocks,'view':view}
            context=assemble_context(source,memory,policy,owner=owner,peer=peer,
                upto=max((m.telegram_id for m in source),default=0),style=style,
                snapshot_loader=lambda block:store.get_job(block['job_id']))
            incoming=[m['id'] for m in context['messages'] if m['direction']=='incoming']
            if incoming:
                instructions,projected,_=reply_parts({'owner_tg_user_id':owner,'peer_tg_user_id':peer,
                    'trigger_tg_message_id':max(incoming),'context':context})
            else: projected=context['rendered_text']
            input_memory_text=(context.get('summary') or {}).get('text','')
        tokens,method=count_input_tokens(instructions,projected)
        demands=store.pending_secondary(owner,peer)
        compression_policy=self.compression_configuration()
        # Trigger against the reply Luna budget. Only a real demand opens the
        # secondary Terra route; its availability cannot block unrelated primary
        # work when the reply context does not need secondary compression.
        if not reply_limits.needs_secondary(tokens) and not demands: return None
        # Removing every memory character cannot solve pressure caused by the
        # protected fresh history/instructions alone. Do not repeatedly squeeze
        # the same accepted memory while the irreducible input stays too large.
        # Use the actual suffix passed by reply_parts; never parse user labels.
        if input_memory_text and not projected.endswith(input_memory_text):
            raise ContextError('secondary_reply_memory_suffix_invalid')
        irreducible=projected[:-len(input_memory_text)] if input_memory_text else projected
        irreducible_tokens,irreducible_method=count_input_tokens(instructions,irreducible)
        if reply_limits.needs_secondary(irreducible_tokens):
            limit_evidence=asdict(reply_limits)
            stable_limits=limit_identity(reply_limits)
            capacity_key=digest(canonical_json({'kind':SECONDARY_FRESH_CAPACITY_REASON,
                'generation_id':generation['id'],'instructions_sha256':digest(instructions),
                'irreducible_sha256':digest(irreducible),'limits':stable_limits}))
            capacity=store.request_secondary(owner,peer,SECONDARY_FRESH_CAPACITY_REASON,capacity_key,
                metadata={'generation_id':generation['id'],'input_tokens':tokens,
                    'irreducible_input_tokens':irreducible_tokens,'token_method':irreducible_method,
                    'limits':limit_evidence,'automatic_recheck':True,
                    'action':'retain_fresh_history_and_memory_without_model_dispatch'})
            store.finish_secondary_request(capacity['id'],reason=SECONDARY_FRESH_CAPACITY_REASON,blocked=True)
            return {'blocked':SECONDARY_FRESH_CAPACITY_REASON,'demand_id':capacity['id'],
                    'automatic_recheck':True,'irreducible_input_tokens':irreducible_tokens}
        binding=profile_snapshot(compression_policy,'secondary')
        policy_digest=policy_hash(compression_policy)
        cfg=self.configuration();adapter=self.adapter(cfg,mode='secondary')
        limits=adapter.fetch_limits(output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
        key=digest(canonical_json({'generation':generation['id'],'blocks':[b['id'] for b in blocks],
            'view':view['id'] if view else None,'source':manifest(fresh)['hash'],
            'compression_policy':policy_digest,'compression_profile':binding,
            'secondary_capacity_limits':limit_identity(limits)}))
        demand=store.request_secondary(owner,peer,'effective_context_at_90_percent',key,
            metadata={'generation_id':generation['id'],'input_tokens':tokens,'token_method':method,
                      'limits':asdict(reply_limits),'compression_policy_sha256':policy_digest,
                      'compression_profile':binding})
        if demand['state']=='blocked': return {'blocked':demand.get('completion_reason') or 'secondary_blocked'}
        try:
            selected=select_secondary(blocks,view,limits)
        except ContextError as exc:
            if str(exc) not in CAPACITY_REASONS: raise
            store.finish_secondary_request(demand['id'],reason=str(exc),blocked=True)
            return {'blocked':str(exc),'demand_id':demand['id'],'automatic_recheck':True}
        text,evidence=selected
        instructions=secondary_instructions(SECONDARY,len(text))
        meta={'limits':asdict(limits),'demand_ids':[d['id'] for d in demands]+[demand['id']],
            'instructions':instructions,'instructions_sha256':digest(instructions),
            'input_view_id':view['id'] if view else None,'target_retained_ratio':[0.5,0.75],
            'size_bounds':secondary_bounds(len(text)),'compression_policy':compression_policy,
            'compression_policy_sha256':policy_digest,'compression_profile':binding,'reply_limits':asdict(reply_limits),
            'compression_retry_policy':compression_retry_policy()}
        job=store.enqueue(owner,peer,'secondary',generation_id=generation['id'],input_manifest=evidence,
            input_text=text,prompt_version=SECONDARY_VERSION,
            idempotency_key=digest(canonical_json({'input':evidence,'prompt_version':SECONDARY_VERSION,
                'compression_policy':policy_digest,'compression_profile':binding,
                'instructions_sha256':digest(instructions)})),request_metadata=meta)
        return {'job':job,'adapter':adapter,'limits':limits}

    def run_contact(self,owner,peer):
        if self.stopping.is_set(): return {'status':'worker_draining'}
        with self.factory() as db:
            # Session lock scopes one scheduler per contact; different contacts
            # and the reply queue remain independent.
            lock=one(db,"SELECT pg_try_advisory_lock(hashtextextended(%s,0)) AS acquired",(f'nscontact:{owner}:{peer}',))
            if not lock['acquired']: return {'status':'contact_executor_busy'}
            try:
                cfg=self.configuration();guard(db,owner,peer,'primary',config=cfg)
                resumed=self.resume(db,owner,peer)
                if resumed: return resumed
                generation,wait=self.generation(db,owner,peer)
                if wait: return {'status':wait}
                through=(self.latest(db,owner,peer) if generation['state']=='active'
                         else generation['source_snapshot']['through_message_id'])
                ready=self.readiness(db,owner,peer,through,after=generation['through_key'])
                if ready['status']!='ready': return {'status':ready['status'],'blockers':ready.get('blockers',{})}
                source=self.load(db,owner,peer,through)
                generation=self.freeze_initial_target(db,generation,source)
                eligible=self.eligible(source,generation)
                has_blocks=bool(generation['block_count'])
                # A new small contact needs an executor, not a paid request or
                # even a provider catalog lookup merely to establish no work.
                if not eligible and not has_blocks and generation['state']=='active':
                    return {'status':'caught_up'}
                if not eligible and not has_blocks:
                    report=self.validation(db,generation)
                    if not report['passed']: return {'status':'generation_validation_failed','report':report}
                    Store(db).mark_generation_ready(generation['id'],validation_report=report)
                    if generation['reason']=='initial_import':
                        report=self.activate_generation(db,generation['id'])
                        return {'status':'initial_generation_activated','generation_id':generation['id'],'report':report}
                    return {'status':'rebuilt_generation_ready_for_acceptance','generation_id':generation['id'],'report':report}
                adapter=self.adapter(cfg,mode='primary')
                limits=adapter.fetch_limits(output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
                # The approved primary and reply profiles are both Luna/high.
                # If that contract changes, the reply limit must be fetched
                # separately; never silently reuse another model's budget.
                if model_profile(self.compression_configuration(),'primary')!=ModelProfile(cfg['model'],cfg['reasoning']):
                    raise ContextError('primary_reply_budget_profiles_differ')
                secondary=self.maybe_secondary(db,generation,source,limits)
                secondary_blocked=None
                if secondary:
                    if 'blocked' in secondary:
                        secondary_blocked=secondary['blocked']
                    else:
                        job=secondary['job']
                        if job['state'] in ('failed','rejected','cancelled'):
                            self.block_terminal_secondary(db,job,'secondary_terminal_result')
                            secondary_blocked='secondary_terminal_result:job='+job['id']
                        else:
                            claimed=Store(db).claim_job(job['id'],self.worker_id,lease_seconds=cfg['lease_seconds'])
                            if claimed: return self.perform(db,claimed,secondary['adapter'],secondary['limits'])
                            return {'status':'secondary_'+job['state'],'job_id':job['id']}
                if not eligible:
                    if secondary_blocked:
                        return {'status':'secondary_blocked','reason':secondary_blocked,'generation_id':generation['id']}
                    if generation['state'] in ('building','ready'):
                        report=self.validation(db,generation)
                        if not report['passed']: return {'status':'generation_validation_failed','report':report}
                        Store(db).mark_generation_ready(generation['id'],validation_report=report)
                        if generation['reason']=='initial_import':
                            report=self.activate_generation(db,generation['id'])
                            return {'status':'initial_generation_activated','generation_id':generation['id'],'report':report}
                        return {'status':'rebuilt_generation_ready_for_acceptance','generation_id':generation['id'],'report':report}
                    return {'status':'caught_up'}
                continuation=bool(generation['through_key'] and
                    aware_date(generation['through_key']['sent_at']).astimezone(BANGKOK).date()==eligible[0].day)
                compression_policy=self.compression_configuration()
                batch=choose_batch(eligible,target=compression_policy['batch_chars'],continuation=continuation,
                    fits=lambda text:limits.fits(count_input_tokens(PRIMARY,text)[0]))
                evidence=manifest(batch.messages)
                batch_meta=dict(batch.metadata,target_chars=compression_policy['batch_chars'],
                    day_segments=day_segments(batch,Store(db).list_blocks(generation['id'])))
                metadata=dict(through_message_id=through,after_key=generation['through_key'],batch=batch_meta,
                    readiness=ready,limits=asdict(limits),format='prepared-v1',
                    instructions=PRIMARY,instructions_sha256=digest(PRIMARY),
                    compression_policy=compression_policy,compression_policy_sha256=policy_hash(compression_policy),
                    compression_profile=profile_snapshot(compression_policy,'primary'),
                    compression_retry_policy=compression_retry_policy())
                job=Store(db).enqueue(owner,peer,'primary',generation_id=generation['id'],
                    input_manifest=evidence,input_text=batch.text,prompt_version=PRIMARY_VERSION,
                    idempotency_key=digest(canonical_json({'generation':generation['id'],'hash':evidence['hash'],
                        'parent':generation['last_block_id'],'prompt':PRIMARY_VERSION,
                        'compression_policy':policy_hash(compression_policy),
                        'compression_profile':profile_snapshot(compression_policy,'primary')})),
                    expected_previous_block_id=generation['last_block_id'],request_metadata=metadata)
                claimed=Store(db).claim_job(job['id'],self.worker_id,lease_seconds=cfg['lease_seconds'])
                if not claimed: return {'status':'primary_'+job['state'],'job_id':job['id']}
                result=self.perform(db,claimed,adapter,limits)
                if secondary_blocked: result['secondary_blocked']=secondary_blocked
                return result
            finally:
                db.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))",(f'nscontact:{owner}:{peer}',))


def main():
    parser=argparse.ArgumentParser(description='Independent HermesExt contact compression worker')
    parser.add_argument('--serve',action='store_true');parser.add_argument('--owner',type=int)
    parser.add_argument('--peer',type=int);args=parser.parse_args()
    if (args.owner is None)!=(args.peer is None): parser.error('--owner and --peer belong together')
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    stopping=threading.Event()
    for sig in (signal.SIGTERM,signal.SIGINT): signal.signal(sig,lambda *_:stopping.set())
    engine=Engine(stopping=stopping)
    if not args.serve:
        if args.owner is None: parser.error('one-shot worker requires contact IDs')
        print(json.dumps(engine.run_contact(args.owner,args.peer),ensure_ascii=False));return
    active={}
    # Bounded process resources do not merge state: each contact has its own
    # connection/lease/input and a fresh independent model request.
    with ThreadPoolExecutor(max_workers=4,thread_name_prefix='contact-memory') as pool:
        while not stopping.is_set():
            for key,future in list(active.items()):
                if future.done():
                    try: LOG.info('contact=%s result=%s',key,canonical_json(future.result()))
                    except Exception as exc: LOG.error('contact=%s error_type=%s',key,type(exc).__name__)
                    del active[key]
            cfg=load_config()
            if cfg['enabled'] and cfg['compression_enabled']:
                with connect() as db:
                    contacts=rows(db,'''SELECT e.owner_tg_user_id,e.peer_tg_user_id FROM public.nscontact_executors e
                        JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
                        WHERE NOT e.paused AND c.history_enabled AND c.policy='draft_only'
                        ORDER BY e.updated_at,e.owner_tg_user_id,e.peer_tg_user_id''')
                for contact in contacts:
                    key=(contact['owner_tg_user_id'],contact['peer_tg_user_id'])
                    if key not in active: active[key]=pool.submit(engine.run_contact,*key)
            stopping.wait(cfg['poll_seconds'])
        cancelled=sum(future.cancel() for future in active.values())
        LOG.info('Draining %d active tasks; cancelled %d not-started tasks; provider requests continue',
            len(active)-cancelled,cancelled)
        pool.shutdown(wait=True,cancel_futures=True)


if __name__=='__main__': main()
