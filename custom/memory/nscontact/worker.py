"""Independent contact compression: durable jobs, fresh model calls, no Hermes Agent.

The daemon drains in-flight requests on SIGTERM. Compression recovery uses a
pinned bounded family policy; unrelated historical unknowns remain untouched.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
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
from .adaptive_policy import (load_recovery_policy, validate_recovery_policy,
    recovery_policy_hash)
from .adaptive_alerts import reconcile_terminal_alerts
from .activation_approvals import (ActivationApproval, load_activation_approvals,
    find_activation_approval)
from .compression_config import (load_compression_config, validate_compression_config,
    model_profile, policy_hash, profile_snapshot, secondary_bounds, secondary_instructions, validate_secondary_size)
from .core import (BANGKOK, ContextError, aware_date, canonical_json, choose_batch, digest,
                   day_segments, manifest, split_fresh, validate_summary)
from .model import (CodexAdapter, CredentialError, DispatchDenied, ModelProfile,
    ModelRequest, TransportFailure, count_input_tokens)
from .original_proofs import OriginalProofRecorder
from .policy import PolicyDenied, guard
from .prompts import PRIMARY, PRIMARY_VERSION, SECONDARY, SECONDARY_VERSION, REPLY
from .readiness import inspect as inspect_readiness
from .sources import load_messages
from .source_ticket import (SourceFingerprint, SourceTicketError,
    fingerprint as source_fingerprint, preparation_fingerprint)
from .secondary_planning import (CAPACITY_REASONS, limit_identity, plan_secondary_text,
    validate_secondary_result_capacity)
from .secondary_segments import (memory_units, select_secondary, has_incomplete_secondary_pass,
    validate_secondary_input)
from .store import (Store, StoreError, COMPRESSION_RETRY_POLICY,
    compression_retry_policy, has_compression_retries, valid_compression_retry_policy)
from .recovery_store import FamilyStore
from .pg_lock_recovery import LocalRecovery, LocalFenceLost
from .pg_wait import DatabaseWindow, LocalDatabaseConflict, lock_sqlstate


# A permission switch observed after admission proves non-submission at these
# pre-HTTP gates. Preserve the same family/due time and let the ordinary live
# guard prevent any further admission while it remains OFF. Corrupt/missing
# gate files and other policy-contract failures require technical review.
_RESUMABLE_PERMISSION_CODES = frozenset({
    'contact_handler_disabled','compression_paused','contact_access_disabled',
    'contact_handler_paused','external_gate_off',
})

DSN = 'dbname=hermes_ext user=hermes host=/var/run/postgresql'
LOG = logging.getLogger('hermes_ext-contact-memory')
# Context-specific capacity findings are automatically rechecked after source or
# limit changes; they must not permanently disable all later secondary work.
SECONDARY_FRESH_CAPACITY_REASON = 'fresh_context_at_secondary_threshold'


@dataclass(frozen=True)
class DispatchSourceTicket:
    """In-memory proof bound to exactly one leased attempt and input."""
    job_id: str
    attempt_id: str
    lease_token: str
    input_sha256: str
    fingerprint: SourceFingerprint

    def matches(self, job):
        return (self.job_id,self.attempt_id,self.lease_token,self.input_sha256)==(
            str(job['id']),str(job['attempt_id']),str(job['lease_token']),job['input_sha256'])


@dataclass(frozen=True)
class RecoveryDispatch:
    """A single admitted slot; executed only after the scheduler lock ends."""
    job: dict
    adapter: object
    limits: object
    original_proofs: object = None
    original_preflight_seconds: float = 0.0
    secondary_blocked: str | None = None
    local_run: dict | None = None


class DatabaseContractFailure(RuntimeError):
    """A confirmed database permission/schema/integrity error at a local gate."""
    def __init__(self,stage,sqlstate):
        super().__init__(stage)
        self.stage=stage
        self.sqlstate=sqlstate


class RunMarker:
    """Identify a lingering model task without making it a publication lock."""
    def __init__(self):
        self.lock=threading.Lock();self.family_id=None

    def set_family(self,family_id):
        with self.lock: self.family_id=str(family_id)

    def family(self):
        with self.lock: return self.family_id


def planning_permitted(markers,families):
    """A DB-published family releases scheduling, not a model-future result."""
    states={str(family['id']):family['state'] for family in families}
    for marker in markers:
        family_id=marker.family()
        if family_id is None or states.get(family_id)!='published':return False
    return True


def connect():
    return psycopg.connect(DSN, autocommit=True, row_factory=dict_row,
        options='-c statement_timeout=65000 -c lock_timeout=60000 -c application_name=nscontact-memory')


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


def source_lock(db, owner, peer, *, shared=False):
    # Existing source triggers take this same row lock, so the hash below and
    # publication observe one protected source state. No lock spans model HTTP.
    db.execute('''INSERT INTO public.dialog_source_versions(owner_tg_user_id,peer_tg_user_id)
        VALUES(%s,%s) ON CONFLICT DO NOTHING''',(owner,peer))
    db.execute('''SELECT revision FROM public.dialog_source_versions
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''' + (' FOR SHARE' if shared else ' FOR UPDATE'),
        (owner,peer)).fetchone()


class LeaseHeartbeat:
    def __init__(self, connection_factory, job, seconds):
        self.factory=connection_factory;self.job=job;self.seconds=seconds
        self.stopped=threading.Event();self.lost=threading.Event();self.thread=None

    def __enter__(self):
        def beat():
            while not self.stopped.wait(min(30,max(1,self.seconds/3))):
                try:
                    with self.factory() as db:
                        if self.job.get('recovery_preview'):
                            continue
                        if self.job.get('recovery_family_id'):
                            FamilyStore(db).heartbeat(self.job,lease_seconds=self.seconds)
                        else:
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
                 stopping=None, compression_config_loader=load_compression_config,
                 recovery_policy_loader=load_recovery_policy,
                 activation_approval_loader=load_activation_approvals):
        self.factory=connection_factory;self.config_loader=config_loader
        self.adapter_factory=adapter_factory;self.load=source_loader;self.readiness=readiness
        self.stopping=stopping if stopping is not None else threading.Event()
        self.worker_id='contact-memory-'+str(uuid.uuid4())
        self.compression_config_loader=compression_config_loader
        self.recovery_policy_loader=recovery_policy_loader
        self.activation_approval_loader=activation_approval_loader

    @contextmanager
    def database_stage(self,db,run,stage,*,max_lock_ms=60000):
        local=LocalRecovery(db)
        window=DatabaseWindow(db,self.factory,local.remaining_ms(run),max_lock_ms=max_lock_ms)
        try:
            with window:
                local.check(run)
                yield
        except (psycopg.Error,SourceTicketError) as exc:
            state=lock_sqlstate(exc)
            if state is None and getattr(exc,'sqlstate',None)=='57014' and (
                    window.expired or local.remaining_ms(run)<=0):
                state='57014'
            if state:
                raise LocalDatabaseConflict(stage,state,window.diagnostics) from None
            if ((getattr(exc,'sqlstate',None) or '')[:2] in ('23','42')
                    or isinstance(exc,SourceTicketError) and not exc.retryable):
                raise DatabaseContractFailure(stage,getattr(exc,'sqlstate',None)) from None
            raise

    def local_failure(self,db,run,error):
        local=LocalRecovery(db)
        try:
            result=(local.expire(run,error.stage) if error.sqlstate=='57014'
                    else local.failure(run,error.stage,sqlstate=error.sqlstate,diagnostics=error.diagnostics))
        except LocalFenceLost:
            return self.family_status(db,run['family_id'])
        if result['status']=='stopped':
            family=FamilyStore(db).get(run['family_id'])
            self.queue_family_terminal_alerts(db,family['owner_tg_user_id'],family['peer_tg_user_id'])
        return self.local_status(run['family_id'],result)

    def stop_contract_failure(self,db,run,error):
        fs=FamilyStore(db)
        with db.transaction():
            local=LocalRecovery(db)
            local.check(run)
            anchor=Store(db).get_job(fs.get(run['family_id'])['anchor_job_id'])
            reason=('publication_database_contract_invalid' if run['phase']=='publish'
                    else 'dispatch_database_contract_invalid')
            fs.fail_family(anchor,reason)
            local.finish_critical(run,error.stage,error.sqlstate)
        return self.family_status(db,run['family_id'])

    @staticmethod
    def local_status(family_id,record):
        return {'status':'postgres_recovery_'+record['status'],'family_id':str(family_id),
            'local_attempt':record.get('attempt'),'next_due_at':_plain(record.get('next_due_at')),
            'deadline':_plain(record.get('deadline'))}

    def configuration(self): return self.config_loader()

    def compression_configuration(self):
        return validate_compression_config(self.compression_config_loader())

    def recovery_policy(self):
        return validate_recovery_policy(self.recovery_policy_loader())

    def recovery_metadata(self):
        policy=self.recovery_policy()
        return {'recovery_policy':policy,'recovery_policy_sha256':recovery_policy_hash(policy)}

    def enqueue_compression(self,db,*args,**kwargs):
        # Family ownership and its immutable pending anchor commit together.
        # An old idempotent job returned by enqueue has no new policy marker
        # and is never silently adopted into the expanded recovery budget.
        with db.transaction():
            job=Store(db).enqueue(*args,**kwargs)
            policy=(job.get('request_metadata') or {}).get('recovery_policy')
            if policy is not None:
                if (job['request_metadata'].get('recovery_policy_sha256')
                        !=recovery_policy_hash(policy)):
                    raise ContextError('recovery_policy_snapshot_invalid')
                FamilyStore(db).ensure_family(job['id'],policy=policy)
            return job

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
        # Only the exact original identities already proved can reuse their
        # broker proof. In the family route these checks share a read-only
        # snapshot with both fingerprints and hold no source row lock.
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

    def prepare_dispatch_source(self,db,job,*,original_proofs):
        """Prove the complete selected input before opening the model socket.

        The fingerprints bracket the expensive SQL/Python validation. They
        cover the exact reader dependencies, including rows that are not
        protected by the legacy dialog_source_versions triggers. No database
        transaction remains open when this method returns.
        """
        if job['kind']!='primary':
            raise ContextError('source_ticket_requires_primary')
        if original_proofs is None:
            raise ContextError('dispatch_original_proofs_missing')
        if db.info.transaction_status!=TransactionStatus.IDLE:
            raise ContextError('dispatch_preparation_requires_idle_transaction')
        self.job_policy(job)
        owner,peer=job['owner_tg_user_id'],job['peer_tg_user_id']
        meta=job['request_metadata']
        with db.transaction():
            # Obtain the same conflict fence as the draft reader. Import
            # updates conflict with SHARE, other readers can make progress.
            # Release it before expensive formatting/verification.
            source_lock(db,owner,peer,shared=True)
        with db.transaction():
            db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            guard(db,owner,peer,'primary',config=self.configuration())
            before=preparation_fingerprint(db,owner,peer,meta['through_message_id'],
                after_key=meta.get('after_key'))
            self.selected_current(db,job,original_proofs=original_proofs)
            after=preparation_fingerprint(db,owner,peer,meta['through_message_id'],
                after_key=meta.get('after_key'))
            if not before.same_as(after):
                raise DispatchDenied('sources_changed_during_preparation',retryable=True)
        return DispatchSourceTicket(str(job['id']),str(job['attempt_id']),
            str(job['lease_token']),job['input_sha256'],after)

    def validate_secondary_dispatch(self,db,job,*,lock=False):
        """Recheck the frozen packet against current immutable memory only."""
        generation=one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s'
            +(' FOR UPDATE' if lock else ''),(job['generation_id'],))
        if (generation is None or generation['state'] not in ('building','ready','active')
                or (generation['owner_tg_user_id'],generation['peer_tg_user_id'])
                    !=(job['owner_tg_user_id'],job['peer_tg_user_id'])):
            raise ContextError('secondary_generation_changed_before_dispatch')
        if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
            raise ContextError('secondary_view_changed_before_dispatch')
        view=one(db,'SELECT * FROM public.nscontact_views WHERE id=%s',
                 (generation['active_view_id'],)) if generation['active_view_id'] else None
        if view and (view['generation_id'],view['owner_tg_user_id'],view['peer_tg_user_id']) != (
                job['generation_id'],job['owner_tg_user_id'],job['peer_tg_user_id']):
            raise ContextError('secondary_view_identity_changed_before_dispatch')
        return validate_secondary_input(Store(db).list_blocks(job['generation_id']),view,
            job['input_manifest'],job['input_text'],job['input_sha256'])

    def dispatch_guard(self,db,job,*,source_ticket=None,local_run=None):
        if self.stopping.is_set(): raise DispatchDenied('worker_draining',retryable=True)
        self.job_policy(job)
        if job['kind']=='primary' and source_ticket is None:
            raise ContextError('dispatch_source_ticket_missing')
        if job['kind']=='primary' and (not isinstance(source_ticket,DispatchSourceTicket)
                or not source_ticket.matches(job)):
            raise DispatchDenied('dispatch_source_ticket_wrong_attempt')
        with db.transaction():
            try:
                guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            except PolicyDenied as exc:
                # Preserve the bounded permission/OFF reason across the
                # adapter callback, rather than a generic technical failure.
                raise DispatchDenied(str(exc),retryable=str(exc) in _RESUMABLE_PERMISSION_CODES) from None
            if job['kind']=='primary':
                source_lock(db,job['owner_tg_user_id'],job['peer_tg_user_id'],shared=True)
                meta=job['request_metadata']
                try:
                    current=source_fingerprint(db,job['owner_tg_user_id'],job['peer_tg_user_id'],
                        meta['through_message_id'],after_key=meta.get('after_key'))
                except SourceTicketError as exc:
                    # Keep the narrow, proven pre-HTTP transient classification
                    # across the adapter's backend callback boundary.
                    if local_run is not None:
                        raise
                    raise DispatchDenied(exc.code,retryable=exc.retryable) from None
                if not source_ticket.fingerprint.same_as(current):
                    raise DispatchDenied('sources_changed_after_preparation',retryable=True)
            else:
                self.validate_secondary_dispatch(db,job,lock=not job.get('recovery_family_id'))
            # Fingerprinting may take seconds on the largest history. Re-read
            # the live file gates and pinned profile after it, immediately
            # before the durable lease/permission check and dispatch intent.
            self.job_policy(job)
            try:
                guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            except PolicyDenied as exc:
                raise DispatchDenied(str(exc),retryable=str(exc) in _RESUMABLE_PERMISSION_CODES) from None
            if self.stopping.is_set(): raise DispatchDenied('worker_draining',retryable=True)
            if job.get('recovery_preview'):
                authority=FamilyStore(db)
                local=LocalRecovery(db)
                local.check(local_run)
                claimed=authority.claim_preview(job,self.worker_id,self.configuration()['lease_seconds'])
                authority.mark_dispatched(claimed,request_metadata=job['request_metadata'])
                local.success(local_run)
            elif job.get('recovery_family_id'):
                FamilyStore(db).mark_dispatched(job,request_metadata=job['request_metadata'])
            else:
                Store(db).mark_dispatched(job['id'],job['lease_token'],job['request_metadata'])
        if job.get('recovery_preview'):
            # Expose the lease only after the dispatch transaction committed.
            claimed['request_metadata']=job['request_metadata']
            job.update(claimed,recovery_preview=False)
        return True

    def publish(self,db,job):
        validate_summary(job['result_text'])
        self.job_policy(job)
        original_proofs=self.prepare_source_readiness(db,job) if job['kind']=='primary' else None
        with db.transaction():
            guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            if job['kind']=='primary':
                source_lock(db,job['owner_tg_user_id'],job['peer_tg_user_id'],shared=True)
                evidence=self.selected_current(db,job,original_proofs=original_proofs)
                block=Store(db).publish_block(job['id'],job['lease_token'],
                    expected_previous_block_id=job['expected_previous_block_id'],current_input_hash=evidence['hash'],
                    metadata={'batch':job['request_metadata']['batch']})
                return dict(status='block_published',id=block['id'],chars=len(block['summary_text']))
            generation=one(db,'SELECT active_view_id FROM public.nscontact_generations WHERE id=%s FOR UPDATE',
                (job['generation_id'],))
            if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                raise ContextError('secondary_view_changed_before_publication')
            # A complete, smaller result may miss the reduction target. Keep
            # its measured outcome and advance the durable pass cursor; do not
            # spend another model attempt just to improve this packet's ratio.
            size_evidence=validate_secondary_size(job['input_text'],job['result_text'])
            capacity_evidence=validate_secondary_result_capacity(job['result_text'],
                job['request_metadata'].get('actual_limits') or job['request_metadata'].get('limits'))
            view=Store(db).publish_view(job['id'],job['lease_token'],
                covered_block_ids=job['input_manifest']['block_ids'],
                metadata={'retained_ratio':size_evidence['retained_ratio'],
                    'requested_retained_ratio':[0.5,0.75],'size_acceptance':size_evidence,
                    'actual_result_capacity':capacity_evidence})
            for demand_id in job['request_metadata'].get('demand_ids',[]):
                Store(db).finish_secondary_request(demand_id,view_id=view['id'],
                    reason='accepted_secondary_round')
            return dict(status='view_published',id=view['id'],chars=len(view['summary_text']))

    def family_for_job(self,db,job):
        return next((family for family in FamilyStore(db).for_contact(
            job['owner_tg_user_id'],job['peer_tg_user_id'])
            if str(family['anchor_job_id'])==str(job['id'])),None)

    def finish_family_secondary(self,db,family,reason):
        if family['kind']!='secondary': return
        anchor=Store(db).get_job(family['anchor_job_id'])
        for demand_id in anchor['request_metadata'].get('demand_ids',[]):
            Store(db).finish_secondary_request(demand_id,blocked=True,
                reason=reason+':family='+str(family['id']))

    def family_status(self,db,family_id):
        fs=FamilyStore(db)
        family=fs.get(family_id)
        for phase in fs.local_status(family_id) if family['state'] in ('active','candidate') else ():
            if isinstance(phase,dict) and phase.get('state') in ('running','waiting','stopped'):
                return self.local_status(family_id,dict(phase,status=phase['state']))
        return {'status':'recovery_'+family['state'],'family_id':str(family['id']),
            'used_slots':family['used_slots'],'next_due_at':_plain(family.get('next_due_at')),
            'reason':family.get('last_error_type')}

    def queue_family_terminal_alerts(self,db,owner,peer):
        # Receipt/recovery transitions have already committed. A notification
        # persistence failure cannot erase them or repeat a model operation.
        try:
            return reconcile_terminal_alerts(db,owner_id=owner,peer_id=peer)
        except Exception as exc:
            LOG.error('recovery_alert_queue_failed contact=%s error_type=%s',
                (owner,peer),type(exc).__name__)
            return {'status':'recovery_alert_queue_deferred'}

    def prepare_family_dispatch(self,db,family,*,adapter=None,limits=None):
        """Check readiness before admitting one slot, without external POSTs."""
        fs=FamilyStore(db)
        if family['state']=='published': return self.family_status(db,family['id'])
        if family['state'] in ('blocked','exhausted'):
            self.finish_family_secondary(db,family,'recovery_'+family['state'])
            return self.family_status(db,family['id'])
        # The database still makes the authoritative due/slot decision. This
        # cheap check prevents repeated original hashing/catalog GETs while a
        # slot is in flight or a persisted delay has not elapsed.
        if not fs.is_due(family['id']): return self.family_status(db,family['id'])
        preview=fs.preview_due(family['id'])
        if preview is None:return self.family_status(db,family['id'])
        local=LocalRecovery(db)
        run=local.begin(family['id'],'dispatch',preview['recovery_slot_id'])
        if run['status']!='run':return self.local_status(family['id'],run)
        preview['lease_token']=run['token']  # bind the ephemeral proof to this local reservation
        try:
            with self.database_stage(db,run,'preflight'):
                result=self._prepare_family_dispatch(db,family,preview,run,adapter,limits)
            if not isinstance(result,RecoveryDispatch):local.release(run)
            return result
        except LocalDatabaseConflict as exc:
            return self.local_failure(db,run,exc)
        except DatabaseContractFailure as exc:
            return self.stop_contract_failure(db,run,exc)
        except LocalFenceLost:
            return self.family_status(db,family['id'])
        except Exception:
            local.release(run)
            raise

    def _prepare_family_dispatch(self,db,family,preview,run,adapter,limits):
        fs=FamilyStore(db)
        anchor=Store(db).get_job(family['anchor_job_id'])
        cfg=self.configuration()
        guard(db,anchor['owner_tg_user_id'],anchor['peer_tg_user_id'],anchor['kind'],config=cfg)
        try:
            policy=self.job_policy(anchor)
        except ContextError:
            fs.fail_family(anchor,'compression_policy_snapshot_missing_or_changed')
            return self.family_status(db,family['id'])
        instructions=anchor['request_metadata'].get('instructions')
        if (not isinstance(instructions,str) or not instructions.strip()
                or digest(instructions)!=anchor['request_metadata'].get('instructions_sha256')):
            fs.fail_family(anchor,'instruction_snapshot_missing_or_changed')
            return self.family_status(db,family['id'])
        started=time.monotonic();proofs=None
        try:
            if anchor['kind']=='primary':
                proofs=self.prepare_source_readiness(db,anchor)
            else:
                self.validate_secondary_dispatch(db,anchor)
        except ContextError as exc:
            if str(exc).startswith('sources_not_ready:'):
                return {'status':'recovery_waiting_sources','family_id':str(family['id'])}
            fs.fail_family(anchor,'secondary_view_changed' if str(exc).startswith('secondary_view_changed')
                           else 'source_snapshot_changed')
            return self.family_status(db,family['id'])
        proof_seconds=round(max(0.0,time.monotonic()-started),6)
        profile=model_profile(policy,anchor['kind'])
        adapter=adapter if adapter is not None else self.adapter(cfg,mode=anchor['kind'])
        if getattr(adapter,'profile',profile)!=profile:
            fs.fail_family(anchor,'compression_mode_profile_snapshot_missing_or_changed')
            return self.family_status(db,family['id'])
        try:
            limits=limits if limits is not None else adapter.fetch_limits(
                output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
        except CredentialError:
            fs.fail_family(anchor,'model_credentials_invalid')
            return self.family_status(db,family['id'])
        except ValueError:
            fs.fail_family(anchor,'model_catalog_invalid')
            return self.family_status(db,family['id'])
        except TransportFailure:
            # Catalog GET failure is not a submitted model attempt. No slot or
            # new HTTP generation is fabricated for it.
            return {'status':'recovery_waiting_catalog','family_id':str(family['id'])}
        if anchor['kind']=='secondary':
            capacity=plan_secondary_text(anchor['input_text'],limits)
            if not capacity['fits']:
                fs.fail_family(anchor,'secondary_capacity_changed')
                self.finish_family_secondary(db,family,'secondary_capacity_changed')
                return self.family_status(db,family['id'])
        else:
            count,_=count_input_tokens(instructions,anchor['input_text'])
            if not limits.fits(count):
                fs.fail_family(anchor,'model_input_exceeds_budget')
                return self.family_status(db,family['id'])
        if self.stopping.is_set(): return {'status':'worker_draining'}
        # Only the final successful dispatch fence admits an external slot.
        return RecoveryDispatch(preview,adapter,limits,proofs,proof_seconds,local_run=run)

    def publish_family_candidate(self,db,family_id):
        fs=FamilyStore(db)
        if not fs.has_candidate_evidence(family_id):return None
        local=LocalRecovery(db)
        run=local.begin(family_id,'publish',family_id)
        if run['status']!='run':return self.local_status(family_id,run)
        try:
            with self.database_stage(db,run,'publication'):
                candidate=fs.candidate(family_id)
                result=self._publish_family_candidate(db,fs,candidate,run) if candidate else None
            if not result or result['status'] not in ('block_published','view_published'):
                local.release(run)
            return result
        except LocalDatabaseConflict as exc:
            return self.local_failure(db,run,exc)
        except DatabaseContractFailure as exc:
            return self.stop_contract_failure(db,run,exc)
        except LocalFenceLost:
            return self.family_status(db,family_id)
        except Exception:
            local.release(run)
            raise

    def _publish_family_candidate(self,db,fs,candidate,run):
        family_id=run['family_id']
        receipt_id=candidate['receipt_id']
        try:
            validate_summary(candidate['result_text'])
            if candidate['kind']=='secondary':
                size_evidence=validate_secondary_size(candidate['input_text'],candidate['result_text'])
                capacity_evidence=validate_secondary_result_capacity(candidate['result_text'],
                    candidate['request_metadata'].get('actual_limits')
                    or candidate['request_metadata'].get('limits'))
        except ContextError:
            fs.reject_candidate(candidate,receipt_id,'summary_format_invalid')
            return {'status':'recovery_candidate_rejected','family_id':str(family_id)}
        try:
            self.job_policy(candidate)
        except ContextError:
            fs.fail_family(candidate,'compression_policy_snapshot_missing_or_changed')
            return self.family_status(db,family_id)
        try:
            proofs=(self.prepare_source_readiness(db,candidate)
                    if candidate['kind']=='primary' else None)
            if db.info.transaction_status!=TransactionStatus.IDLE:
                raise ContextError('recovery_publication_requires_idle_connection')
            source_ticket=(self.prepare_dispatch_source(db,candidate,original_proofs=proofs)
                           if candidate['kind']=='primary' else None)
            with db.transaction():
                # Expensive preparation finished under a read-only snapshot.
                # Compare a fresh contract/row-version fingerprint under the
                # writer fence, then atomically check the cursor and publish.
                guard(db,candidate['owner_tg_user_id'],candidate['peer_tg_user_id'],
                    candidate['kind'],config=self.configuration())
                if candidate['kind']=='primary':
                    source_lock(db,candidate['owner_tg_user_id'],candidate['peer_tg_user_id'],shared=True)
                    meta=candidate['request_metadata']
                    current=source_fingerprint(db,candidate['owner_tg_user_id'],candidate['peer_tg_user_id'],
                        meta['through_message_id'],after_key=meta.get('after_key'))
                    if not source_ticket.fingerprint.same_as(current):
                        return {'status':'recovery_candidate_waiting_sources','family_id':str(family_id)}
                    self.job_policy(candidate)
                    guard(db,candidate['owner_tg_user_id'],candidate['peer_tg_user_id'],
                        candidate['kind'],config=self.configuration())
                    # The family authority repeats contact/executor/identity,
                    # current cursor and first-valid-candidate checks atomically.
                    block=fs.publish_block_candidate(candidate,receipt_id,
                        current_input_hash=candidate['input_manifest']['hash'],
                        metadata={'batch':candidate['request_metadata']['batch']})
                    LocalRecovery(db).success(run)
                    return {'status':'block_published','family_id':str(family_id),
                        'id':block['id'],'chars':len(block['summary_text'])}
                # publish_view_candidate takes family before generation and
                # rechecks the exact parent-view id inside that fence.
                self.job_policy(candidate)
                guard(db,candidate['owner_tg_user_id'],candidate['peer_tg_user_id'],
                    candidate['kind'],config=self.configuration())
                view=fs.publish_view_candidate(candidate,receipt_id,
                    covered_block_ids=candidate['input_manifest']['block_ids'],
                    metadata={'retained_ratio':size_evidence['retained_ratio'],
                        'requested_retained_ratio':[0.5,0.75],'size_acceptance':size_evidence,
                        'actual_result_capacity':capacity_evidence})
                for demand_id in candidate['request_metadata'].get('demand_ids',[]):
                    Store(db).finish_secondary_request(demand_id,view_id=view['id'],
                        reason='accepted_secondary_round')
                LocalRecovery(db).success(run)
                return {'status':'view_published','family_id':str(family_id),
                    'id':view['id'],'chars':len(view['summary_text'])}
        except PolicyDenied:
            return {'status':'recovery_candidate_waiting_permission','family_id':str(family_id)}
        except ContextError as exc:
            if str(exc).startswith('sources_not_ready:'):
                return {'status':'recovery_candidate_waiting_sources','family_id':str(family_id)}
            reason=('secondary_view_changed' if str(exc).startswith('secondary_view_changed')
                    else 'source_snapshot_changed')
            fs.fail_family(candidate,reason)
            return self.family_status(db,family_id)
        except StoreError as exc:
            code=str(exc)
            if code=='recovery_earlier_candidate_required':
                # Another accepted receipt won the ordering race. Re-read the
                # saved candidates on the next publication tick; never send.
                return {'status':'recovery_candidate_waiting_order','family_id':str(family_id)}
            if code=='recovery_family_requires_review':
                return self.family_status(db,family_id)
            if code in ('contact_not_allowed','executor_missing','executor_paused'):
                return {'status':'recovery_candidate_waiting_permission','family_id':str(family_id)}
            if code in ('source_snapshot_changed','generation_not_writable','memory_chain_changed',
                        'source_coverage_overlap','secondary_view_changed','view_input_hash_mismatch',
                        'view_coverage_not_prefix','view_coverage_regression'):
                reason=('secondary_view_changed' if candidate['kind']=='secondary'
                        else 'source_snapshot_changed')
                fs.fail_family(candidate,reason)
                return self.family_status(db,family_id)
            # Identity/schema violations remain visible failures rather than
            # acquiring any authority for a new model request.
            raise

    def publish_recovery_contact(self,owner,peer):
        """Independent bounded publication work; never makes model requests."""
        with self.factory() as db:
            guard(db,owner,peer,'primary',config=self.configuration())
            # Candidate-only contacts may never enter model scheduling again.
            # Retry outbox insertion here as well after a failed DB write or restart.
            self.queue_family_terminal_alerts(db,owner,peer)
            waiting=None
            for family in FamilyStore(db).for_contact(owner,peer):
                if family['state']!='published' and not family.get('publication_blocked'):
                    result=self.publish_family_candidate(db,family['id'])
                    if result is None:continue
                    if result['status'].startswith('postgres_recovery_'):
                        waiting=waiting or result
                        continue
                    return result
            return waiting or {'status':'no_recovery_candidate'}

    def resume_recovery(self,db,owner,peer):
        families=FamilyStore(db).for_contact(owner,peer)
        # A completed candidate precedes all pending/in-flight duplicate slots.
        waiting=None
        candidate_families=set()
        for family in families:
            if family['state']!='published' and not family.get('publication_blocked'):
                result=self.publish_family_candidate(db,family['id'])
                if result is not None:
                    if not result['status'].startswith('postgres_recovery_'):return result
                    candidate_families.add(family['id'])
                    waiting=waiting or result
        for family in sorted(families,key=lambda value:0 if value['kind']=='secondary' else 1):
            if family['state']=='published' or family['id'] in candidate_families:continue
            if family['kind']=='secondary' and family['state'] in ('blocked','exhausted'):
                self.finish_family_secondary(db,family,'recovery_'+family['state'])
                continue
            result=self.prepare_family_dispatch(db,family)
            if isinstance(result,RecoveryDispatch):return result
            if result['status'].startswith('postgres_recovery_'):
                waiting=waiting or result
                continue
            return result
        return waiting

    def perform_recovery(self,db,execution):
        """Exactly one adapter call per admitted family slot, never legacy retry."""
        job=execution.job;adapter=execution.adapter;limits=execution.limits
        fs=FamilyStore(db);cfg=self.configuration();entered_adapter=False;result_text=None
        run=execution.local_run
        conflict=None
        fence_lost=False
        contract_failure=None

        def guarded_dispatch():
            nonlocal conflict,fence_lost,contract_failure
            if run is None:return self.dispatch_guard(db,job,source_ticket=ticket)
            try:
                # A live TLS connection has a five-second final gate. Long
                # waits belong before it. Yield quickly if a new writer won.
                with self.database_stage(db,run,'dispatch_guard',max_lock_ms=250):
                    return self.dispatch_guard(db,job,source_ticket=ticket,local_run=run)
            except LocalDatabaseConflict as exc:
                conflict=exc
                raise DispatchDenied('postgres_lock_prevented_dispatch') from None
            except DatabaseContractFailure as exc:
                contract_failure=exc
                raise DispatchDenied('postgres_dispatch_contract_invalid') from None
            except LocalFenceLost:
                fence_lost=True
                raise DispatchDenied('postgres_dispatch_fence_expired') from None

        try:
            policy=self.job_policy(job);profile=model_profile(policy,job['kind'])
            instructions=job['request_metadata'].get('instructions')
            if (not isinstance(instructions,str) or not instructions.strip()
                    or digest(instructions)!=job['request_metadata'].get('instructions_sha256')):
                raise ContextError('instruction_snapshot_missing_or_changed')
            if getattr(adapter,'profile',profile)!=profile:
                raise ContextError('compression_mode_profile_snapshot_missing_or_changed')
            count,method=count_input_tokens(instructions,job['input_text'])
            request=ModelRequest(job['kind'],instructions,job['input_text'],job['attempt_id'],count,method)
            expected_hash=digest(canonical_json(CodexAdapter.wire_payload(request,profile)))
            job['request_metadata']=dict(job['request_metadata'],wire_request_hash=expected_hash,
                actual_input_tokens=count,actual_input_tokens_method=method,actual_limits=asdict(limits))
            if job['kind']=='secondary':
                capacity=plan_secondary_text(job['input_text'],limits)
                if not capacity['fits']:raise ContextError('secondary_capacity_changed')
                job['request_metadata']['actual_secondary_capacity_plan']=capacity
            with LeaseHeartbeat(self.factory,job,cfg['lease_seconds']):
                ticket=None
                if job['kind']=='primary':
                    started=time.monotonic()
                    if run is None:
                        ticket=self.prepare_dispatch_source(db,job,original_proofs=execution.original_proofs)
                    else:
                        with self.database_stage(db,run,'source_preparation'):
                            ticket=self.prepare_dispatch_source(db,job,original_proofs=execution.original_proofs)
                    job['request_metadata']=dict(job['request_metadata'],
                        source_readiness_preflight_seconds=execution.original_preflight_seconds,
                        originals_verified_before_model_connection=True,
                        selected_source_preflight_seconds=round(max(0.0,time.monotonic()-started),6),
                        selected_source_verified_before_model_connection=True,
                        source_ticket_sha256=ticket.fingerprint.sha256,
                        source_ticket_read_contract_sha256=ticket.fingerprint.read_contract_sha256)
                entered_adapter=True
                result=adapter.generate(request,limits,
                    before_dispatch=guarded_dispatch)
            metadata=result.to_dict()
            if result.status=='not_sent' and not result.dispatched:
                if conflict:return self.local_failure(db,run,conflict)
                if contract_failure:return self.stop_contract_failure(db,run,contract_failure)
                if fence_lost:return self.family_status(db,run['family_id'])
            if result.publishable and (result.request_hash!=expected_hash
                    or result.requested_model!=profile.model or result.wire_model!=profile.wire_model
                    or result.reasoning_effort!=profile.reasoning):
                metadata.update(status='unknown',completed=False,publishable=False,outcome_known=False,
                    error_code='completed_response_identity_mismatch',retryable=False)
                state='unknown_outcome'
            else:
                state=('completed' if result.publishable else 'unknown_outcome' if result.status=='unknown'
                    else 'not_sent' if result.status=='not_sent'
                    else 'rejected' if metadata.get('request_rejected') else 'failed')
            result_text=result.text
        except LocalDatabaseConflict as exc:
            return self.local_failure(db,run,exc)
        except DatabaseContractFailure as exc:
            return self.stop_contract_failure(db,run,exc)
        except LocalFenceLost:
            return self.family_status(db,run['family_id'])
        except Exception as exc:
            # Before entry to the adapter no model HTTP is possible. After it,
            # an arbitrary exception cannot prove non-submission; only the
            # adapter/one-shot transport's structured result can do that.
            safe=not entered_adapter
            retryable=safe and (
                (isinstance(exc,(DispatchDenied,SourceTicketError)) and exc.retryable)
                or (isinstance(exc,PolicyDenied) and str(exc) in _RESUMABLE_PERMISSION_CODES))
            code=(exc.code if isinstance(exc,(DispatchDenied,SourceTicketError))
                  else str(exc) if isinstance(exc,PolicyDenied)
                  else 'recovery_source_or_policy_error' if isinstance(exc,ContextError)
                  else 'recovery_adapter_exception')
            metadata={'status':'not_sent' if safe else 'unknown','outcome_known':safe,
                'completed':False,'dispatched':not safe,'retryable':retryable,
                'error_code':code,'error_type':type(exc).__name__}
            state='not_sent' if safe else 'unknown_outcome'
        # Database persistence is outside the provider exception classifier.
        # A failed/ambiguous commit cannot be relabelled as a model failure or
        # discard a valid complete response by recording an invented unknown.
        if job.get('recovery_preview'):
            # Ordinary TLS, gate and policy outcomes keep their prior
            # reconciliation path. A PostgreSQL contention report above can
            # never enter this branch or allocate an external attempt.
            try:
                with self.database_stage(db,run,'predispatch_result'):
                    with db.transaction():
                        local=LocalRecovery(db)
                        local.check(run)
                        claimed=fs.claim_preview(job,self.worker_id,cfg['lease_seconds'])
                        fs.record_result(claimed,result_text=result_text,result_metadata=metadata,status=state)
                        local.success(run)
            except LocalDatabaseConflict as exc:
                if state=='not_sent':return self.local_failure(db,run,exc)
                raise
            except DatabaseContractFailure as exc:
                if state=='not_sent':return self.stop_contract_failure(db,run,exc)
                raise
            except LocalFenceLost:
                return self.family_status(db,run['family_id'])
        else:
            fs.record_result(job,result_text=result_text,result_metadata=metadata,status=state)
        self.queue_family_terminal_alerts(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
        published=self.publish_family_candidate(db,job['recovery_family_id'])
        if published is not None:return published
        return self.family_status(db,job['recovery_family_id'])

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
            try:
                self.validate_secondary_dispatch(db,job)
            except ContextError as exc:
                self.cancel_obsolete(db,job,str(exc),failed=True)
                self.block_terminal_secondary(db,job,str(exc))
                return {'status':'secondary_snapshot_invalid','reason':str(exc),'job_id':job['id']}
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
                # All broker/file work and full SQL/Python source validation
                # finish before TLS. The final callback compares a complete
                # metadata fingerprint and rechecks OFF/lease before HTTP.
                preflight_started=time.monotonic()
                original_proofs=self.prepare_source_readiness(db,job) if job['kind']=='primary' else None
                source_ticket=None
                if job['kind']=='primary':
                    job['request_metadata']=dict(job['request_metadata'],
                        source_readiness_preflight_seconds=round(max(0.0,time.monotonic()-preflight_started),6),
                        originals_verified_before_model_connection=True)
                    selected_started=time.monotonic()
                    source_ticket=self.prepare_dispatch_source(db,job,original_proofs=original_proofs)
                    job['request_metadata']=dict(job['request_metadata'],
                        selected_source_preflight_seconds=round(max(0.0,time.monotonic()-selected_started),6),
                        selected_source_verified_before_model_connection=True,
                        source_ticket_sha256=source_ticket.fingerprint.sha256,
                        source_ticket_read_contract_sha256=source_ticket.fingerprint.read_contract_sha256)
                result=adapter.generate(request,limits,
                    before_dispatch=lambda:self.dispatch_guard(db,job,source_ticket=source_ticket))
            except Exception as exc:
                # Adapter bugs must not turn an already recorded dispatch into a
                # blind repeat. No exception strings (or payloads) enter logs.
                current=store.get_job(job['id'])
                uncertain=current['state'] in ('dispatched','unknown_outcome')
                metadata=dict(status='unknown' if uncertain else 'not_sent',
                    outcome_known=not uncertain,completed=False,dispatched=uncertain,
                    retryable=(not uncertain and (not isinstance(exc,(ContextError,PolicyDenied,DispatchDenied,SourceTicketError))
                        or (isinstance(exc,(DispatchDenied,SourceTicketError)) and exc.retryable))),error_type=type(exc).__name__)
                if isinstance(exc,(DispatchDenied,SourceTicketError)):
                    metadata['error_code']=exc.code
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
        families=FamilyStore(db)
        # Root installation records permission only. The running application
        # must consume those registrations before the old unknown-outcome gate.
        families.adopt_authorized_contact(owner,peer,self.recovery_policy())
        families.reconcile_contact(owner,peer)
        self.queue_family_terminal_alerts(db,owner,peer)
        recovered=self.resume_recovery(db,owner,peer)
        if recovered is not None:return recovered
        store.recover_expired(kind='primary');store.recover_expired(kind='secondary')
        self.queue_terminal_alerts(db,owner,peer)
        jobs=rows(db,'''SELECT * FROM public.nscontact_jobs WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
            AND superseded_by_job_id IS NULL
            AND kind IN ('primary','secondary') AND state IN ('pending','leased','dispatched','completed','unknown_outcome')
            ORDER BY CASE WHEN kind='secondary' THEN 0 ELSE 1 END,created_at''',(owner,peer))
        jobs=[job for job in jobs if not FamilyStore(db).is_managed_job(job['id'])]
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
        # An explicitly approved successor has one bounded automatic budget.
        # A terminal successor at the unchanged cursor blocks replanning the
        # same old range; otherwise a poll could rediscover its parent's normal
        # idempotency key or manufacture a new request after a source edit.
        terminals=rows(db,'''SELECT j.id,j.state,j.error_type,r.original_job_id
            FROM public.nscontact_primary_resolutions r
            JOIN public.nscontact_jobs j ON j.id=r.successor_job_id
            JOIN public.nscontact_generations g ON g.id=j.generation_id
            WHERE j.owner_tg_user_id=%s AND j.peer_tg_user_id=%s
              AND j.superseded_by_job_id IS NULL AND j.kind='primary'
              AND j.state IN ('failed','rejected','cancelled')
              AND g.state IN ('building','ready','active')
              AND j.expected_previous_block_id IS NOT DISTINCT FROM g.last_block_id
              AND COALESCE(j.request_metadata->'after_key','null'::jsonb)=COALESCE(g.through_key,'null'::jsonb)
            ORDER BY j.created_at,j.id''',(owner,peer))
        terminal=next((job for job in terminals
            if not FamilyStore(db).is_managed_job(job['id'])),None)
        if terminal:
            return {'status':'owner_successor_requires_review','job_id':terminal['id'],
                    'original_job_id':terminal['original_job_id'],'job_state':terminal['state'],
                    'reason':terminal['error_type']}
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

    def activate_generation(self,db,generation_id,*,review_note=None,preapproval=None):
        """Activate one authorized generation after full frozen-source readiness.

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
        if preapproval is not None and (not isinstance(preapproval,ActivationApproval) or review_note is not None):
            raise StoreError('generation_activation_authorization_invalid')
        if generation['reason']!='initial_import' and review_note is None and preapproval is None:
            raise StoreError('generation_owner_review_required')
        if 'initial_target_ids' not in generation['source_snapshot']:
            raise StoreError('generation_validation_required')
        if self.stopping.is_set():raise PolicyDenied('worker_draining')
        owner,peer=generation['owner_tg_user_id'],generation['peer_tg_user_id']
        if preapproval is not None:
            executor=one(db,'SELECT * FROM public.nscontact_executors WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s',
                (owner,peer))
            preapproval.verify(generation,executor)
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
            store.activate_generation(owner,peer,generation_id,validation_report=report,
                original_proofs=proofs,preapproval=preapproval)
            return one(db,'SELECT validation_report FROM public.nscontact_generations WHERE id=%s',
                (generation_id,))['validation_report']['activation']

    def complete_generation(self,db,generation):
        """Keep legacy review pending unless its frozen scope has owner approval."""
        report=self.validation(db,generation)
        if not report['passed']:return {'status':'generation_validation_failed','report':report}
        ready=Store(db).mark_generation_ready(generation['id'],validation_report=report)
        if generation['reason']=='initial_import':
            report=self.activate_generation(db,generation['id'])
            return {'status':'initial_generation_activated','generation_id':generation['id'],'report':report}
        approval=find_activation_approval(ready,loader=self.activation_approval_loader)
        if approval is not None:
            report=self.activate_generation(db,generation['id'],preapproval=approval)
            return {'status':'owner_preapproved_generation_activated','generation_id':generation['id'],'report':report}
        return {'status':'rebuilt_generation_ready_for_acceptance','generation_id':generation['id'],'report':report}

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
        if (not reply_limits.needs_secondary(tokens) and not demands
                and not has_incomplete_secondary_pass(blocks,view)):
            return None
        # Once admitted, finish the finite frozen pass across its untouched
        # portions. Only a subsequent pass must cross the start threshold
        # again. Fresh-only pressure and every route limit still gate below.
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
            **self.recovery_metadata()}
        job=self.enqueue_compression(db,owner,peer,'secondary',generation_id=generation['id'],input_manifest=evidence,
            input_text=text,prompt_version=SECONDARY_VERSION,
            idempotency_key=digest(canonical_json({'input':evidence,'prompt_version':SECONDARY_VERSION,
                'compression_policy':policy_digest,'compression_profile':binding,
                'instructions_sha256':digest(instructions)})),request_metadata=meta)
        return {'job':job,'adapter':adapter,'limits':limits}

    def run_contact(self,owner,peer,*,marker=None):
        if self.stopping.is_set(): return {'status':'worker_draining'}
        with self.factory() as db:
            lock=one(db,"SELECT pg_try_advisory_lock(hashtextextended(%s,0)) AS acquired",
                (f'nscontact:{owner}:{peer}',))
            if not lock['acquired']:return {'status':'contact_executor_busy'}
            try:
                result=self.run_contact_locked(db,owner,peer)
            finally:
                db.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))",
                    (f'nscontact:{owner}:{peer}',))
            # Family slot/family fences now own dispatch and publication.
            # Releasing the scheduler lock before HTTP lets a saved older
            # candidate publish and the next packet be planned independently
            # of a lingering duplicate. Legacy execution still occurs inside
            # run_contact_locked and retains its previous locking contract.
            if isinstance(result,RecoveryDispatch):
                if marker is not None:marker.set_family(result.job['recovery_family_id'])
                answer=self.perform_recovery(db,result)
                if result.secondary_blocked:answer['secondary_blocked']=result.secondary_blocked
                return answer
            return result

    def run_contact_locked(self,db,owner,peer):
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
            return self.complete_generation(db,generation)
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
                family=self.family_for_job(db,job)
                if family is not None:
                    return self.prepare_family_dispatch(db,family,
                        adapter=secondary['adapter'],limits=secondary['limits'])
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
                return self.complete_generation(db,generation)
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
            **self.recovery_metadata())
        job=self.enqueue_compression(db,owner,peer,'primary',generation_id=generation['id'],
            input_manifest=evidence,input_text=batch.text,prompt_version=PRIMARY_VERSION,
            idempotency_key=digest(canonical_json({'generation':generation['id'],'hash':evidence['hash'],
                'parent':generation['last_block_id'],'prompt':PRIMARY_VERSION,
                'compression_policy':policy_hash(compression_policy),
                'compression_profile':profile_snapshot(compression_policy,'primary')})),
            expected_previous_block_id=generation['last_block_id'],request_metadata=metadata)
        family=self.family_for_job(db,job)
        if family is not None:
            result=self.prepare_family_dispatch(db,family,adapter=adapter,limits=limits)
            if secondary_blocked:
                if isinstance(result,RecoveryDispatch):
                    result=replace(result,secondary_blocked=secondary_blocked)
                else:result['secondary_blocked']=secondary_blocked
            return result
        if job.get('superseded_by_job_id') is not None:
            successor=Store(db).get_job(job['superseded_by_job_id'])
            if not successor:raise StoreError('owner_successor_missing')
            return {'status':'owner_successor_'+successor['state'],
                    'job_id':successor['id'],'original_job_id':job['id']}
        claimed=Store(db).claim_job(job['id'],self.worker_id,lease_seconds=cfg['lease_seconds'])
        if not claimed: return {'status':'primary_'+job['state'],'job_id':job['id']}
        result=self.perform(db,claimed,adapter,limits)
        if secondary_blocked: result['secondary_blocked']=secondary_blocked
        return result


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
    active={};publishing={}
    # The four model workers remain bounded. A separate two-worker publisher
    # processes saved receipts even when model workers are receiving duplicate
    # streams. Retired futures remain tracked/drained; they never grant another
    # publication or erase a winning response.
    with ThreadPoolExecutor(max_workers=4,thread_name_prefix='contact-memory') as pool, \
            ThreadPoolExecutor(max_workers=2,thread_name_prefix='memory-publication') as publication_pool:
        while not stopping.is_set():
            for task_id,(key,marker,future) in list(active.items()):
                if future.done():
                    try: LOG.info('contact=%s result=%s',key,canonical_json(future.result()))
                    except Exception as exc: LOG.error('contact=%s error_type=%s',key,type(exc).__name__)
                    del active[task_id]
            for key,future in list(publishing.items()):
                if future.done():
                    try:LOG.info('contact=%s publication=%s',key,canonical_json(future.result()))
                    except Exception as exc:LOG.error('contact=%s publication_error_type=%s',key,type(exc).__name__)
                    del publishing[key]
            cfg=load_config()
            if cfg['enabled'] and cfg['compression_enabled']:
                try:
                    with connect() as db:
                        contacts=rows(db,'''SELECT e.owner_tg_user_id,e.peer_tg_user_id FROM public.nscontact_executors e
                            JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
                            WHERE NOT e.paused AND c.history_enabled AND c.policy='draft_only'
                            ORDER BY e.updated_at,e.owner_tg_user_id,e.peer_tg_user_id''')
                        snapshots={(contact['owner_tg_user_id'],contact['peer_tg_user_id']):
                            FamilyStore(db).for_contact(contact['owner_tg_user_id'],contact['peer_tg_user_id'])
                            for contact in contacts}
                except psycopg.Error as exc:
                    # A transient catalog/table lock must not take down the
                    # daemon or abandon already running contact futures.
                    if lock_sqlstate(exc) is None:raise
                    LOG.warning('contact_enumeration_deferred sqlstate=%s',exc.sqlstate)
                    stopping.wait(cfg['poll_seconds'])
                    continue
                for key,families in snapshots.items():
                    # Old receipt writers need not know the family API. Poll
                    # actual saved evidence even before the family row has
                    # been projected to candidate. This tick never sends HTTP.
                    if (key not in publishing and any(family['state']!='published'
                            and not family.get('publication_blocked') for family in families)):
                        publishing[key]=publication_pool.submit(engine.publish_recovery_contact,*key)
                    if (any(family['state']=='candidate' for family in families)
                            and not any(family['state']=='active' for family in families)):
                        continue
                    markers=[marker for contact,marker,future in active.values()
                             if contact==key and not future.done()]
                    if planning_permitted(markers,families):
                        marker=RunMarker();task_id=str(uuid.uuid4())
                        active[task_id]=(key,marker,pool.submit(engine.run_contact,*key,marker=marker))
            stopping.wait(cfg['poll_seconds'])
        cancelled=sum(future.cancel() for _,_,future in active.values())
        cancelled_publications=sum(future.cancel() for future in publishing.values())
        LOG.info('Draining %d active tasks; cancelled %d not-started tasks; provider requests continue',
            len(active)-cancelled,cancelled)
        LOG.info('Draining %d publication tasks; cancelled %d not-started publications',
            len(publishing)-cancelled_publications,cancelled_publications)
        publication_pool.shutdown(wait=True,cancel_futures=True)
        pool.shutdown(wait=True,cancel_futures=True)


if __name__=='__main__': main()
