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
from psycopg.types.json import Jsonb

from .config import load_config
from .core import (BANGKOK, ContextError, aware_date, canonical_json, choose_batch, digest,
                   day_segments, manifest, split_fresh, validate_summary)
from .model import CodexAdapter, ModelRequest, count_input_tokens
from .policy import PolicyDenied, guard
from .prompts import PRIMARY, PRIMARY_VERSION, SECONDARY, SECONDARY_VERSION, REPLY
from .readiness import inspect as inspect_readiness
from .sources import load_messages
from .store import Store, StoreError

DSN = 'dbname=hermes_ext user=hermes host=/var/run/postgresql'
LOG = logging.getLogger('hermes_ext-contact-memory')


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
    units=memory_units(blocks,view);selected=[];ids=[]
    for unit in units:
        proposal='\n\n'.join(x['text'] for x in selected+[unit])
        if not limits.fits(count_input_tokens(SECONDARY,proposal)[0]):
            if not selected: raise ContextError('memory_unit_exceeds_model_window')
            break
        selected.append(unit);ids.extend(unit['ids'])
    if not selected: return None
    text='\n\n'.join(x['text'] for x in selected)
    covered=blocks[:len(ids)]
    evidence={'version':'memory-view-v1','block_ids':ids,
        'blocks':[{'id':str(b['id']),'summary_sha256':b['summary_sha256']} for b in covered],
        'input_view_id':str(view['id']) if view else None,
        'input_view_sha256':view['summary_sha256'] if view else None,
        'text_hash':digest(text),'chars':len(text)}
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
                 stopping=None):
        self.factory=connection_factory;self.config_loader=config_loader
        self.adapter_factory=adapter_factory;self.load=source_loader;self.readiness=readiness
        self.stopping=stopping if stopping is not None else threading.Event()
        self.worker_id='contact-memory-'+str(uuid.uuid4())

    def configuration(self): return self.config_loader()

    def adapter(self,cfg):
        if self.adapter_factory: return self.adapter_factory(cfg)
        return CodexAdapter.from_config(dict(model=cfg['model'],provider=cfg['provider'],
            reasoning_effort=cfg['reasoning'],timeout_seconds=cfg['model_timeout_seconds']))

    def latest(self,db,owner,peer):
        return int(one(db,'''SELECT COALESCE(max(tg_message_id),0) AS through
            FROM public.conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',
            (owner,peer))['through'])

    def generation(self,db,owner,peer,*,rebuild=False):
        store=Store(db)
        with db.transaction():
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
                format='prepared-v1')
            return store.create_generation(owner,peer,snapshot,
                'legacy_rebuild' if rebuild else 'initial_import'),None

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

    def block_terminal_secondary(self,db,job,reason):
        if job['kind']!='secondary': return
        current=Store(db).get_job(job['id'])
        if current['state'] not in ('failed','rejected','cancelled'): return
        for demand_id in current['request_metadata'].get('demand_ids',[]):
            Store(db).finish_secondary_request(demand_id,blocked=True,
                reason=reason+':job='+job['id'])

    def selected_current(self,db,job):
        meta=job['request_metadata'];owner=job['owner_tg_user_id'];peer=job['peer_tg_user_id']
        ready=self.readiness(db,owner,peer,meta['through_message_id'],after=meta.get('after_key'))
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

    def dispatch_guard(self,db,job):
        if self.stopping.is_set(): raise PolicyDenied('worker_draining')
        with db.transaction():
            guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            if job['kind']=='primary':
                source_lock(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                self.selected_current(db,job)
            else:
                generation=one(db,'SELECT active_view_id FROM public.nscontact_generations WHERE id=%s FOR UPDATE',
                    (job['generation_id'],))
                if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                    raise ContextError('secondary_view_changed_before_dispatch')
            if self.stopping.is_set(): raise PolicyDenied('worker_draining')
            Store(db).mark_dispatched(job['id'],job['lease_token'],job['request_metadata'])
        return True

    def publish(self,db,job):
        validate_summary(job['result_text'])
        with db.transaction():
            guard(db,job['owner_tg_user_id'],job['peer_tg_user_id'],job['kind'],config=self.configuration())
            if job['kind']=='primary':
                source_lock(db,job['owner_tg_user_id'],job['peer_tg_user_id'])
                evidence=self.selected_current(db,job)
                block=Store(db).publish_block(job['id'],job['lease_token'],
                    expected_previous_block_id=job['expected_previous_block_id'],current_input_hash=evidence['hash'],
                    metadata={'batch':job['request_metadata']['batch']})
                return dict(status='block_published',id=block['id'],chars=len(block['summary_text']))
            generation=one(db,'SELECT active_view_id FROM public.nscontact_generations WHERE id=%s FOR UPDATE',
                (job['generation_id'],))
            if generation['active_view_id']!=job['input_manifest'].get('input_view_id'):
                raise ContextError('secondary_view_changed_before_publication')
            # A longer or equal replacement cannot help a full context. Preserve
            # the result as failed evidence and keep the previous accepted view.
            if len(job['result_text'])>=len(job['input_text']):
                raise ContextError('secondary_result_did_not_reduce')
            view=Store(db).publish_view(job['id'],job['lease_token'],
                covered_block_ids=job['input_manifest']['block_ids'],
                metadata={'retained_ratio':len(job['result_text'])/len(job['input_text']),
                    'requested_retained_ratio':[0.5,0.75]})
            for demand_id in job['request_metadata'].get('demand_ids',[]):
                Store(db).finish_secondary_request(demand_id,view_id=view['id'],
                    reason='accepted_secondary_round')
            return dict(status='view_published',id=view['id'],chars=len(view['summary_text']))

    def perform(self,db,job,adapter,limits):
        cfg=self.configuration();store=Store(db,max_attempts=cfg['retry_limit'])
        instructions=job['request_metadata'].get('instructions')
        if (not isinstance(instructions,str) or not instructions.strip()
                or digest(instructions)!=job['request_metadata'].get('instructions_sha256')):
            self.cancel_obsolete(db,job,'instruction_snapshot_missing_or_changed',failed=True)
            self.block_terminal_secondary(db,job,'instruction_snapshot_missing_or_changed')
            return {'status':'instruction_snapshot_invalid','job_id':job['id']}
        count,method=count_input_tokens(instructions,job['input_text'])
        request=ModelRequest(job['kind'],instructions,job['input_text'],job['attempt_id'],count,method)
        expected_wire_hash=digest(canonical_json(CodexAdapter.wire_payload(request)))
        job['request_metadata']=dict(job['request_metadata'],wire_request_hash=expected_wire_hash,
            actual_input_tokens=count,actual_input_tokens_method=method,actual_limits=asdict(limits))
        with LeaseHeartbeat(self.factory,job,cfg['lease_seconds']):
            try:
                result=adapter.generate(request,limits,before_dispatch=lambda:self.dispatch_guard(db,job))
            except Exception as exc:
                # Adapter bugs must not turn an already recorded dispatch into a
                # blind repeat. No exception strings (or payloads) enter logs.
                current=store.get_job(job['id'])
                metadata=dict(status='unknown' if current['state']=='dispatched' else 'not_sent',
                    outcome_known=current['state']!='dispatched',completed=False,
                    dispatched=current['state']=='dispatched',error_type=type(exc).__name__)
                if current['state']=='dispatched':
                    store.record_result(job['id'],job['lease_token'],result_text=None,
                        result_metadata=metadata,status='unknown_outcome')
                else:
                    store.record_late_result(job['attempt_id'],job['lease_token'],result_text=None,
                        result_metadata=metadata,status='not_sent')
                    store.retry_not_submitted(job['id'],job['lease_token'],'adapter_pre_dispatch_error',60)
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
                return {'status':'not_submitted','job_id':job['id']}
            if result.publishable and (result.request_hash!=expected_wire_hash
                    or result.requested_model!=cfg['model'] or result.wire_model!='gpt-6-luna'
                    or result.reasoning_effort!=cfg['reasoning']):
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
                if saved['state']=='rejected' and metadata.get('http_status')==429:
                    store.retry_rejected(job['id'],'provider_rate_limit',delay_seconds=60)
                elif result.status=='not_sent':
                    store.retry_not_sent(job['id'],'transport_proved_not_sent',delay_seconds=60)
                self.block_terminal_secondary(db,job,'secondary_model_result_not_accepted')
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
        cfg=self.configuration();store=Store(db,max_attempts=cfg['retry_limit']);store.recover_expired()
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
                adapter=self.adapter(cfg)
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
            checked_at=datetime.now(timezone.utc).isoformat(),initial_target_messages=len(target),
            covered_messages=len(covered),still_fresh_messages=len(target&fresh_ids),block_count=len(blocks),
            semantic_acceptance='pending_owner_review' if generation['reason']=='legacy_rebuild' else 'format_and_provenance_checks')

    def maybe_secondary(self,db,generation,source,limits):
        store=Store(db);owner=generation['owner_tg_user_id'];peer=generation['peer_tg_user_id']
        blocked=one(db,'''SELECT id,completion_reason FROM public.nscontact_secondary_demands
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND state='blocked'
            ORDER BY created_at DESC LIMIT 1''',(owner,peer))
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
        tokens,method=count_input_tokens(instructions,projected)
        demands=store.pending_secondary(owner,peer)
        if not limits.needs_secondary(tokens) and not demands: return None
        key=digest(canonical_json({'generation':generation['id'],'blocks':[b['id'] for b in blocks],
            'view':view['id'] if view else None,'source':manifest(fresh)['hash']}))
        demand=store.request_secondary(owner,peer,'effective_context_at_90_percent',key,
            metadata={'generation_id':generation['id'],'input_tokens':tokens,'token_method':method,
                      'limits':asdict(limits)})
        if demand['state']=='blocked': return {'blocked':demand.get('completion_reason') or 'secondary_blocked'}
        selected=select_secondary(blocks,view,limits)
        text,evidence=selected
        meta={'limits':asdict(limits),'demand_ids':[d['id'] for d in demands]+[demand['id']],
            'instructions':SECONDARY,'instructions_sha256':digest(SECONDARY),
            'input_view_id':view['id'] if view else None,'target_retained_ratio':[0.5,0.75]}
        return store.enqueue(owner,peer,'secondary',generation_id=generation['id'],input_manifest=evidence,
            input_text=text,prompt_version=SECONDARY_VERSION,
            idempotency_key=digest(canonical_json({'input':evidence,'prompt_version':SECONDARY_VERSION})),request_metadata=meta)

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
                        Store(db).activate_generation(owner,peer,generation['id'],validation_report=report)
                        return {'status':'initial_generation_activated','generation_id':generation['id'],'report':report}
                    return {'status':'rebuilt_generation_ready_for_acceptance','generation_id':generation['id'],'report':report}
                adapter=self.adapter(cfg)
                limits=adapter.fetch_limits(output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
                secondary=self.maybe_secondary(db,generation,source,limits)
                secondary_blocked=None
                if secondary:
                    if 'blocked' in secondary:
                        secondary_blocked=secondary['blocked']
                    elif secondary['state'] in ('failed','rejected','cancelled'):
                        self.block_terminal_secondary(db,secondary,'secondary_terminal_result')
                        secondary_blocked='secondary_terminal_result:job='+secondary['id']
                    else:
                        claimed=Store(db).claim_job(secondary['id'],self.worker_id,lease_seconds=cfg['lease_seconds'])
                        if claimed: return self.perform(db,claimed,adapter,limits)
                        return {'status':'secondary_'+secondary['state'],'job_id':secondary['id']}
                if not eligible:
                    if secondary_blocked:
                        return {'status':'secondary_blocked','reason':secondary_blocked,'generation_id':generation['id']}
                    if generation['state'] in ('building','ready'):
                        report=self.validation(db,generation)
                        if not report['passed']: return {'status':'generation_validation_failed','report':report}
                        Store(db).mark_generation_ready(generation['id'],validation_report=report)
                        if generation['reason']=='initial_import':
                            Store(db).activate_generation(owner,peer,generation['id'],validation_report=report)
                            return {'status':'initial_generation_activated','generation_id':generation['id'],'report':report}
                        return {'status':'rebuilt_generation_ready_for_acceptance','generation_id':generation['id'],'report':report}
                    return {'status':'caught_up'}
                continuation=bool(generation['through_key'] and
                    aware_date(generation['through_key']['sent_at']).astimezone(BANGKOK).date()==eligible[0].day)
                batch=choose_batch(eligible,continuation=continuation,
                    fits=lambda text:limits.fits(count_input_tokens(PRIMARY,text)[0]))
                evidence=manifest(batch.messages)
                batch_meta=dict(batch.metadata,day_segments=day_segments(batch,Store(db).list_blocks(generation['id'])))
                metadata=dict(through_message_id=through,after_key=generation['through_key'],batch=batch_meta,
                    readiness=ready,limits=asdict(limits),format='prepared-v1',
                    instructions=PRIMARY,instructions_sha256=digest(PRIMARY))
                job=Store(db).enqueue(owner,peer,'primary',generation_id=generation['id'],
                    input_manifest=evidence,input_text=batch.text,prompt_version=PRIMARY_VERSION,
                    idempotency_key=digest(canonical_json({'generation':generation['id'],'hash':evidence['hash'],
                        'parent':generation['last_block_id'],'prompt':PRIMARY_VERSION})),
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
