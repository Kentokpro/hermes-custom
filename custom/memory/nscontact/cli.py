"""Discoverable backend operations for the owner/management Hermes, never model tools.

Status/plan/export are read-only in PostgreSQL. Rebuild/activation/pause/reconcile
are explicit operations; none sends a contact message or deletes legacy data.
"""
from __future__ import annotations
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import sys

import psycopg
from psycopg.rows import dict_row

from .config import load_config
from .compression_config import load_compression_config, COMPRESSION_CONFIG_PATH, policy_hash, profile_snapshot
from .core import canonical_json, choose_batch, manifest, split_fresh
from .context import build_legacy_context
from .model import count_input_tokens
from .prompts import PRIMARY
from .sources import load_messages
from .store import Store
from .worker import DSN, Engine, one, rows, _plain
from .diagnostics import acceptance_evidence, inspect_job
from .adaptive_diagnostics import contact_recovery_status, attach_contact_recovery
from .activation_approvals import activation_approval_status


def connection(*, readonly):
    options='-c statement_timeout=60000 -c lock_timeout=15000 -c application_name=nscontact-cli'
    if readonly: options+=' -c default_transaction_read_only=on'
    return psycopg.connect(DSN,autocommit=True,row_factory=dict_row,options=options)


def status(db,owner=None,peer=None,*,include_sources=False):
    installed=one(db,"SELECT to_regclass('public.nscontact_executors') IS NOT NULL AS installed")['installed']
    if not installed: return {'status':'schema_not_installed','model_calls':0}
    output=[]
    for executor in Store(db).status(owner,peer):
        o,p=executor['owner_tg_user_id'],executor['peer_tg_user_id']
        generations=rows(db,'''SELECT id,owner_tg_user_id,peer_tg_user_id,reason,state,block_count,source_char_count,through_key,active_view_id,validation_report,
            created_at,updated_at,source_snapshot->>'through_message_id' AS initial_through,
            source_snapshot->'rebuild_replacement'->>'request_id' AS replacement_request_id,
            source_snapshot->'rebuild_replacement'->>'expected_candidate_id' AS supersedes_generation_id,
            (SELECT COALESCE(sum(length(summary_text)),0) FROM public.nscontact_blocks b WHERE b.generation_id=g.id) AS primary_chars,
            (SELECT length(summary_text) FROM public.nscontact_views v WHERE v.id=g.active_view_id) AS view_chars,
            jsonb_array_length(source_snapshot->'initial_target_ids') AS initial_target_messages,
            jsonb_build_object('through_message_id',source_snapshot->'through_message_id',
                'initial_target_hash',source_snapshot->'initial_target_hash',
                'initial_target_count',jsonb_array_length(source_snapshot->'initial_target_ids')) AS source_snapshot
            FROM public.nscontact_generations g WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
            ORDER BY created_at DESC''',(o,p))
        for generation in generations:
            generation['recorded_acceptance']=acceptance_evidence(generation)
            generation['owner_activation_approval']=activation_approval_status(generation)
            generation.pop('validation_report',None)
            generation.pop('source_snapshot',None)
        executor['generations']=generations
        executor['recent_jobs']=rows(db,'''SELECT id,kind,state,attempt_count,attempt_id,prompt_version,
            error_type,retry_after,lease_until,created_at,updated_at,superseded_by_job_id,
            request_metadata->>'owner_successor_of' AS owner_successor_of,
            input_manifest->>'chars' AS input_chars,length(result_text) AS result_chars,
            result_metadata->>'status' AS model_status,result_metadata->>'finish_reason' AS finish_reason,
            result_metadata->>'requested_model' AS requested_model,result_metadata->>'returned_model' AS returned_model,
            result_metadata->>'reasoning_effort' AS reasoning_effort,result_metadata->'usage' AS usage
            ,EXISTS(SELECT 1 FROM public.nscontact_jobs child
                WHERE (child.request_metadata->>'manual_retry_of'=j.id::text
                       OR child.request_metadata->>'owner_successor_of'=j.id::text)
                  AND child.state='published') AS recovered_by_published_child
            FROM public.nscontact_jobs j WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
            ORDER BY updated_at DESC,id DESC LIMIT 8''',(o,p))
        executor['secondary_demands']=rows(db,'''SELECT id,state,reason,completion_reason,created_at,completed_at
            FROM public.nscontact_secondary_demands WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s
            AND state IN ('pending','blocked') ORDER BY created_at DESC LIMIT 8''',(o,p))
        executor['owner_resolutions']=rows(db,'''SELECT r.id,r.original_job_id,r.original_attempt_id,
            r.successor_job_id,r.plan_sha256,r.created_at,p.state AS original_outcome,
            j.state AS successor_state,g.state AS generation_state,
            (g.state IN ('building','ready','active')
             AND j.expected_previous_block_id IS NOT DISTINCT FROM g.last_block_id
             AND COALESCE(j.request_metadata->'after_key','null'::jsonb)=COALESCE(g.through_key,'null'::jsonb)) AS at_current_cursor
            FROM public.nscontact_primary_resolutions r
            JOIN public.nscontact_jobs p ON p.id=r.original_job_id
            JOIN public.nscontact_jobs j ON j.id=r.successor_job_id
            JOIN public.nscontact_generations g ON g.id=r.generation_id
            WHERE r.owner_tg_user_id=%s AND r.peer_tg_user_id=%s ORDER BY r.created_at,r.id''',(o,p))
        recovery=contact_recovery_status(db,o,p)
        managed=set(recovery['managed_job_ids'])
        # Historical outcomes remain visible in jobs/owner_resolutions. Only
        # jobs retaining planning authority determine the actionable next step.
        states=executor.get('current_jobs',executor.get('jobs')) or {}
        if executor['paused']: next_step='resume_contact_when_authorized'
        elif states.get('unknown_outcome'): next_step='reconcile_unknown_outcome_without_repeating_http'
        elif states.get('dispatched') or states.get('leased'): next_step='wait_for_current_attempt'
        elif states.get('completed'): next_step='publish_saved_response_after_current_guards'
        elif any(d['state']=='blocked' for d in executor['secondary_demands']): next_step='inspect_secondary_failure_primary_backlog_may_continue'
        elif states.get('pending'): next_step='wait_for_executor_or_retry_after'
        elif any(r['at_current_cursor'] and str(r['successor_job_id']) not in managed
                 and r['successor_state'] in ('failed','rejected','cancelled')
                 for r in executor['owner_resolutions']): next_step='review_owner_successor_without_new_retry_budget'
        elif any(j['state'] in ('failed','rejected') and j['kind']=='primary'
                 and str(j['id']) not in managed
                 and not j['recovered_by_published_child'] for j in executor['recent_jobs']): next_step='diagnose_known_primary_failure_then_explicit_retry'
        elif generations and generations[0]['state']=='ready': next_step='review_generation_then_activate'
        elif generations and generations[0]['state']=='building': next_step='inspect_readiness_plan_or_wait_for_next_batch'
        elif not executor['active_generation_id']: next_step='inspect_readiness_or_start_explicit_legacy_rebuild'
        else: next_step='automatic_monitoring'
        executor['next_step']=next_step
        attach_contact_recovery(executor,recovery)
        if include_sources:
            policy=one(db,'''SELECT policy,history_enabled FROM public.contacts
                WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',(o,p))
            if not policy or not policy['history_enabled'] or policy['policy']!='draft_only' or executor['paused']:
                executor['characters']={'status':'scope_disabled_or_paused'}
                output.append(executor)
                continue
            through=Engine().latest(db,o,p)
            source=load_messages(db,o,p,through);prefix,fresh=split_fresh(source)
            ctx=build_legacy_context(db,o,p,through,allow_partial=True)
            active=Store(db).active_memory(o,p)
            covered={m['id'] for b in active['blocks'] for m in b['input_manifest']['messages']}
            remaining=sum(m.chars for m in prefix if m.source_id not in covered)
            source_covered=sum(b['source_char_count'] for b in active['blocks'])
            summaries=sum(len(b['summary_text']) for b in active['blocks'])
            executor['characters']={'unit':'Unicode code points in canonical prepared-v1',
                'all_prepared_originals':sum(m.chars for m in source),
                'protected_fresh':sum(m.chars for m in fresh),'unsummarized_old':remaining,
                'all_primary_summaries':summaries,
                'raw_in_reply_context':ctx['raw_char_count'],
                'effective_memory_in_reply_context':ctx['summary_char_count'],
                'context_markup':len(ctx['rendered_text'])-ctx['raw_char_count']-ctx['summary_char_count'],
                'actual_reply_context':len(ctx['rendered_text']),
                'active_secondary_view':ctx['nscontact']['view_id'],
                'context_status':ctx['status'],'context_complete':ctx.get('context_complete'),
                'soft_million_exceeded':len(ctx['rendered_text'])>1_000_000,
                'estimated_final_primary_summaries':round(summaries+remaining*summaries/source_covered)
                    if source_covered else None,
                'estimate_basis':'observed aggregate output/input ratio; topics may differ; secondary views excluded'}
        output.append(executor)
    cfg=load_config();compression=load_compression_config()
    return {'status':'ok','model_calls':0,'config':cfg,
            'compression_config':compression,'compression_config_path':str(COMPRESSION_CONFIG_PATH),
            'compression_policy_sha256':policy_hash(compression),
            'compression_model_profiles':{mode:profile_snapshot(compression,mode) for mode in ('primary','secondary')},
            'reply_model_profile':{'model':cfg['model'],'reasoning':cfg['reasoning'],'provider':cfg['provider']},
            'contacts':output}


def plan(db,owner,peer,*,check_model=False):
    engine=Engine();through=engine.latest(db,owner,peer)
    compression_policy=engine.compression_configuration();cfg=load_config()
    from .readiness import inspect
    ready=inspect(db,owner,peer,through)
    answer={'status':ready['status'],'model_calls':0,'readiness':ready,
            'model_budget_checked':False,'through_message_id':through,'compression_config':compression_policy,
            'compression_config_path':str(COMPRESSION_CONFIG_PATH),
            'compression_policy_sha256':policy_hash(compression_policy),
            'compression_model_profiles':{mode:profile_snapshot(compression_policy,mode) for mode in ('primary','secondary')},
            'reply_model_profile':{'model':cfg['model'],'reasoning':cfg['reasoning'],'provider':cfg['provider']}}
    if ready['status']!='ready': return answer
    source=load_messages(db,owner,peer,through);prefix,fresh=split_fresh(source)
    limits=None
    if check_model:
        adapter=engine.adapter(cfg,mode='primary')
        limits=adapter.fetch_limits(output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
        secondary=engine.adapter(cfg,mode='secondary').fetch_limits(
            output_reserve=cfg['output_reserve_tokens'],safety_margin=cfg['token_safety_margin'])
        # Primary and reply are the same approved Luna/high route. Keep the
        # historical `limits` field for the primary batch preview.
        answer.update(model_budget_checked=True,limits=asdict(limits),
            model_limits={'primary':asdict(limits),'secondary':asdict(secondary),'reply':asdict(limits)})
    batch=choose_batch(prefix,target=compression_policy['batch_chars'],fits=(lambda text:limits.fits(count_input_tokens(PRIMARY,text)[0]))
        if limits else (lambda _:True))
    span=manifest(batch.messages) if batch else None
    if span: span={key:value for key,value in span.items() if key!='messages'}
    answer.update(all_prepared_chars=sum(m.chars for m in source),fresh_chars=sum(m.chars for m in fresh),
        old_chars=sum(m.chars for m in prefix),fresh_boundary=fresh[0].evidence() if fresh else None,
        initial_first_batch=(dict(batch.metadata,target_chars=compression_policy['batch_chars'],manifest=span) if batch else None))
    # This is a from-originals layout preview, not a claim that already covered
    # blocks will be generated again. The worker owns the live cursor.
    answer['plan_scope']='read-only layout preview from original sources'
    return answer


def export_memory(db,owner,peer,path,generation_id=None):
    contact=one(db,'''SELECT policy,history_enabled FROM public.contacts
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s''',(owner,peer))
    if not contact or contact['policy']!='draft_only' or not contact['history_enabled']:
        raise ValueError('contact_not_allowed')
    if generation_id:
        generation=one(db,'''SELECT * FROM public.nscontact_generations
            WHERE id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s''',(generation_id,owner,peer))
    else: generation=Store(db).active_memory(owner,peer)['generation']
    if not generation: raise ValueError('generation_not_found')
    blocks=Store(db).list_blocks(generation['id'])
    lines=['# HermesExt — сохранённые блоки памяти','',
        f"Поколение: `{generation['id']}`. Статус: `{generation['state']}`.",'',
        'Тексты ниже скопированы из PostgreSQL без пересказа. Исходная переписка не экспортируется.','']
    for block in blocks:
        lines.extend([f"## Блок {block['ordinal']} — {len(block['summary_text'])} символов",'',
            block['summary_text'],''])
    if generation['active_view_id']:
        view=one(db,'SELECT * FROM public.nscontact_views WHERE id=%s',(generation['active_view_id'],))
        lines.extend(['## Действующее вторичное представление','',view['summary_text'],''])
    target=Path(path).expanduser()
    fd=os.open(target,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,'w',encoding='utf-8') as stream:
        stream.write('\n'.join(lines));stream.flush();os.fsync(stream.fileno())
    return {'status':'exported','path':str(target.absolute()),'blocks':len(blocks),'model_calls':0}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='command',required=True)
    p=sub.add_parser('status');p.add_argument('--owner',type=int);p.add_argument('--peer',type=int)
    p.add_argument('--include-source-counts',action='store_true')
    for cmd in ('plan','rebuild-start','pause','resume','export-memory'):
        p=sub.add_parser(cmd);p.add_argument('--owner',type=int,required=True);p.add_argument('--peer',type=int,required=True)
        if cmd=='plan':p.add_argument('--check-model',action='store_true')
        if cmd=='export-memory':p.add_argument('--output',required=True);p.add_argument('--generation')
    p=sub.add_parser('rebuild-replace-ready',help='Explicitly replace one unaccepted ready candidate; preserve all old data')
    p.add_argument('--owner',type=int,required=True);p.add_argument('--peer',type=int,required=True)
    p.add_argument('--expected-candidate',required=True);p.add_argument('--request-id',required=True)
    p.add_argument('--reason',required=True)
    for cmd in ('validate','activate'):
        p=sub.add_parser(cmd);p.add_argument('--generation',required=True)
        if cmd=='activate':
            p.add_argument('--accept-reviewed-result',action='store_true',required=True)
            p.add_argument('--review-note',required=True)
    p=sub.add_parser('reconcile-receipt');p.add_argument('--job',required=True)
    p.add_argument('--receipt',required=True);p.add_argument('--evidence',required=True)
    p=sub.add_parser('inspect-job',help='Read attempts and receipt evidence without text, writes or model calls')
    p.add_argument('--job',required=True)
    p=sub.add_parser('retry-secondary');p.add_argument('--job',required=True);p.add_argument('--reason',required=True)
    p=sub.add_parser('retry-primary');p.add_argument('--job',required=True);p.add_argument('--reason',required=True)
    args=parser.parse_args()
    readonly=args.command in ('status','plan','validate','export-memory','inspect-job')
    with connection(readonly=readonly) as db:
        store=Store(db);engine=Engine()
        if args.command=='status':result=status(db,args.owner,args.peer,include_sources=args.include_source_counts)
        elif args.command=='plan':result=plan(db,args.owner,args.peer,check_model=args.check_model)
        elif args.command=='inspect-job':
            with db.transaction():
                db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                result=inspect_job(db,args.job)
        elif args.command=='export-memory':result=export_memory(db,args.owner,args.peer,args.output,args.generation)
        elif args.command in ('pause','resume'):
            with db.transaction():
                db.execute('SELECT * FROM public.nscontact_lock_contact(%s,%s)',(args.owner,args.peer)).fetchone()
                result={'status':'ok','executor':store.set_paused(args.owner,args.peer,args.command=='pause')}
        elif args.command=='rebuild-start':
            generation,wait=engine.generation(db,args.owner,args.peer,rebuild=True)
            result={'status':wait or 'rebuild_scheduled','generation':generation,'model_calls':0}
        elif args.command=='rebuild-replace-ready':
            result=engine.replace_ready_generation(db,args.owner,args.peer,
                expected_candidate=args.expected_candidate,request_id=args.request_id,reason=args.reason)
        elif args.command=='retry-secondary':
            if not args.reason.strip() or len(args.reason)>4000:raise ValueError('retry_reason_required')
            job=store.retry_secondary_failed(args.job,args.reason)
            result={'status':job['state'],'job_id':job['id'],'attempt_count':job['attempt_count'],
                'retry_after':job['retry_after'],'model_calls':0}
        elif args.command=='retry-primary':
            if not args.reason.strip() or len(args.reason)>4000:raise ValueError('retry_reason_required')
            from .recovery import retry_primary
            job=retry_primary(db,args.job,args.reason,engine=engine)
            result={'status':job['state'],'job_id':job['id'],'attempt_count':job['attempt_count'],
                'retry_after':job['retry_after'],'model_calls':0}
        elif args.command in ('validate','activate'):
            if args.command=='activate':
                generation=one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s',(args.generation,))
                if not generation:raise ValueError('generation_not_found')
                report=engine.activate_generation(db,generation['id'],review_note=args.review_note)
                saved=one(db,'SELECT id,reason,state,block_count,validation_report FROM public.nscontact_generations WHERE id=%s',(args.generation,))
            else:
                with db.transaction():
                    db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                    generation=one(db,'SELECT * FROM public.nscontact_generations WHERE id=%s',(args.generation,))
                    if not generation:raise ValueError('generation_not_found')
                    report=engine.validation(db,generation)
                    saved=generation
                report=dict(report,semantic_acceptance='not_evaluated_by_structural_validation')
            result={'status':'activated' if args.command=='activate' else 'validated',
                'generation_id':generation['id'],'report':report,
                'recorded_acceptance':acceptance_evidence(saved),'model_calls':0}
        else:
            if not args.evidence.strip() or len(args.evidence)>4000:raise ValueError('reconciliation_evidence_required')
            job=store.reconcile_completed_receipt(args.job,args.receipt,evidence={'operator_note':args.evidence})
            result={'status':'completed_result_reconciled','job_id':job['id'],'model_calls':0}
    print(json.dumps(_plain(result),ensure_ascii=False,indent=2))


if __name__=='__main__':
    try:main()
    except Exception as exc:
        # Exception messages may contain database/source data. Only known code
        # exceptions are readable; all other failures expose their type.
        known=type(exc).__name__ in ('ValueError','ContextError','ConfigurationError','StoreError','PolicyDenied')
        print(json.dumps({'status':'error','error_type':type(exc).__name__,
            'error_code':str(exc) if known else None},ensure_ascii=False),file=sys.stderr)
        raise SystemExit(1)
