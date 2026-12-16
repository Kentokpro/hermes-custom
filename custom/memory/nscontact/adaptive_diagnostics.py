"""Read-only recovery status; historical unknown outcomes are never hidden."""
from __future__ import annotations

from datetime import datetime, timezone
import re
import uuid

from .adaptive_alerts import ALERT_PREFIX


def _code(value):
    return value if isinstance(value,str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}',value) else None


def schema_installed(db):
    return bool(db.execute("SELECT to_regclass('public.nscontact_recovery_families') IS NOT NULL AS installed").fetchone()['installed'])


def contact_recovery_status(db, owner, peer):
    if not schema_installed(db):
        return {'installed':False,'families':[],'managed_job_ids':[], 'family_count':0}
    families=db.execute('''SELECT f.id,f.anchor_job_id,f.kind,f.state,f.used_slots,
        f.policy->>'max_attempts' AS attempt_limit,f.next_due_at,f.last_error_type,
        f.winner_receipt_id,f.winner_slot_id,f.result_block_id,f.result_view_id,
        f.created_at,f.updated_at,f.finished_at,
        g.state AS generation_state,
        (g.state IN ('building','ready','active') AND
            CASE WHEN f.kind='primary' THEN
              j.expected_previous_block_id IS NOT DISTINCT FROM g.last_block_id
              AND COALESCE(j.request_metadata->'after_key','null'::jsonb)=COALESCE(g.through_key,'null'::jsonb)
            ELSE g.active_view_id::text IS NOT DISTINCT FROM (j.input_manifest->>'input_view_id') END
        ) AS at_current_cursor,
        (SELECT count(*) FROM public.nscontact_recovery_slots s WHERE s.family_id=f.id
          AND s.state IN ('leased','dispatched')) AS outstanding_slots,
        (SELECT count(*) FROM public.nscontact_recovery_candidates c WHERE c.family_id=f.id
          AND c.status='pending') AS pending_candidates,
        a.state AS notification_state,a.telegram_message_id
        FROM public.nscontact_recovery_families f
        JOIN public.nscontact_jobs j ON j.id=f.anchor_job_id
        JOIN public.nscontact_generations g ON g.id=f.generation_id
        LEFT JOIN public.system_alerts a ON a.alert_key=%s||f.id::text
        WHERE f.owner_tg_user_id=%s AND f.peer_tg_user_id=%s
        ORDER BY CASE WHEN f.state='published' THEN 1 ELSE 0 END,f.created_at DESC,f.id''',
        (ALERT_PREFIX,owner,peer)).fetchall()
    members=db.execute('''SELECT m.job_id,m.family_id,f.state AS recovery_state
        FROM public.nscontact_recovery_members m
        JOIN public.nscontact_recovery_families f ON f.id=m.family_id
        WHERE f.owner_tg_user_id=%s AND f.peer_tg_user_id=%s''',(owner,peer)).fetchall()
    counts={}
    for family in families:
        counts[family['state']]=counts.get(family['state'],0)+1
    actionable=[dict(f) for f in families if f['state']!='published']
    recent=[dict(f) for f in families if f['state']=='published'][:5]
    for f in actionable+recent:
        f['last_error_type']=_code(f['last_error_type'])
        f['attempt_limit']=int(f['attempt_limit'])
        f['attempts_remaining']=max(0,f['attempt_limit']-f['used_slots'])
    checkpoints=db.execute("""SELECT l.family_id,l.phase,l.work_id,l.state,l.attempt,l.started_at,l.deadline,
        l.next_due_at,l.last_stage,l.last_diagnostics,l.alert_queued
        FROM public.nscontact_pg_recovery l JOIN public.nscontact_recovery_families f ON f.id=l.family_id
        WHERE f.owner_tg_user_id=%s AND f.peer_tg_user_id=%s AND f.state<>'published'
        AND l.state IN ('waiting','running','stopped') ORDER BY l.phase""",(owner,peer)).fetchall()
    by_family={str(f['id']):f for f in actionable}
    for row in checkpoints:
        by_family[str(row['family_id'])].setdefault('local_postgres_recovery',[]).append(dict(row))
    return {'installed':True,'families':actionable+recent,'family_count':len(families),
            'family_counts':counts,'managed_job_ids':[str(m['job_id']) for m in members],
            'members':[{k:str(v) if k in ('job_id','family_id') else v for k,v in m.items()} for m in members],
            'active_families':actionable,'recent_history_limit':5,
            'schedule_minutes':[2,5,8,11,14,60,240],
            'model_calls':0,'source_text_exported':False}


def recovery_next_step(recovery, *, now=None):
    instant=datetime.now(timezone.utc) if now is None else now
    current=recovery.get('active_families') or []
    for f in current:
        for phase in f.get('local_postgres_recovery',[]):
            if phase['state']=='stopped':
                return 'review_postgres_lock_stop_with_saved_diagnostics'
            if phase['state']=='waiting' and phase['next_due_at']>instant:
                return 'wait_until_saved_local_postgres_retry'
    if any(f['pending_candidates'] or f['state']=='candidate' for f in current):
        return 'publish_first_valid_saved_recovery_response'
    if any(f['state']=='blocked' for f in current):return 'review_blocked_recovery_without_resetting_attempts'
    if any(f['state']=='exhausted' for f in current):return 'review_exhausted_recovery_and_general_notification'
    if any(not f['at_current_cursor'] for f in current):return 'review_recovery_generation_or_cursor_changed'
    if any(f['outstanding_slots'] for f in current):return 'wait_for_recovery_attempt_or_first_valid_response'
    active=[f for f in current if f['state']=='active']
    if any(f['next_due_at'] is None or f['next_due_at']<=instant for f in active):
        return 'resume_due_recovery_with_current_source_and_permission_checks'
    if active:return 'wait_until_saved_recovery_due_time'
    return None


def attach_contact_recovery(executor,recovery):
    members={m['job_id']:m for m in recovery.get('members',[])}
    for job in executor.get('recent_jobs',[]):
        member=members.get(str(job['id']))
        if member:
            job['recovery_family_id']=member['family_id'];job['recovery_state']=member['recovery_state']
            job['historical_job_state_retained']=True
    for resolution in executor.get('owner_resolutions',[]):
        member=members.get(str(resolution['successor_job_id']))
        if member:
            resolution['recovery_family_id']=member['family_id'];resolution['recovery_state']=member['recovery_state']
    next_step=recovery_next_step(recovery)
    if next_step and not executor.get('paused'):
        executor['next_step']=next_step
    executor['compression_recovery']={k:v for k,v in recovery.items()
                                      if k not in ('members','managed_job_ids','active_families')}
    return executor


def attach_job_recovery(db,report):
    if not schema_installed(db):return report
    identity=str(uuid.UUID(str(report['job']['id'])))
    member=db.execute('''SELECT family_id FROM public.nscontact_recovery_members WHERE job_id=%s''',
                      (identity,)).fetchone()
    if not member:return report
    owner,peer=report['job']['owner_tg_user_id'],report['job']['peer_tg_user_id']
    status=contact_recovery_status(db,owner,peer)
    family=next((f for f in status['families'] if str(f['id'])==str(member['family_id'])),None)
    if family is None:
        # A historical family may be outside the short status history. This
        # explicit job inspection still returns its bounded metadata record.
        family=dict(db.execute('''SELECT id,kind,state,used_slots,next_due_at,last_error_type,
            winner_receipt_id,winner_slot_id,result_block_id,result_view_id,finished_at
            FROM public.nscontact_recovery_families WHERE id=%s''',(member['family_id'],)).fetchone())
        family['last_error_type']=_code(family['last_error_type'])
    report['compression_recovery']=family
    report['historical_job_state_retained']=True
    report['automatic_retry_authorized']=family['state']=='active'
    report['automatic_retry_scope']='compression_family_policy_only_current_guards_still_required'
    report['completed_receipts_for_explicit_reconciliation']=[]
    for receipt in report['receipts']:
        receipt['eligible_for_explicit_reconciliation']=False
    if not report.get('receipt_integrity_errors'):
        report['next_step']=('recovery_result_published_historical_job_preserved' if family['state']=='published'
                             else 'follow_recovery_family_without_legacy_reconcile_or_attempt_reset')
    return report
