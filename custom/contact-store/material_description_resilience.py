"""Durable route-local backoff/circuit, not an authorization to replay unknowns.

Caller holds the existing description scheduler row lock before mutations.
Control and immutable attempt identities commit with the part outcome/ACK.
Only a current-generation successful probe can reopen a failed route.
"""
from __future__ import annotations
import math
import random
from material_description_contract import ContractError

BASE_DELAY=30.0
MAX_QUICK_DELAY=300.0
QUICK_FAILURES=3
LONG_COOLDOWN=900.0
RAMP_SUCCESSES=3
TABLES=('hermes_ext_description_recovery_control','hermes_ext_description_recovery_attempts',
        'hermes_ext_description_recovery_monitor')


def retry_delay(failures, minimum, *, random_fraction=None):
    """Never shorten a provider minimum; jitter is additive and bounded."""
    if type(minimum) not in (int,float) or not math.isfinite(minimum) or minimum<1:
        raise ContractError('invalid_provider_retry_after')
    fraction=random.random() if random_fraction is None else random_fraction
    if not 0<=fraction<=1:raise ValueError('invalid_jitter')
    base=LONG_COOLDOWN if failures>=QUICK_FAILURES else min(MAX_QUICK_DELAY,BASE_DELAY*(2**min(failures-1,8)))
    return max(float(minimum),base)+base*.2*fraction


def status(db,*,lock=False):
    row=db.execute('''SELECT mode,failures,effective_limit,successes,probe_token,
      next_probe_at,generation,EXTRACT(EPOCH FROM (next_probe_at-now()))
      FROM public.hermes_ext_description_recovery_control WHERE singleton'''+(' FOR UPDATE' if lock else '')).fetchone()
    if row is None:raise ContractError('description_resilience_control_missing')
    mode,failures,limit,successes,probe,next_at,generation,seconds=row
    return dict(mode=mode,failures=failures,effective_limit=limit,successes=successes,
        probe_token=str(probe) if probe else None,next_probe_at=str(next_at) if next_at else None,
        generation=generation,retry_after=max(0,float(seconds or 0)))


def inflight(db):
    # All current actual dispatched parts, including calls that predate an
    # upgrade. Unknowns remain counted by the independent global slot cap.
    # A slot hidden by source revocation, or with a damaged part link, is also
    # conservatively active. RLS must not turn an invisible call into capacity.
    return db.execute("SELECT count(*) FROM public.hermes_ext_material_description_slots s LEFT JOIN public.hermes_ext_material_description_parts p ON p.claim_token=s.claim_token WHERE s.claim_token IS NOT NULL AND p.state IS DISTINCT FROM 'unknown'").fetchone()[0]


def allowance(db):
    state=status(db)
    if state['mode']=='reconciliation_required':
        return dict(status='probe_reconciliation_required',capacity=0,**state)
    if state['mode']=='half_open':return dict(status='probe_inflight',capacity=0,**state)
    if state['mode']=='open':
        return dict(status='circuit_open' if state['retry_after']>0 else 'probe_ready',
                    capacity=0 if state['retry_after']>0 or inflight(db)>0 else 1,**state)
    return dict(status='available',capacity=max(0,state['effective_limit']-inflight(db)),**state)


def dispatch(db,token,row):
    state=status(db,lock=True)
    gate=allowance(db)
    if gate['capacity']<=0:
        return dict(status='provider_backoff',retry_after=max(1,gate['retry_after']),resilience=gate)
    probe=state['mode']=='open'
    if probe:
        db.execute("UPDATE public.hermes_ext_description_recovery_control SET mode='half_open',probe_token=%s,updated_at=now() WHERE singleton",(token,))
    db.execute('''INSERT INTO public.hermes_ext_description_recovery_attempts
      (claim_token,message_id,source_version,generation,was_probe) VALUES(%s,%s,%s,%s,%s)''',
      (token,row['message_id'],row['version'],state['generation'],probe))
    return dict(status='permitted',probe=probe,generation=state['generation'])


def finish(db,token,outcome,minimum=None):
    state=status(db,lock=True)
    record=db.execute('''SELECT generation,was_probe,outcome,retry_delay FROM
      public.hermes_ext_description_recovery_attempts WHERE claim_token=%s FOR UPDATE''',(token,)).fetchone()
    # Existing unknown attempts have no new claim record. Their explicit
    # terminal reconciliation remains possible; never infer a new submission.
    if record is None:return minimum
    generation,probe,previous,saved_delay=record
    if previous not in ('dispatched','unknown'):
        if previous!=outcome:raise ContractError('recovery_attempt_outcome_conflict')
        return saved_delay
    if previous=='unknown' and outcome=='unknown':return None
    current=generation==state['generation']
    active_probe=probe and state['probe_token']==str(token)
    delay=None
    if outcome in ('rate_limited','provider_overloaded'):
        # Any real refusal must delay dispatch, even from an older generation.
        # Only current-epoch feedback advances the failure streak.
        failures=state['failures']+int(current)
        delay=retry_delay(max(1,failures),minimum)
        if state['mode'] in ('half_open','reconciliation_required') and not active_probe:
            # A late sibling refusal cannot erase an unknown probe identity.
            db.execute("UPDATE public.hermes_ext_description_recovery_control SET next_probe_at=GREATEST(next_probe_at,now()+(%s*interval '1 second')),updated_at=now() WHERE singleton",(delay,))
        else:
            db.execute('''UPDATE public.hermes_ext_description_recovery_control SET
              mode='open',failures=%s,effective_limit=GREATEST(1,effective_limit/2),
              successes=0,probe_token=NULL,generation=generation+1,
              next_probe_at=GREATEST(next_probe_at,now()+(%s*interval '1 second')),updated_at=now()
              WHERE singleton''',(failures,delay))
    elif outcome=='unknown':
        if active_probe:
            db.execute("UPDATE public.hermes_ext_description_recovery_control SET mode='reconciliation_required',updated_at=now() WHERE singleton")
    elif outcome=='result' and current:
        if active_probe:
            db.execute("UPDATE public.hermes_ext_description_recovery_control SET mode='closed',probe_token=NULL,next_probe_at=NULL,effective_limit=1,successes=0,failures=0,updated_at=now() WHERE singleton")
        elif state['mode']=='closed':
            successes=state['successes']+1
            db.execute('''UPDATE public.hermes_ext_description_recovery_control SET successes=%s,
              effective_limit=%s,updated_at=now() WHERE singleton''',
              (0 if successes>=RAMP_SUCCESSES else successes,
               min(20,state['effective_limit']*2) if successes>=RAMP_SUCCESSES else state['effective_limit']))
    elif active_probe:
        # Known failed/invalid/auth or unsubmitted probe cannot stay half-open.
        # Another material may be tried after cooldown; authorization blocking
        # itself remains enforced by the existing scheduler.
        db.execute("UPDATE public.hermes_ext_description_recovery_control SET mode='open',probe_token=NULL,next_probe_at=now()+(%s*interval '1 second'),updated_at=now() WHERE singleton",(BASE_DELAY,))
    db.execute('''UPDATE public.hermes_ext_description_recovery_attempts SET outcome=%s,
      retry_delay=%s,finished_at=CASE WHEN %s='unknown' THEN NULL ELSE now() END WHERE claim_token=%s''',
      (outcome,delay,outcome,token))
    return delay if delay is not None else minimum
