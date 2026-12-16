"""Owner-only bounded authorization of explicitly named historical families.

Preview/verification return metadata hashes. Apply writes authorization rows
only: it creates no execution family, attempt, request or notification.
"""
from __future__ import annotations

import uuid

from .adaptive_policy import validate_recovery_policy, recovery_policy_hash
from .core import canonical_json, digest
from .store import Store, StoreError, _json


OPERATION = 'enable_adaptive_compression_recovery'


def _ids(anchor_job_id, historical_job_ids):
    try:
        anchor = str(uuid.UUID(str(anchor_job_id)))
        ids = sorted(str(uuid.UUID(str(value))) for value in historical_job_ids)
    except (ValueError, TypeError, AttributeError):
        raise StoreError('recovery_authorization_identity_invalid') from None
    if not ids or len(ids) != len(set(ids)) or anchor not in ids:
        raise StoreError('recovery_authorization_members_invalid')
    return anchor, ids


def preview_authorization(db, anchor_job_id, historical_job_ids):
    """Read exact row hashes without changing policy, data, leases or jobs."""
    anchor, ids = _ids(anchor_job_id, historical_job_ids)
    store = Store(db)
    # PostgreSQL JSON timestamps are normalized to UTC in each expression, so
    # a caller's session timezone cannot silently alter a plan's row hashes.
    with db.transaction():
        db.execute("SET LOCAL TIME ZONE 'UTC'")
        jobs = store._rows("""SELECT id,encode(sha256(convert_to(to_jsonb(j)::text,'UTF8')),'hex') AS sha256
            FROM public.nscontact_jobs j WHERE id=ANY(%s::uuid[]) ORDER BY id""", (ids,))
        attempts = store._rows("""SELECT id,job_id,encode(sha256(convert_to(to_jsonb(a)::text,'UTF8')),'hex') AS sha256
            FROM public.nscontact_attempts a WHERE job_id=ANY(%s::uuid[]) ORDER BY job_id,ordinal,id""", (ids,))
        receipts = store._rows("""SELECT r.id,r.attempt_id,
            encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex') AS sha256
            FROM public.nscontact_attempt_receipts r JOIN public.nscontact_attempts a ON a.id=r.attempt_id
            WHERE a.job_id=ANY(%s::uuid[]) ORDER BY r.attempt_id,r.received_at,r.id""", (ids,))
    if [row['id'] for row in jobs] != ids:
        raise StoreError('recovery_authorization_job_missing')
    return dict(anchor_job_id=anchor, historical_job_ids=ids, jobs=jobs, attempts=attempts, receipts=receipts)


def _plan(plan, expected_plan_sha256):
    expected = {'version','operation','policy','policy_sha256',
                'possible_duplicate_provider_compute_acknowledged','jobs'}
    if (not isinstance(plan,dict) or set(plan)!=expected or type(plan.get('version')) is not int
            or plan['version']!=1 or plan['operation']!=OPERATION
            or plan['possible_duplicate_provider_compute_acknowledged'] is not True):
        raise StoreError('recovery_authorization_plan_invalid')
    policy=validate_recovery_policy(plan['policy'])
    if plan['policy_sha256']!=recovery_policy_hash(policy):
        raise StoreError('recovery_authorization_policy_mismatch')
    if digest(canonical_json(plan))!=expected_plan_sha256:
        raise StoreError('recovery_authorization_plan_hash_mismatch')
    if not isinstance(plan['jobs'],list) or not plan['jobs']:
        raise StoreError('recovery_authorization_plan_empty')
    seen=set()
    for entry in plan['jobs']:
        if not isinstance(entry,dict) or set(entry)!={'anchor_job_id','historical_job_ids','jobs','attempts','receipts'}:
            raise StoreError('recovery_authorization_entry_invalid')
        anchor,ids=_ids(entry['anchor_job_id'],entry['historical_job_ids'])
        if anchor in seen or entry['historical_job_ids']!=ids:
            raise StoreError('recovery_authorization_entry_duplicate')
        seen.add(anchor)
    return policy


def _registration(existing, plan, entry, plan_sha256):
    if (existing['policy']!=plan['policy'] or existing['policy_sha256']!=plan['policy_sha256']
            or existing['historical_job_ids']!=entry['historical_job_ids']
            or existing['plan_sha256']!=plan_sha256
            or existing['approval'].get('entry')!=entry):
        raise StoreError('recovery_authorization_existing_conflict')
    return dict(authorization_id=existing['id'],anchor_job_id=entry['anchor_job_id'],
                plan_sha256=plan_sha256,status='retained')


def verify_authorizations(db, plan, expected_plan_sha256):
    """Read-only, replay-safe verification after an uncertain install COMMIT."""
    _plan(plan,expected_plan_sha256)
    store=Store(db);registrations=[]
    for entry in plan['jobs']:
        existing=store._one('SELECT * FROM public.nscontact_recovery_authorizations WHERE anchor_job_id=%s',
                            (entry['anchor_job_id'],))
        if not existing:
            return dict(status='not_registered',created=0,retained=len(registrations),registrations=registrations)
        registrations.append(_registration(existing,plan,entry,expected_plan_sha256))
    return dict(status='registered',created=0,retained=len(registrations),registrations=registrations)


def preflight_authorizations(db, plan, expected_plan_sha256):
    """Read-only check before staging/stopping; works before schema005 exists.

    A retained identical registration is not invalidated by later append-only
    receipts. Missing registrations require the exact frozen history snapshot.
    Apply still locks and rechecks inside its atomic owner transaction.
    """
    _plan(plan,expected_plan_sha256)
    store=Store(db);registered=pending=0
    installed=store._one("SELECT to_regclass('public.nscontact_recovery_authorizations') IS NOT NULL AS installed")['installed']
    for entry in plan['jobs']:
        existing=store._one('SELECT * FROM public.nscontact_recovery_authorizations WHERE anchor_job_id=%s',
                            (entry['anchor_job_id'],)) if installed else None
        if existing:
            _registration(existing,plan,entry,expected_plan_sha256);registered+=1
        else:
            if preview_authorization(db,entry['anchor_job_id'],entry['historical_job_ids'])!=entry:
                raise StoreError('recovery_authorization_snapshot_changed')
            pending+=1
    return dict(status='ready',registered=registered,pending=pending)


def apply_authorizations(db, plan, expected_plan_sha256):
    """Idempotently register owner approval inside a caller-safe transaction.

    Accepts postgres or the schema owner role. This is deliberately unavailable
    to hermes; the app may only consume registrations after normal source gates.
    Works either standalone or nested inside the installer's DDL transaction.
    """
    policy=_plan(plan,expected_plan_sha256)
    store=Store(db)
    role=store._one('SELECT current_user AS name')['name']
    if role not in ('postgres','hermes_ext_app'):
        raise StoreError('recovery_authorization_owner_role_required')
    created=0;registrations=[]
    with db.transaction():
        # All requested jobs use one stable lock order. The existing receipt
        # trigger takes the same job lock, fencing a concurrent late receipt.
        all_ids=sorted({j for entry in plan['jobs'] for j in entry['historical_job_ids']})
        store._rows('SELECT id FROM public.nscontact_jobs WHERE id=ANY(%s::uuid[]) ORDER BY id FOR UPDATE', (all_ids,))
        for entry in plan['jobs']:
            anchor=entry['anchor_job_id'];ids=entry['historical_job_ids']
            existing=store._one('SELECT * FROM public.nscontact_recovery_authorizations WHERE anchor_job_id=%s', (anchor,))
            if existing:
                registrations.append(_registration(existing,plan,entry,expected_plan_sha256));continue
            if preview_authorization(db,anchor,ids)!=entry:
                raise StoreError('recovery_authorization_snapshot_changed')
            jobs=store._rows('SELECT * FROM public.nscontact_jobs WHERE id=ANY(%s::uuid[]) ORDER BY id',(ids,))
            target=next(j for j in jobs if j['id']==anchor)
            scope=lambda j:(j['owner_tg_user_id'],j['peer_tg_user_id'],j['generation_id'],j['kind'])
            if (target['kind'] not in ('primary','secondary') or target['state']!='unknown_outcome'
                    or target.get('superseded_by_job_id') is not None
                    or any(scope(j)!=scope(target) or j['state']!='unknown_outcome' for j in jobs)):
                raise StoreError('recovery_authorization_unknown_compression_required')
            for job in jobs:
                if job['id']==anchor:continue
                if (job['kind']!='primary' or job.get('superseded_by_job_id')!=anchor
                    or not store._one('SELECT id FROM public.nscontact_primary_resolutions '
                        'WHERE original_job_id=%s AND successor_job_id=%s',(job['id'],anchor))):
                    raise StoreError('recovery_authorization_legacy_link_missing')
            if store._one('SELECT job_id FROM public.nscontact_recovery_members WHERE job_id=ANY(%s::uuid[]) LIMIT 1',(ids,)):
                raise StoreError('recovery_authorization_already_managed_without_approval')
            attempts=store._rows('SELECT id,state FROM public.nscontact_attempts WHERE job_id=ANY(%s::uuid[])',(ids,))
            if not attempts or len(attempts)>policy['max_attempts'] or any(a['state'] in ('prepared','dispatched') for a in attempts):
                raise StoreError('recovery_authorization_attempts_invalid')
            identity=str(uuid.uuid5(uuid.NAMESPACE_URL,'urn:hermes_ext:recovery-approval:v1:'+anchor+':'+plan['policy_sha256']))
            approval=dict(possible_duplicate_provider_compute_acknowledged=True,entry=entry,
                          operation=OPERATION,policy_sha256=plan['policy_sha256'])
            store._rows('''INSERT INTO public.nscontact_recovery_authorizations
                (id,anchor_job_id,policy,policy_sha256,historical_job_ids,plan_sha256,approval)
                VALUES(%s,%s,%s,%s,%s,%s,%s)''',
                (identity,anchor,_json(policy),plan['policy_sha256'],_json(ids),expected_plan_sha256,_json(approval)))
            registrations.append(dict(authorization_id=identity,anchor_job_id=anchor,
                plan_sha256=expected_plan_sha256,status='created'));created+=1
    return dict(status='registered',created=created,retained=len(registrations)-created,registrations=registrations)
