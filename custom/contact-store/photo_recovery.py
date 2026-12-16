"""Addressed recovery of four missing Photo originals, using the existing client.

The broker only queues a reviewed request. Existing acquisition workers perform
read-only Telegram metadata lookups under their ordinary slot/source/maintenance
locks, then hand the exact selected Photo to ordinary acquisition. No model call,
no new Telegram session, no caption change and no synthetic description.
"""
from __future__ import annotations
import asyncio
import hashlib
import json
import uuid
import material_acquisition as acquisition
from material_description_contract import ContractError, canonical
from photo_selection import select_photo, fingerprint as selection_fingerprint

TABLE = 'hermes_ext_photo_recovery_requests'
POLICY = 'reviewed-photo-recovery-v1'
OWNER = __HC_ACCOUNT_A__
PINS = {}


def available(db):
    row = db.execute('SELECT to_regclass(%s)', ('public.' + TABLE,)).fetchone()
    return bool(row and isinstance(row[0], str))


def _digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def _identity(request):
    mid, owner, peer, version = (request.get(k) for k in ('message_id', 'owner', 'peer', 'version'))
    if any(type(v) is not int for v in (mid, owner, peer, version)):
        raise ContractError('photo_recovery_invalid_identity')
    pin = PINS.get(mid)
    if not pin or owner != OWNER or peer != pin[0] or version != 1:
        raise ContractError('photo_recovery_not_reviewed')
    return mid, owner, peer, version


def _source(db, mid, owner, peer, version):
    row = db.execute('''SELECT to_jsonb(a),m.tg_message_id,'''+acquisition.FINGERPRINT+'''
      FROM public.hermes_ext_contact_materials a
      JOIN public.conversation_messages m ON m.id=a.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
      WHERE a.message_id=%s AND a.version=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
        AND m.media_type='photo' AND a.kind='photo' AND c.history_enabled AND c.policy='draft_only'
        AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)
      FOR UPDATE OF m,a''', (mid, version, owner, peer)).fetchone()
    if not row:
        raise ContractError('photo_recovery_source_changed_or_denied')
    return dict(material=row[0], telegram_id=row[1], fingerprint=row[2])


def _authorized_request(db, mid, owner, peer, version):
    row = db.execute('''SELECT to_jsonb(r) FROM public.'''+TABLE+''' r
      JOIN public.conversation_messages m ON m.id=r.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
      WHERE r.message_id=%s AND r.source_version=%s AND r.owner_tg_user_id=%s AND r.peer_tg_user_id=%s
        AND m.owner_tg_user_id=r.owner_tg_user_id AND m.peer_tg_user_id=r.peer_tg_user_id
        AND c.history_enabled AND c.policy='draft_only' FOR UPDATE OF r''',
      (mid, version, owner, peer)).fetchone()
    return row[0] if row else None


def request(db, value):
    """Broker preflight/apply: no network and no unreviewed status reset."""
    from psycopg.types.json import Jsonb
    mid, owner, peer, version = _identity(value)
    apply = value.get('apply', False)
    if type(apply) is not bool:
        raise ContractError('photo_recovery_invalid_apply')
    if not available(db):
        raise ContractError('photo_recovery_schema_missing')
    if not db.execute('SELECT pg_try_advisory_xact_lock_shared(%s)', (acquisition.MAINTENANCE_LOCK,)).fetchone()[0]:
        return dict(status='draining', model_calls=0)
    old = _authorized_request(db, mid, owner, peer, version)
    if old:
        if apply and value.get('expected_repair_sha256') != old['repair_sha256']:
            raise ContractError('photo_recovery_preflight_changed')
        return dict(status='already_requested', request_state=old['state'], message_id=mid,
                    repair_sha256=old['repair_sha256'], target_version=old['target_version'], model_calls=0)
    source = _source(db, mid, owner, peer, version)
    material = source['material']; pin = PINS[mid]
    if (source['telegram_id'], material['source_id'], material['status'], material['error_type'], material['attempts']) != pin[1:]:
        raise ContractError('photo_recovery_saved_failure_changed')
    if (material['original_path'] is not None or material['source_sha256'] is not None
        or material['size_bytes'] is not None or material['text_content'].strip() or material['parts']):
        raise ContractError('photo_recovery_existing_material')
    previous = db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_acquisition_jobs j WHERE message_id=%s AND version=%s FOR UPDATE', (mid, version)).fetchone()
    previous = previous[0] if previous else None
    if previous and previous['state'] == 'running':
        raise ContractError('photo_recovery_acquisition_active')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))", (mid, version)).fetchone()[0]:
        raise ContractError('photo_recovery_visual_unresolved')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_jobs WHERE message_id=%s AND source_version=%s)', (mid, version)).fetchone()[0]:
        raise ContractError('photo_recovery_description_exists')
    candidate = dict(policy=POLICY, message_id=mid, owner=owner, peer=peer, version=version,
                     source=source, original_acquisition=previous)
    digest = _digest(candidate)
    report = dict(message_id=mid, version=version, policy=POLICY, repair_sha256=digest,
                  prior_acquisition_present=previous is not None, prior_material_attempts=material['attempts'],
                  action='inspect_current_photo_then_acquire', model_calls=0)
    if not apply:
        return dict(report, status='eligible')
    if value.get('expected_repair_sha256') != digest:
        raise ContractError('photo_recovery_preflight_changed')
    db.execute('''INSERT INTO public.'''+TABLE+'''(request_id,message_id,source_version,
      owner_tg_user_id,peer_tg_user_id,telegram_message_id,source_fingerprint,
      original_material,original_acquisition,repair_sha256) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
      (uuid.uuid4(), mid, version, owner, peer, source['telegram_id'], source['fingerprint'],
       Jsonb(material), Jsonb(previous) if previous is not None else None, digest))
    return dict(report, status='photo_recovery_queued')


def broker_request(broker, value):
    with broker.connect() as db:
        return request(db, value)


def _same(db, row):
    saved = _authorized_request(db, row['message_id'], row['owner_tg_user_id'], row['peer_tg_user_id'], row['source_version'])
    if not saved or saved['state'] != 'inspecting' or saved['claim_token'] != row['claim_token']:
        raise ContractError('photo_recovery_lease_changed')
    source = _source(db, row['message_id'], row['owner_tg_user_id'], row['peer_tg_user_id'], row['source_version'])
    if (source['material'] != row['original_material'] or source['fingerprint'] != row['source_fingerprint']
        or source['telegram_id'] != row['telegram_message_id']):
        raise ContractError('photo_recovery_source_changed_or_denied')
    _no_unknown(db, row['message_id'], row['source_version'])
    return source


def _no_unknown(db, message_id, version):
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))", (message_id, version)).fetchone()[0]:
        raise ContractError('photo_recovery_visual_unresolved')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_jobs WHERE message_id=%s AND source_version=%s)', (message_id, version)).fetchone()[0]:
        raise ContractError('photo_recovery_description_exists')


def _mark(db, row, state, error=None, *, diagnostic=None, retry_seconds=None, decrement=False):
    from psycopg.types.json import Jsonb
    changed = db.execute('''UPDATE public.'''+TABLE+''' SET state=%s,error_type=%s,
        diagnostic=diagnostic||%s,attempts=attempts-%s,updated_at=now(),
        retry_after=CASE WHEN %s::integer IS NULL THEN NULL ELSE now()+(%s::integer*interval '1 second') END
      WHERE request_id=%s AND claim_token=%s AND state='inspecting' ''',
      (state, error, Jsonb(diagnostic or {}), int(decrement), retry_seconds, retry_seconds,
       row['request_id'], row['claim_token']))
    return changed.rowcount == 1


def _claim(db, owner, slot):
    if not available(db):
        db.commit(); return None
    if type(slot) is not int or not 0 <= slot < 6:
        raise ContractError('download_slot')
    if not db.execute('SELECT pg_try_advisory_lock_shared(%s)', (acquisition.MAINTENANCE_LOCK,)).fetchone()[0]:
        db.commit(); return None
    if not db.execute('SELECT pg_try_advisory_lock(%s)', (acquisition.SLOT_LOCK_BASE+slot,)).fetchone()[0]:
        db.execute('SELECT pg_advisory_unlock_shared(%s)', (acquisition.MAINTENANCE_LOCK,)); db.commit(); return None
    key = None
    try:
        excluded = []
        row = None
        for _ in range(len(PINS)):
            found = db.execute('''SELECT to_jsonb(r) FROM public.'''+TABLE+''' r
              JOIN public.contacts c ON c.owner_tg_user_id=r.owner_tg_user_id AND c.peer_tg_user_id=r.peer_tg_user_id
              WHERE r.owner_tg_user_id=%s AND c.history_enabled AND c.policy='draft_only'
                AND r.state IN ('queued','inspecting') AND (r.retry_after IS NULL OR r.retry_after<=now())
                AND NOT(r.message_id=ANY(%s::bigint[]))
              ORDER BY r.created_at,r.message_id LIMIT 1 FOR UPDATE OF r SKIP LOCKED''', (owner,excluded)).fetchone()
            if not found:break
            candidate = found[0]
            proposed = db.execute("SELECT hashtextextended('hermes_ext:material-acquisition:'||%s::text||':'||%s::text,0)",
                                 (candidate['message_id'], candidate['source_version'])).fetchone()[0]
            if db.execute('SELECT pg_try_advisory_lock(%s)', (proposed,)).fetchone()[0]:
                key,row = proposed,candidate
                break
            excluded.append(candidate['message_id'])
        if row is None:
            db.commit(); acquisition._unlock_gates(db, slot); return None
        if row['attempts'] >= 3:
            db.execute("UPDATE public."+TABLE+" SET state='failed',error_type='photo_metadata_attempts_exhausted',updated_at=now() WHERE request_id=%s", (row['request_id'],))
            db.commit(); acquisition._unlock_gates(db, slot, key); return None
        token = str(uuid.uuid4())
        db.execute("UPDATE public."+TABLE+" SET state='inspecting',claim_token=%s,slot=%s,attempts=attempts+1,retry_after=NULL,updated_at=now() WHERE request_id=%s", (token, slot, row['request_id']))
        row.update(state='inspecting', claim_token=token, slot=slot, attempts=row['attempts']+1)
        try:
            _same(db, row)
        except ContractError as exc:
            _mark(db, row, 'stale', str(exc)); db.commit(); acquisition._unlock_gates(db, slot, key); return None
        db.commit()
        row['source_lock'] = key
        return row
    except BaseException:
        db.rollback(); acquisition._unlock_gates(db, slot, key); raise


async def process(tg, db, owner, *, slot=0, connect=None):
    row = _claim(db, owner, slot)
    if row is None:
        return False
    try:
        await acquisition.wait_telegram(tg)
        # Recheck after waiting; release the transaction before network I/O.
        _same(db, row); db.commit()
        message = await asyncio.wait_for(tg.get_messages(row['peer_tg_user_id'], ids=row['telegram_message_id']), 90)
        _same(db, row)
        if not message or message.id != row['telegram_message_id'] or message.chat_id != row['peer_tg_user_id']:
            _mark(db, row, 'unavailable', 'source_unavailable', diagnostic=dict(metadata_observed=True, telegram_message_available=False))
            db.commit(); return True
        import contact_materials
        actual = contact_materials.identity(message, 'photo')
        if not actual or contact_materials.nonarchival_kind(message):
            _mark(db, row, 'unavailable', 'source_not_photo', diagnostic=dict(metadata_observed=True, telegram_message_available=True, photo_available=False))
            db.commit(); return True
        selection = select_photo(message.photo)
        from psycopg.types.json import Jsonb
        old_source = row['original_material']['source_id']
        changed = bool(old_source and actual != old_source)
        if changed:
            target = contact_materials.register(db, owner, row['peer_tg_user_id'], message.id, actual, '', 'image/jpeg')
            if target != (row['message_id'], row['source_version']+1):
                raise ContractError('photo_recovery_new_version_conflict')
            version = target[1]
        else:
            version = row['source_version']
        db.execute("""UPDATE public.hermes_ext_contact_materials SET source_id=%s,status='pending',error_type='photo_recovery_pending',
          retry_after=NULL,mime_type='image/jpeg',advertised_size_bytes=%s,updated_at=now()
          WHERE message_id=%s AND version=%s AND original_path IS NULL""",
          (actual, selection.expected_bytes, row['message_id'], version))
        diagnostic = dict(metadata_observed=True, telegram_message_available=True, photo_available=True,
                          source_identity_changed=changed, previous_source_known=bool(old_source),
                          selection=selection.evidence, selection_sha256=selection_fingerprint(selection))
        db.execute("UPDATE public."+TABLE+" SET state='acquiring',target_version=%s,selected_source_id=%s,diagnostic=%s,error_type=NULL,updated_at=now() WHERE request_id=%s AND claim_token=%s AND state='inspecting'",
                   (version, actual, Jsonb(diagnostic), row['request_id'], row['claim_token']))
        db.commit()
        return True
    except asyncio.CancelledError:
        db.rollback()
        _mark(db, row, 'queued', 'metadata_interrupted')
        db.commit()
        raise
    except Exception as exc:
        db.rollback()
        from telethon.errors import FloodWaitError
        if isinstance(exc, FloodWaitError):
            acquisition.defer_telegram(tg, exc.seconds)
            _mark(db, row, 'queued', 'FloodWaitError', retry_seconds=exc.seconds+5, decrement=True)
        elif isinstance(exc, ContractError):
            _mark(db, row, 'stale', str(exc))
        elif isinstance(exc, ValueError) and str(exc) == 'photo_size_unavailable':
            _mark(db, row, 'unavailable', 'photo_size_unavailable', diagnostic=dict(metadata_observed=True, photo_available=True))
        else:
            _mark(db, row, 'queued' if row['attempts'] < 3 else 'failed', 'photo_metadata_'+type(exc).__name__, retry_seconds=60 if row['attempts']<3 else None)
        db.commit()
        return True
    finally:
        db.rollback()
        acquisition._unlock_gates(db, row['slot'], row['source_lock'])


def validate_acquisition(db, item, selection=None):
    """Fence addressed requests before any next Telegram operation."""
    if item.kind != 'photo' or not available(db):
        return
    row = db.execute('SELECT state,source_fingerprint,selected_source_id,diagnostic FROM public.'+TABLE+
        ' WHERE message_id=%s AND target_version=%s FOR UPDATE', (item.message_id,item.version)).fetchone()
    if row is None:
        return
    if row[:3] != ('acquiring',item.fingerprint,item.source_id):
        raise ContractError('photo_recovery_acquisition_changed')
    _no_unknown(db,item.message_id,item.version)
    if selection is not None and row[3].get('selection_sha256') != selection_fingerprint(selection):
        raise ContractError('photo_recovery_selection_changed')


def record_acquisition(db, item, diagnostic=None):
    """Called only inside the ordinary acquisition's already fenced transaction."""
    if not available(db):
        return
    from psycopg.types.json import Jsonb
    found = db.execute('''SELECT r.request_id,r.source_fingerprint,a.status,a.original_path,a.source_sha256,a.size_bytes,
        a.error_type,j.state,j.lease_token,j.source_fingerprint,'''+acquisition.FINGERPRINT+''',
        r.selected_source_id,r.diagnostic,a.source_id,m.media_type,
        NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)
      FROM public.'''+TABLE+''' r JOIN public.hermes_ext_contact_materials a
        ON a.message_id=r.message_id AND a.version=r.target_version
      JOIN public.conversation_messages m ON m.id=r.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
      JOIN public.hermes_ext_material_acquisition_jobs j ON j.message_id=a.message_id AND j.version=a.version
      WHERE r.message_id=%s AND r.target_version=%s AND r.state='acquiring'
        AND m.owner_tg_user_id=r.owner_tg_user_id AND m.peer_tg_user_id=r.peer_tg_user_id
        AND c.history_enabled AND c.policy='draft_only' FOR UPDATE OF r''', (item.message_id, item.version)).fetchone()
    if not found:
        return
    (request_id, expected, status, path, sha, size, error, acq_state, token,
     acq_fingerprint, current_fingerprint, selected_id, prior_details, actual_id, kind, latest) = found
    details = dict(diagnostic or {})
    allowed = {'selection', 'selection_sha256', 'expected_bytes', 'actual_bytes', 'download_sha256'}
    if set(details)-allowed:
        raise ContractError('photo_recovery_diagnostic_fields')
    details.update(acquisition_lease_token=str(item.token), acquisition_state=acq_state)
    if (str(token) != str(item.token) or expected != acq_fingerprint or expected != current_fingerprint
        or selected_id != actual_id or kind != 'photo' or not latest):
        state, error = 'stale', 'photo_recovery_source_changed_or_denied'
    elif path is not None:
        if (acq_state != 'done' or not isinstance(sha, str) or size != details.get('actual_bytes')
            or size != details.get('expected_bytes') or sha != details.get('download_sha256')
            or details.get('selection_sha256') != prior_details.get('selection_sha256')):
            raise ContractError('photo_recovery_saved_bytes_not_verified')
        state, error = 'complete', None
    elif status == 'pending':
        state = 'acquiring'
    elif status == 'unavailable':
        state = 'unavailable'
    else:
        state = 'failed'
    db.execute('UPDATE public.'+TABLE+' SET state=%s,error_type=%s,diagnostic=diagnostic||%s,updated_at=now() WHERE request_id=%s',
               (state, error, Jsonb(details), request_id))


def main():
    import argparse
    from material_description_protocol import call
    parser = argparse.ArgumentParser(description='Review one authorized missing-Photo recovery; no model calls.')
    for name in ('owner', 'peer', 'message-id', 'version'):
        parser.add_argument('--'+name, type=int, required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--expected-repair-sha256')
    args = parser.parse_args()
    values = vars(args)
    result = call(dict(values, action='repair_photo_acquisition'))
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get('status') in ('eligible','photo_recovery_queued','already_requested') else 2


if __name__ == '__main__':
    raise SystemExit(main())
