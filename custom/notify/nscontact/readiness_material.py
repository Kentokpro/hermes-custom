# Adapted from the installed material_description_readiness.py (baseline hash in manifest).
# Only the optional chronological lower boundary and scoped revision comparison differ.
"""Read-only proof that a fixed dialog has published descriptions and originals.

Both memory-worker gates use this code. No model, dispatch, policy change or
compaction scheduling occurs here. A source change invalidates the observation.
"""
from collections.abc import Mapping

from material_description_contract import MODEL, REASONING, PIPELINE, ContractError
from material_description_overview import accepted_sql as accepted_overview_sql

_BROKER_DEFAULT = object()
COLUMNS = ('message_id', 'version', 'source_sha256', 'status', 'method',
           'method_version', 'original_path', 'size_bytes', 'job_state',
           'model', 'reasoning', 'pipeline', 'source_version', 'exclusion_verified','retained_exclusion_verified',
           'overview_accepted')
ENCRYPTED_EXCLUSION_SQL = """(a.status='unavailable' AND a.method='policy:encrypted-excluded'
 AND a.method_version='encrypted-exclusion-v1' AND a.original_path IS NULL
 AND a.source_sha256 IS NULL AND a.text_content='' AND a.parts='[]'::jsonb
 AND NOT EXISTS(SELECT FROM public.hermes_ext_material_description_jobs d
 JOIN public.hermes_ext_contact_materials original ON original.message_id=d.message_id AND original.version=d.source_version
 WHERE original.message_id=m.id AND original.source_id=a.source_id)
 AND EXISTS(SELECT FROM public.hermes_ext_material_exclusions e
 WHERE e.message_id=m.id AND e.source_id=a.source_id AND e.reason='encrypted'
 AND e.state IN ('file_purged','shared_retained')))"""
BINARY_EXCLUSION_SQL = "(public.hermes_ext_material_binary_excluded(m.id,a.version,a.source_sha256) OR public.hermes_ext_material_element_excluded(m.id,a.version,a.source_sha256))"
NESTED_STT_EXCLUSION_SQL = "public.hermes_ext_nested_stt_excluded(m.id,a.version,a.source_sha256)"
RETAINED_EXCLUSION_SQL = f"(CASE WHEN a.original_path IS NOT NULL AND a.source_sha256 IS NOT NULL AND a.status IN ('pending','unavailable') THEN ({BINARY_EXCLUSION_SQL} OR {NESTED_STT_EXCLUSION_SQL}) ELSE false END)"
PHOTO_WAIVER_SQL = "(FALSE)"  # No record-specific waivers in a new installation.
HISTORICAL_WAIVER_SQL = "(CASE WHEN FALSE /* legacy recipient-specific exemption disabled */ AND m.media_type IN ('photo','document') THEN public.hermes_ext_compaction_historical_waived(m.id,'material') ELSE false END)"
EXCLUSION_SQL = f"({ENCRYPTED_EXCLUSION_SQL} OR {RETAINED_EXCLUSION_SQL} OR {PHOTO_WAIVER_SQL} OR {HISTORICAL_WAIVER_SQL})"
SOURCE_SQL = f'''SELECT m.id AS message_id,a.version,a.source_sha256,a.status,
       a.method,a.method_version,a.original_path,a.size_bytes,
       j.state AS job_state,j.model,j.reasoning,j.pipeline,j.source_version,
       {EXCLUSION_SQL} AS exclusion_verified,{RETAINED_EXCLUSION_SQL} AS retained_exclusion_verified,
       {accepted_overview_sql("a")} AS overview_accepted
       FROM public.conversation_messages m
       JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
       LEFT JOIN LATERAL(SELECT a.* FROM public.hermes_ext_contact_materials a
          WHERE a.message_id=m.id AND a.kind=m.media_type ORDER BY a.version DESC LIMIT 1)a ON true
       LEFT JOIN public.hermes_ext_material_description_jobs j
          ON j.message_id=m.id AND j.output_version=a.version AND j.source_sha256=a.source_sha256
       WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND m.tg_message_id<=%s
         AND c.history_enabled AND c.policy='draft_only' AND m.media_type IN ('photo','document')
         AND (%s::timestamptz IS NULL OR (m.sent_at,m.tg_message_id)>(%s::timestamptz,%s))
       ORDER BY m.tg_message_id,m.id'''


def values(row, columns):
    if isinstance(row,Mapping):
        return tuple(row.get(key,row.get('binary_exclusion_verified',False)) if key=='retained_exclusion_verified'
                     else row.get(key,False) if key=='overview_accepted' else row[key] for key in columns)
    value=tuple(row)
    # Historical tuple/dict callers have no accepted-overview field; they must
    # retain ordinary completeness semantics and cannot gain an exception.
    if columns==COLUMNS and len(value) in (len(COLUMNS)-2,len(COLUMNS)-1):
        return value+(False,)*(len(COLUMNS)-len(value))
    return value


def _permission_revision(db, owner, peer):
    row = db.execute('''SELECT c.history_enabled,c.policy,v.revision
        FROM public.contacts c LEFT JOIN public.dialog_source_versions v
        USING(owner_tg_user_id,peer_tg_user_id)
        WHERE c.owner_tg_user_id=%s AND c.peer_tg_user_id=%s''', (owner, peer)).fetchone()
    return values(row, ('history_enabled', 'policy', 'revision'))[:2] if row else None


def _rows(db, owner, peer, through, after=None):
    stamp, mid = (after['sent_at'], after['telegram_id']) if after else (None, 0)
    return [values(row, COLUMNS) for row in db.execute(SOURCE_SQL, (owner, peer, through, stamp, stamp, mid)).fetchall()]


def verify_current_original(item):
    # The broker rechecks current permissions/version/hash around actual file
    # verification. Its cache is tied to inode/size/mtime/ctime, not a blind flag.
    from material_description_protocol import call
    return call(dict(item, action='verify_original'))


def inspect(db, owner, peer, through, *, after=None, verify_original=_BROKER_DEFAULT):
    if any(type(x) is not int for x in (owner, peer, through)) or owner <= 0 or peer == 0 or through < 0:
        raise ContractError('invalid_readiness_scope')
    if verify_original is _BROKER_DEFAULT:
        verify_original = verify_current_original
    before = _permission_revision(db, owner, peer)
    counts = dict(materials=0, materials_excluded=0, descriptions_ready=0, descriptions_missing=0,
                  originals_registered=0, originals_verified=0, originals_unverified=0,excluded_originals_required=0,
                  descriptions_overview_ready=0)
    if before is None or not before[0] or before[1] != 'draft_only':
        return dict(status='disabled', counts=counts, blockers={'description_scope_disabled': 1},
                    through_message_id=through)
    rows = _rows(db, owner, peer, through, after)
    counts['materials'] = len(rows)
    ready_items = []
    for row in rows:
        mid, version, digest, status, method, method_version, path, size, state, model, reasoning, pipeline, source_version, excluded, retained_excluded, overview_accepted = row
        if excluded is True:
            counts['materials_excluded'] += 1
            if retained_excluded is True:
                counts['excluded_originals_required'] += 1
                registered=bool(path) and type(size) is int and size>0 and isinstance(digest,str) and len(digest)==64
                counts['originals_registered'] += int(registered)
                if registered:
                    ready_items.append(dict(owner=owner,peer=peer,message_id=mid,version=version,source_sha256=digest))
            continue
        ready = (status == 'complete' and method == 'ai:attachment-description' and method_version == PIPELINE
                 and state == 'complete' and model == MODEL and reasoning == REASONING and pipeline == PIPELINE
                 and type(source_version) is int and source_version < version)
        # This boolean is computed by the trusted exact-source ledger predicate,
        # not from a model response or mutable material.parts metadata. Accepted
        # overviews close the agreed description scope without claiming that
        # every source fragment was semantically read. Originals are still proved.
        if overview_accepted is True:
            ready = True
            counts['descriptions_overview_ready'] += 1
        registered = bool(path) and type(size) is int and size > 0 and isinstance(digest, str) and len(digest) == 64
        counts['descriptions_ready' if ready else 'descriptions_missing'] += 1
        counts['originals_registered'] += int(registered)
        if ready and registered:
            ready_items.append(dict(owner=owner, peer=peer, message_id=mid, version=version, source_sha256=digest))
    # During a large unfinished import, don't reread thousands of originals on
    # every wake-up. Once descriptions are complete every required file is proved.
    if not counts['descriptions_missing'] and verify_original is not None:
        for item in ready_items:
            try:
                proof = verify_original(item)
                valid = (isinstance(proof, dict) and proof.get('status') == 'ok'
                         and proof.get('original_verified') is True
                         and proof.get('version') == item['version']
                         and proof.get('source_sha256') == item['source_sha256'])
            except Exception:
                # An unavailable/corrupt/changed original remains a blocker.
                # Never surface private paths or provider/transport exceptions.
                valid = False
            counts['originals_verified'] += int(valid)
    counts['originals_unverified'] = len(rows) - counts['materials_excluded'] + counts['excluded_originals_required'] - counts['originals_verified']
    blockers = {key: counts[key] for key in ('descriptions_missing', 'originals_unverified') if counts[key]}
    from .readiness_nested import inspect as nested_inspect
    nested=nested_inspect(db,owner,peer,through,after=after)
    counts.update(nested['counts']);blockers.update(nested['blockers'])
    permission_after = _permission_revision(db, owner, peer)
    if permission_after != before or _rows(db, owner, peer, through, after) != rows:
        blockers['description_source_changed'] = 1
    status = 'ready' if not blockers else 'waiting_descriptions'
    if permission_after is None or not permission_after[0] or permission_after[1] != 'draft_only':
        status = 'disabled'
    return dict(status=status, counts=counts, blockers=blockers, through_message_id=through)


def combine(base, description_state):
    result = dict(base)
    result['counts'] = dict(base.get('counts', {}), **description_state['counts'])
    result['blockers'] = dict(base.get('blockers', {}), **description_state['blockers'])
    if description_state['status'] == 'disabled':
        result['status'] = 'disabled'
    elif base.get('status') == 'ready' and description_state['status'] != 'ready':
        result['status'] = 'waiting_descriptions'
    return result

