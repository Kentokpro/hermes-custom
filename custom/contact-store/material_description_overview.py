"""Pinned, one-time reviewed archive overviews; no provider calls or broad bypass.

The canonical description text is stored exactly once. The acceptance ledger
binds its hash to the reviewed source and scope. Existing source cursors, parts,
attempts and provider routing remain untouched. Publication is installer-only.
"""
from __future__ import annotations

import hashlib
import json
import re

TABLE = 'hermes_ext_material_description_overviews'
POLICY = 'current-backlog-overview-20261120-v1'
METHOD_VERSION = 'attachment-overview-once-v1'
PROVENANCE = 'chatgpt-reviewed-overview'
SCHEMA_MARKER = 'hermes_ext:approved-archive-overviews:v1'
ORIGINAL_ROOT = '/var/lib/hermes_ext/telegram-bridge/material-originals'
FENCES = ()
MAX_DESCRIPTION_CHARS = 6000
EXPECTED_CONSTRAINTS = {}  # Deployment-specific constraints are deliberately omitted.
EXPECTED_POLICY = {'roles': ['hermes', 'nsbridge', 'hermes_ext_app'], 'cmd': 'ALL', 'qual': "(EXISTS ( SELECT 1\n   FROM (conversation_messages m\n     JOIN contacts c USING (owner_tg_user_id, peer_tg_user_id))\n  WHERE ((m.id = hermes_ext_material_description_overviews.message_id) AND (m.owner_tg_user_id = hermes_ext_material_description_overviews.owner_tg_user_id) AND (m.peer_tg_user_id = hermes_ext_material_description_overviews.peer_tg_user_id) AND c.history_enabled AND (c.policy = 'draft_only'::text))))", 'with_check': None, 'permissive': 'PERMISSIVE'}
EXPECTED_JOB_CONSTRAINTS = {'hermes_ext_material_description_jobs_state_check': "CHECK ((state = ANY (ARRAY['pending'::text, 'blocked'::text, 'unknown'::text, 'complete'::text, 'stale'::text, 'excluded'::text, 'overview'::text])))", 'hermes_ext_material_description_jobs_check': "CHECK (((state = ANY (ARRAY['complete'::text, 'overview'::text])) = (output_version IS NOT NULL)))"}
OWNER = __HC_ACCOUNT_A__
SOURCE_RECORD_SHA256 = {}

# Replaced by the local release builder with the reviewed, immutable manifest.
APPROVED = {}
PAYLOAD_SHA256 = ''


class OverviewError(RuntimeError):
    """A stable, non-content error code suitable for an installation receipt."""


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def digest(value):
    return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()


def completion_metadata():
    return {
        'description_complete': True,
        'overview_complete': True,
        'semantic_source_complete': False,
        'processing_status': 'overview_accepted',
        'completion_policy': POLICY,
        'coverage_basis': 'approved_limited_overview',
        'description_provenance': PROVENANCE,
    }


def _approved_sql(alias):
    # Every value is a release-pinned constant, never a request parameter.
    return '(' + ' OR '.join(
        f"({alias}.message_id={mid} AND {alias}.source_version={v[0]} "
        f"AND {alias}.source_sha256='{v[1]}' AND {alias}.description_sha256='{v[2]}' "
        f"AND {alias}.owner_tg_user_id={OWNER} AND {alias}.peer_tg_user_id={v[5]})"
        for mid, v in sorted(APPROVED.items())) + ')'


def source_fingerprint_sql(alias='os'):
    """Fixed-field fingerprint; future additive columns do not invalidate it."""
    if not isinstance(alias, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', alias):
        raise OverviewError('overview_invalid_sql_alias')
    fields = ('message_id','version','source_id','kind','file_name','mime_type','status',
              'original_path','source_sha256','size_bytes','method','method_version',
              'text_content','parts','error_type','attempts')
    values = [f'{alias}.{name}' for name in fields]
    values += [f"{alias}.retry_after AT TIME ZONE 'UTC'", f"{alias}.updated_at AT TIME ZONE 'UTC'", f'{alias}.advertised_size_bytes']
    return "encode(sha256(convert_to(jsonb_build_array(" + ','.join(values) + ")::text,'UTF8')),'hex')"


def accepted_sql(material_alias='lm'):
    """SQL predicate for a canonical-material alias; does not trust its JSON flags.

    Callers must pass an internal identifier, never request input. It is valid
    for a historically requested output version; readiness selects latest rows.
    """
    if not isinstance(material_alias, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', material_alias):
        raise OverviewError('overview_invalid_sql_alias')
    a = material_alias
    return f"""(CASE WHEN {a}.method='ai:attachment-description'
      AND {a}.method_version='{METHOD_VERSION}' AND {a}.status='complete'
      THEN EXISTS(SELECT 1 FROM public.{TABLE} ov
        JOIN public.hermes_ext_material_description_jobs oj
          ON oj.message_id=ov.message_id AND oj.source_version=ov.source_version
        JOIN public.hermes_ext_contact_materials os
          ON os.message_id=ov.message_id AND os.version=ov.source_version
        JOIN public.conversation_messages om ON om.id=ov.message_id
        JOIN public.contacts oc ON oc.owner_tg_user_id=om.owner_tg_user_id AND oc.peer_tg_user_id=om.peer_tg_user_id
        WHERE ov.message_id={a}.message_id AND ov.output_version={a}.version
          AND ov.source_sha256={a}.source_sha256
          AND ov.policy='{POLICY}' AND ov.provenance='{PROVENANCE}'
          AND ov.semantic_source_complete=false AND ov.coverage_mode='one_time_limited_overview'
          AND {_approved_sql('ov')}
          AND oj.state='overview' AND oj.output_version=ov.output_version
          AND oj.source_sha256=ov.source_sha256 AND oj.pipeline='attachment-description-v2'
          AND os.source_sha256=ov.source_sha256 AND os.original_path={a}.original_path
          AND os.original_path='{ORIGINAL_ROOT}/'||ov.source_sha256
          AND os.size_bytes={a}.size_bytes AND os.file_name={a}.file_name
          AND os.kind='document' AND {a}.kind=os.kind AND os.source_id={a}.source_id
          AND os.method IS DISTINCT FROM 'ai:attachment-description'
          AND {source_fingerprint_sql('os')}=CASE ov.message_id
            {' '.join(f"WHEN {mid} THEN '{sha}'" for mid, sha in sorted(SOURCE_RECORD_SHA256.items()))} END
          AND om.owner_tg_user_id=ov.owner_tg_user_id AND om.peer_tg_user_id=ov.peer_tg_user_id
          AND om.media_type='document' AND oc.history_enabled AND oc.policy='draft_only'
          AND NOT EXISTS(SELECT 1 FROM public.hermes_ext_nested_stt_members onst
            WHERE onst.message_id=ov.message_id AND onst.source_version=ov.source_version)
          AND char_length({a}.text_content) BETWEEN 1 AND {MAX_DESCRIPTION_CHARS}
          AND encode(sha256(convert_to({a}.text_content,'UTF8')),'hex')=ov.description_sha256)
      ELSE false END)"""


def access_metadata(db, message_id, version):
    row = db.execute('SELECT ' + accepted_sql('a') +
        ' FROM public.hermes_ext_contact_materials a WHERE a.message_id=%s AND a.version=%s',
        (message_id, version)).fetchone()
    return completion_metadata() if row and row[0] is True else {}


def validate_payload(payload):
    """Accept only the approved 13-record release payload, including uncertainties."""
    if not isinstance(payload, dict) or digest(payload) != PAYLOAD_SHA256:
        raise OverviewError('overview_payload_not_reviewed')
    rows = payload.get('materials')
    if not isinstance(rows, list) or len(rows) != len(APPROVED):
        raise OverviewError('overview_payload_scope')
    seen = set()
    for row in rows:
        mid = row.get('message_id')
        if type(mid) is not int or mid in seen or mid not in APPROVED:
            raise OverviewError('overview_payload_scope')
        seen.add(mid)
        version, sha, text_sha, size, filename, peer = APPROVED[mid]
        out = row.get('output_contract')
        if not isinstance(out, dict) or set(out) != {'description', 'uncertainties'}:
            raise OverviewError('overview_output_contract')
        text, uncertainties = out['description'], out['uncertainties']
        if (not isinstance(text, str) or not 1 <= len(text) <= MAX_DESCRIPTION_CHARS
                or not isinstance(uncertainties, list)
                or not all(isinstance(x, str) for x in uncertainties)
                or len(text) + sum(map(len, uncertainties)) > MAX_DESCRIPTION_CHARS):
            raise OverviewError('overview_output_length')
        if (row.get('source_version') != version or row.get('source_sha256') != sha
                or row.get('description_sha256') != text_sha
                or hashlib.sha256(text.encode('utf-8')).hexdigest() != text_sha
                or row.get('semantic_source_complete') is not False
                or row.get('coverage_mode') != 'one_time_limited_overview'
                or row.get('file_name') != filename
                or row.get('evidence', {}).get('original_size_bytes') != size):
            raise OverviewError('overview_payload_binding')
    if seen != set(APPROVED):
        raise OverviewError('overview_payload_scope')
    return {row['message_id']: row for row in rows}


def inspect_schema(db):
    present = db.execute('SELECT to_regclass(%s)', ('public.' + TABLE,)).fetchone()[0]
    if present is None:
        return {'status': 'absent'}
    shape = db.execute("SELECT c.relrowsecurity,c.relforcerowsecurity,pg_get_userbyid(c.relowner),"
        "obj_description(c.oid,'pg_class') FROM pg_class c WHERE c.oid=%s::regclass",
        ('public.' + TABLE,)).fetchone()
    if shape != (True, False, 'postgres', SCHEMA_MARKER):
        raise OverviewError('overview_schema_identity')
    columns = dict(db.execute("SELECT column_name,data_type FROM information_schema.columns "
        "WHERE table_schema='public' AND table_name=%s", (TABLE,)).fetchall())
    expected = {'message_id': 'bigint', 'source_version': 'integer', 'source_sha256': 'text',
        'owner_tg_user_id': 'bigint', 'peer_tg_user_id': 'bigint', 'output_version': 'integer',
        'description_sha256': 'text', 'policy': 'text', 'provenance': 'text',
        'coverage_mode': 'text', 'semantic_source_complete': 'boolean', 'evidence': 'jsonb',
        'accepted_at': 'timestamp with time zone'}
    if columns != expected:
        raise OverviewError('overview_schema_columns')
    nulls_defaults = db.execute("SELECT column_name,is_nullable,column_default FROM information_schema.columns "
        "WHERE table_schema='public' AND table_name=%s", (TABLE,)).fetchall()
    if any(nullable != 'NO' or default != ('now()' if name == 'accepted_at' else None)
           for name, nullable, default in nulls_defaults):
        raise OverviewError('overview_schema_column_contract')
    constraints = dict(db.execute("SELECT conname,pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid=%s::regclass AND contype<>'n'", ('public.' + TABLE,)).fetchall())
    normalize = lambda value: re.sub(r'\s+', ' ', value).strip()
    if not EXPECTED_CONSTRAINTS:
        raise RuntimeError("Historical repair policy is unavailable in this distribution")
    if {k: normalize(v) for k, v in constraints.items()} != {k: normalize(v) for k, v in EXPECTED_CONSTRAINTS.items()}:
        raise OverviewError('overview_schema_constraints')
    policies = db.execute("SELECT policyname,roles,cmd,qual,with_check,permissive FROM pg_policies "
        "WHERE schemaname='public' AND tablename=%s", (TABLE,)).fetchall()
    if len(policies) != 1:
        raise OverviewError('overview_schema_rls')
    name, roles, command, qual, with_check, permissive = policies[0]
    if (name != 'hermes_ext_overview_scope' or sorted(roles) != sorted(EXPECTED_POLICY['roles'])
            or command != EXPECTED_POLICY['cmd'] or normalize(qual or '') != normalize(EXPECTED_POLICY['qual'])
            or with_check != EXPECTED_POLICY['with_check'] or permissive != EXPECTED_POLICY['permissive']):
        raise OverviewError('overview_schema_rls')
    acl = db.execute("SELECT CASE WHEN x.grantee=0 THEN 'PUBLIC' ELSE r.rolname END,x.privilege_type,x.is_grantable "
        "FROM pg_class t CROSS JOIN LATERAL aclexplode(COALESCE(t.relacl,acldefault('r',t.relowner))) x "
        "LEFT JOIN pg_roles r ON r.oid=x.grantee WHERE t.oid=%s::regclass AND x.grantee<>t.relowner ORDER BY 1,2,3",
        ('public.' + TABLE,)).fetchall()
    if acl != [('hermes','SELECT',False),('nsbridge','INSERT',False),('nsbridge','SELECT',False),('hermes_ext_app','SELECT',False)]:
        raise OverviewError('overview_schema_acl')
    additions = db.execute("SELECT (SELECT count(*) FROM pg_attribute WHERE attrelid=%s::regclass AND attnum>0 AND attacl IS NOT NULL) AS column_grants,"
        "(SELECT count(*) FROM pg_trigger WHERE tgrelid=%s::regclass AND NOT tgisinternal) AS custom_triggers",
        ('public.' + TABLE, 'public.' + TABLE)).fetchone()
    if additions != (0, 0):
        raise OverviewError('overview_schema_additional_permissions_or_triggers')
    for role, privilege, wanted in [('hermes', 'SELECT', True), ('hermes', 'INSERT', False),
            ('hermes', 'UPDATE', False), ('hermes', 'DELETE', False), ('hermes_ext_app', 'SELECT', True),
            ('hermes_ext_app', 'INSERT', False), ('hermes_ext_app', 'UPDATE', False), ('hermes_ext_app', 'DELETE', False),
            ('nsbridge', 'SELECT', True), ('nsbridge', 'INSERT', True),
            ('nsbridge', 'UPDATE', False), ('nsbridge', 'DELETE', False)]:
        actual = db.execute('SELECT has_table_privilege(%s,%s,%s)', (role, 'public.' + TABLE, privilege)).fetchone()[0]
        if actual is not wanted:
            raise OverviewError('overview_schema_privileges')
    jobs = dict(db.execute("SELECT conname,pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid='public.hermes_ext_material_description_jobs'::regclass "
        "AND conname IN ('hermes_ext_material_description_jobs_state_check','hermes_ext_material_description_jobs_check')").fetchall())
    if {k: normalize(v) for k, v in jobs.items()} != {k: normalize(v) for k, v in EXPECTED_JOB_CONSTRAINTS.items()}:
        raise OverviewError('overview_job_constraints')
    return {'status': 'ok', 'policy': POLICY}


def _assert_quiescent(db):
    ids = sorted(APPROVED)
    checks = [
        ('overview_model_slots_occupied', 'SELECT count(*) FROM public.hermes_ext_material_description_slots WHERE claim_token IS NOT NULL', ()),
        ('overview_active_parts', "SELECT count(*) FROM public.hermes_ext_material_description_parts WHERE message_id=ANY(%s) AND source_version=1 AND state IN ('claimed','dispatched','unknown')", (ids,)),
        ('overview_legacy_claim_active', "SELECT count(*) FROM public.hermes_ext_material_claims WHERE message_id=ANY(%s) AND version=1 AND state IN ('claimed','dispatched','unknown')", (ids,)),
        ('overview_unclosed_attempt', """SELECT count(*) FROM public.hermes_ext_description_recovery_attempts r
          WHERE r.message_id=ANY(%s) AND r.source_version=1 AND r.finished_at IS NULL
          AND NOT COALESCE((r.outcome='unknown' AND EXISTS(SELECT 1 FROM public.hermes_ext_description_attempt_closures c
            WHERE c.claim_token=r.claim_token AND c.message_id=r.message_id AND c.source_version=r.source_version
              AND c.remote_outcome='unknown' AND c.retry_allowed AND c.decision='retry_scheduled'
              AND c.closure_reason IN ('transport_closed','worker_restarted','reviewed_maintenance'))),false)
        """, (ids,)),
        ('overview_nested_speech_out_of_scope', "SELECT count(*) FROM public.hermes_ext_nested_stt_members WHERE message_id=ANY(%s) AND source_version=1", (ids,)),
    ]
    for error, sql, parameters in checks:
        if db.execute(sql, parameters).fetchone()[0]:
            raise OverviewError(error)


def _inspect(db, payload, *, lock=False):
    reviewed = validate_payload(payload)
    schema = inspect_schema(db)
    _assert_quiescent(db)
    ids = sorted(reviewed)
    scope = db.execute("SELECT m.id,m.owner_tg_user_id,m.peer_tg_user_id,m.media_type,c.history_enabled,c.policy "
        "FROM public.conversation_messages m JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id) "
        "WHERE m.id=ANY(%s) ORDER BY m.id" + (' FOR UPDATE OF m' if lock else ''), (ids,)).fetchall()
    if len(scope) != len(ids):
        raise OverviewError('overview_contact_scope_missing')
    for mid, owner, peer, kind, enabled, policy in scope:
        if (owner, peer, kind, enabled, policy) != (OWNER, APPROVED[mid][5], 'document', True, 'draft_only'):
            raise OverviewError('overview_contact_scope_changed')
    rows = []
    for mid in ids:
        version, sha, text_sha, size, filename, peer = APPROVED[mid]
        source = db.execute("SELECT source_sha256,original_path,size_bytes,file_name,source_id,kind,method," + source_fingerprint_sql('s') +
            " FROM public.hermes_ext_contact_materials s WHERE message_id=%s AND version=%s" + (' FOR UPDATE' if lock else ''),
            (mid, version)).fetchone()
        if (not source or source[:4] != (sha, ORIGINAL_ROOT + '/' + sha, size, filename)
                or source[5] != 'document' or source[6] == 'ai:attachment-description'
                or source[7] != SOURCE_RECORD_SHA256.get(mid)):
            raise OverviewError('overview_source_changed')
        job = db.execute("SELECT state,source_sha256,output_version,pipeline,model,reasoning "
            "FROM public.hermes_ext_material_description_jobs WHERE message_id=%s AND source_version=%s" + (' FOR UPDATE' if lock else ''),
            (mid, version)).fetchone()
        if not job or job[1] != sha or job[3] != 'attachment-description-v2' or job[4:6] != ('gpt-6.1-terra', 'medium'):
            raise OverviewError('overview_job_changed')
        latest = db.execute('SELECT max(version) FROM public.hermes_ext_contact_materials WHERE message_id=%s', (mid,)).fetchone()[0]
        acceptance = None
        if schema['status'] == 'ok':
            acceptance = db.execute(f'SELECT output_version FROM public.{TABLE} WHERE message_id=%s AND source_version=%s', (mid, version)).fetchone()
        if acceptance:
            output_version = acceptance[0]
            if latest != output_version or job[0] != 'overview' or job[2] != output_version or not access_metadata(db, mid, output_version):
                raise OverviewError('overview_existing_publication_changed')
            existing = db.execute('SELECT parts FROM public.hermes_ext_contact_materials WHERE message_id=%s AND version=%s', (mid, output_version)).fetchone()[0]
            if not isinstance(existing, list) or len(existing) != 1 or existing[0].get('uncertainties') != reviewed[mid]['output_contract']['uncertainties']:
                raise OverviewError('overview_existing_contract_changed')
            status = 'already_published'
        else:
            if latest != version:
                raise OverviewError('overview_newer_material_exists')
            if job[0] != 'pending' or job[2] is not None:
                raise OverviewError('overview_job_not_pending')
            output_version, status = version + 1, 'ready'
        rows.append({'message_id': mid, 'source_version': version, 'source_sha256': sha,
            'output_version': output_version, 'status': status, 'original_path': source[1],
            'size_bytes': size, 'description_chars': len(reviewed[mid]['output_contract']['description'])})
    already = sum(row['status'] == 'already_published' for row in rows)
    if already not in (0, len(ids)):
        raise OverviewError('overview_partial_existing_batch')
    return {'status': 'already_published' if already else 'ready', 'material_count': len(ids),
        'ready_count': len(ids) - already, 'already_count': already, 'rows': rows,
        'semantic_source_complete': False, 'model_calls': 0}


def inspect_plan(db, payload):
    """Read-only preflight and lost-ack reconciliation; never acquires write locks."""
    return _inspect(db, payload, lock=False)


def _require_maintenance(db):
    if db.execute('SELECT current_user').fetchone()[0] != 'nsbridge':
        raise OverviewError('overview_application_role_required')
    if db.execute('SHOW default_transaction_read_only').fetchone()[0] != 'on':
        raise OverviewError('overview_readonly_default_required')
    if db.execute('SHOW transaction_read_only').fetchone()[0] != 'off':
        raise OverviewError('overview_explicit_write_transaction_required')
    count = db.execute("SELECT count(DISTINCT objid) FROM pg_locks WHERE pid=pg_backend_pid() "
        "AND locktype='advisory' AND granted AND mode='ExclusiveLock' AND classid=0 AND objsubid=1 "
        "AND objid=ANY(%s::oid[])", (list(FENCES),)).fetchone()[0]
    if count != len(FENCES):
        raise OverviewError('overview_maintenance_fences_required')
    # nsbridge intentionally has SELECT only on contacts. The trusted installer
    # acquires this table lock before SET LOCAL ROLE, without granting new rights.
    locked = db.execute("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() "
        "AND locktype='relation' AND relation='public.contacts'::regclass AND granted "
        "AND mode IN ('ShareLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock'))").fetchone()[0]
    if locked is not True:
        raise OverviewError('overview_contact_scope_lock_required')
    row = db.execute('SELECT provider_blocked_reason FROM public.hermes_ext_material_description_scheduler WHERE singleton FOR UPDATE').fetchone()
    if not row or not isinstance(row[0], str) or not row[0]:
        raise OverviewError('overview_dispatch_hold_required')


def apply_plan(db, payload):
    """Apply in one caller-owned transaction; caller commits or rolls back all 13.

    Only a user-run trusted installer can hold these fences and role. The method
    never commits, clears the provider hold, alters source parts or starts work.
    """
    from psycopg.types.json import Jsonb
    validate_payload(payload)
    _require_maintenance(db)
    if inspect_schema(db)['status'] != 'ok':
        raise OverviewError('overview_schema_required')
    plan = _inspect(db, payload, lock=True)
    if plan['already_count']:
        return dict(plan, published_count=0)
    reviewed = {row['message_id']: row for row in payload['materials']}
    for planned in plan['rows']:
        mid, version, output_version = planned['message_id'], planned['source_version'], planned['output_version']
        record = reviewed[mid]
        text = record['output_contract']['description']
        part = dict(locator='description:overview', needs_ocr=False, scope='limited_archive_overview',
            uncertainties=record['output_contract']['uncertainties'], source_version=version,
            source_sha256=record['source_sha256'], description_sha256=record['description_sha256'],
            pipeline=METHOD_VERSION, **completion_metadata())
        # Text exists only in canonical text_content, never duplicated in parts or ledger.
        inserted = db.execute('''INSERT INTO public.hermes_ext_contact_materials
          (message_id,version,source_id,kind,file_name,mime_type,status,original_path,source_sha256,
           size_bytes,method,method_version,text_content,parts,error_type,advertised_size_bytes)
          SELECT message_id,%s,source_id,kind,file_name,mime_type,'complete',original_path,source_sha256,
             size_bytes,'ai:attachment-description',%s,%s,%s,NULL,advertised_size_bytes
          FROM public.hermes_ext_contact_materials WHERE message_id=%s AND version=%s
          RETURNING version''', (output_version, METHOD_VERSION, text, Jsonb([part]), mid, version)).fetchone()
        if not inserted or inserted[0] != output_version:
            raise OverviewError('overview_publication_insert_failed')
        db.execute(f'''INSERT INTO public.{TABLE}
          (message_id,source_version,source_sha256,owner_tg_user_id,peer_tg_user_id,output_version,
           description_sha256,policy,provenance,coverage_mode,semantic_source_complete,evidence)
          VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,'one_time_limited_overview',false,%s)''',
          (mid, version, record['source_sha256'], OWNER, APPROVED[mid][5], output_version,
           record['description_sha256'], POLICY, PROVENANCE, Jsonb(record['evidence'])))
        changed = db.execute("UPDATE public.hermes_ext_material_description_jobs SET state='overview',output_version=%s,"
            "error_type=NULL,retry_after=NULL,updated_at=now() WHERE message_id=%s AND source_version=%s "
            "AND state='pending' AND output_version IS NULL RETURNING message_id",
            (output_version, mid, version)).fetchone()
        if changed != (mid,):
            raise OverviewError('overview_job_compare_and_swap_failed')
    result = _inspect(db, payload, lock=False)
    if result['already_count'] != len(APPROVED):
        raise OverviewError('overview_publication_readback_failed')
    return dict(result, status='published', published_count=len(APPROVED), already_count=0)
