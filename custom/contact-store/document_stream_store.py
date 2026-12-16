"""Authenticated streaming queue; chunks live separately until atomic publication.

No provider calls, filesystem paths from callers, deletion or source overwrites.
The caller owns the transaction and commits enqueue with its normal store request.
"""
from pathlib import Path
import uuid

VERSION = 'hermes_ext-document-stream-1'
METHOD = 'local:stream'
SUFFIXES = {'.zip', '.txt', '.md', '.srt', '.vtt', '.html', '.css', '.json'}
MIMES = {'application/zip', 'application/x-zip-compressed', 'text/plain', 'text/markdown',
         'application/x-subrip', 'text/vtt', 'text/html', 'text/css', 'application/json'}
PLAIN_SUFFIXES = SUFFIXES - {'.zip'}
CONTROL_ACTIONS = {'stream_pause', 'stream_resume', 'stream_cancel'}
CONTROL_MARKERS = {'paused': 'inbox_paused:', 'cancelled': 'inbox_cancelled:'}


def validate_control(request, integer, text, error):
    from document_enrichment import validate
    validate(request, integer, text, error)
    try:
        request['inbox_job_id'] = str(uuid.UUID(request['inbox_job_id']))
    except (KeyError, ValueError, TypeError, AttributeError):
        raise error('invalid_inbox_job_id') from None
    return request


def _control_marker(error):
    if not isinstance(error, str):
        return None, None
    for state, prefix in CONTROL_MARKERS.items():
        if error.startswith(prefix):
            try:
                owner = str(uuid.UUID(error[len(prefix):]))
            except (ValueError, TypeError, AttributeError):
                return None, None
            return state, owner
    return None, None


def contains_nul(value):
    """Reject actual NUL, not the six literal characters in a JSON/code example."""
    pending=[value]
    while pending:
        item=pending.pop()
        if isinstance(item,str):
            if '\x00' in item:return True
        elif isinstance(item,dict):
            pending.extend(item.keys());pending.extend(item.values())
        elif isinstance(item,(list,tuple)):
            pending.extend(item)
    return False


def supported(source):
    return (Path(source['name']).suffix.lower() in SUFFIXES or
            source['mime'].split(';')[0].strip().lower() in MIMES)


def _zip_source(source):
    suffix = Path(source['name']).suffix.lower()
    return suffix == '.zip' or (not suffix and source['mime'].split(';')[0] in
                               ('application/zip', 'application/x-zip-compressed'))


def needs_streaming(db, document_id, source, *, parsed_result=None):
    """Only limits recoverable by the existing ZIP/plain adapter qualify.

    parsed_result is trusted parser output supplied by the reprocess path, never
    a request field. A partial ZIP may hide the limit in a direct plain-member
    header. Nested complex members retain their existing bounded-reader limits.
    This function does not write or lock; enqueue rechecks it under source locks.
    """
    if not supported(source):
        return False
    status = source['status'] if parsed_result is None else parsed_result.get('status')
    error = source['error'] if parsed_result is None else parsed_result.get('error_type')
    if status == 'failed' and error == 'result_requires_streaming':
        return True
    if status != 'unsupported' or error != 'archive_members_incomplete' or not _zip_source(source):
        return False
    if parsed_result is not None:
        return any(isinstance(part, dict) and part.get('member_status') == 'failed' and
                   part.get('member_error') == 'result_requires_streaming' and
                   isinstance(part.get('member_name'), str) and
                   Path(part['member_name']).suffix.lower() in PLAIN_SUFFIXES
                   for part in parsed_result.get('parts', []))
    # Nested member metadata is under child_metadata, not these top-level keys.
    return db.execute("""SELECT EXISTS(SELECT 1 FROM public.bot_document_parts
        WHERE document_id=%s AND version=%s
          AND metadata->>'member_status'='failed'
          AND metadata->>'member_error'='result_requires_streaming'
          AND lower(metadata->>'member_name') ~ '[.](txt|md|srt|vtt|html|css|json)$')""",
        (document_id, source['version'])).fetchone()[0]


def describe(db, document_id, version):
    row = db.execute("""SELECT job_id,state,source_version,output_version,next_part_index,
          processed_members,total_members,pending_visual,incomplete,error_type,updated_at,
          (state='pending' AND retry_after='infinity'::timestamptz)
        FROM public.hermes_ext_document_stream_jobs
        WHERE document_id=%s AND (source_version=%s OR output_version=%s)
        ORDER BY created_at DESC,job_id DESC LIMIT 1""", (document_id, version, version)).fetchone()
    if not row:
        return None
    result = dict(zip(('job_id','state','source_version','output_version','parts_saved',
                      'processed_members','total_members','pending_visual','incomplete',
                      'error_type','updated_at','control_suspended'), row))
    result['job_id'] = str(result['job_id'])
    result['updated_at'] = result['updated_at'].isoformat()
    state, owner = _control_marker(result['error_type'])
    if result.pop('control_suspended') and state:
        result.update(stored_state=result['state'], state=state, inbox_job_id=owner)
    return result


def add_progress(db, result):
    progress = describe(db, result['document_id'], result['version'])
    if progress:
        result['extraction_progress'] = progress
        if progress['source_version'] == result['version'] and progress['state'] in ('pending', 'running', 'failed', 'stale', 'paused', 'cancelled'):
            if 'error_type' in result:
                result['stored_error_type'] = result['error_type']
            result['error_type'] = progress.get('error_type')
            if progress['state'] in ('pending', 'running', 'paused', 'cancelled'):
                result['stored_status'] = result['status']
                result['status'] = progress['state'] if progress['state'] in ('paused', 'cancelled') else 'processing'
                result['complete'] = False
    return result


def enqueue(db, request, store, *, parsed_result=None):
    from document_enrichment import current_source, verified_path
    source, denied = current_source(db, request, store, lock=True)
    if denied:
        return denied
    existing = describe(db, request['document_id'], source['version'])
    if existing:
        return {'status': existing['state'], 'document_id': request['document_id'],
                'version': source['version'], 'extraction_progress': existing}
    if not needs_streaming(db, request['document_id'], source, parsed_result=parsed_result):
        return {'status': 'ineligible'}
    verified_path(store, source)
    job_id = str(uuid.uuid4())
    db.execute("""INSERT INTO public.hermes_ext_document_stream_jobs
        (job_id,document_id,source_version,source_sha256,parser_version,state)
        VALUES(%s,%s,%s,%s,%s,'pending')""",
        (job_id,request['document_id'],source['version'],source['sha'],VERSION))
    return {'status':'pending','document_id':request['document_id'],'version':source['version'],
            'extraction_progress':describe(db, request['document_id'], source['version'])}


def control(db, request, store):
    """Fence an existing source-scoped job; cursor and staged parts are untouched.

    Lock order matches the worker: document/version, then job. Cancellation is a
    durable non-runnable marker, not deletion. The caller owns the transaction.
    An inbox stopping before enqueue must apply control again after ingest returns.
    """
    from document_enrichment import current_source
    source, denied = current_source(db, request, store, lock=True)
    if denied:
        return denied
    row = db.execute("""SELECT job_id,state,error_type,source_sha256,
        (retry_after='infinity'::timestamptz)
        FROM public.hermes_ext_document_stream_jobs
        WHERE document_id=%s AND source_version=%s AND parser_version=%s FOR UPDATE""",
        (request['document_id'], source['version'], VERSION)).fetchone()
    if not row:
        return {'status': 'ineligible'}
    job_id, stored_state, error, sha, suspended = row
    if sha != source['sha']:
        return {'status': 'stale'}
    info = {'document_id': request['document_id'], 'version': source['version'],
            'source_sha256': source['sha']}
    def reply(status, changed=False, **extra):
        return dict(info, status=status, changed=changed, **extra,
                    extraction_progress=describe(db, request['document_id'], source['version']))
    if stored_state not in ('pending', 'running'):
        return reply('ineligible')
    state, owner = _control_marker(error)
    if state and (not suspended or stored_state != 'pending'):
        # Never reinterpret an inconsistent marker as permission to resume work.
        return reply('blocked', error_type='stream_control_state_mismatch')
    if state and owner != request['inbox_job_id']:
        return reply('blocked', error_type='stream_control_owner_mismatch')
    if state == 'cancelled':
        return reply('cancelled')
    action = request['action']
    if action == 'stream_resume':
        if state != 'paused':
            return reply('not_paused')
        db.execute("""UPDATE public.hermes_ext_document_stream_jobs
            SET retry_after=now(),error_type=NULL,updated_at=now() WHERE job_id=%s""", (job_id,))
        return reply('resumed', changed=True)
    target = 'cancelled' if action == 'stream_cancel' else 'paused'
    if state == target:
        return reply(target)
    db.execute("""UPDATE public.hermes_ext_document_stream_jobs
        SET state='pending',lease_token=NULL,lease_until=NULL,retry_after='infinity'::timestamptz,
            error_type=%s,updated_at=now() WHERE job_id=%s""",
        (CONTROL_MARKERS[target] + request['inbox_job_id'], job_id))
    return reply(target, changed=True)
