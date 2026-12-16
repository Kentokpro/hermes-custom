"""Atomic enrichment of authenticated direct-bot documents from verified originals."""
from pathlib import Path
import uuid

ACTIONS = {'vision_claim', 'vision_finish', 'reprocess'}
REPARSE_FORMATS = {'.ods', '.zip', '.tsv', '.pptx', '.xlsx', '.srt', '.vtt', '.html', '.css', '.json'}
REPARSE_MIMES = {'text/tab-separated-values', 'application/zip', 'application/x-zip-compressed',
                 'application/vnd.oasis.opendocument.spreadsheet',
                 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
                 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                 'application/x-subrip', 'text/vtt', 'text/html', 'text/css', 'application/json'}
VISION_METHOD = 'hermes:visual'
VISION_VERSION = 'unified-image-v1'


def validate(request, integer, text, error):
    def uid(key):
        try:
            return str(uuid.UUID(request[key]))
        except (KeyError, ValueError, TypeError, AttributeError):
            raise error('invalid_' + key) from None
    request['document_id'] = uid('document_id')
    request['version'] = integer(request.get('version'), 1)
    request['source_sha256'] = text(request.get('source_sha256'), 64, '[0-9a-f]{64}')
    if request['action'] == 'vision_finish':
        request['claim_token'] = uid('claim_token')
        if request.get('outcome') not in ('complete', 'partial', 'unknown'):
            raise error('invalid_vision_outcome')
        if request['outcome'] != 'unknown':
            for key, limit in [('text', 100000), ('model', 256), ('method', 128)]:
                request[key] = text(request.get(key), limit)
                if not request[key].strip():
                    raise error('empty_' + key)
    return request


def current_source(db, request, store, *, lock):
    """Writes always require the original uploader and source chat, even in a manager chat."""
    columns = ('version', 'sha', 'size', 'kind', 'name', 'mime', 'status', 'method', 'method_version',
               'error', 'token', 'count')
    row = db.execute(
        """SELECT d.current_version,v.source_sha256,v.size_bytes,v.kind,v.file_name,v.mime_type,
                  v.status,v.method,v.method_version,v.error_type,v.claim_token,v.parts_count
           FROM public.bot_documents d
           JOIN public.bot_document_versions v ON (v.document_id,v.version)=(d.document_id,d.current_version)
           WHERE """ + store.SCOPE + ' AND d.document_id=%s' + (' FOR UPDATE OF d,v' if lock else ''),
        (*store.scope(request), request['document_id'])).fetchone()
    if row is None:
        return None, {'status': 'missing_or_denied'}
    source = dict(zip(columns, row))
    if source['version'] != request['version'] or source['sha'] != request['source_sha256']:
        return None, {'status': 'stale'}
    return source, None


def verified_path(store, source):
    path = store.original_path(source['sha'])
    store.no_symlink(path)
    if not path.is_file() or path.stat().st_size != source['size'] or store.digest_file(path) != source['sha']:
        raise store.DocumentError('original_integrity_mismatch')
    return path


def identity(request, version):
    return {'document_id': request['document_id'], 'version': version,
            'source_sha256': request['source_sha256']}


def append_result(db, request, result, store):
    """Caller holds document+version row locks; old extraction survives on success or failure."""
    version = request['version'] + 1
    token = str(uuid.uuid4())
    db.execute(
        """INSERT INTO public.bot_document_versions
           (document_id,version,source_sha256,size_bytes,thread_id,kind,file_name,mime_type,caption,status,claim_token)
           SELECT document_id,%s,source_sha256,size_bytes,thread_id,kind,file_name,mime_type,caption,'processing',%s
           FROM public.bot_document_versions WHERE document_id=%s AND version=%s""",
        (version, token, request['document_id'], request['version']))
    db.execute("""UPDATE public.bot_documents SET current_version=%s,updated_at=now()
                  WHERE document_id=%s AND current_version=%s""",
               (version, request['document_id'], request['version']))
    claim = {'document_id': request['document_id'], 'version': version, 'claim_token': token}
    if not store.finish(db, claim, result):
        raise store.DocumentError('stale_extraction')
    return {**identity(request, version), 'status': result['status'], 'complete': result['complete']}


def visual(db, request, store):
    source, denied = current_source(db, request, store, lock=True)
    if denied:
        return denied
    info = identity(request, source['version'])
    if source['method'] == VISION_METHOD:
        return {**info, 'status': 'cached' if source['status'] == 'complete' else 'blocked'}
    if source['status'] != 'needs_ocr' or source['count'] != 1:
        return {'status': 'ineligible'}
    row = db.execute("""SELECT locator,metadata FROM public.bot_document_parts
        WHERE document_id=%s AND version=%s AND part_index=0 AND needs_ocr""",
        (request['document_id'], source['version'])).fetchone()
    if not row or row[0] != 'image:frame:1':
        return {'status': 'ineligible'}
    if request['action'] == 'vision_claim':
        if source['error'] in ('visual_in_progress', 'visual_outcome_unknown'):
            return {**info, 'status': 'blocked', 'reason': source['error']}
        path = verified_path(store, source)
        token = str(uuid.uuid4())
        db.execute("""UPDATE public.bot_document_versions SET claim_token=%s,error_type='visual_in_progress',updated_at=now()
            WHERE document_id=%s AND version=%s""", (token, request['document_id'], source['version']))
        return {**info, 'status': 'claimed', 'claim_token': token, 'original_path': str(path)}
    if source['error'] != 'visual_in_progress' or str(source['token']) != request['claim_token']:
        return {'status': 'stale'}
    if request['outcome'] == 'unknown':
        db.execute("""UPDATE public.bot_document_versions SET error_type='visual_outcome_unknown',updated_at=now()
            WHERE document_id=%s AND version=%s""", (request['document_id'], source['version']))
        return {**info, 'status': 'unknown'}
    verified_path(store, source)
    complete = request['outcome'] == 'complete'
    metadata = dict(row[1])
    metadata.pop('reason', None)
    metadata.update(source_kind=source['kind'], visual_method=request['method'], model=request['model'],
                    from_version=source['version'])
    label = 'Фото' if source['kind'] == 'photo' else 'Изображение'
    result = dict(status='complete' if complete else 'needs_ocr', complete=complete,
                  method=VISION_METHOD, version=VISION_VERSION, error_type=None if complete else 'visual_partial',
                  parts=[dict(locator=row[0], text=f'{label}: '+request['text'],
                              needs_ocr=not complete, **metadata)])
    return append_result(db, request, result, store)


def reprocess(db, request, store):
    from document_parser import VERSION
    import document_stream_store as streaming
    source, denied = current_source(db, request, store, lock=False)
    if denied:
        return denied
    xlsx_source = (Path(source['name']).suffix.lower() == '.xlsx' or
                   source['mime'].split(';')[0] == 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
    if source['method'] == streaming.METHOD and source['method_version'] == streaming.VERSION:
        return {'status': 'ineligible'}
    progress = streaming.describe(db, request['document_id'], source['version'])
    if progress and progress['source_version'] == source['version']:
        return streaming.enqueue(db, request, store)
    if streaming.needs_streaming(db, request['document_id'], source):
        return streaming.enqueue(db, request, store)
    eligible_status = source['status'] == 'unsupported' or (source['status'] == 'needs_ocr' and xlsx_source)
    if (not eligible_status or source['method_version'] == VERSION or source['method'] == VISION_METHOD or
        not (Path(source['name']).suffix.lower() in REPARSE_FORMATS or source['mime'].split(';')[0] in REPARSE_MIMES)):
        return {'status': 'ineligible'}
    path = verified_path(store, source)
    result = store.parse_original(path, {'file_name': source['name'], 'mime_type': source['mime']})
    if streaming.needs_streaming(db, request['document_id'], source, parsed_result=result):
        # Keep the current extraction and its parts visible until publication.
        # enqueue rechecks owner, version, SHA and original under the source lock.
        return streaming.enqueue(db, request, store, parsed_result=result)
    if result['status'] == 'failed':
        return {'status': 'failed', 'error_type': result.get('error_type')}
    source, denied = current_source(db, request, store, lock=True)
    if denied:
        return denied
    verified_path(store, source)
    return append_result(db, request, result, store)


def handle(db, request, store):
    if request['action'] == 'reprocess':
        return reprocess(db, request, store)
    return visual(db, request, store)
