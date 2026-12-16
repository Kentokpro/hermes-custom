"""Read/search/verify the shared HermesExt file catalogue by occurrence ID."""
from __future__ import annotations

import argparse
import base64
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import uuid

DB = 'dbname=hermes_ext host=/var/run/postgresql'
BOT_ROOT = Path('/var/lib/hermes_ext/bot-documents')
CONTACT_STORE = Path('/opt/hermes_ext/contact-store')
CHATGPT_BRIDGE = Path('/opt/hermes_ext/chatgpt-bridge')
PARSER_PYTHON = '/opt/hermes_ext/document-parser/.venv/bin/python'
CARD_COLUMNS = ','.join('c.' + key for key in (
    'occurrence_id','object_key','source_kind','source_ref','actor_kind','actor_id','account_ref',
    'conversation_ref','message_ref','thread_ref','original_name','mime_type','size_bytes','sha256',
    'source_status','description_text','description_state','description_method','description_method_version',
    'description_model','description_reasoning','description_version','description_complete','extraction_state',
    'extraction_method','extraction_method_version','extraction_complete','source_metadata','created_at','registered'))


class CatalogError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def connect():
    import psycopg
    from psycopg.rows import dict_row
    return psycopg.connect(DB, row_factory=dict_row, options='-c statement_timeout=30000')


def occurrence_id(value):
    try:
        parsed = uuid.UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        raise CatalogError('invalid_occurrence_id') from None
    if str(parsed) != str(value):
        raise CatalogError('invalid_occurrence_id')
    return parsed


def row_info(row, *, brief=False):
    description = row['description_text'] or ''
    if brief:
        description = description[:1200]
    metadata = row['source_metadata'] or {}
    # Locator paths and broker coordinates stay inside the adapter. The model
    # receives provenance, never a raw storage locator; verify/materialize
    # return an ID-verified path only when one is needed.
    safe_metadata = {key: metadata[key] for key in (
        'kind','content_kind','body_storage','version','document_id','material_id',
        'payload_id','adapter','provenance_missing','description_job_id',
        'description_error','description_stage','description_part','retention','stt_job_id',
        'stt_state','stt_error','stt_model','stt_pipeline','stt_segment_count',
        'stt_known_cost_usd','stt_unpriced_segments','stt_retention_state') if key in metadata}
    return {
        'occurrence_id': str(row['occurrence_id']), 'object_key': row['object_key'],
        'source_kind': row['source_kind'], 'source_ref': row['source_ref'],
        'actor_kind': row['actor_kind'], 'actor_id': row['actor_id'],
        'account_ref': row['account_ref'], 'conversation_ref': row['conversation_ref'],
        'message_ref': row['message_ref'], 'thread_ref': row['thread_ref'],
        'filename': row['original_name'], 'mime_type': row['mime_type'],
        'size_bytes': row['size_bytes'], 'sha256': row['sha256'],
        'source_status': row['source_status'], 'description': description,
        'description_state': row['description_state'], 'description_method': row['description_method'],
        'description_method_version': row['description_method_version'],
        'description_model': row['description_model'], 'description_reasoning': row['description_reasoning'],
        'description_version': row['description_version'], 'description_complete': row['description_complete'],
        'extraction_state': row['extraction_state'], 'extraction_method': row['extraction_method'],
        'extraction_method_version': row['extraction_method_version'],
        'extraction_complete': row['extraction_complete'],
        'source_metadata': safe_metadata,
        'created_at': row['created_at'].isoformat() if row['created_at'] else None,
        'registered': row['registered'],
    }


def get_row(db, ident):
    # The canonical STT text is fetched in bounded ranges only, including after retirement.
    row = db.execute('SELECT ' + CARD_COLUMNS + """,c.original_locator,
        CASE WHEN c.source_kind='workspace' AND c.source_metadata->>'retention'='temporary_until_transcribed'
             THEN NULL ELSE c.extracted_text END AS extracted_text
        FROM public.hermes_ext_file_catalog c WHERE c.occurrence_id=%s""", (ident,)).fetchone()
    if row is None:
        raise CatalogError('file_not_found')
    # Equal bytes can have independent occurrences with different source grants.
    # A legacy source must recheck its own occurrence even when CAS also holds it.
    kind = row['source_kind']
    if kind == 'telegram_mtproto':
        meta = row['source_metadata'] or {}
        row['original_locator'] = None
        source_ref = re.fullmatch(r'([1-9][0-9]*):([1-9][0-9]*)', row['source_ref'] or '')
        conversation_ref = re.fullmatch(r'([1-9][0-9]*):(-?[1-9][0-9]*)', row['conversation_ref'] or '')
        if source_ref and conversation_ref and conversation_ref[1] == row['account_ref']:
            coords = {'owner':int(conversation_ref[1]),'peer':int(conversation_ref[2]),
                      'message_id':int(source_ref[1]),'version':int(source_ref[2])}
            if all(key not in meta or meta[key] == value for key, value in coords.items()):
                row['original_locator'] = {'adapter':'mtproto_broker', **coords}
    elif kind == 'telegram_bot':
        row['original_locator'] = {'adapter':'bot_cas','sha256':row['sha256']}
    elif kind == 'chatgpt_rdc':
        row['original_locator'] = {'adapter':'chatgpt_bridge','material_id':row['source_ref']}
    return row


def _time_filter(value):
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 64:
        raise CatalogError('invalid_time_filter')
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        raise CatalogError('invalid_time_filter') from None
    if parsed.tzinfo is None:
        raise CatalogError('time_filter_requires_timezone')
    return parsed


def _uuid_filter(value, error):
    if value is None:
        return None
    try:
        parsed = uuid.UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        raise CatalogError(error) from None
    if str(parsed) != str(value):
        raise CatalogError(error)
    return parsed


def search(req):
    query = req.get('query')
    limit = req.get('limit', 30)
    offset = req.get('offset', 0)
    if query is not None and (not isinstance(query, str) or len(query) > 200):
        raise CatalogError('invalid_query')
    if isinstance(query, str) and not query.strip():
        query = None
    if type(limit) is not int or not 1 <= limit <= 100:
        raise CatalogError('invalid_limit')
    if type(offset) is not int or not 0 <= offset <= 1000000:
        raise CatalogError('invalid_offset')

    clauses = ['TRUE']
    params = []
    if query is not None:
        pattern = '%' + query + '%'
        clauses.append("""(c.occurrence_id::text=%s OR c.original_name ILIKE %s
          OR coalesce(c.description_text,'') ILIKE %s OR coalesce(c.extracted_text,'') ILIKE %s OR c.source_metadata::text ILIKE %s
          OR (c.source_kind='telegram_bot' AND EXISTS (
            SELECT 1 FROM public.bot_document_parts p
            WHERE p.document_id=(CASE WHEN c.source_kind='telegram_bot' THEN
              coalesce(nullif(c.source_metadata->>'document_id',''),
                CASE WHEN c.source_ref LIKE 'telegram_bot:%%' THEN split_part(c.source_ref,':',2)
                     ELSE split_part(c.source_ref,':',1) END) ELSE NULL END)::uuid
              AND p.version=(CASE WHEN c.source_kind='telegram_bot' THEN
              coalesce(nullif(c.source_metadata->>'version',''),
                CASE WHEN c.source_ref LIKE 'telegram_bot:%%' THEN split_part(c.source_ref,':',3)
                     ELSE split_part(c.source_ref,':',2) END) ELSE NULL END)::bigint
              AND p.text_content ILIKE %s)))""")
        params.extend([query, pattern, pattern, pattern, pattern, pattern])
    source_kind = req.get('source_kind')
    if source_kind is not None:
        if not isinstance(source_kind, str) or source_kind not in {'telegram_bot','telegram_mtproto','chatgpt_rdc','workspace'}:
            raise CatalogError('invalid_source_kind')
        clauses.append('c.source_kind=%s'); params.append(source_kind)
    actor_id = req.get('actor_id')
    if actor_id is not None:
        if not isinstance(actor_id, str) or not actor_id or len(actor_id) > 256:
            raise CatalogError('invalid_actor_id')
        clauses.append('c.actor_id=%s'); params.append(actor_id)
    mime_type = req.get('mime_type')
    if mime_type is not None:
        if not isinstance(mime_type, str) or not mime_type or len(mime_type) > 255:
            raise CatalogError('invalid_mime_type')
        clauses.append('c.mime_type=%s'); params.append(mime_type)
    conversation_id = _uuid_filter(req.get('conversation_id'), 'invalid_conversation_id')
    if conversation_id is not None:
        clauses.append('c.conversation_ref=%s'); params.append(str(conversation_id))
    project_id = _uuid_filter(req.get('project_id'), 'invalid_project_id')
    if project_id is not None:
        clauses.append("""EXISTS (SELECT 1 FROM public.hermes_ext_file_links l
          WHERE l.occurrence_id=c.occurrence_id AND l.target_kind='project' AND l.target_id=%s)""")
        params.append(str(project_id))
    created_after = _time_filter(req.get('created_after'))
    if created_after is not None:
        clauses.append('c.created_at >= %s'); params.append(created_after)
    created_before = _time_filter(req.get('created_before'))
    if created_before is not None:
        clauses.append('c.created_at < %s'); params.append(created_before)
    where = ' AND '.join(clauses)
    with connect() as db:
        total = db.execute('SELECT count(*) AS n FROM public.hermes_ext_file_catalog c WHERE ' + where,
                           tuple(params)).fetchone()['n']
        rows = db.execute('SELECT ' + CARD_COLUMNS + ' FROM public.hermes_ext_file_catalog c WHERE ' + where +
          ' ORDER BY c.created_at DESC,c.occurrence_id DESC LIMIT %s OFFSET %s',
          tuple(params) + (limit, offset)).fetchall()
    return {'status':'ok','items':[row_info(row, brief=True) for row in rows],
            'count':total,'returned':len(rows),'offset':offset,
            'has_more':offset+len(rows)<total,'query':query}


def info(req):
    ident = occurrence_id(req.get('occurrence_id'))
    with connect() as db:
        row = get_row(db, ident)
        value = row_info(row)
        if row['object_key']:
            value['replicas'] = [dict(r) for r in db.execute('''SELECT adapter,state,verified_at
              FROM public.hermes_ext_file_replicas WHERE object_key=%s ORDER BY (state='verified') DESC,adapter''',
              (row['object_key'],)).fetchall()]
            value['derivatives'] = [dict(r) for r in db.execute('''SELECT kind,version,state,complete,method,method_version,model,
              structured_content->>'reasoning' AS reasoning,structured_content->>'pipeline' AS pipeline,
              length(text_content) AS text_chars,updated_at FROM public.hermes_ext_file_derivatives
              WHERE object_key=%s AND source_sha256=%s AND kind<>'description' ORDER BY kind,version DESC''',
              (row['object_key'],row['sha256'])).fetchall()]
            if row['source_kind'] == 'telegram_mtproto':
                # The common derivative cache is keyed by object + version. Two contacts
                # can publish different results for equal bytes and the same version.
                versions = re.fullmatch(r'([1-9][0-9]*):([1-9][0-9]*)', row['source_ref'] or '')
                if versions:
                    value['derivatives'] += [dict(r) for r in db.execute("""
                        SELECT 'description'::text AS kind,m.version,
                          CASE WHEN m.method='ai:attachment-description' AND m.status='complete'
                               THEN 'complete' ELSE 'partial' END AS state,
                          (m.method='ai:attachment-description' AND m.status='complete') AS complete,
                          m.method,m.method_version,j.model,j.reasoning,m.method_version AS pipeline,
                          length(m.text_content) AS text_chars,m.updated_at,
                          m.message_id::text||':'||m.version::text AS source_ref
                        FROM public.hermes_ext_contact_materials m
                        LEFT JOIN public.hermes_ext_material_description_jobs j
                          ON j.message_id=m.message_id AND j.source_version=m.version-1
                        WHERE m.message_id=%s AND m.version<=%s AND m.source_sha256=%s
                          AND m.method IN ('ai:attachment-description','hermes:visual')
                          AND nullif(btrim(m.text_content),'') IS NOT NULL
                        ORDER BY m.version DESC""",
                        (int(versions[1]),int(versions[2]),row['sha256'])).fetchall()]
    return {'status':'ok','file':value}


def _hash_path(path, expected_sha, expected_size, *, byte_range=None, private_identity=None):
    if not isinstance(expected_sha, str) or not re.fullmatch('[0-9a-f]{64}', expected_sha):
        raise CatalogError('original_hash_unavailable')
    if not path.is_absolute() or any(p.is_symlink() for p in (path,*path.parents)):
        raise CatalogError('unsafe_original_path')
    flags=os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK|os.O_CLOEXEC
    if private_identity is None:
        fd = os.open(path, flags)
    else:
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            info = os.fstat(directory)
            if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
                raise CatalogError('unsafe_temporary_media_directory')
            fd = os.open(path.name, flags, dir_fd=directory)
        finally:
            os.close(directory)
    try:
        before=os.fstat(fd)
        if private_identity is not None and (
            (before.st_dev, before.st_ino) != private_identity or before.st_uid != os.geteuid()
            or stat.S_IMODE(before.st_mode) != 0o600 or before.st_nlink != 1
        ):
            raise CatalogError('temporary_media_identity_mismatch')
        if not stat.S_ISREG(before.st_mode) or before.st_size != expected_size:
            raise CatalogError('original_size_mismatch')
        digest=hashlib.sha256()
        for block in iter(lambda:os.read(fd,1024*1024),b''):
            digest.update(block)
        if byte_range is not None:
            offset, length = byte_range
            data = os.pread(fd, length, offset)
            if len(data) != min(length, expected_size - offset):
                raise CatalogError('original_changed_during_read')
        after=os.fstat(fd)
        if (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns) != (
            after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
            raise CatalogError('original_changed_during_verify')
        if digest.hexdigest()!=expected_sha:
            raise CatalogError('original_sha256_mismatch')
        if byte_range is not None:
            return data
        return {'original_verified':True,'size_bytes':before.st_size,'sha256':expected_sha}
    finally:
        os.close(fd)



def conversation(req):
    cid=req.get('conversation_id')
    if not isinstance(cid,str):
        raise CatalogError('invalid_conversation_id')
    try:
        if str(uuid.UUID(cid)) != cid: raise ValueError()
    except ValueError:
        raise CatalogError('invalid_conversation_id') from None
    limit=req.get('limit',100)
    if type(limit) is not int or not 1<=limit<=200:
        raise CatalogError('invalid_limit')
    selected = req.get("occurrence_ids")
    actor, account = req.get("actor_id"), req.get("account_id")
    pending = []
    with connect() as db:
        if selected is not None:
            if not isinstance(selected, list) or len(selected) > 100:
                raise CatalogError("invalid_attachment_selection")
            ids = [occurrence_id(value) for value in selected]
            if len(set(ids)) != len(ids):
                raise CatalogError("invalid_attachment_selection")
            rows = db.execute("SELECT " + CARD_COLUMNS + """ FROM public.hermes_ext_file_catalog c
              WHERE source_kind='workspace' AND conversation_ref=%s AND occurrence_id=ANY(%s::uuid[])""",
                              (cid, ids)).fetchall()
            by_id = {row["occurrence_id"]: row for row in rows}
            if set(ids) != set(by_id):
                raise CatalogError("attachment_not_found")
            rows = [by_id[oid] for oid in ids]
            truncated = False
        else:
            rows = db.execute("SELECT " + CARD_COLUMNS + """ FROM public.hermes_ext_file_catalog c
              WHERE source_kind='workspace' AND conversation_ref=%s
              ORDER BY created_at DESC,occurrence_id DESC LIMIT %s""",(cid,limit + 1)).fetchall()
            truncated = len(rows) > limit
            rows = rows[:limit]
            if type(account) is int and isinstance(actor, str):
                pending = db.execute("""SELECT upload_id,original_name,declared_mime,expected_size,
                  client_last_modified,expected_sha256,received_bytes,state,error_code,actor_id,account_id
                  FROM public.hermes_ext_file_upload_jobs
                  WHERE conversation_id=%s AND account_id=%s AND actor_id=%s
                    AND state IN ('uploading','finalizing','failed')
                  ORDER BY created_at DESC,upload_id DESC LIMIT 100""",(cid,str(account),actor)).fetchall()
    return {'status':'ok','conversation_id':cid,'items':[row_info(r, brief=True) for r in rows],
            'pending_uploads':[{'upload_id':str(r['upload_id']),'filename':r['original_name'],
              'mime_type':r['declared_mime'],'size_bytes':r['expected_size'],'sha256':r['expected_sha256'],
              'last_modified_ms':r['client_last_modified'],'received_bytes':r['received_bytes'],
              'state':r['state'],'error_code':r['error_code'],'actor_id':r['actor_id'],
              'account_id':r['account_id']} for r in pending],
            'count':len(rows),'truncated':truncated}


def _mtproto_identity(row):
    loc = row['original_locator']
    identity = {'owner':int(loc['owner']), 'peer':int(loc['peer']),
                'message_id':int(loc['message_id']), 'version':int(loc['version']),
                'source_sha256':row['sha256']}
    if row['source_kind'] == 'workspace':
        identity['catalog_occurrence_id'] = str(row['occurrence_id'])
    return identity


def _source_adapter(row):
    adapter = (row['original_locator'] or {}).get('adapter')
    if not adapter and row['source_kind'] == 'workspace' and (
        row['source_status'] == 'transcribed_original_removed'
        or (row['source_metadata'] or {}).get('stt_retention_state') == 'retired'
    ):
        raise CatalogError('original_removed_after_transcription')
    return adapter


def _read_temporary_media(row, byte_range=None):
    loc = row['original_locator']
    upload_id = _uuid_filter(loc.get('upload_id'), 'temporary_media_locator_invalid')
    device, inode = loc.get('device'), loc.get('inode')
    if (row['source_kind'] != 'workspace' or upload_id is None or str(upload_id) != row['source_ref']
            or loc.get('sha256') != row['sha256'] or type(device) is not int or device < 0
            or type(inode) is not int or inode <= 0):
        raise CatalogError('temporary_media_locator_invalid')
    try:
        return _hash_path(BOT_ROOT / '.media-pending' / str(upload_id), row['sha256'],
                          row['size_bytes'], byte_range=byte_range, private_identity=(device, inode))
    except OSError:
        raise CatalogError('temporary_media_original_unavailable') from None


def verify(row):
    digest=row['sha256']
    size=row['size_bytes']
    if digest is None or size is None:
        raise CatalogError('original_not_registered')
    loc=row['original_locator'] or {}
    adapter = _source_adapter(row)
    if adapter in ('bot_cas','workspace_cas'):
        path=BOT_ROOT/digest[:2]/digest
        result=_hash_path(path,digest,size)
    elif adapter == 'workspace_media_temp':
        _read_temporary_media(row)
    elif adapter=='mtproto_broker':
        sys.path.insert(0,str(CONTACT_STORE))
        from materials_protocol import call
        try:
            result=call(dict(_mtproto_identity(row), action='verify'))
        except Exception as exc:
            raise CatalogError(getattr(exc,'code','mtproto_broker_unavailable')) from None
        if result.get('original_verified') is not True or result.get('source_sha256')!=digest or result.get('size_bytes')!=size:
            raise CatalogError('mtproto_original_verification_failed')
    elif adapter=='chatgpt_bridge':
        sys.path.insert(0,str(CHATGPT_BRIDGE))
        from materials import Materials
        try:
            material_api=Materials()
            getter=getattr(material_api,'get',None) or getattr(material_api,'info',None)
            if getter is None: raise CatalogError('chatgpt_info_unavailable')
            result=getter(str(loc['material_id']))
        except Exception as exc:
            raise CatalogError(getattr(exc,'code','chatgpt_original_verification_failed')) from None
        result_sha=result.get('sha256') or result.get('content_sha256')
        result_size=result.get('content_bytes') if result.get('content_bytes') is not None else result.get('byte_count')
        if result.get('path') and result_sha==digest and result_size==size:
            _hash_path(Path(result['path']),digest,size)
        elif result.get('integrity')!='verified' or result_sha!=digest or result_size!=size:
            raise CatalogError('chatgpt_original_verification_failed')
    else:
        raise CatalogError('original_adapter_unavailable')
    return {'status':'ok','occurrence_id':str(row['occurrence_id']),'object_key':row['object_key'],
            'adapter':adapter,'original_verified':True,'size_bytes':size,'sha256':digest,
            **({'original_path':str(BOT_ROOT/digest[:2]/digest)} if adapter in ('bot_cas','workspace_cas') else {})}


def verify_action(req):
    ident=occurrence_id(req.get('occurrence_id'))
    with connect() as db:
        row=get_row(db,ident)
    return verify(row)


def read_original(row, offset, limit):
    """Return bounded original bytes tied to the catalogue version and digest."""
    digest, size = row['sha256'], row['size_bytes']
    if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest) or type(size) is not int:
        raise CatalogError('original_not_registered')
    if offset > size:
        raise CatalogError('offset_out_of_range')
    locator = row['original_locator'] or {}
    adapter = _source_adapter(row)
    if adapter in ('bot_cas', 'workspace_cas'):
        data = _hash_path(BOT_ROOT / digest[:2] / digest, digest, size, byte_range=(offset, limit))
    elif adapter == 'workspace_media_temp':
        data = _read_temporary_media(row, (offset, limit))
    elif adapter == 'mtproto_broker':
        sys.path.insert(0, str(CONTACT_STORE))
        from materials_protocol import MaterialError, call
        ident = _mtproto_identity(row)
        try:
            page = call(dict(ident, action='read_chunk', offset=offset, length=limit))
            if (page.get('status') != 'ok' or page.get('offset') != offset or page.get('size_bytes') != size
                    or page.get('source_sha256') != digest
                    or any(page.get(key) != ident[key] for key in ('owner','peer','message_id','version'))):
                raise CatalogError('mtproto_original_verification_failed')
            data = base64.b64decode(page['data'], validate=True)
        except CatalogError:
            raise
        except MaterialError as exc:
            raise CatalogError(str(exc)) from None
        except Exception:
            raise CatalogError('mtproto_broker_unavailable') from None
        if len(data) != min(limit, size-offset):
            raise CatalogError('original_changed_during_read')
    elif adapter == 'chatgpt_bridge':
        sys.path.insert(0, str(CHATGPT_BRIDGE))
        from materials import Materials
        try:
            page = Materials().read(str(locator['material_id']), offset=offset, limit=limit)
            data = base64.b64decode(page['data_b64'], validate=True)
        except Exception as exc:
            raise CatalogError(getattr(exc,'code','chatgpt_original_read_failed')) from None
        if (page.get('material_id') != str(locator['material_id']) or page.get('total_bytes') != size
                or page.get('sha256') != digest or page.get('chunk_sha256') != hashlib.sha256(data).hexdigest()
                or page.get('offset') != offset or page.get('next_offset') != offset + len(data)
                or len(data) > min(limit, size-offset) or (not data and offset < size)):
            raise CatalogError('original_changed_during_read')
    else:
        raise CatalogError('original_adapter_unavailable')
    end = offset + len(data)
    result = {'status':'ok','occurrence_id':str(row['occurrence_id']), 'representation':'original',
              'adapter':adapter,'original_verified':True,'sha256':digest,'size_bytes':size,
              'offset_unit':'bytes','offset':offset,'next_offset':end,'eof':end==size,
              'data_b64':base64.b64encode(data).decode('ascii')}
    try:
        text = data.decode('utf-8')
        if text.isprintable() or all(c.isprintable() or c in '\n\r\t' for c in text):
            result['text'] = text
    except UnicodeDecodeError:
        pass
    return result


def read_locator(row, locator, offset, limit):
    """Address a parser part (e.g. a PDF page or sheet row) in a verified original."""
    ident = str(row['occurrence_id'])
    if not isinstance(locator, str) or not locator.strip() or len(locator) > 1024:
        raise CatalogError('invalid_part_locator')
    original = materialize({'occurrence_id':ident})
    try:
        sys.path.insert(0,str(CONTACT_STORE))
        from document_parser import extract_isolated
        parsed = extract_isolated(Path(original['path']), name=row['original_name'], mime=row['mime_type'], python_executable=PARSER_PYTHON)
        part = next((p for p in parsed.get('parts', []) if p.get('locator') == locator), None)
        if part is None:
            status = parsed.get('status')
            return {'status':status if status in {'unsupported','failed'} else 'partial',
                    'reason':parsed.get('error_type') or 'part_not_found',
                    'occurrence_id':ident,'locator':locator,'original_verified':True}
        content = part.get('text') or ''
        if offset > len(content):
            raise CatalogError('offset_out_of_range')
        text = content[offset:offset+limit]
        result = {'status':'partial' if part.get('needs_ocr') else 'ok',
                  'occurrence_id':ident,'locator':locator,'text':text,'offset_unit':'characters',
                  'offset':offset,'next_offset':offset+len(text),'total_chars':len(content),
                  'eof':offset+len(text)==len(content),'original_verified':True}
        if part.get('needs_ocr'):
            result['reason'] = 'vision_or_ocr_required'
        return result
    finally:
        if original.get('temporary'):
            cleanup({'temp_id':original['temp_id']})


def _read_transcript(db, row, offset, limit):
    """Read only the published PostgreSQL transcript for this exact Workspace upload."""
    ident = str(row['occurrence_id'])
    if row['source_kind'] != 'workspace' or (row['source_metadata'] or {}).get('retention') != 'temporary_until_transcribed':
        raise CatalogError('workspace_transcript_unavailable')
    if offset >= 2147483647:
        raise CatalogError('offset_out_of_range')
    source_id = _uuid_filter(row['source_ref'], 'workspace_transcript_source_invalid')
    result = db.execute("""
        SELECT j.job_id, j.state, j.model, j.pipeline, j.reason, j.transcript_sha256,
               ss.state AS retention_state,
               (j.state='complete' AND ss.verified_result_sha256=j.transcript_sha256) AS verified,
               CASE WHEN j.state='complete' AND ss.verified_result_sha256=j.transcript_sha256
                    THEN length(j.transcript) END AS total_chars,
               CASE WHEN j.state='complete' AND ss.verified_result_sha256=j.transcript_sha256
                    THEN substring(j.transcript FROM %s FOR %s) END AS chunk
        FROM public.hermes_ext_workspace_stt_sources ss
        JOIN public.hermes_ext_workspace_stt_jobs j ON j.job_id=ss.job_id
        WHERE ss.occurrence_id=%s AND ss.source_kind='workspace_upload' AND ss.source_id=%s
          AND ss.upload_id=ss.source_id AND j.source_sha256=%s AND j.size_bytes=%s
        """, (offset + 1, limit, ident, source_id, row['sha256'], row['size_bytes'])).fetchone()
    value = {'occurrence_id':ident, 'representation':'transcript', 'sha256':row['sha256'],
             'original_verified':False}
    if result is None:
        return {**value, 'status':'partial', 'complete':False, 'reason':'transcript_not_registered'}
    value.update(stt_job_id=str(result['job_id']), stt_state=result['state'],
                 method='speech_transcription', model=result['model'], pipeline=result['pipeline'],
                 retention_state=result['retention_state'])
    if not result['verified']:
        state = result['state']
        return {**value, 'complete':False, 'status':{'no_audio':'unsupported','failed':'failed'}.get(state,'partial'),
                'reason':result['reason'] or ('transcript_verification_pending' if state == 'complete' else state)}
    if offset > result['total_chars']:
        raise CatalogError('offset_out_of_range')
    chunk = result['chunk']
    end = offset + len(chunk)
    return {**value,'status':'ok','complete':True,'transcript_verified':True,
            'transcript_sha256':result['transcript_sha256'],'text':chunk,'offset_unit':'characters',
            'offset':offset,'next_offset':end,'total_chars':result['total_chars'],'eof':end==result['total_chars']}


def read_text(req):
    ident=occurrence_id(req.get('occurrence_id'))
    offset=req.get('offset',0); limit=req.get('limit',12000)
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1<=limit<=20000:
        raise CatalogError('invalid_read_range')
    with connect() as db:
        row=get_row(db,ident)
        representation = req.get('representation','extraction')
        if representation == 'original':
            if req.get('locator') is not None:
                raise CatalogError('original_uses_byte_offsets')
            return read_original(row, offset, limit)
        if representation == 'transcript' or (representation == 'extraction' and row['source_kind'] == 'workspace'
                and (row['source_metadata'] or {}).get('retention') == 'temporary_until_transcribed'):
            if req.get('locator') is not None:
                raise CatalogError('transcript_uses_character_offsets')
            return _read_transcript(db, row, offset, limit)
        if representation != 'extraction':
            raise CatalogError('invalid_representation')
        if req.get('locator') is not None:
            return read_locator(row,req['locator'],offset,limit)
        source_kind=row['source_kind']
        if source_kind=='telegram_bot':
            meta=row['source_metadata'] or {}
            doc_id=meta.get('document_id')
            version=meta.get('version')
            if not doc_id:
                parts=row['source_ref'].split(':')
                doc_id,version=parts[0],int(parts[1])
            parts=db.execute('''SELECT part_index,locator,text_content,needs_ocr,metadata
              FROM public.bot_document_parts WHERE document_id=%s AND version=%s ORDER BY part_index''',
              (doc_id,version)).fetchall()
            pages=[]
            remaining=offset
            requested=limit
            total_chars=sum(len(part['text_content'] or '') for part in parts)
            needs_ocr=any(bool(part['needs_ocr']) for part in parts)
            for part in parts:
                text=part['text_content'] or ''
                if remaining>=len(text):
                    remaining-=len(text); continue
                chunk=text[remaining:remaining+limit]
                if chunk:
                    pages.append({'part_index':part['part_index'],'text':chunk,'needs_ocr':part['needs_ocr']})
                limit-=len(chunk); remaining=0
                if limit<=0: break
            next_offset=offset+sum(len(page['text']) for page in pages)
            if not pages and not total_chars:
                result={'status':'partial','reason':'no_extracted_text','original_available':bool(row['sha256'])}
                if needs_ocr and row['sha256']:
                    result.update({k:v for k,v in verify(row).items() if k in ('original_path','original_verified')})
                    result['reason']='vision_or_ocr_required'
                return result
            result={'status':'ok','occurrence_id':str(ident),'parts':pages,'offset':offset,
                    'next_offset':next_offset,'total_chars':total_chars,'eof':next_offset>=total_chars,
                    'offset_unit':'characters',
                    'notice':'Извлечённый текст — производное представление; для точной проверки используй оригинал.'}
            if needs_ocr and row['sha256']:
                checked=verify(row)
                result.update({'needs_ocr':True,'original_path':checked.get('original_path'),
                               'original_verified':True})
            return result
        content=row['extracted_text'] or ''
        if not content and (row['original_locator'] or {}).get('adapter') == 'chatgpt_bridge':
            sys.path.insert(0,str(CHATGPT_BRIDGE))
            try:
                # Verify the bridge-owned original before reading its extracted bytes.
                verify(row)
                from materials import Materials
                page=Materials().read(str(row['original_locator']['material_id']),offset=offset,limit=min(limit*4,65536))
                if page.get('text') is not None:
                    return {'status':'ok','occurrence_id':str(ident),'offset':page['offset'],
                            'next_offset':page['next_offset'],'total_bytes':page['total_bytes'],
                            'offset_unit':'bytes','text':page['text'],'eof':page['eof']}
                return {'status':'partial','reason':'binary_original','original_available':True,
                        'sha256':row['sha256'],'size_bytes':row['size_bytes']}
            except Exception as exc:
                return {'status':'partial','reason':'chatgpt_read_unavailable','error_type':type(exc).__name__}
        if not content and (row['original_locator'] or {}).get('adapter') in ('bot_cas','workspace_cas'):
            if row['object_key']:
                with connect() as db:
                    cached=db.execute('''SELECT text_content,structured_content,state,complete,method,method_version
                      FROM public.hermes_ext_file_derivatives WHERE object_key=%s AND source_sha256=%s
                        AND kind='extraction' ORDER BY version DESC LIMIT 1''',
                      (row['object_key'],row['sha256'])).fetchone()
                if cached and cached['text_content']:
                    content=cached['text_content']
                    if offset>=len(content):
                        return {'status':'ok','occurrence_id':str(ident),'offset':offset,
                                'next_offset':offset,'total_chars':len(content),'text':'','eof':True,
                                'extraction_state':cached['state'],'complete':cached['complete'],
                                'method':cached['method'],'method_version':cached['method_version']}
                    chunk=content[offset:offset+limit]
                    return {'status':'ok','occurrence_id':str(ident),'offset':offset,
                            'next_offset':offset+len(chunk),'total_chars':len(content),'text':chunk,
                            'eof':offset+len(chunk)>=len(content),'offset_unit':'characters',
                            'extraction_state':cached['state'],'complete':cached['complete'],
                            'method':cached['method'],'method_version':cached['method_version']}
            checked=verify(row)
            path=Path(checked['original_path'])
            sys.path.insert(0,str(CONTACT_STORE))
            try:
                from document_parser import extract_isolated
                parsed=extract_isolated(path,name=row['original_name'],mime=row['mime_type'], python_executable=PARSER_PYTHON)
                parts=parsed.get('parts',[]) if isinstance(parsed,dict) else []
                content='\n'.join(part.get('text','') for part in parts if isinstance(part,dict))
                needs_ocr=any(bool(part.get('needs_ocr')) for part in parts if isinstance(part,dict))
                state=parsed.get('status','partial') if isinstance(parsed,dict) else 'failed'
                complete=bool(parsed.get('complete')) if isinstance(parsed,dict) else False
                if row['object_key'] and row['sha256']:
                    from psycopg.types.json import Jsonb
                    sql = ("INSERT INTO public.hermes_ext_file_derivatives"
                           "(object_key,source_sha256,kind,version,state,text_content,structured_content,"
                           "method,method_version,complete,created_by_kind,created_by_id)"
                           " VALUES(%s,%s,'extraction',1,%s,%s,%s,'document_parser',%s,%s,'hermes',NULL)"
                           " ON CONFLICT(object_key,source_sha256,kind,version) DO NOTHING")
                    with connect() as db:
                        db.execute(sql,(row['object_key'],row['sha256'],
                          state if state in {'complete','partial','unsupported','failed'} else 'partial',
                          content,Jsonb({'parts':parts,'needs_ocr':needs_ocr}),
                          str(parsed.get('version','unknown')) if isinstance(parsed,dict) else 'unknown',complete))
                if needs_ocr:
                    chunk=content[offset:offset+limit]
                    return {'status':'partial','reason':'vision_or_ocr_required','text':chunk,
                            'offset':offset,'next_offset':offset+len(chunk),'total_chars':len(content),
                            'eof':offset+len(chunk)>=len(content),'offset_unit':'characters',
                            'original_path':checked['original_path'],'original_verified':True}
                if not complete or state != 'complete':
                    chunk = content[offset:offset+limit]
                    return {'status':state if state in {'partial','unsupported','failed'} else 'partial',
                            'reason':parsed.get('error_type') or 'incomplete_extraction',
                            'occurrence_id':str(ident),'text':chunk,'offset':offset,
                            'next_offset':offset+len(chunk),'eof':offset+len(chunk)>=len(content),
                            'complete':False,'original_verified':True}
            except Exception as exc:
                return {'status':'partial','reason':'local_parser_unavailable','error_type':type(exc).__name__,
                        'original_path':checked.get('original_path'),'original_verified':True}
        if not content:
            return {'status':'partial','reason':'no_extracted_text','original_available':bool(row['sha256'])}
        chunk=content[offset:offset+limit]
        state = row['extraction_state']
        return {'status':state if state in {'partial','unsupported','failed'} else 'ok',
                'occurrence_id':str(ident),'offset':offset,'next_offset':offset+len(chunk),
                'offset_unit':'characters','total_chars':len(content),'text':chunk,'eof':offset+len(chunk)>=len(content)}



def materialize(req):
    ident=occurrence_id(req.get('occurrence_id'))
    with connect() as db:
        row=get_row(db,ident)
    checked=verify(row)
    adapter=checked['adapter']
    if adapter == 'workspace_media_temp':
        raise CatalogError('temporary_media_use_original_read_by_id')
    if adapter in ('bot_cas','workspace_cas'):
        return {'status':'ok','occurrence_id':str(ident),'path':checked['original_path'],
                'temporary':False,'original_verified':True,'sha256':row['sha256']}
    if adapter=='chatgpt_bridge':
        sys.path.insert(0,str(CHATGPT_BRIDGE))
        from materials import Materials
        material_api=Materials()
        getter=getattr(material_api,'get',None) or getattr(material_api,'info',None)
        if getter is None: raise CatalogError('chatgpt_info_unavailable')
        info=getter(str(row['original_locator']['material_id']))
        if not info.get('path'):
            raise CatalogError('inline_material_has_no_file_path')
        _hash_path(Path(info['path']),row['sha256'],row['size_bytes'])
        return {'status':'ok','occurrence_id':str(ident),'path':info['path'],
                'temporary':False,'original_verified':True,'sha256':row['sha256']}
    if adapter=='mtproto_broker':
        sys.path.insert(0,str(CONTACT_STORE))
        from materials_protocol import download
        temp_id=uuid.uuid4()
        destination=Path('/tmp')/('hermes_ext-file-read-'+str(temp_id))
        destination.mkdir(mode=0o700)
        os.chmod(destination,0o700)
        try:
            result=download(_mtproto_identity(row),destination)
            if (result.get('source_sha256') != row['sha256'] or result.get('size_bytes') != row['size_bytes']
                    or result.get('local_copy_verified') is not True):
                raise CatalogError('mtproto_original_verification_failed')
        except Exception as exc:
            try:
                for child in destination.iterdir(): child.unlink()
                destination.rmdir()
            except OSError: pass
            raise CatalogError(getattr(exc,'code','mtproto_download_failed')) from None
        return {'status':'ok','occurrence_id':str(ident),'path':result['local_path'],
                'temporary':True,'temp_id':str(temp_id),'original_verified':True,'sha256':row['sha256']}
    raise CatalogError('original_adapter_unavailable')


def cleanup(req):
    try:
        temp_id=uuid.UUID(str(req.get('temp_id')))
    except (ValueError,TypeError,AttributeError):
        raise CatalogError('invalid_temp_id') from None
    root=Path('/tmp')/('hermes_ext-file-read-'+str(temp_id))
    try:
        info=root.lstat()
    except FileNotFoundError:
        return {'status':'ok','cleaned':False,'already_absent':True}
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode & 0o077
            or root.is_symlink()):
        raise CatalogError('unsafe_temp_directory')
    entries=list(root.iterdir())
    if len(entries)>1 or any(e.is_symlink() or not e.is_file() or e.stat().st_uid!=os.geteuid() for e in entries):
        raise CatalogError('unsafe_temp_contents')
    for entry in entries: entry.unlink()
    root.rmdir()
    return {'status':'ok','cleaned':True}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--json',action='store_true')
    args=parser.parse_args()
    try:
        req=json.load(sys.stdin)
        action=req.get('action') if isinstance(req,dict) else None
        if action=='search': result=search(req)
        elif action=='conversation': result=conversation(req)
        elif action=='info': result=info(req)
        elif action=='verify': result=verify_action(req)
        elif action=='materialize': result=materialize(req)
        elif action=='cleanup': result=cleanup(req)
        elif action=='read': result=read_text(req)
        else: raise CatalogError('invalid_action')
        print(json.dumps(result,ensure_ascii=False,default=str,separators=(',',':')))
    except CatalogError as exc:
        print(json.dumps({'status':'error','error_type':exc.code},separators=(',',':')))
        raise SystemExit(2)
    except Exception as exc:
        print(json.dumps({'status':'error','error_type':type(exc).__name__},separators=(',',':')))
        raise SystemExit(3)

if __name__=='__main__':
    main()
