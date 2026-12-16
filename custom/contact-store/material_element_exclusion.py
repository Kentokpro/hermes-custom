"""Verified opaque leaf exclusions; never a model result or a parser-error fallback.

The reader emits a source-bound proof. The broker records it before any model
claim while holding the normal source/job locks. Retained originals and already
completed model parts are unchanged. Only cursor and the terminal job status move.
"""
from __future__ import annotations
import hashlib
import re
import struct
import zlib
from pathlib import Path
from material_description_contract import ContractError, canonical

POLICY='diagnosed-opaque-binary-exclusion-v1'
PROOF_FIELD='_server_binary_exclusion'
TABLE='hermes_ext_material_element_exclusions'
REASON='unrecognized_binary_after_diagnostics'
DETAIL='Формат и смысл бинарного содержимого не определены после проверки сигнатур и полного текстового распознавания. Оригинал сохранён; элемент исключён из смысловой обработки.'
MAX_BLOCK_BYTES=16*1024*1024
SHA=re.compile(r'^[0-9a-f]{64}$')
AV_SUFFIXES=frozenset(('.mp3','.mp2','.mp1','.wav','.wave','.aif','.aiff','.aifc','.ogg','.oga','.ogv','.opus','.flac','.aac','.m4a','.m4b','.m4v','.mp4','.mov','.webm','.mkv','.avi','.wma','.wmv','.3gp','.3g2','.mpeg','.mpg','.ts','.mts','.m2ts','.amr','.ac3','.au','.snd','.caf'))

def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()

def _media_guard(header,row):
    mime=str(row.get('mime_type') or '').lower().split(';',1)[0]
    suffix=Path(row.get('file_name') or '').suffix.lower()
    return (mime.startswith(('audio/','video/')) or suffix in AV_SUFFIXES or
        header.startswith((b'ID3',b'fLaC',b'OggS',b'#!AMR',b'\x1aE\xdf\xa3',b'.snd',b'caff')) or
        (len(header)>=4 and header[0]==255 and header[1]&0xe0==0xe0
         and (header[1]>>3)&3!=1 and (header[1]>>1)&3!=0
         and header[2]>>4!=15 and (header[2]>>2)&3!=3) or
        (len(header)>=7 and header[0]==255 and header[1]&0xf6==0xf0
         and (header[2]>>2)&15<13) or
        (header[:4]==b'RIFF' and header[8:12] in (b'WAVE',b'AVI ')) or
        (header[:4]==b'FORM' and header[8:12] in (b'AIFF',b'AIFC')) or
        (len(header)>=12 and header[4:8]==b'ftyp'))

def _framed_binary(raw):
    """Recognize framing only; no undocumented interpretation of its arrays."""
    if not raw.startswith(bytes.fromhex('ca9a2dec')):return None
    import material_description_registry as registry
    offset=4;blocks=[]
    for _ in range(2):
        if len(raw)-offset<4:raise ContractError('opaque_container_invalid')
        length=struct.unpack_from('<I',raw,offset)[0];offset+=4
        if not length or length>len(raw)-offset:raise ContractError('opaque_container_invalid')
        compressed=raw[offset:offset+length];offset+=length
        try:
            decoder=zlib.decompressobj()
            plain=decoder.decompress(compressed,MAX_BLOCK_BYTES+1)
        except zlib.error as exc:raise ContractError('opaque_container_invalid') from exc
        if len(plain)>MAX_BLOCK_BYTES or decoder.unconsumed_tail:
            raise ContractError('opaque_container_expansion_limit')
        if not decoder.eof or decoder.unused_data:
            raise ContractError('opaque_container_invalid')
        # A readable embedded payload must get an adapter instead of exclusion.
        if plain and (registry._plain_text(plain) or _media_guard(plain[:64],{}) or
            plain.startswith((b'SQLite format 3\0',b'PK\x03\x04',b'%PDF-',b'\x89PNG\r\n\x1a\n',b'\xff\xd8\xff',b'Rar!',b'7z\xbc\xaf\x27\x1c'))):
            raise ContractError('binary_payload_requires_reader')
        blocks.append(dict(compressed_bytes=length,uncompressed_bytes=len(plain),
            uncompressed_sha256=hashlib.sha256(plain).hexdigest(),eof=True,checksum_verified=True))
    if offset!=len(raw):raise ContractError('opaque_container_invalid')
    return dict(framing='ca9a2dec-two-length-prefixed-zlib-v1',
        length_unit='compressed_bytes',blocks=blocks,trailing_bytes=0,semantic_content_recognized=False)

def reader_page(row,path,cursor=None):
    """Return None for every non-opaque family, including unsupported known types."""
    import material_description_registry as registry
    import material_description_reader as reader
    path=Path(path)
    with path.open('rb') as stream:header=stream.read(64)
    if _media_guard(header,row):return None
    route=registry.identify(path,row.get('file_name',''),row.get('mime_type',''))
    if route['classification']!='opaque_binary':return None
    if cursor is not None:raise ContractError('binary_exclusion_cursor_not_initial')
    diagnostic=registry.diagnose(row,path)
    if diagnostic.get('classification')!='opaque_binary':return None
    if diagnostic.get('diagnostics_complete') is not True:
        raise ContractError('binary_diagnostics_incomplete')
    if diagnostic.get('size_bytes',0)<=0:
        raise ContractError('binary_exclusion_empty_source')
    raw=path.read_bytes()
    if len(raw)!=diagnostic['size_bytes'] or hashlib.sha256(raw).hexdigest()!=diagnostic['source_sha256']:
        raise ContractError('source_changed')
    framing=_framed_binary(raw)
    if framing:diagnostic=dict(diagnostic,container_integrity=framing)
    proof=dict(version=1,policy=POLICY,reason=REASON,detail=DETAIL,
        leaf_locator='binary:source',diagnostic=diagnostic,diagnostic_sha256=digest(diagnostic))
    part=dict(locator='binary:source',text='',needs_ocr=False,**{PROOF_FIELD:proof})
    return reader._page([part],dict(v=reader.READER,mode='binary_exclusion',done=True),
        True,complete=True,metadata=True)

def validated(page,cursor):
    parts=page.get('parts')
    if not isinstance(parts,list) or not any(PROOF_FIELD in p for p in parts if isinstance(p,dict)):
        return None
    if len(parts)!=1 or not isinstance(parts[0],dict):raise ContractError('binary_exclusion_page_invalid')
    part=parts[0];proof=part.get(PROOF_FIELD)
    if (part.get('text')!='' or part.get('needs_ocr') is not False or page.get('image_url') is not None or
        page.get('source_complete') is not True or type(page.get('done')) is not bool or
        page.get('allow_metadata_only') is not True or page.get('stage')!='describe' or
        page.get('coverage')!=[part.get('locator')] or not isinstance(page.get('next_cursor'),dict) or
        page['next_cursor']==cursor):
        raise ContractError('binary_exclusion_page_invalid')
    required={'version','policy','reason','detail','leaf_locator','diagnostic','diagnostic_sha256'}
    if (not isinstance(proof,dict) or set(proof)!=required or proof['version']!=1 or
        proof['policy']!=POLICY or proof['reason']!=REASON or proof['detail']!=DETAIL or
        proof['leaf_locator']!='binary:source' or not isinstance(part.get('locator'),str) or
        not part['locator'].endswith('binary:source') or len(part['locator'])>16384):
        raise ContractError('binary_exclusion_proof_invalid')
    raw_page={k:v for k,v in page.items() if k!='input_sha256'}
    if digest(raw_page)!=page.get('input_sha256'):raise ContractError('binary_exclusion_input_changed')
    diag=proof['diagnostic']
    if (not isinstance(diag,dict) or digest(diag)!=proof['diagnostic_sha256'] or
        diag.get('version')!=registry_version() or diag.get('classification')!='opaque_binary' or
        diag.get('family')!='binary' or diag.get('reader_supported') is not False or
        diag.get('diagnostics_complete') is not True or diag.get('scope')!='standalone' or
        diag.get('content_interpreted') is not False or diag.get('executed') is not False or
        diag.get('reason')!='format_not_identified_after_signature_and_text_checks' or
        type(diag.get('size_bytes')) is not int or not 0<diag['size_bytes']<=MAX_BLOCK_BYTES or
        not SHA.fullmatch(str(diag.get('source_sha256',''))) or
        not SHA.fullmatch(str(diag.get('header_sha256',''))) or
        not isinstance(diag.get('signatures_checked'),list) or
        len(diag['signatures_checked'])<10 or len(canonical(diag))>16384):
        raise ContractError('binary_exclusion_diagnostic_invalid')
    return proof

def registry_version():
    import material_description_registry as registry
    return registry.VERSION

def has_exclusions(db,row):
    return bool(db.execute('''SELECT EXISTS(SELECT FROM public.hermes_ext_material_element_exclusions
        WHERE message_id=%s AND source_version=%s AND source_sha256=%s AND policy=%s)''',
        (row['message_id'],row['version'],row['source_sha256'],POLICY)).fetchone()[0])

def semantic_parts_exist(db,row):
    return bool(db.execute("""SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_parts
        WHERE message_id=%s AND source_version=%s AND stage=0 AND state='done'
        AND COALESCE(result->'provenance'->>'semantic_content_described','true')<>'false')""",
        (row['message_id'],row['version'])).fetchone()[0])

def record_before_claim(db,row,expected_job,page):
    """Transactional advance, no provider attempt, no model part, no publication."""
    proof=validated(page,expected_job.get('cursor'))
    if proof is None:return None
    if expected_job.get('stage')!=0 or expected_job.get('stage_done') is not False:
        raise ContractError('binary_exclusion_stage_invalid')
    from psycopg.types.json import Jsonb
    import material_description_store as store
    if not store.maintenance_open(db):return dict(status='draining',model_calls=0)
    job=store.begin(db,row)
    if canonical(job)!=canonical(expected_job):raise ContractError('description_progress_changed')
    if not job['source_complete']:raise ContractError('binary_exclusion_source_incomplete')
    key=(row['message_id'],row['version'])
    pending=db.execute("""SELECT stage,part_index,state FROM public.hermes_ext_material_description_parts
        WHERE message_id=%s AND source_version=%s AND
        ((stage=%s AND part_index=%s) OR state<>'done') FOR UPDATE""",
        (*key,job['stage'],job['next_part'])).fetchall()
    if pending:raise ContractError('binary_exclusion_existing_attempt_requires_review')
    active=db.execute("""SELECT 1 FROM public.hermes_ext_material_acquisition_jobs
        WHERE message_id=%s AND state IN ('pending','running','retry_wait')""",(row['message_id'],)).fetchone()
    if active:raise ContractError('binary_exclusion_acquisition_active')
    locator=page['parts'][0]['locator'];diag=proof['diagnostic']
    if locator=='binary:source' and (diag['source_sha256']!=row['source_sha256'] or diag['size_bytes']!=row['size_bytes']):
        raise ContractError('binary_exclusion_source_changed')
    position=digest(dict(cursor=job['cursor'],stage=job['stage'],next_part=job['next_part']))
    db.execute("""INSERT INTO public.hermes_ext_material_element_exclusions
        (message_id,source_version,source_sha256,position_sha256,locator,leaf_sha256,leaf_size,
         policy,reason,reason_detail,diagnostic,diagnostic_sha256,input_sha256,read_cursor,
         next_cursor,source_done)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (*key,row['source_sha256'],position,locator,diag['source_sha256'],diag['size_bytes'],
         POLICY,REASON,DETAIL,Jsonb(diag),proof['diagnostic_sha256'],page['input_sha256'],
         Jsonb(job['cursor']),Jsonb(page['next_cursor']),page['done']))
    if page['done']:
        import material_nested_stt_store as nested
        if not nested.publication_ready(db,row):
            raise ContractError('terminal_exclusion_dependencies_unresolved')
    terminal=page['done'] and not semantic_parts_exist(db,row)
    db.execute("""UPDATE public.hermes_ext_material_description_jobs
        SET cursor=%s,stage_done=%s,state=%s,error_type=NULL,updated_at=now()
        WHERE message_id=%s AND source_version=%s""",
        (Jsonb(page['next_cursor']),page['done'],'excluded' if terminal else 'pending',*key))
    return dict(status='excluded' if terminal else 'exclusion_saved',model_calls=0,
        provider_attempt_created=False,source_complete=False,original_retained=True,
        reason=REASON,next_step='finished_without_description' if terminal else 'continue_source')

def finish_without_semantic(db,row,page):
    """Finish only a complete terminal observation with no unresolved dependency."""
    if page.get('done') is not True or page.get('source_complete') is not True:
        return False
    if semantic_parts_exist(db,row):
        return False
    import material_nested_stt_store as nested
    if not (has_exclusions(db,row) or nested.has_exclusions(db,row)):
        return False
    unresolved=db.execute("""SELECT 1 FROM public.hermes_ext_material_description_parts
        WHERE message_id=%s AND source_version=%s AND state<>'done' LIMIT 1""",
        (row['message_id'],row['version'])).fetchone()
    if unresolved or not nested.publication_ready(db,row):
        raise ContractError('terminal_exclusion_dependencies_unresolved')
    changed=db.execute("""UPDATE public.hermes_ext_material_description_jobs
        SET state='excluded',error_type=NULL,updated_at=now()
        WHERE message_id=%s AND source_version=%s AND stage=0 AND stage_done
          AND source_complete AND output_version IS NULL
          AND state='blocked' AND error_type='source_without_semantic_content'""",
        (row['message_id'],row['version']))
    return changed.rowcount==1

def summary(db,row):
    count,total=db.execute("""SELECT count(*),COALESCE(sum(leaf_size),0)
        FROM public.hermes_ext_material_element_exclusions
        WHERE message_id=%s AND source_version=%s AND source_sha256=%s AND policy=%s""",
        (row['message_id'],row['version'],row['source_sha256'],POLICY)).fetchone()
    if not count:return None
    return dict(policy=POLICY,reason=REASON,detail=DETAIL,excluded_elements=count,
        excluded_bytes=int(total),source_version=row['version'],source_sha256=row['source_sha256'],
        original_retained=True,semantic_source_complete=False,
        exclusion_ledger=TABLE)

def nested_summary(members):
    """Summarize explicit speech exclusions; preserve their actual reasons."""
    members=members if isinstance(members,list) else []
    excluded=[m for m in members if m.get('state') in ('excluded','no_audio')]
    segments=sum(len(m.get('empty_segment_indexes') or []) for m in members
        if isinstance(m.get('empty_segment_indexes'),list))
    if not excluded and not segments:
        return None
    reasons=sorted({m['reason'] for m in excluded if isinstance(m.get('reason'),str) and m['reason']})
    return dict(reason='nested_media_without_recognized_speech',
        reasons=reasons,excluded_members=len(excluded),excluded_segments=segments,
        original_retained=True,semantic_source_complete=False,
        exclusion_ledger='hermes_ext_nested_stt_members')


def access_metadata(result,*,legacy=None,elements=None,nested=None,whole_nested=False):
    """Keep binary notes and canonical embedded speech visible together."""
    result=dict(result)
    nested=nested if isinstance(nested,list) else []
    result['nested_media']=nested
    speech=nested_summary(nested)
    if elements:
        result['exclusions']=elements
    if speech:
        result['nested_exclusions']=speech
    if legacy and (elements or speech):
        result['binary_exclusion']=legacy
    reasons=sorted({n['reason'] for n in (legacy,elements,speech) if n and n.get('reason')})
    whole=bool(legacy or (elements and elements.get('status')=='excluded') or whole_nested)
    pending=any(m.get('state') not in ('done','excluded','no_audio') for m in nested)
    if reasons:
        result['exclusion_reason']=reasons[0] if len(reasons)==1 else 'multiple_policy_exclusions'
        result['semantic_source_complete']=False
    if whole:
        # The legacy single-source shape remains compatible. New combined notes
        # refer to their separately visible ledgers and exact child outcomes.
        detail=legacy if legacy and not elements and not speech else dict(
            status='excluded',reason=result.get('exclusion_reason','nested_media_without_recognized_speech'),
            reasons=reasons,original_retained=True,semantic_source_complete=False)
        result.update(status='excluded',content_kind='policy_exclusion',
            description_complete=False,semantic_source_complete=False,
            processing_status='excluded',exclusion=detail,text='',length=0,next_offset=None)
    elif pending:
        result.update(description_complete=False,semantic_source_complete=False,
            processing_status='waiting_nested_media')
    elif reasons:
        result['processing_status']='completed_with_exclusions' if result.get('status')=='complete' else 'processing_with_exclusions'
    return result


def annotate_publication(db,row,part):
    binary=summary(db,row)
    members=db.execute('SELECT public.hermes_ext_nested_stt_content(%s,%s,%s,false)',
        (row['message_id'],row['version'],row['source_sha256'])).fetchone()[0]
    speech=nested_summary(members)
    part=dict(part)
    if members:
        # Full speech remains in its one canonical PG record, not duplicated here.
        part['nested_media']=members
    if binary:
        part['exclusions']=binary
        part['coverage_tree']=dict(part['coverage_tree'],excluded_elements=binary['excluded_elements'])
    if speech:
        part['nested_exclusions']=speech
        part['coverage_tree']=dict(part['coverage_tree'],
            excluded_nested_media=speech['excluded_members'],
            excluded_nested_segments=speech['excluded_segments'])
    if binary or speech:
        part.update(processing_status='completed_with_exclusions',semantic_source_complete=False)
        part['coverage_tree']=dict(part['coverage_tree'],semantic_source_complete=False)
    return part

def note(db,mid,version,sha):
    return db.execute('SELECT public.hermes_ext_material_element_exclusion_note(%s,%s,%s)',
        (mid,version,sha)).fetchone()[0]
