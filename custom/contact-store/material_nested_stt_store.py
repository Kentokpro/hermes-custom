"""Current-source child identities and canonical full transcripts for archive STT."""
import hashlib
import json
import re

from psycopg.types.json import Jsonb
from material_description_contract import ContractError, canonical
from material_nested_stt_reader import VERSION, REPLAY_CHARS, dependency

TABLE = 'public.hermes_ext_nested_stt_members'
TERMINAL = ('done', 'excluded', 'no_audio')


def key_for(row, locator, member_sha256, size_bytes):
    value = [VERSION, row['owner'], row['peer'], row['message_id'], row['version'],
             row['source_sha256'], locator, member_sha256, size_bytes]
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def snapshot(db, row):
    found = db.execute('''SELECT m.tg_message_id,m.media_type,m.body,m.direction,m.sent_at,
        a.version,a.source_sha256,a.source_id,a.kind,a.file_name,a.mime_type,a.size_bytes,
        c.history_enabled,c.policy FROM public.conversation_messages m
        JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
        JOIN public.hermes_ext_contact_materials a ON a.message_id=m.id
        WHERE m.id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
        AND a.version=%s AND a.source_sha256=%s AND a.kind=m.media_type
        AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=m.id AND n.version>a.version)''',
        (row['message_id'], row['owner'], row['peer'], row['version'], row['source_sha256'])).fetchone()
    if not found or not found[12] or found[13] != 'draft_only':
        raise ContractError('nested_stt_source_changed_or_denied')
    if found[1] != 'document':
        raise ContractError('nested_stt_parent_kind_changed')
    values = list(found[:12]); values[4] = values[4].isoformat()
    return {'fingerprint': hashlib.sha256(canonical(values).encode()).hexdigest()}


def load(db, key):
    found = db.execute("SELECT to_jsonb(n)-'transcript' FROM "+TABLE+' n WHERE child_key=%s', (key,)).fetchone()
    return found[0] if found else None


def proof_identity(row, part):
    proof = part.get('_server_nested_stt') or {}
    locator, sha, size = part.get('locator'), proof.get('source_sha256'), proof.get('size_bytes')
    if (proof.get('version') != VERSION or not isinstance(locator, str) or not 1 <= len(locator) <= 8192
            or not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{64}', sha)
            or type(size) is not int or size <= 0
            or type(proof.get('offset')) is not int or proof['offset'] < 0
            or not re.fullmatch('[a-z0-9_]{1,32}', str(proof.get('format', '')))):
        raise ContractError('nested_stt_invalid_dependency')
    return key_for(row, locator, sha, size), proof


def register(db, row, job, page):
    part = dependency(page)
    if not part:
        return None
    import material_description_store as descriptions
    if descriptions.begin(db, row) != job or job['stage'] != 0 or job['stage_done']:
        raise ContractError('nested_stt_description_cursor_changed')
    key, proof = proof_identity(row, part)
    found = load(db, key)
    current = snapshot(db, row)
    if found:
        if found['source_snapshot'] != current:
            raise ContractError('nested_stt_source_changed')
        return found
    if proof['offset'] or proof.get('state') or proof.get('extracted'):
        raise ContractError('nested_stt_unregistered_cursor')
    import os
    MODEL=os.getenv("HERMES_EXT_STT_MODEL","openai/whisper-large-v3-turbo")
    PIPELINE_VERSION="mp3-mono-16k-48k-600s-v1"
    db.execute('''INSERT INTO public.hermes_ext_nested_stt_members
      (child_key,owner_tg_user_id,peer_tg_user_id,message_id,source_version,parent_sha256,
       member_locator,member_sha256,size_bytes,media_format,source_cursor,source_snapshot,pipeline_version,model)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
      (key,row['owner'],row['peer'],row['message_id'],row['version'],row['source_sha256'],
       part['locator'],proof['source_sha256'],proof['size_bytes'],proof['format'],
       Jsonb(job['cursor']),Jsonb(current),PIPELINE_VERSION,MODEL))
    db.execute('''INSERT INTO public.stt_jobs(message_id,state) VALUES(%s,'pending')
      ON CONFLICT(message_id) DO UPDATE SET state='pending',retry_after=NULL,last_error_type=NULL,updated_at=now()
      WHERE stt_jobs.state NOT IN ('running','pending','retry')''',(row['message_id'],))
    return load(db, key)


def replay(db, row, page):
    part = dependency(page)
    if not part:
        return None
    key, proof = proof_identity(row, part)
    child = load(db, key)
    if not child or child['state'] not in TERMINAL:
        return None
    if child['source_snapshot'] != snapshot(db, row):
        raise ContractError('nested_stt_source_changed')
    result = dict(source_sha256=child['member_sha256'],size_bytes=child['size_bytes'],
                  offset=proof['offset'],state=child['state'],child_key=key)
    if child['state']=='done':
        # PostgreSQL substring avoids transferring/storing another full transcript
        # in the description workflow. The complete canonical speech stays in PG.
        value=db.execute('''SELECT substring(transcript FROM %s FOR %s),length(transcript)
          FROM public.hermes_ext_nested_stt_members WHERE child_key=%s''',
          (proof['offset']+1,REPLAY_CHARS,key)).fetchone()
        result.update(text=value[0],total_chars=value[1])
    else:
        result['reason']=child['last_error_type']
    return result


def hold(db, row, child):
    import material_description_store as descriptions
    if child['state'] in ('failed','uncertain'):
        return descriptions.block(db,row,'nested_stt_'+child['state'])
    db.execute('''UPDATE public.hermes_ext_material_description_jobs
      SET retry_after=now()+interval '15 seconds',error_type='nested_stt_pending',updated_at=now()
      WHERE message_id=%s AND source_version=%s AND state='pending' ''',(row['message_id'],row['version']))
    return dict(status='nested_stt_pending',retry_after=15,child_key=child['child_key'])


def has_exclusions(db,row):
    return bool(db.execute('''SELECT 1 FROM public.hermes_ext_nested_stt_members
      WHERE message_id=%s AND source_version=%s AND parent_sha256=%s
        AND state IN ('excluded','no_audio') LIMIT 1''',
        (row['message_id'],row['version'],row['source_sha256'])).fetchone())


def publication_ready(db,row):
    return not db.execute('''SELECT 1 FROM public.hermes_ext_nested_stt_members
      WHERE message_id=%s AND source_version=%s AND parent_sha256=%s
        AND state NOT IN ('done','excluded','no_audio') LIMIT 1''',
        (row['message_id'],row['version'],row['source_sha256'])).fetchone()


def record_terminal(db,row,job,page):
    """Advance a proved empty/no-audio child without creating an AI attempt."""
    part=dependency(page)
    if not part or part['_server_nested_stt'].get('state') not in ('excluded','no_audio'):
        return None
    import material_description_store as descriptions
    if descriptions.begin(db,row)!=job or job['stage']!=0 or job['stage_done']:
        raise ContractError('nested_stt_description_cursor_changed')
    if (job['source_complete'] is not True or page.get('source_complete') is not True
            or type(page.get('done')) is not bool or page.get('stage')!='describe'
            or page.get('allow_metadata_only') is not True or page.get('image_url') is not None
            or part.get('text')!='' or page.get('coverage')!=[part.get('locator')]
            or not isinstance(page.get('next_cursor'),dict) or page['next_cursor']==job['cursor']):
        raise ContractError('nested_stt_terminal_page_incomplete')
    raw_page={k:v for k,v in page.items() if k!='input_sha256'}
    if hashlib.sha256(canonical(raw_page).encode()).hexdigest()!=page.get('input_sha256'):
        raise ContractError('nested_stt_terminal_input_changed')
    unresolved=db.execute('''SELECT 1 FROM public.hermes_ext_material_description_parts
      WHERE message_id=%s AND source_version=%s
      AND ((stage=%s AND part_index=%s) OR state<>'done') LIMIT 1 FOR UPDATE''',
      (row['message_id'],row['version'],job['stage'],job['next_part'])).fetchone()
    if unresolved:raise ContractError('nested_stt_existing_attempt_requires_review')
    if page['done'] and not publication_ready(db,row):
        raise ContractError('nested_stt_unresolved_children')
    key,proof=proof_identity(row,part);child=load(db,key)
    if (not child or child['state']!=proof['state'] or child['last_error_type']!=proof.get('reason')
            or proof.get('child_key')!=key or child['source_snapshot']!=snapshot(db,row)):
        raise ContractError('nested_stt_terminal_changed')
    semantic=db.execute('''SELECT 1 FROM public.hermes_ext_material_description_parts
      WHERE message_id=%s AND source_version=%s AND stage=0 AND state='done'
      AND COALESCE(result->'provenance'->>'semantic_content_described','true')<>'false' LIMIT 1''',(row['message_id'],row['version'])).fetchone()
    excluded=bool(page['done'] and not semantic)
    db.execute('''UPDATE public.hermes_ext_material_description_jobs SET cursor=%s,stage_done=%s,
      state=CASE WHEN %s THEN 'excluded' ELSE state END,retry_after=NULL,
      error_type=CASE WHEN %s THEN 'nested_stt_no_recognized_content' ELSE NULL END,
      updated_at=now() WHERE message_id=%s AND source_version=%s''',
      (Jsonb(page['next_cursor']),page['done'],excluded,excluded,row['message_id'],row['version']))
    return dict(status='excluded' if excluded else 'nested_stt_terminal_recorded',model_calls=0,
                child_key=key,reason=child['last_error_type'])
