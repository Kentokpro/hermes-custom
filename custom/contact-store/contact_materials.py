"""MTProto materials linked to a conversation message. One existing Telethon client."""
import asyncio
from contextlib import contextmanager
import hashlib
import errno
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile
import time
import uuid
from telegram_material_policy import nonarchival_kind
import material_acquisition as acquisition

ROOT = Path('/var/lib/hermes_ext/telegram-bridge/material-originals')
PARSER = '/opt/hermes_ext/document-parser/.venv/bin/python'
STORAGE_RESERVE_BYTES = 1024**3  # Free disk reserve, not a source-file size limit.
ACTORS = {__HC_ACCOUNT_A__, __HC_ACCOUNT_B__, __HC_ACCOUNT_C__, __HC_ACCOUNT_D__}
CONTROL = -__HC_GROUP__

def identity(message, kind):
    media = getattr(message, 'photo' if kind == 'photo' else 'document', None)
    value = getattr(media, 'id', None)
    return str(value) if type(value) is int else None

def register(db, owner, peer, telegram_id, source_id, name='', mime=''):
    # Lock canonical message so concurrent import/replacement cannot allocate the same version.
    row = db.execute("""SELECT m.id,m.media_type FROM conversation_messages m
        JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND m.tg_message_id=%s
        AND c.policy='draft_only' AND c.history_enabled AND m.media_type IN ('photo','document')
        FOR UPDATE OF m""", (owner,peer,telegram_id)).fetchone()
    if not row:
        return None
    mid, kind = row
    prior = db.execute("""SELECT version,source_id,kind FROM hermes_ext_contact_materials
        WHERE message_id=%s ORDER BY version DESC LIMIT 1""", (mid,)).fetchone()
    if prior and prior[2] == kind and (prior[1] == source_id or not source_id):
        return mid,prior[0]
    version = prior[0]+1 if prior else 1
    db.execute("""INSERT INTO hermes_ext_contact_materials(message_id,version,source_id,kind,file_name,mime_type,status)
        VALUES(%s,%s,%s,%s,%s,%s,'pending')""", (mid,version,source_id or '',kind,name[:1024],mime[:255]))
    return mid,version

def register_message(db, owner, peer, message):
    if nonarchival_kind(message):
        return
    if not (message.photo or message.document) or message.voice or message.video_note or message.audio or message.video:
        return
    kind = 'document' if message.document else 'photo'
    media,name,mime,advertised=media_details(message,kind)
    register(db,owner,peer,message.id,identity(message,kind),name,mime)

def schedule_archive(db, owner, peer, limit):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('invalid_archive_limit')
    rows=db.execute("""SELECT m.tg_message_id FROM conversation_messages m JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND c.history_enabled AND c.policy='draft_only'
        AND m.media_type IN ('photo','document') AND NOT EXISTS(
          SELECT 1 FROM hermes_ext_contact_materials a WHERE a.message_id=m.id)
        ORDER BY m.tg_message_id LIMIT %s""",(owner,peer,limit)).fetchall()
    return sum(register(db,owner,peer,mid,None) is not None for mid, in rows)

def media_details(message,kind):
    """Metadata and downloaded object refer to the exact same Photo/Document."""
    media=getattr(message,'document' if kind=='document' else 'photo',None)
    if media is None:raise ValueError('source_media_missing')
    if kind=='document':
        name=next((getattr(a,'file_name') for a in getattr(media,'attributes',[])
            if isinstance(getattr(a,'file_name',None),str)), '')
        return media,name,getattr(media,'mime_type',None) or '',getattr(media,'size',None)
    from photo_selection import select_photo
    return media,'','image/jpeg',select_photo(media).expected_bytes


def private_root():
    info=ROOT.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode & 0o077:
        raise ValueError('original_directory_permissions')
    if any(p.is_symlink() for p in ROOT.parents):
        raise ValueError('original_directory_symlink')

class StorageUnavailable(Exception):
    pass

class OriginalWriter:
    def __init__(self, target):
        self.target=target
        self.sha=hashlib.sha256()
        self.size=0
    def write(self, chunk):
        if shutil.disk_usage(ROOT).free < STORAGE_RESERVE_BYTES+len(chunk):
            raise StorageUnavailable('storage_reserve')
        written=self.target.write(chunk)
        if written != len(chunk):
            raise OSError('short_write')
        self.sha.update(chunk)
        self.size+=written
        return written
    def tell(self):
        return self.size
    def flush(self):
        self.target.flush()

def keep_original(tmp, sha):
    target=ROOT/sha
    try:
        os.link(tmp,target)
    except FileExistsError:
        if target.is_symlink() or not target.is_file():
            raise ValueError('original_integrity_error')
        with target.open('rb') as f:
            if hashlib.file_digest(f,'sha256').hexdigest()!=sha:
                raise ValueError('original_integrity_error')
    fd=os.open(ROOT,os.O_RDONLY|os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)
    return target


def cleanup_abandoned(token):
    # claim() proved the old source session has ended before providing a token.
    # Remove only that lease's private temporary name; retained SHA files remain.
    if token is None:return
    if str(uuid.UUID(token))!=token:raise ValueError('temporary_lease_token')
    path=ROOT/('.incoming-'+token)
    try:info=path.lstat()
    except FileNotFoundError:return
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o077:
        raise ValueError('temporary_source_permissions')
    path.unlink()


@contextmanager
def temporary_original(token):
    if str(uuid.UUID(token))!=token:raise ValueError('temporary_lease_token')
    path=ROOT/('.incoming-'+token)
    fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_RDWR|os.O_NOFOLLOW,0o600)
    try:
        with os.fdopen(fd,'w+b') as stream:yield stream,path
    finally:path.unlink(missing_ok=True)

def set_error(db,item,state,error,*,retry_seconds=600,increment_attempt=True,diagnostic=None):
    if acquisition.current(db,item) is not None:
        db.execute("""UPDATE hermes_ext_contact_materials SET status=%s,error_type=%s,
          attempts=attempts+%s,retry_after=CASE WHEN %s='pending' THEN
            now()+(%s*interval '1 second') ELSE NULL END,updated_at=now()
          WHERE message_id=%s AND version=%s""",
          (state,error,1 if increment_attempt else 0,state,retry_seconds,item.message_id,item.version))
        acquisition.finish(db,item,'released' if state=='pending' else 'failed',error)
    else:acquisition.finish(db,item,'stale','source_changed_or_denied')
    if item.kind=='photo':
        from photo_recovery import record_acquisition
        record_acquisition(db,item,diagnostic)
    db.commit()


async def process(tg,db,owner,*,slot=0,connect=None):
    item=acquisition.claim(db,owner,slot)
    if item is None:return False
    heartbeat=asyncio.create_task(acquisition.heartbeat(connect,item)) if connect is not None else None
    mid,version,expected,peer,tid,kind,attempts=(item.message_id,item.version,item.source_id,
        item.peer,item.telegram_id,item.kind,item.attempts)
    diagnostic={}
    from photo_selection import select_photo, fingerprint as selection_fingerprint
    from photo_recovery import validate_acquisition, record_acquisition
    try:
        private_root()
        cleanup_abandoned(item.abandoned_token)
        if shutil.disk_usage(ROOT).free<STORAGE_RESERVE_BYTES:
            set_error(db,item,'pending','storage_reserve');return True
        await acquisition.wait_telegram(tg)
        validate_acquisition(db,item);db.commit()
        message=await tg.get_messages(peer,ids=tid)
        if not message or message.id!=tid or message.chat_id!=peer:
            set_error(db,item,'unavailable','source_unavailable');return True
        actual=identity(message,kind)
        if not actual or (expected and actual!=expected):
            set_error(db,item,'unavailable','source_changed');return True
        ignored_kind=nonarchival_kind(message)
        if ignored_kind:
            if acquisition.current(db,item) is not None:
                db.execute("UPDATE hermes_ext_contact_materials SET status='unsupported',error_type=%s,updated_at=now() WHERE message_id=%s AND version=%s",
                           ('nonarchival_'+ignored_kind,mid,version))
                db.execute('UPDATE conversation_messages SET media_type=%s WHERE id=%s',(ignored_kind,mid))
                acquisition.finish(db,item,'done','nonarchival_'+ignored_kind)
            else:acquisition.finish(db,item,'stale','source_changed_or_denied')
            db.commit();return True
        media,name,mime,advertised=media_details(message,kind)
        selection=select_photo(media) if kind=='photo' else None
        if selection is not None:
            diagnostic.update(selection=selection.evidence,selection_sha256=selection_fingerprint(selection),expected_bytes=selection.expected_bytes)
            validate_acquisition(db,item,selection)
        if acquisition.current(db,item) is None:
            db.rollback();return True
        validate_acquisition(db,item,selection)
        db.execute("""UPDATE hermes_ext_contact_materials
          SET source_id=%s,file_name=%s,mime_type=%s,advertised_size_bytes=%s,updated_at=now()
          WHERE message_id=%s AND version=%s""",
          (actual,name[:1024],mime[:255],advertised,mid,version))
        media_kind=('video' if mime.lower().startswith('video/') else
                    'audio' if mime.lower().startswith('audio/') else None)
        if kind=='document' and media_kind:
            db.execute('UPDATE conversation_messages SET media_type=%s WHERE id=%s',(media_kind,mid))
            db.execute("INSERT INTO stt_jobs(message_id,state) VALUES(%s,'pending') ON CONFLICT DO NOTHING",(mid,))
            db.execute("""UPDATE hermes_ext_contact_materials SET status='unsupported',
              error_type='routed_to_stt',retry_after=NULL,updated_at=now() WHERE message_id=%s AND version=%s""",(mid,version))
            acquisition.finish(db,item,'done','routed_to_stt');db.commit();return True
        db.commit()
        if isinstance(advertised,int) and advertised>0 and shutil.disk_usage(ROOT).free<advertised+STORAGE_RESERVE_BYTES:
            set_error(db,item,'pending','storage_reserve');return True
        if acquisition.current(db,item) is None:
            db.rollback();return True
        db.commit()
        await acquisition.wait_telegram(tg)
        if acquisition.current(db,item) is None:
            db.rollback();set_error(db,item,'unavailable','source_changed',diagnostic=diagnostic);return True
        validate_acquisition(db,item,selection);db.commit()
        with temporary_original(item.token) as (tmp,tmp_path):
            writer=OriginalWriter(tmp)
            try:
                if selection is None:
                    await tg.download_media(media,file=writer)
                else:
                    await tg.download_media(media,file=writer,thumb=selection.thumb)
            finally:
                if selection is not None:
                    diagnostic.update(actual_bytes=writer.size,download_sha256=writer.sha.hexdigest())
            tmp.flush();os.fsync(tmp.fileno())
            if writer.size==0 or (advertised is not None and writer.size!=advertised):
                raise ValueError('incomplete_download')
            sha=writer.sha.hexdigest()
            await acquisition.wait_telegram(tg)
            if acquisition.current(db,item) is None:
                db.rollback();set_error(db,item,'unavailable','source_changed',diagnostic=diagnostic);return True
            validate_acquisition(db,item,selection);db.commit()
            source=await tg.get_messages(peer,ids=tid)
            if (not source or source.chat_id!=peer or source.id!=tid
                or identity(source,kind)!=actual or acquisition.current(db,item) is None
                or (selection is not None and selection_fingerprint(select_photo(source.photo))!=selection_fingerprint(selection))):
                db.rollback();set_error(db,item,'unavailable','source_changed',diagnostic=diagnostic);return True
            validate_acquisition(db,item,selection)
            db.commit()
            path=await asyncio.to_thread(keep_original,str(tmp_path),sha)
        if acquisition.current(db,item) is None:
            db.rollback();return True
        validate_acquisition(db,item,selection)
        # Preserve successful bytes before the independent parser/model stage.
        # Old extracted text and parts remain untouched; no parser runs here.
        db.execute("""UPDATE hermes_ext_contact_materials SET source_id=%s,file_name=%s,mime_type=%s,
          original_path=%s,source_sha256=%s,size_bytes=%s,method='original:retained',
          method_version='attachment-description-v2',error_type='description_pending',
          retry_after=NULL,updated_at=now() WHERE message_id=%s AND version=%s""",
          (actual,name[:1024],mime[:255],str(path),sha,writer.size,mid,version))
        acquisition.finish(db,item,'done')
        if kind=='photo':record_acquisition(db,item,diagnostic)
        db.commit()
        return True
    except StorageUnavailable:
        db.rollback();set_error(db,item,'pending','storage_reserve',diagnostic=diagnostic);return True
    except Exception as error:
        db.rollback()
        if isinstance(error,OSError) and error.errno==errno.ENOSPC:
            set_error(db,item,'pending','storage_reserve',diagnostic=diagnostic);return True
        from telethon.errors import FloodWaitError
        if isinstance(error,FloodWaitError):
            acquisition.defer_telegram(tg,error.seconds)
            set_error(db,item,'pending','FloodWaitError',retry_seconds=error.seconds+5,increment_attempt=False,diagnostic=diagnostic)
            return True
        reason=str(error) if isinstance(error,ValueError) and str(error) in (
            'incomplete_download','source_media_missing','original_integrity_error',
            'original_directory_permissions','original_directory_symlink','photo_size_unavailable',
            'photo_recovery_acquisition_changed','photo_recovery_selection_changed','photo_recovery_visual_unresolved',
            'photo_recovery_description_exists') else type(error).__name__[:80]
        set_error(db,item,'pending' if attempts<2 else 'failed',reason,diagnostic=diagnostic);return True
    finally:
        if heartbeat is not None:
            heartbeat.cancel()
            await asyncio.gather(heartbeat,return_exceptions=True)
        acquisition.release(db,item)


def query(db, request):
    """For authenticated managing actors in a control destination; exact permitted owner/peer required."""
    actor=request.get('actor_tg_user_id')
    if actor not in ACTORS or request.get('chat_id') not in (actor,CONTROL):
        raise ValueError('access_denied')
    owner,peer=request.get('owner'),request.get('peer')
    if type(owner) is not int or type(peer) is not int:
        raise ValueError('invalid_contact')
    clause="""FROM hermes_ext_contact_materials a JOIN conversation_messages m ON m.id=a.message_id
    JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
    WHERE c.history_enabled AND c.policy='draft_only' AND c.owner_tg_user_id=%s AND c.peer_tg_user_id=%s
      AND m.media_type=a.kind AND NOT EXISTS(SELECT FROM hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)"""
    if request.get('action') in ('verify','read_original','read_fragment'):
        from materials_client import managing_request
        return managing_request(request)
    if request.get('action')=='list':
        before=request.get('before_message_id',2**63-1)
        if type(before) is not int or not 0<before<=2**63-1: raise ValueError('invalid_cursor')
        rows=db.execute("SELECT a.message_id,a.version,m.tg_message_id,a.file_name,CASE WHEN (public.hermes_ext_material_binary_excluded(m.id,a.version,a.source_sha256) OR public.hermes_ext_material_element_excluded(m.id,a.version,a.source_sha256) OR public.hermes_ext_nested_stt_excluded(m.id,a.version,a.source_sha256)) THEN 'excluded' ELSE a.status END,a.mime_type,a.size_bytes "+clause+
                        " AND a.message_id<%s ORDER BY a.message_id DESC LIMIT 21",(owner,peer,before)).fetchall()
        return {'status':'ok','columns':['message_id','version','tg_message_id','file_name','status','mime_type','size_bytes'],
                'rows':rows[:20],'next_before_message_id':rows[19][0] if len(rows)>20 else None}
    if request.get('action')=='search':
        q=request.get('query')
        if not isinstance(q,str) or not q.strip() or len(q)>256: raise ValueError('invalid_query')
        offset=request.get('before_message_id',2**63-1)
        if type(offset) is not int or not 0<offset<=2**63-1: raise ValueError('invalid_cursor')
        rows=db.execute("""SELECT a.message_id,a.version,m.tg_message_id,a.file_name,CASE WHEN (public.hermes_ext_material_binary_excluded(m.id,a.version,a.source_sha256) OR public.hermes_ext_material_element_excluded(m.id,a.version,a.source_sha256) OR public.hermes_ext_nested_stt_excluded(m.id,a.version,a.source_sha256)) THEN 'excluded' ELSE a.status END """ + clause + """
         AND a.message_id<%s AND (strpos(lower(a.text_content),lower(%s))>0 OR strpos(lower(a.file_name),lower(%s))>0)
         ORDER BY a.message_id DESC LIMIT 21""",(owner,peer,offset,q,q)).fetchall()
        return {'status':'ok','columns':['message_id','version','tg_message_id','file_name','status'],
                'rows':rows[:20],'next_before_message_id':rows[19][0] if len(rows)>20 else None}
    if request.get('action')=='read_transcript':
        from material_nested_stt_access import read_transcript
        return read_transcript(db,owner,peer,request.get('message_id'),request.get('version'),request.get('child_key'),request.get('offset',0))
    if request.get('action')!='read': raise ValueError('invalid_action')
    mid,version,offset=request.get('message_id'),request.get('version'),request.get('offset',0)
    if any(type(i) is not int or not 0<i<2**63 for i in (mid,version)) or type(offset) is not int or not 0<=offset<=2**31-24001:
        raise ValueError('invalid_cursor')
    r=db.execute("""SELECT m.tg_message_id,a.file_name,a.mime_type,a.kind,a.status,a.source_sha256,
     substring(a.text_content from %s for 24000),length(a.text_content),a.method,a.method_version """ + clause +
     " AND a.message_id=%s AND a.version=%s",(offset+1,owner,peer,mid,version)).fetchone()
    if r is None:return {'status':'missing_or_denied'}
    result=dict(zip(('tg_message_id','file_name','mime_type','kind','status','source_sha256','text','length','method','method_version'),r))
    result.update(owner=owner,peer=peer,message_id=mid,version=version,next_offset=offset+24000 if offset+24000<r[7] else None)
    result['content_kind']=('description' if result['method']=='ai:attachment-description'
                            else 'legacy_extraction' if result['length'] else 'pending')
    from material_description_contract import MODEL,REASONING,PIPELINE
    result['description_complete']=bool(result['status']=='complete'
        and result['method']=='ai:attachment-description' and result['method_version']==PIPELINE
        and result['length'] and db.execute('''SELECT 1 FROM public.hermes_ext_material_description_jobs
            WHERE message_id=%s AND output_version=%s AND source_sha256=%s
              AND state='complete' AND pipeline=%s AND model=%s AND reasoning=%s''',
            (mid,version,result['source_sha256'],PIPELINE,MODEL,REASONING)).fetchone())
    # An explicitly accepted one-time overview has a different provenance and
    # never claims full semantic source coverage. Existing nested speech and
    # exclusion guards below still take precedence.
    from material_description_overview import access_metadata as overview_metadata, METHOD_VERSION as OVERVIEW_VERSION
    if result['method']=='ai:attachment-description' and result['method_version']==OVERVIEW_VERSION:
        result.update(overview_metadata(db,mid,version))
    result['nested_media']=db.execute('SELECT public.hermes_ext_nested_stt_content(%s,%s,%s,false)',(mid,version,result['source_sha256'])).fetchone()[0]
    from material_binary_exclusion import note as binary_exclusion_note
    exclusion=binary_exclusion_note(db,mid,version,result['source_sha256'])
    import material_element_exclusion
    elements=material_element_exclusion.note(db,mid,version,result['source_sha256'])
    whole_nested=db.execute('SELECT public.hermes_ext_nested_stt_excluded(%s,%s,%s)',
        (mid,version,result['source_sha256'])).fetchone()[0]
    return material_element_exclusion.access_metadata(result,legacy=exclusion,elements=elements,
        nested=result['nested_media'],whole_nested=whole_nested)

def main():
    import psycopg
    raw=sys.stdin.buffer.read(8193)
    if len(raw)>8192: raise ValueError('request_too_large')
    request=json.loads(raw)
    with psycopg.connect('dbname=hermes_ext host=/var/run/postgresql',options='-c statement_timeout=30000') as db:
        if request.get('action')=='schedule_archive':
            if db.execute('SELECT current_user').fetchone()[0]!='nsbridge':
                raise ValueError('bridge_role_required')
            result={'scheduled':schedule_archive(db,request['owner'],request['peer'],request['limit'])}
        else:
            db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
            result=query(db,request)
    print(json.dumps(result,ensure_ascii=False))

if __name__=='__main__':
    try: main()
    except Exception as exc:
        print(json.dumps({'status':'error','error_type':type(exc).__name__}))
        sys.exit(1)

