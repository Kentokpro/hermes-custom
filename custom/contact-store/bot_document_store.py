#!/usr/bin/env python3
"""Authenticated Gateway document persistence; no model calls or message sends.

Ingress identity must come from the authenticated Telegram event, never model text.
Managers in trusted control destinations can read across source chats and uploaders.
Other destinations retain their original source scope; no arbitrary original path is accepted.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import uuid
import document_projects as projects
import document_enrichment as enrichment
import document_stream_store as streaming

BOT_KEY='hermesagentprivatbot'
CONTROL_GROUP=-__HC_GROUP__
ACTORS=frozenset((__HC_ACCOUNT_A__,__HC_ACCOUNT_B__,__HC_ACCOUNT_C__,__HC_ACCOUNT_D__))
DSN='dbname=hermes_ext user=hermes host=/var/run/postgresql connect_timeout=5'
ROOT=Path('/var/lib/hermes_ext/bot-documents')
HOME=Path('/opt/hermes-profile')
PARSER_PYTHON='/opt/hermes_ext/document-parser/.venv/bin/python'
MAX_BYTES=None  # Compatibility export: complete source files have no product quota.
MAX_INPUT=128*1024
MAX_VISION_INPUT=1536*1024  # up to 100k code points, including JSON-escaped surrogate pairs
READ_CHARS=24000
IDENTITY=('bot_key','profile','chat_id','message_id','part_index')
WHERE='bot_key=%s AND profile=%s AND chat_id=%s AND message_id=%s AND part_index=%s'
SCOPE='d.bot_key=%s AND d.profile=%s AND d.chat_id=%s AND d.actor_tg_user_id=%s'

class DocumentError(ValueError):pass

def integer(value,low=0,high=2**63-1):
 if type(value) is not int or not low<=value<=high:raise DocumentError('invalid_integer')
 return value

def text(value,limit,pattern=None):
 if not isinstance(value,str) or '\x00' in value or len(value)>limit:raise DocumentError('invalid_text')
 if pattern and not re.fullmatch(pattern,value):raise DocumentError('invalid_text')
 return value

def validate(raw):
 if not isinstance(raw,dict):raise DocumentError('invalid_request')
 r=dict(raw)
 if r.get('action') not in ({'ingest','read','list','search','verify','inspect_original','source_lookup'} | projects.PROJECT_ACTIONS | enrichment.ACTIONS | streaming.CONTROL_ACTIONS):raise DocumentError('invalid_action')
 r['bot_key']=r.get('bot_key',BOT_KEY)
 if r['bot_key']!=BOT_KEY:raise DocumentError('invalid_bot')
 r['profile']=text(r.get('profile','default'),64,r'[A-Za-z0-9_.-]+')
 r['chat_id']=integer(r.get('chat_id'),-(2**63))
 if not r['chat_id']:raise DocumentError('invalid_chat')
 r['actor_tg_user_id']=integer(r.get('actor_tg_user_id'),1)
 if r['actor_tg_user_id'] not in ACTORS:raise DocumentError('actor_denied')
 if r['action'] in projects.PROJECT_ACTIONS:
  return projects.validate(r,is_manager_context(r),integer,text,DocumentError)
 if r['action'] in enrichment.ACTIONS:
  return enrichment.validate(r,integer,text,DocumentError)
 if r['action'] in streaming.CONTROL_ACTIONS:
  return streaming.validate_control(r,integer,text,DocumentError)
 if r['action']=='source_lookup':
  r['message_id']=integer(r.get('message_id'),1)
  r['part_index']=integer(r.get('part_index',0),0,1000)
  r['source_update_id']=integer(r.get('source_update_id'))
  r['source_sha256']=text(r.get('source_sha256'),64,'[0-9a-f]{64}')
  return r
 if r['action']=='ingest':
  r['message_id']=integer(r.get('message_id'),1)
  r['part_index']=integer(r.get('part_index',0),0,1000)
  r['source_update_id']=integer(r.get('source_update_id'))
  r['thread_id']=r.get('thread_id')
  if r['thread_id'] is not None:integer(r['thread_id'],1)
  if r.get('kind') not in ('document','photo'):raise DocumentError('invalid_kind')
  for name,limit,default in [('caption',32768,''),('file_name',1024,''),('mime_type',255,''),('source_path',4096,None)]:r[name]=text(r.get(name,default),limit)
 else:
  r['limit']=integer(r.get('limit',20),1,100)
  r['offset']=integer(r.get('offset',0),0,10000000)
  if r.get('project_id') is not None:
   if not is_manager_context(r):raise DocumentError('project_control_chat_required')
   try:r['project_id']=str(uuid.UUID(r['project_id']))
   except (ValueError,TypeError,AttributeError):raise DocumentError('invalid_project_id') from None
  if r['action'] in ('read','verify','inspect_original'):
   try:r['document_id']=str(uuid.UUID(r.get('document_id','')))
   except (ValueError,AttributeError,TypeError):raise DocumentError('invalid_document_id') from None
   r['part_offset']=integer(r.get('part_offset',0),0,500000)
   r['text_offset']=integer(r.get('text_offset',0),0,64*1024*1024)
  if r['action']=='search':
   r['query']=text(r.get('query'),256)
   if not r['query'].strip():raise DocumentError('empty_query')
 return r

def cache_roots(profile):
 homes=[HOME]
 if profile!='default':homes.append(HOME/'profiles'/profile)
 return [h/rel for h in homes for rel in ('cache/documents','cache/images','document_cache','image_cache')]

def no_symlink(path):
 if not path.is_absolute() or '..' in path.parts:raise DocumentError('source_denied')
 for p in (path,*path.parents):
  if p.is_symlink():raise DocumentError('source_denied')

def digest_file(path):
 h=hashlib.sha256()
 with path.open('rb') as source:
  for chunk in iter(lambda:source.read(1024*1024),b''):h.update(chunk)
 return h.hexdigest()

def open_source(path):
 """Walk every component with O_NOFOLLOW, preventing parent-symlink races."""
 directory=os.open('/',os.O_RDONLY|os.O_DIRECTORY)
 try:
  for component in path.parts[1:-1]:
   next_fd=os.open(component,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=directory)
   os.close(directory);directory=next_fd
  return os.open(path.name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
 finally:os.close(directory)

def original_path(sha):
 if not re.fullmatch('[0-9a-f]{64}',sha):raise DocumentError('invalid_digest')
 return ROOT/sha[:2]/sha

def save_original(source_path,profile):
 """Snapshot a non-symlink regular cached file; no user filename in storage path."""
 source=Path(source_path);no_symlink(source)
 if not any(source.is_relative_to(root) for root in cache_roots(profile)):raise DocumentError('source_denied')
 no_symlink(ROOT)
 if not ROOT.is_dir():raise DocumentError('original_store_not_provisioned')
 fd=open_source(source)
 tmp=None
 try:
  before=os.fstat(fd)
  if not stat.S_ISREG(before.st_mode):raise DocumentError('source_not_regular')
  sha=hashlib.sha256();size=0
  with os.fdopen(fd,'rb') as src,tempfile.NamedTemporaryFile(dir=ROOT,prefix='.ingest-',delete=False) as out:
   fd=None;tmp=Path(out.name)
   for chunk in iter(lambda:src.read(1024*1024),b''):
    size+=len(chunk)
    sha.update(chunk);out.write(chunk)
   after=os.fstat(src.fileno())
   if (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)!=(after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):raise DocumentError('source_changed')
   out.flush();os.fsync(out.fileno());os.fchmod(out.fileno(),0o600)
  hexdigest=sha.hexdigest();target=original_path(hexdigest)
  target.parent.mkdir(mode=0o700,exist_ok=True);no_symlink(target)
  try:os.link(tmp,target)
  except FileExistsError:
   if not target.is_file() or digest_file(target)!=hexdigest:raise DocumentError('original_integrity_mismatch')
  for parent in (target.parent,ROOT):
   directory=os.open(parent,os.O_RDONLY|os.O_DIRECTORY)
   try:os.fsync(directory)
   finally:os.close(directory)
  return hexdigest,size,target
 finally:
  if fd is not None:os.close(fd)
  if tmp is not None:tmp.unlink(missing_ok=True)

def is_manager_context(r):
 return r['actor_tg_user_id'] in ACTORS and r['chat_id'] in (r['actor_tg_user_id'],CONTROL_GROUP)

def scope(r):return tuple(r[k] for k in ('bot_key','profile','chat_id','actor_tg_user_id'))

def read_scope(r):
 if is_manager_context(r):return 'd.bot_key=%s',[r['bot_key']]
 return SCOPE,list(scope(r))


def claim(db,r,sha,size):
 key=tuple(r[k] for k in IDENTITY)
 did=str(uuid.uuid4())
 db.execute('''INSERT INTO public.bot_documents(document_id,bot_key,profile,chat_id,message_id,part_index,actor_tg_user_id,current_version,source_update_id)
 VALUES(%s,%s,%s,%s,%s,%s,%s,1,%s) ON CONFLICT DO NOTHING''',(did,*key,r['actor_tg_user_id'],r['source_update_id']))
 row=db.execute(f'''SELECT document_id,actor_tg_user_id,current_version,source_update_id FROM public.bot_documents WHERE {WHERE} FOR UPDATE''',key).fetchone()
 did,actor,version,update=row
 if actor!=r['actor_tg_user_id']:return {'status':'denied'}
 if r['source_update_id']<update:return {'status':'stale'}
 prior=db.execute('''SELECT source_sha256,status FROM public.bot_document_versions WHERE document_id=%s AND version=%s''',(did,version)).fetchone()
 if prior:
  if r['source_update_id']==update:
   if prior[0]!=sha:return {'status':'stale'}
   if prior[1]!='processing':return {'status':'cached','document_id':str(did),'version':version}
  else:
   db.execute("""UPDATE public.bot_document_versions SET status='failed',complete=false,error_type='source_superseded',updated_at=now()
    WHERE document_id=%s AND version=%s AND status='processing'""",(did,version))
   version+=1
 token=str(uuid.uuid4())
 db.execute('''INSERT INTO public.bot_document_versions(document_id,version,source_sha256,size_bytes,thread_id,kind,file_name,mime_type,caption,status,claim_token)
 VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,'processing',%s)
 ON CONFLICT(document_id,version) DO UPDATE SET claim_token=EXCLUDED.claim_token,updated_at=now()''',
 (did,version,sha,size,r['thread_id'],r['kind'],r['file_name'],r['mime_type'],r['caption'],token))
 db.execute('''UPDATE public.bot_documents SET current_version=%s,source_update_id=%s,updated_at=now() WHERE document_id=%s''',(version,r['source_update_id'],did))
 return {'status':'claimed','document_id':str(did),'version':version,'claim_token':token}

def parse_original(path,r):
 from document_parser import extract_isolated
 return extract_isolated(path,name=r['file_name'],mime=r['mime_type'],python_executable=PARSER_PYTHON)

def finish(db,claim,result):
 from psycopg.types.json import Jsonb
 did,version,token=claim['document_id'],claim['version'],claim['claim_token']
 row=db.execute('''SELECT d.current_version,v.claim_token FROM public.bot_documents d JOIN public.bot_document_versions v ON v.document_id=d.document_id AND v.version=%s WHERE d.document_id=%s FOR UPDATE OF d,v''',(version,did)).fetchone()
 if row is None or row[0]!=version or str(row[1])!=token:return False
 status=result.get('status');parts=result.get('parts',[])
 if status not in ('complete','needs_ocr','unsupported','failed') or not isinstance(parts,list):raise DocumentError('invalid_parser_result')
 if status=='complete' and (not result.get('complete') or any(p.get('needs_ocr') for p in parts)):raise DocumentError('invalid_parser_completeness')
 if len(parts)>500000:raise DocumentError('parser_parts_limit')
 for p in parts:
  if not isinstance(p,dict) or not isinstance(p.get('locator'),str) or not isinstance(p.get('text',''),str):raise DocumentError('invalid_parser_part')
  if streaming.contains_nul(p):raise DocumentError('document_contains_nul')
 for index,p in enumerate(parts):
  db.execute('''INSERT INTO public.bot_document_parts(document_id,version,part_index,locator,text_content,needs_ocr,metadata) VALUES(%s,%s,%s,%s,%s,%s,%s)''',
   (did,version,index,p['locator'],p.get('text',''),bool(p.get('needs_ocr')),Jsonb({k:v for k,v in p.items() if k not in ('locator','text','needs_ocr')})))
 db.execute('''UPDATE public.bot_document_versions SET status=%s,complete=%s,method=%s,method_version=%s,error_type=%s,parts_count=%s,updated_at=now() WHERE document_id=%s AND version=%s AND claim_token=%s''',
  (status,status=='complete',result.get('method'),result.get('version'),result.get('error_type'),len(parts),did,version,token))
 return True

def source_lookup(db,r,*,_refreshed=False):
 """Find a committed source by immutable ingress identity; never parse or write.

 Recovery cannot widen manager read privileges into another uploader's control.
 Exact update ID and SHA distinguish replay from a later edit of the same message.
 """
 row=db.execute('''SELECT d.document_id,d.current_version,d.message_id,d.part_index,d.source_update_id,
  v.source_sha256,v.status,v.complete,v.parts_count,v.error_type,v.method,v.method_version
  FROM public.bot_documents d JOIN public.bot_document_versions v
  ON (v.document_id,v.version)=(d.document_id,d.current_version)
  WHERE '''+SCOPE+''' AND d.message_id=%s AND d.part_index=%s
  AND d.source_update_id=%s AND v.source_sha256=%s''',
  (*scope(r),r['message_id'],r['part_index'],r['source_update_id'],r['source_sha256'])).fetchone()
 if row is None:return {'status':'not_found'}
 result=dict(zip(('document_id','version','message_id','part_index','source_update_id','source_sha256',
                  'status','complete','parts_count','error_type','method','method_version'),row))
 result['document_id']=str(result['document_id'])
 streaming.add_progress(db,result)
 progress=result.get('extraction_progress') or {}
 if (not _refreshed and progress.get('state')=='complete' and
     progress.get('source_version')==result['version'] and
     (progress.get('output_version') or 0)>result['version']):
  return source_lookup(db,r,_refreshed=True)
 return result

def stored_part_page(db,r,result,*,inline_metadata=False):
 offset=r.get('part_offset',0);text_offset=r.get('text_offset',0)
 rows=db.execute('''SELECT part_index,locator,substring(text_content from %s for %s),length(text_content),needs_ocr,metadata FROM public.bot_document_parts WHERE document_id=%s AND version=%s AND part_index>=%s ORDER BY part_index LIMIT 1''',
 (text_offset+1,READ_CHARS,result['document_id'],result['version'],offset)).fetchall()
 page={'parts':[],'next_part_offset':None,'next_text_offset':None}
 for index,locator,content,length,needs,meta in rows:
  if len(json.dumps(meta,ensure_ascii=False))>8000:meta={'omitted_from_response':True,'reason':'metadata_exceeds_response_budget'}
  part=dict(part_index=index,locator=locator,text=content,text_offset=text_offset,text_length=length,needs_ocr=needs)
  if inline_metadata:
   part.update({key:value for key,value in meta.items() if key not in part})
  else:part['metadata']=meta
  page['parts'].append(part)
  if text_offset+len(content)<length:page['next_part_offset']=index;page['next_text_offset']=text_offset+len(content)
  elif index+1<result['parts_count']:page['next_part_offset']=index+1;page['next_text_offset']=0
 return page

def read_document(db,r,*,_refreshed=False):
 condition,params=read_scope(r)
 row=db.execute('''SELECT d.document_id,d.current_version,d.message_id,v.kind,v.file_name,v.mime_type,v.caption,v.source_sha256,v.size_bytes,v.status,v.complete,v.parts_count,v.error_type,v.method,v.method_version
 FROM public.bot_documents d JOIN public.bot_document_versions v ON v.document_id=d.document_id AND v.version=d.current_version
 WHERE '''+condition+' AND d.document_id=%s',(*params,r['document_id'])).fetchone()
 if row is None:return {'status':'missing_or_denied'}
 result=dict(zip(('document_id','version','message_id','kind','file_name','mime_type','caption','source_sha256','size_bytes','status','complete','parts_count','error_type','method','method_version'),row))
 result['document_id']=str(result['document_id'])
 streaming.add_progress(db,result)
 progress=result.get('extraction_progress') or {}
 if (not _refreshed and progress.get('state')=='complete' and
     progress.get('source_version')==result['version'] and
     (progress.get('output_version') or 0)>result['version']):
  # Publication committed between the first SELECT and the progress read.
  return read_document(db,r,_refreshed=True)
 source=db.execute('''SELECT d.profile,d.chat_id,d.actor_tg_user_id,v.thread_id FROM public.bot_documents d
  JOIN public.bot_document_versions v ON v.document_id=d.document_id AND v.version=%s
  WHERE d.document_id=%s''',(result['version'],result['document_id'])).fetchone()
 result['source']=dict(zip(('profile','chat_id','actor_tg_user_id','thread_id'),source))
 result['access_scope']='manager_library' if is_manager_context(r) else 'source_chat'
 result['projects']=projects.projects_for_document(db,result['document_id']) if is_manager_context(r) else []
 if r['action'] in ('verify','inspect_original'):
  path=original_path(result['source_sha256']);no_symlink(path)
  result['original_verified']=path.is_file() and path.stat().st_size==result['size_bytes'] and digest_file(path)==result['source_sha256']
  if result['original_verified']:result['original_path']=str(path)
  if r['action']=='inspect_original' and result['original_verified']:
   progress=result.get('extraction_progress') or {}
   if result['method']==streaming.METHOD:
    # The published streamed extraction already belongs to this verified original.
    # Re-running the aggregate reader would report its historical size limit again.
    result['inspection']=dict(version=result['method_version'],method=result['method'],
      document_version=result['version'],status=result['status'],complete=result['complete'],
      error_type=result['error_type'],extraction_origin='stored_current_version',
      parts_count=result['parts_count'],**stored_part_page(db,r,result,inline_metadata=True))
    return result
   if progress.get('source_version')==result['version'] and progress.get('state') in ('pending','running','failed','stale','paused','cancelled'):
    result['inspection']=dict(version=streaming.VERSION,method=streaming.METHOD,
      document_version=result['version'],status='processing' if progress['state'] in ('pending','running') else progress['state'] if progress['state'] in ('paused','cancelled') else 'failed',
      complete=False,error_type=progress.get('error_type'),extraction_origin='durable_stream_job',
      extraction_progress=progress,parts=[],next_part_offset=None,next_text_offset=None)
    return result
   inspection=parse_original(path,result)
   parts=inspection.pop('parts',[]);offset=r.get('part_offset',0);text_offset=r.get('text_offset',0)
   inspection['parts']=[];inspection['next_part_offset']=None;inspection['next_text_offset']=None
   if offset<len(parts):
    p=dict(parts[offset]);content=p.get('text','');p['text']=content[text_offset:text_offset+READ_CHARS]
    p.update(part_index=offset,text_offset=text_offset,text_length=len(content))
    # Parser metadata may itself contain large cell values. Keep exact values in
    # extraction storage; avoid an unbounded read response.
    for key in list(p):
     if key not in ('locator','text','part_index','text_offset','text_length','needs_ocr') and len(json.dumps(p[key],ensure_ascii=False))>8000:
      p[key]={'omitted_from_response':True}
    inspection['parts']=[p]
    if text_offset+len(p['text'])<len(content):inspection['next_part_offset']=offset;inspection['next_text_offset']=text_offset+len(p['text'])
    elif offset+1<len(parts):inspection['next_part_offset']=offset+1;inspection['next_text_offset']=0
   result['inspection']=inspection
  return result
 result.update(stored_part_page(db,r,result))
 return result

def handle(db,raw):
 r=validate(raw)
 if r['action']=='source_lookup':return source_lookup(db,r)
 if r['action'] in streaming.CONTROL_ACTIONS:
  return streaming.control(db,r,sys.modules[__name__])
 if r['action'] in enrichment.ACTIONS:
  return enrichment.handle(db,r,sys.modules[__name__])
 if r['action'] in projects.PROJECT_ACTIONS:return projects.handle(db,r)
 if r['action']=='ingest':
  sha,size,path=save_original(r['source_path'],r['profile'])
  projects.lock_route(db,r)
  item=claim(db,r,sha,size)
  if item['status'] in ('claimed','cached'):projects.auto_link(db,r,item['document_id'])
  db.commit()
  if item['status'] in ('denied','stale'):return item
  if item['status']=='claimed':
   try:result=parse_original(path,r)
   except Exception:result=dict(status='failed',complete=False,parts=[],method='parser',version='unknown',error_type='parser_unavailable')
   try:saved=finish(db,item,result)
   except DocumentError as exc:
    db.rollback()
    saved=finish(db,item,dict(status='failed',complete=False,parts=[],method='parser',version=result.get('version'),error_type=str(exc)))
   if not saved:db.rollback();return {'status':'stale'}
  # Persist a recoverable limit and its durable job in the same transaction.
  # A process interruption cannot commit only the failure and lose the handoff.
  streaming.enqueue(db,{**r,**item,'action':'reprocess','source_sha256':sha},sys.modules[__name__])
  db.commit()
  result=read_document(db,{**r,**item,'action':'read','part_offset':0,'text_offset':0})
  if result.get('source_sha256')!=sha:return {'status':'stale'}
  if result.get('version')!=item['version']:
   progress=result.get('extraction_progress') or {}
   if not (progress.get('state')=='complete' and progress.get('source_version')==item['version'] and
           progress.get('output_version')==result.get('version')):return {'status':'stale'}
  return result
 if r['action'] in ('read','verify','inspect_original'):return read_document(db,r)
 condition,params=read_scope(r)
 if r.get('project_id'):
  condition+=' AND EXISTS(SELECT 1 FROM public.hermes_ext_project_documents l WHERE l.document_id=d.document_id AND l.project_id=%s)'
  params.append(r['project_id'])
 if r['action']=='search':
  condition+=' AND (strpos(lower(v.file_name),lower(%s))>0 OR strpos(lower(v.caption),lower(%s))>0 OR EXISTS(SELECT 1 FROM public.bot_document_parts p WHERE p.document_id=d.document_id AND p.version=d.current_version AND strpos(lower(p.text_content),lower(%s))>0))'
  params.extend([r['query']]*3)
 rows=db.execute('''SELECT d.document_id,d.message_id,d.current_version,v.file_name,v.status,v.complete,v.parts_count,
  d.profile,d.chat_id,d.actor_tg_user_id,v.thread_id FROM public.bot_documents d JOIN public.bot_document_versions v
  ON v.document_id=d.document_id AND v.version=d.current_version WHERE '''+condition+
  ' ORDER BY d.created_at DESC,d.document_id DESC LIMIT %s OFFSET %s',(*params,r['limit']+1,r['offset'])).fetchall()
 documents=[]
 for x in rows[:r['limit']]:
  item=dict(document_id=str(x[0]),message_id=x[1],version=x[2],file_name=x[3],status=x[4],complete=x[5],parts_count=x[6],
   source=dict(zip(('profile','chat_id','actor_tg_user_id','thread_id'),x[7:])))
  item['projects']=projects.projects_for_document(db,item['document_id']) if is_manager_context(r) else []
  streaming.add_progress(db,item)
  documents.append(item)
 return {'status':'ok','documents':documents,'access_scope':'manager_library' if is_manager_context(r) else 'source_chat',
  'next_offset':r['offset']+r['limit'] if len(rows)>r['limit'] else None}

def load_request(stream):
 data=stream.read(MAX_VISION_INPUT+1)
 if len(data)>MAX_VISION_INPUT:raise DocumentError('input_too_large')
 raw=json.loads(data)
 if len(data)>MAX_INPUT and not (isinstance(raw,dict) and raw.get('action')=='vision_finish'):
  raise DocumentError('input_too_large')
 return validate(raw)

def main():
 try:
  request=load_request(sys.stdin.buffer)
  import psycopg
  with psycopg.connect(DSN,options='-c statement_timeout=30000 -c lock_timeout=5000') as db:
   if request['action'] not in ({'ingest'} | projects.WRITE_ACTIONS | enrichment.ACTIONS):db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
   response=handle(db,request)
  print(json.dumps(response,ensure_ascii=False,default=str));return 0
 except DocumentError as exc:code=str(exc)
 except (ValueError,UnicodeError,RecursionError):code='invalid_json'
 except Exception:code='document_store_unavailable'
 print(json.dumps({'status':'error','error_type':code}));return 1

if __name__=='__main__':raise SystemExit(main())
