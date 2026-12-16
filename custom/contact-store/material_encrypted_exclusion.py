"""Explicit, evidence-based exclusion of encrypted retained attachments.

Run under the original owner's nsbridge identity. The caller supplies ordinary
scoped material identity, never a filesystem path. No inference/network calls.
Default dry-run proves encryption; confirm=True is an explicit destructive call.
DB content purge commits before file deletion, leaving a durable resumable
marker. Global acquisition/description fences guard the file-reference check.
"""
from __future__ import annotations
import os
import json
from pathlib import Path
import stat
import subprocess
import zipfile

from materials_broker import Originals, source
from materials_protocol import MaterialError

TABLE='hermes_ext_material_exclusions'
PARSER_PYTHON='/opt/hermes_ext/document-parser/.venv/bin/python'
FUNCTIONS=('public.hermes_ext_exclude_encrypted_material(bigint,integer,text,text,text)',
           'public.hermes_ext_encrypted_file_disposition(bigint,text,boolean)',
           'public.hermes_ext_apply_encrypted_exclusion()')


def encryption_proof(stream):
    """Recognized cryptographic protection, not an error-message heuristic."""
    stream.seek(0);magic=stream.read(8);stream.seek(0)
    if magic.startswith(b'PK'):
        try:
            with zipfile.ZipFile(stream) as archive:
                members=archive.infolist()
                # Encryption of any member makes this attachment excluded;
                # ordinary archive read errors never mean encryption.
                encrypted=[i for i in members if i.flag_bits & 1]
                if encrypted:return {'format':'zip','proof':'zip_member_encrypted_flag'}
        except (zipfile.BadZipFile,NotImplementedError,RuntimeError) as error:
            raise MaterialError('encryption_not_proven') from error
        raise MaterialError('not_encrypted')
    if magic.startswith(b'%PDF-'):
        try:
            import fitz
            try:descriptor=stream.fileno()
            except (AttributeError,OSError):descriptor=None
            # Real retained files are opened through their already verified
            # descriptor, avoiding an extra in-memory copy of a large PDF.
            document=(fitz.open('/proc/self/fd/'+str(descriptor),filetype='pdf')
                      if descriptor is not None else fitz.open(stream=stream.read(),filetype='pdf'))
            try:
                # A password needed to open content is the relevant criterion;
                # mere printing/editing permission restrictions are not enough.
                if document.needs_pass:return {'format':'pdf','proof':'pdf_password_required'}
            finally:document.close()
        except ImportError as error:raise MaterialError('pdf_encryption_detector_unavailable') from error
        except (ValueError,RuntimeError) as error:raise MaterialError('encryption_not_proven') from error
        raise MaterialError('not_encrypted')
    raise MaterialError('encryption_detector_unsupported')


def isolated_encryption_proof(stream,*,python_executable=PARSER_PYTHON):
    """Run parser-native detection with bounded resources and only a verified FD.

    The child reports fixed metadata only, suppressing parser diagnostics and
    excluding the caller's credential-bearing environment. No file is copied.
    """
    descriptor=stream.fileno()
    code='''import os,sys,json,resource,zipfile
resource.setrlimit(resource.RLIMIT_CPU,(20,21))
resource.setrlimit(resource.RLIMIT_AS,(1536*1024*1024,1536*1024*1024))
resource.setrlimit(resource.RLIMIT_FSIZE,(0,0))
report=os.dup(1)
null=os.open(os.devnull,os.O_WRONLY);os.dup2(null,1);os.dup2(null,2);os.close(null)
value={'error':'encryption_not_proven'}
try:
 with os.fdopen(os.dup(int(sys.argv[1])),'rb') as f:
  f.seek(0);magic=f.read(8);f.seek(0)
  if magic.startswith(b'PK'):
   with zipfile.ZipFile(f) as z:
    value=({'format':'zip','proof':'zip_member_encrypted_flag'} if any(i.flag_bits&1 for i in z.infolist()) else {'error':'not_encrypted'})
  elif magic.startswith(b'%PDF-'):
   import fitz
   d=fitz.open('/proc/self/fd/'+str(f.fileno()),filetype='pdf')
   try:value=({'format':'pdf','proof':'pdf_password_required'} if d.needs_pass else {'error':'not_encrypted'})
   finally:d.close()
  else:value={'error':'encryption_detector_unsupported'}
except ImportError:value={'error':'encryption_detector_dependency_missing'}
except Exception:pass
os.write(report,json.dumps(value).encode());os.close(report)
'''
    try:
        result=subprocess.run([python_executable,'-I','-B','-c',code,str(descriptor)],
            pass_fds=(descriptor,),capture_output=True,timeout=30,
            env={'PATH':'/usr/bin:/bin','LANG':'C.UTF-8','PYTHONDONTWRITEBYTECODE':'1'})
    except (OSError,subprocess.TimeoutExpired) as error:
        raise MaterialError('encryption_detector_failed') from error
    if result.returncode or len(result.stdout)>1024:
        raise MaterialError('encryption_detector_failed')
    try:value=json.loads(result.stdout)
    except (ValueError,TypeError) as error:raise MaterialError('encryption_detector_failed') from error
    if value.get('error'):
        allowed={'not_encrypted','encryption_not_proven','encryption_detector_unsupported','encryption_detector_dependency_missing'}
        raise MaterialError(value['error'] if value['error'] in allowed else 'encryption_detector_failed')
    if value not in ({'format':'zip','proof':'zip_member_encrypted_flag'}, {'format':'pdf','proof':'pdf_password_required'}):
        raise MaterialError('encryption_detector_failed')
    return value


def excluded(db,message_id,source_id):
    return db.execute('SELECT EXISTS(SELECT FROM public.'+TABLE+' WHERE message_id=%s AND source_id=%s)',
                      (message_id,source_id)).fetchone()[0]


def _fence(db):
    db.execute("SET LOCAL lock_timeout='15s'")
    db.execute('SELECT pg_advisory_xact_lock(730303015)')
    db.execute('SELECT pg_advisory_xact_lock(730303016)')


def _receipt(db,mid,source_id):
    row=db.execute('SELECT row_to_json(e) FROM public.'+TABLE+' e WHERE message_id=%s AND source_id=%s',
                   (mid,source_id)).fetchone()
    return row[0] if row else None


def _unlink_verified(originals,record):
    """Unlink a regular owned SHA-addressed original, with durable directory sync.

    Missing bytes are a valid restart state only after the DB purge committed.
    Shared references must have been checked under held global fences first.
    """
    digest=record['source_sha256'];root=Path(originals.root)
    row=dict(source_sha256=digest,original_path=str(root/digest),size_bytes=record['size_bytes'])
    try:
        with originals.open(row) as stream:
            opened=os.fstat(stream.fileno())
            stamp=(opened.st_dev,opened.st_ino,opened.st_size,opened.st_mtime_ns,opened.st_ctime_ns)
        directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            current=os.stat(digest,dir_fd=directory,follow_symlinks=False)
            if not stat.S_ISREG(current.st_mode) or stamp!=(current.st_dev,current.st_ino,current.st_size,current.st_mtime_ns,current.st_ctime_ns):
                raise MaterialError('encrypted_original_changed_before_delete')
            os.unlink(digest,dir_fd=directory);os.fsync(directory)
        finally:os.close(directory)
    except FileNotFoundError:
        # root itself must still exist and satisfy Originals' directory policy.
        info=root.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o077:
            raise MaterialError('original_directory_permissions')
        directory=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:os.fsync(directory)
        finally:os.close(directory)
    originals.verified.pop(digest,None)


def exclude(connect,request,*,originals=None,confirm=False,detector=isolated_encryption_proof):
    originals=originals or Originals()
    with connect() as db:
        if confirm:_fence(db)
        # Resume works after the material's original/hash fields were cleared.
        row=source(db,{k:v for k,v in request.items() if k!='source_sha256'})
        existing=_receipt(db,row['message_id'],row['source_id'])
        if existing:
            if (existing['source_version']!=row['version'] or
                request.get('source_sha256')!=existing['source_sha256']):
                raise MaterialError('encrypted_evidence_changed')
            receipt=existing
        else:
            if request.get('source_sha256')!=row['source_sha256']:
                raise MaterialError('source_changed')
            with originals.open(row) as stream:proof=detector(stream)
            if not confirm:
                return dict(status='encrypted_confirmed',changes_started=False,
                            message_id=row['message_id'],version=row['version'],**proof)
            receipt=db.execute('SELECT public.hermes_ext_exclude_encrypted_material(%s,%s,%s,%s,%s)',
                (row['message_id'],row['version'],row['source_sha256'],row['source_id'],proof['format'])).fetchone()[0]
        if not confirm:return dict(status='already_excluded',changes_started=False,state=receipt['state'])
    # Commit makes crash recovery explicit. Never remove the file before this.
    with connect() as db:
        _fence(db)
        state=db.execute('SELECT public.hermes_ext_encrypted_file_disposition(%s,%s,false)',
                         (receipt['message_id'],receipt['source_id'])).fetchone()[0]
        if state['state']=='file_purged':return dict(status='already_excluded',state='file_purged',model_calls=0)
        if state['shared_references']:
            return dict(status='excluded_shared_original_retained',state='shared_retained',
                        shared_references=state['shared_references'],model_calls=0)
        _unlink_verified(originals,state)
        final=db.execute('SELECT public.hermes_ext_encrypted_file_disposition(%s,%s,true)',
                         (receipt['message_id'],receipt['source_id'])).fetchone()[0]
        return dict(status='encrypted_excluded',state=final['state'],model_calls=0)


def candidates(db,limit=100):
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('invalid_exclusion_limit')
    rows=db.execute('''SELECT m.owner_tg_user_id,m.peer_tg_user_id,a.message_id,a.version,
        COALESCE(e.source_sha256,a.source_sha256)
      FROM public.hermes_ext_contact_materials a JOIN public.conversation_messages m ON m.id=a.message_id
      JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
      LEFT JOIN public.hermes_ext_material_description_jobs j ON j.message_id=a.message_id AND j.source_version=a.version
      LEFT JOIN public.hermes_ext_material_exclusions e ON e.message_id=a.message_id AND e.source_id=a.source_id
      WHERE c.history_enabled AND c.policy='draft_only' AND a.kind=m.media_type
        AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)
        AND ((j.state='blocked' AND j.error_type='encrypted_document')
          OR (e.state IN ('records_purged','shared_retained') AND e.source_version=a.version))
      ORDER BY a.message_id LIMIT %s''',(limit,)).fetchall()
    return [dict(zip(('owner','peer','message_id','version','source_sha256'),row)) for row in rows]


def main():
    import argparse
    import collections
    import pwd
    import psycopg
    parser=argparse.ArgumentParser(description='Verify encrypted exclusions; no mutations unless --apply.')
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--limit',type=int,default=100)
    args=parser.parse_args()
    if pwd.getpwuid(os.geteuid()).pw_name!='nsbridge':
        raise SystemExit('Run this maintenance command as nsbridge using the approved root wrapper.')
    connect=lambda:psycopg.connect('dbname=hermes_ext host=/var/run/postgresql',options='-c statement_timeout=45000')
    with connect() as db:items=candidates(db,args.limit)
    results=collections.Counter();errors=collections.Counter();originals=Originals()
    for item in items:
        try:
            result=exclude(connect,item,originals=originals,confirm=args.apply,detector=isolated_encryption_proof)
            results[result['status']]+=1
        except Exception as error:
            # PostgreSQL exception text can include statements/values; expose
            # only whitelisted application codes, never paths/source contents.
            code=str(error).splitlines()[0]
            known={'encrypted_source_denied','encrypted_evidence_changed','encrypted_source_changed',
                'encrypted_source_versions_changed','encrypted_source_busy_or_unknown',
                'encrypted_related_payload_requires_review','encrypted_original_still_referenced',
                'source_changed','not_encrypted','encryption_not_proven','encryption_detector_unsupported',
                'encryption_detector_dependency_missing','encryption_detector_failed'}
            errors[code if code in known else type(error).__name__]+=1
    print(json.dumps({'status':'completed_with_exceptions' if errors else 'completed',
        'apply':args.apply,'reviewed':len(items),'results':dict(results),'errors':dict(errors),'model_calls':0}))
    return 1 if errors else 0


if __name__=='__main__':raise SystemExit(main())
