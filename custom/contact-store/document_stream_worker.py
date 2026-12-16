#!/usr/bin/env python3
"""One bounded local extraction batch. No model calls, messages or privileged work.

Lease claim, parsing and append are separate transactions. Parts and cursor commit
together. Only a fully processed, still-current source can publish a new version.
"""
import argparse
import json
import sys
import uuid

from document_stream_store import VERSION, METHOD, contains_nul

LOCK = 730303015
MAX_PARTS = 4096
MAX_CHARS = 4 * 1024 * 1024
MAX_TOTAL_PARTS = 500000
COLUMNS = ('job_id','document_id','source_version','output_version','source_sha256',
           'parser_version','state','cursor','next_part_index','processed_members','total_members',
           'pending_visual','incomplete','error_type','lease_token','lease_until','attempts','failures')
SELECT = ','.join('j.'+c for c in COLUMNS)


def job_dict(row):
    if not row:
        return None
    value = dict(zip(COLUMNS, row))
    for key in ('job_id','document_id','lease_token'):
        if value[key] is not None:
            value[key] = str(value[key])
    return value


def claim_job(db, lease_seconds=120):
    if type(lease_seconds) is not int or not 1 <= lease_seconds <= 600:
        raise ValueError('invalid_lease_seconds')
    row = db.execute('SELECT '+SELECT+""" FROM public.hermes_ext_document_stream_jobs j
        WHERE parser_version=%s AND ((state='pending' AND retry_after<=now()) OR
              (state='running' AND lease_until<=now()))
        ORDER BY updated_at,job_id FOR UPDATE SKIP LOCKED LIMIT 1""", (VERSION,)).fetchone()
    if not row:
        return None
    job = job_dict(row)
    token = str(uuid.uuid4())
    db.execute("""UPDATE public.hermes_ext_document_stream_jobs
        SET state='running',lease_token=%s,lease_until=now()+(%s*interval '1 second'),
            attempts=attempts+1,failures=failures+%s,updated_at=now() WHERE job_id=%s""",
        (token,lease_seconds,int(job['state']=='running'),job['job_id']))
    return job_dict(db.execute('SELECT '+SELECT+' FROM public.hermes_ext_document_stream_jobs j WHERE job_id=%s',
                               (job['job_id'],)).fetchone())


def locked_current(db, claim):
    # Global order: document, job. Claiming a job never locks a document.
    doc = db.execute('SELECT current_version FROM public.bot_documents WHERE document_id=%s FOR UPDATE',
                     (claim['document_id'],)).fetchone()
    job = job_dict(db.execute('SELECT '+SELECT+""" FROM public.hermes_ext_document_stream_jobs j
        WHERE job_id=%s AND state='running' AND lease_token=%s AND lease_until>now() FOR UPDATE""",
        (claim['job_id'],claim['lease_token'])).fetchone())
    if not job:
        return None, 'stale_lease'
    source = db.execute("""SELECT source_sha256 FROM public.bot_document_versions
        WHERE document_id=%s AND version=%s""",(job['document_id'],job['source_version'])).fetchone()
    if not doc or doc[0]!=job['source_version'] or not source or source[0]!=job['source_sha256']:
        end_job(db, job, 'stale', 'source_superseded')
        return None, 'stale'
    return job, None


def end_job(db, job, state, error):
    db.execute("""UPDATE public.hermes_ext_document_stream_jobs SET state=%s,error_type=%s,
        lease_token=NULL,lease_until=NULL,updated_at=now() WHERE job_id=%s""",(state,error,job['job_id']))


def record_failure(db, claim, error, *, retry=False):
    job, denied = locked_current(db, claim)
    if denied:
        return {'status':denied}
    failures = job['failures']+1
    if retry and failures<3:
        db.execute("""UPDATE public.hermes_ext_document_stream_jobs SET state='pending',failures=%s,
            error_type=%s,lease_token=NULL,lease_until=NULL,retry_after=now()+interval '30 seconds',
            updated_at=now() WHERE job_id=%s""",(failures,error,job['job_id']))
        return {'status':'retry','error_type':error}
    end_job(db,job,'failed',error)
    db.execute('UPDATE public.hermes_ext_document_stream_jobs SET failures=%s WHERE job_id=%s',
               (failures,job['job_id']))
    return {'status':'failed','error_type':error}


def validate_batch(batch, job):
    if (not isinstance(batch,dict) or batch.get('status')!='ok' or batch.get('version')!=VERSION or
            type(batch.get('done')) is not bool or type(batch.get('pending_visual')) is not bool or
            type(batch.get('incomplete')) is not bool or not isinstance(batch.get('cursor'),dict)):
        raise ValueError('invalid_stream_batch')
    parts=batch.get('parts')
    if not isinstance(parts,list) or len(parts)>MAX_PARTS or job['next_part_index']+len(parts)>MAX_TOTAL_PARTS:
        raise ValueError('stream_parts_limit')
    count,total=batch.get('processed_members'),batch.get('total_members')
    if (type(count) is not int or type(total) is not int or not job['processed_members']<=count<=total or
            (job['total_members'] is not None and total!=job['total_members']) or (batch['done'] and count!=total)):
        raise ValueError('invalid_stream_progress')
    if not batch['done'] and batch['cursor']==job['cursor']:
        raise ValueError('stream_no_progress')
    encoded=json.dumps(batch,ensure_ascii=False,allow_nan=False)
    if len(encoded)>MAX_CHARS*4 or contains_nul(batch) or len(json.dumps(batch['cursor']))>32768:
        raise ValueError('invalid_stream_payload')
    for part in parts:
        if (not isinstance(part,dict) or not isinstance(part.get('locator'),str) or
                not isinstance(part.get('text',''),str) or type(part.get('needs_ocr',False)) is not bool):
            raise ValueError('invalid_stream_part')
    if any(p.get('needs_ocr') for p in parts) and not batch['pending_visual']:
        raise ValueError('invalid_stream_completeness')
    if job['pending_visual'] and not batch['pending_visual'] or job['incomplete'] and not batch['incomplete']:
        raise ValueError('stream_flags_lost')


def append_batch(db, claim, batch):
    from psycopg.types.json import Jsonb
    job, denied=locked_current(db,claim)
    if denied:
        return {'status':denied}
    validate_batch(batch,job)
    values=[]
    for index,part in enumerate(batch['parts'],job['next_part_index']):
        values.append((job['job_id'],index,part['locator'],part.get('text',''),
                       bool(part.get('needs_ocr')),Jsonb({k:v for k,v in part.items() if k not in ('locator','text','needs_ocr')})))
    if values:
        with db.cursor() as cur:
            cur.executemany("""INSERT INTO public.hermes_ext_document_stream_parts
                (job_id,part_index,locator,text_content,needs_ocr,metadata)
                VALUES(%s,%s,%s,%s,%s,%s)""",values)
    count=job['next_part_index']+len(values)
    db.execute("""UPDATE public.hermes_ext_document_stream_jobs SET state=%s,cursor=%s,next_part_index=%s,
        processed_members=%s,total_members=%s,pending_visual=%s,incomplete=%s,error_type=NULL,
        lease_token=NULL,lease_until=NULL,failures=0,retry_after=now(),updated_at=now() WHERE job_id=%s""",
        ('pending',Jsonb(batch['cursor']),count,batch['processed_members'],
         batch['total_members'],batch['pending_visual'],batch['incomplete'],job['job_id']))
    status='processing'
    error=None
    if batch['done']:
        status='unsupported' if batch['incomplete'] else 'needs_ocr' if batch['pending_visual'] else 'complete'
        error='archive_member_incomplete' if batch['incomplete'] else 'visual_content_pending' if batch['pending_visual'] else None
    if batch['done']:
        # Database-side copy keeps RAM bounded; publication and stage cleanup are
        # one transaction. A crash can expose neither a partial version nor a lost cursor.
        output=db.execute('SELECT coalesce(max(version),0)+1 FROM public.bot_document_versions WHERE document_id=%s',
                          (job['document_id'],)).fetchone()[0]
        db.execute("""INSERT INTO public.bot_document_versions
            (document_id,version,source_sha256,size_bytes,thread_id,kind,file_name,mime_type,caption,
             status,complete,claim_token,method,method_version,error_type,parts_count)
            SELECT document_id,%s,source_sha256,size_bytes,thread_id,kind,file_name,mime_type,caption,
                   %s,%s,%s,%s,%s,%s,%s FROM public.bot_document_versions
            WHERE document_id=%s AND version=%s""",
            (output,status,status=='complete',job['job_id'],METHOD,VERSION,error,count,
             job['document_id'],job['source_version']))
        copied=db.execute("""INSERT INTO public.bot_document_parts
            (document_id,version,part_index,locator,text_content,needs_ocr,metadata)
            SELECT %s,%s,part_index,locator,text_content,needs_ocr,metadata
            FROM public.hermes_ext_document_stream_parts WHERE job_id=%s ORDER BY part_index""",
            (job['document_id'],output,job['job_id'])).rowcount
        if copied!=count:
            raise ValueError('stream_staging_count_mismatch')
        db.execute('UPDATE public.bot_documents SET current_version=%s,updated_at=now() WHERE document_id=%s',
                   (output,job['document_id']))
        db.execute("""UPDATE public.hermes_ext_document_stream_jobs SET state='complete',output_version=%s
            WHERE job_id=%s""",(output,job['job_id']))
        db.execute('DELETE FROM public.hermes_ext_document_stream_parts WHERE job_id=%s',(job['job_id'],))
    return {'status':status,'job_id':job['job_id'],'parts_saved':count,
            'processed_members':batch['processed_members'],'total_members':batch['total_members']}


def process_claim(db, claim, store, extractor=None):
    if extractor is None:
        from document_stream_parser import extract_batch_isolated
        extractor=extract_batch_isolated
    row=db.execute('SELECT '+SELECT+""" FROM public.hermes_ext_document_stream_jobs j
        WHERE job_id=%s AND state='running' AND lease_token=%s AND lease_until>now()""",
        (claim['job_id'],claim['lease_token'])).fetchone()
    job=job_dict(row)
    if not job:
        db.commit()
        return {'status':'stale_lease'}
    source=db.execute("""SELECT source_sha256,size_bytes,file_name,mime_type FROM public.bot_document_versions
        WHERE document_id=%s AND version=%s""",(job['document_id'],job['source_version'])).fetchone()
    db.commit()  # No transaction or row lock while reading/parsing the original.
    if job['failures']>=3:
        return record_failure(db,job,'worker_repeated_interruption')
    from document_enrichment import verified_path
    try:
        if not source or source[0]!=job['source_sha256']:
            return record_failure(db,job,'source_integrity_mismatch')
        metadata={'sha':source[0],'size':source[1]}
        path=verified_path(store,metadata)
        batch=extractor(path,name=source[2],mime=source[3],cursor=job['cursor'],
                        max_members=256,max_chars=MAX_CHARS,max_parts=MAX_PARTS,
                        python_executable=store.PARSER_PYTHON)
        verified_path(store,metadata)
        if batch.get('status')!='ok':
            error=batch.get('error_type') or 'stream_parser_failed'
            return record_failure(db,job,error,retry=error in ('parser_timeout','parser_unavailable','parser_process_failed'))
        validate_batch(batch,job)
    except store.DocumentError as exc:
        return record_failure(db,job,str(exc))
    except (ValueError,TypeError,KeyError):
        return record_failure(db,job,'invalid_stream_batch')
    return append_batch(db,job,batch)


def run_once(db, store, extractor=None):
    if not db.execute('SELECT pg_try_advisory_lock(%s)',(LOCK,)).fetchone()[0]:
        db.commit()
        return {'status':'busy'}
    db.commit()
    job=None
    try:
        job=claim_job(db)
        db.commit()
        if not job:
            return {'status':'idle'}
        result=process_claim(db,job,store,extractor=extractor)
        db.commit()
        return result
    except Exception:
        db.rollback()
        if job:
            try:
                result=record_failure(db,job,'worker_unavailable',retry=True)
                db.commit()
                return result
            except Exception:
                db.rollback()
        raise
    finally:
        db.execute('SELECT pg_advisory_unlock(%s)',(LOCK,))
        db.commit()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--once',action='store_true',help='Process at most one bounded batch (default)')
    parser.parse_args()
    import psycopg
    import bot_document_store as store
    with psycopg.connect(store.DSN,options='-c statement_timeout=30000 -c lock_timeout=5000') as db:
        print(json.dumps(run_once(db,store),ensure_ascii=False))


if __name__=='__main__':
    main()
