"""Persistent read-only media inspection using the existing locked MTProto client.

Only diagnostic rows are written. There are no provider calls, transcripts,
new Telegram sessions, message sends, or changes to stt_jobs in this module.
"""
from __future__ import annotations

import asyncio
from contextlib import suppress
import errno
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import time
import uuid

from psycopg.types.json import Jsonb
from telethon.errors import FloodWaitError
from telegram_media_identity import download_document_identity, MediaIdentityError

_IMPORTED_SOURCE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
LOG = logging.getLogger('hermes_ext-stt-diagnostics')
VERSION = 'media-evidence-v1'
LOCK = 730303014
RESERVE = 1024**3
MAX_ATTEMPTS = 3
DOWNLOAD_TIMEOUT = 600
INSPECTION_TIMEOUT = 420
KINDS = ('voice','audio','video','video_note')
FINGERPRINT_SQL = """encode(sha256(convert_to(jsonb_build_array(m.tg_message_id,
 m.media_type,m.body,m.direction,extract(epoch from m.sent_at))::text,'UTF8')),'hex')"""


class DiagnosticError(ValueError):
    pass


class DownloadTrace(logging.Handler):
    """Collect fixed branch labels only from this download's asyncio task.

    No raw log message, credentials, Telegram file references or private text
    are retained. If INFO logging is disabled, the route stays unobserved.
    """
    def __init__(self):
        super().__init__(logging.INFO)
        self.task = None
        self.branches = set()
        self.logger = logging.getLogger('telethon.client.downloads')

    def __enter__(self):
        self.task = asyncio.current_task()
        self.logger.addHandler(self)
        return self

    def __exit__(self, *args):
        self.logger.removeHandler(self)

    def emit(self, record):
        try:
            if asyncio.current_task() is not self.task:
                return
            msg = record.getMessage()
            for needle,label in (
                ('FileCdnRedirect to CDN', 'cdn'),
                ('Starting direct file download', 'direct_iterator'),
                ('Starting indirect file download', 'indirect_iterator'),
                ('File lives in another DC', 'dc_migration'),
                ('File ref expired during download', 'reference_refreshed')):
                if needle in msg:
                    self.branches.add(label)
        except (RuntimeError,TypeError,ValueError):
            # Logging evidence must never affect the downloader.
            return

    def snapshot(self):
        return {'api':'telethon.download_media','branches':sorted(self.branches),
                'observation':'observed' if self.branches else 'unobserved'}


def current_source(db, message_id, owner):
    return db.execute('''SELECT m.peer_tg_user_id,m.tg_message_id,m.media_type,
       ''' + FINGERPRINT_SQL + ''',j.state,j.last_error_type
       FROM conversation_messages m JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
       JOIN stt_jobs j ON j.message_id=m.id
       WHERE m.id=%s AND m.owner_tg_user_id=%s AND c.history_enabled
         AND c.policy='draft_only' AND m.media_type IN ('voice','audio','video','video_note')''',
       (message_id,owner)).fetchone()


def download_fingerprint(db, message_id, owner, expected=None):
    row=db.execute('''SELECT m.tg_message_id,m.media_type,m.body,m.direction,m.sent_at,
        '''+FINGERPRINT_SQL+''' FROM conversation_messages m JOIN contacts c
        USING(owner_tg_user_id,peer_tg_user_id) WHERE m.id=%s AND m.owner_tg_user_id=%s
        AND c.history_enabled AND c.policy='draft_only' ''',(message_id,owner)).fetchone()
    if not row or (expected is not None and tuple(row[:5])!=expected):
        raise DiagnosticError('source_changed_or_permission_revoked')
    return row[5]


def locked_fingerprint(db, message_id, owner):
    # The bridge already updates canonical message rows. Hold their share lock
    # until evidence commit, so it cannot attach old bytes to a newly edited row.
    row=db.execute('''SELECT '''+FINGERPRINT_SQL+''' FROM conversation_messages m
        JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE m.id=%s AND m.owner_tg_user_id=%s AND c.history_enabled
        AND c.policy='draft_only' FOR SHARE OF m''',(message_id,owner)).fetchone()
    return row[0] if row else None


def record_download_mismatch(db, message_id, owner, kind, document_id,
                             expected, actual, trace, source_fingerprint, *, stage='stt',
                             error_type='incomplete_download'):
    """Persist safe mismatch evidence before the regular STT failure is handled."""
    LOG.warning('Download size mismatch message_id=%s media_type=%s expected_bytes=%s actual_bytes=%s branch=%s',
                message_id,kind,expected,actual,trace['branches'] or ['unobserved'])
    if locked_fingerprint(db,message_id,owner)!=source_fingerprint:
        db.rollback()
        return False
    db.execute('''INSERT INTO public.hermes_ext_stt_download_evidence
        (message_id,stage,media_type,document_id,expected_size_bytes,actual_size_bytes,
         source_fingerprint,download_trace,download_error_type)
        SELECT m.id,%s,%s,%s,%s,%s,%s,%s,%s
        FROM public.conversation_messages m JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE m.id=%s AND m.owner_tg_user_id=%s AND c.history_enabled AND c.policy='draft_only' ''',
        (stage,kind,document_id,expected,actual,source_fingerprint,Jsonb(trace),error_type,message_id,owner))
    db.commit()
    return True


async def download_with_evidence(tg, message, destination, db, message_id, owner,
                                 kind, identity, fingerprint, *, stage, timeout=None):
    """Retain partial byte counts before the surrounding temporary dir is removed."""
    with DownloadTrace() as trace:
        try:
            if timeout is None:
                path=await tg.download_media(message,file=destination)
            else:
                async with asyncio.timeout(timeout):
                    path=await tg.download_media(message,file=destination)
        except BaseException as exc:
            candidates=[p for p in Path(destination).parent.glob(Path(destination).name+'*')
                        if p.is_file() and not p.is_symlink()]
            actual=candidates[0].stat().st_size if len(candidates)==1 else (0 if not candidates else None)
            error=('storage_reserve' if isinstance(exc,OSError) and exc.errno==errno.ENOSPC else
                   'download_timeout' if isinstance(exc,asyncio.TimeoutError) else
                   'download_cancelled' if isinstance(exc,asyncio.CancelledError) else type(exc).__name__[:80])
            # Error codes only; never retain exception text, URLs or references.
            try:
                record_download_mismatch(db,message_id,owner,kind,identity[0],identity[1],
                    actual,trace.snapshot(),fingerprint,stage=stage,error_type=error)
            except Exception as evidence_error:
                db.rollback()
                LOG.error('Download evidence persistence failed message_id=%s type=%s',
                          message_id,type(evidence_error).__name__)
            raise
    return path,trace.snapshot()


def claim_one(db, owner):
    # Restart recovery is safe only under the same session-level lock as STT.
    locked = db.execute('''SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
        AND pid=pg_backend_pid() AND classid=0 AND objid=%s AND granted)''',(LOCK,)).fetchone()[0]
    if not locked:
        raise DiagnosticError('stt_session_lock_required')
    db.execute('''UPDATE public.hermes_ext_stt_diagnostic_jobs d
        SET state=CASE WHEN d.requested_reason='legacy_no_audio_verification' THEN 'blocked'
                       WHEN attempts<%s THEN 'retry' ELSE 'blocked' END,
            lease_token=NULL,
            retry_after=CASE WHEN d.requested_reason='legacy_no_audio_verification' THEN NULL ELSE now() END,
            error_type=CASE WHEN d.requested_reason='legacy_no_audio_verification'
                            THEN 'interrupted_review_required' ELSE 'interrupted' END,
            finished_at=CASE WHEN d.requested_reason='legacy_no_audio_verification' THEN now() ELSE d.finished_at END,
            evidence=CASE WHEN d.requested_reason='legacy_no_audio_verification'
                     THEN d.evidence||'{"automatic_retry":false,"stage":"interrupted_review_required"}'::jsonb
                     ELSE d.evidence END,updated_at=now()
        FROM public.conversation_messages m
        WHERE d.message_id=m.id AND m.owner_tg_user_id=%s AND d.state='running' ''',
        (MAX_ATTEMPTS,owner))
    row = db.execute('''SELECT d.message_id,d.requested_reason,d.requested_source_fingerprint,d.attempts
       FROM public.hermes_ext_stt_diagnostic_jobs d
       JOIN public.conversation_messages m ON m.id=d.message_id
       JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
       WHERE m.owner_tg_user_id=%s AND c.history_enabled AND c.policy='draft_only'
         AND d.state IN ('pending','retry') AND (d.retry_after IS NULL OR d.retry_after<=now())
       ORDER BY d.requested_at,d.message_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED''',(owner,)).fetchone()
    if not row:
        db.commit()
        return None
    token=uuid.uuid4()
    db.execute('''UPDATE public.hermes_ext_stt_diagnostic_jobs SET state='running',attempts=attempts+1,
       lease_token=%s,started_at=now(),finished_at=NULL,updated_at=now()
       WHERE message_id=%s''',(token,row[0]))
    db.commit()
    return (*row,token)


def finish(db, message_id, token, state, evidence, error=None, retry_seconds=None, refund=False, owner=__HC_ACCOUNT_A__):
    # The lease condition prevents an old worker overwriting a later inspection.
    if state=='inspected':
        row=db.execute('''SELECT requested_source_fingerprint FROM hermes_ext_stt_diagnostic_jobs
            WHERE message_id=%s AND lease_token=%s AND state='running' ''',(message_id,token)).fetchone()
        if not row:
            db.rollback()
            return False
        if locked_fingerprint(db,message_id,owner)!=row[0]:
            state,error='blocked','source_changed_or_permission_revoked'
            evidence={'diagnostic_version':VERSION,'source_fingerprint':row[0],
                      'inspection_discarded':True,'job_state_changed':False,'provider_called':False}
    db.execute('''UPDATE public.hermes_ext_stt_diagnostic_jobs SET state=%s,lease_token=NULL,
        evidence=%s,error_type=%s,finished_at=CASE WHEN %s IN ('inspected','blocked','cancelled') THEN now() ELSE NULL END,
        retry_after=CASE WHEN %s::integer IS NULL THEN NULL ELSE now()+(%s::integer*interval '1 second') END,
        attempts=GREATEST(attempts-%s,0),updated_at=now()
        WHERE message_id=%s AND lease_token=%s AND state='running' ''',
        (state,Jsonb(evidence),error,state,retry_seconds,retry_seconds,1 if refund else 0,message_id,token))
    db.commit()
    return state


def telegram_identity(message, peer, telegram_id):
    if (not message or message.id!=telegram_id or message.chat_id!=peer
            or not getattr(message,'media',None)):
        raise DiagnosticError('source_unavailable')
    try:
        return download_document_identity(message)
    except MediaIdentityError as exc:
        raise DiagnosticError(str(exc)) from None


async def inspect_local(path, expected_size):
    """Use a child process group so cancellation also stops its ffmpeg child."""
    proc=await asyncio.create_subprocess_exec(sys.executable,
        str(Path(__file__).with_name('media_diagnostics.py')),str(path),
        '--expected-size',str(expected_size),'--timeout','180',
        stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE,start_new_session=True)
    try:
        stdout,stderr=await asyncio.wait_for(proc.communicate(),INSPECTION_TIMEOUT)
    except (asyncio.CancelledError,asyncio.TimeoutError):
        with suppress(ProcessLookupError):os.killpg(proc.pid,signal.SIGTERM)
        try:await asyncio.wait_for(proc.wait(),5)
        except asyncio.TimeoutError:
            with suppress(ProcessLookupError):os.killpg(proc.pid,signal.SIGKILL)
            await proc.wait()
        raise
    if proc.returncode or len(stdout)>32768:
        raise DiagnosticError('inspection_process_failed')
    try:
        result=json.loads(stdout)
    except (ValueError,UnicodeDecodeError):
        raise DiagnosticError('invalid_inspection_result') from None
    if not isinstance(result,dict) or result.get('provider_called') is not False:
        raise DiagnosticError('invalid_inspection_result')
    return result


async def process(tg, db, owner=__HC_ACCOUNT_A__):
    """At most one queued inspection; caller holds STT lock and existing client."""
    # Runtime proof is required only by the new opt-in queue. Failure to write
    # it must not disable normal diagnostics. Old loaded code cannot stamp it.
    try:
        from legacy_noaudio_recovery import record_loaded_runtime
        record_loaded_runtime()
    except Exception as proof_error:
        LOG.warning('Legacy no-audio runtime unverified type=%s',type(proof_error).__name__)
    row=claim_one(db,owner)
    if row is None:return {'status':'idle'}
    mid,reason,fingerprint,previous_attempts,token=row
    if reason=='legacy_no_audio_verification':
        from legacy_noaudio_recovery import process_claim
        return await process_claim(tg,db,owner,row)
    evidence={'diagnostic_version':VERSION,'requested_reason':reason,
              'source_fingerprint':fingerprint,
              'inspection_scope':'selected_audio_track_0:a:0',
              'job_state_changed':False,'provider_called':False}
    try:
        source=current_source(db,mid,owner)
        db.commit()
        if not source or source[3]!=fingerprint:
            raise DiagnosticError('source_changed_or_permission_revoked')
        peer,tid,kind=source[:3]
        if source[4] in ('done','skipped_no_audio') or source[5]!=reason:
            finish(db,mid,token,'cancelled',evidence,'stt_result_changed')
            return {'status':'cancelled','message_id':mid}
        message=await tg.get_messages(peer,ids=tid)
        identity=telegram_identity(message,peer,tid)
        evidence.update(document_id=identity[0],expected_size=identity[1],media_type=kind)
        with tempfile.TemporaryDirectory(prefix='ns-stt-diagnostic-') as tmp:
            if shutil.disk_usage(tmp).free < identity[1]+RESERVE:
                finish(db,mid,token,'retry',evidence,'storage_reserve',600,True)
                return {'status':'retry','message_id':mid}
            path,trace=await download_with_evidence(tg,message,tmp+'/original',db,mid,owner,kind,
                identity,fingerprint,stage='diagnostic',timeout=DOWNLOAD_TIMEOUT)
            evidence['download_trace']=trace
            if not path:raise DiagnosticError('download_failed')
            actual=Path(path).stat().st_size
            evidence['actual_size']=actual
            latest=await tg.get_messages(peer,ids=tid)
            if telegram_identity(latest,peer,tid)!=identity:
                raise DiagnosticError('source_changed')
            now_source=current_source(db,mid,owner)
            db.commit()
            if not now_source or now_source[3]!=fingerprint:
                raise DiagnosticError('source_changed_or_permission_revoked')
            if actual!=identity[1]:
                saved=record_download_mismatch(db,mid,owner,kind,identity[0],identity[1],actual,
                                         evidence['download_trace'],fingerprint,stage='diagnostic')
                if not saved:raise DiagnosticError('source_changed_or_permission_revoked')
                state=finish(db,mid,token,'inspected',evidence,'incomplete_download',owner=owner)
                return {'status':state,'message_id':mid,'result':'incomplete_download'}
            result=await inspect_local(path,identity[1])
            # No successful result survives a source replacement during inspection.
            latest=await tg.get_messages(peer,ids=tid)
            if telegram_identity(latest,peer,tid)!=identity:
                raise DiagnosticError('source_changed')
            now_source=current_source(db,mid,owner)
            db.commit()
            if not now_source or now_source[3]!=fingerprint:
                raise DiagnosticError('source_changed_or_permission_revoked')
            evidence['media_inspection']=result
        # Temporary source and decoded artifacts have gone; only metadata stays.
        state='inspected' if result.get('status')=='inspected' else 'blocked'
        state=finish(db,mid,token,state,evidence,result.get('error_type'),owner=owner)
        return {'status':state,'message_id':mid,'result':result.get('audio_analysis')}
    except asyncio.CancelledError:
        # Commit of the claim already exists. Next lock owner recovers it; no STT
        # state is changed and no second model/provider operation is attempted.
        db.rollback()
        raise
    except Exception as exc:
        db.rollback()
        if isinstance(exc,FloodWaitError):
            seconds=int(exc.seconds)+5
            tg._ns_flood_until=max(getattr(tg,'_ns_flood_until',0),time.monotonic()+seconds)
            finish(db,mid,token,'retry',evidence,'FloodWaitError',seconds,True)
            return {'status':'retry','message_id':mid}
        error=(str(exc) if isinstance(exc,DiagnosticError) else
               'diagnostic_timeout' if isinstance(exc,asyncio.TimeoutError) else
               'storage_reserve' if isinstance(exc,OSError) and exc.errno==errno.ENOSPC else type(exc).__name__)
        if error=='storage_reserve':
            finish(db,mid,token,'retry',evidence,error,600,True)
            return {'status':'retry','message_id':mid,'error_type':error}
        terminal={'source_changed','source_changed_or_permission_revoked','source_unavailable',
                  'unsupported_audio_media_identity','invalid_source_size'}
        state='blocked' if error in terminal or previous_attempts+1>=MAX_ATTEMPTS else 'retry'
        finish(db,mid,token,state,evidence,error,600 if state=='retry' else None)
        LOG.warning('STT diagnostic message_id=%s state=%s error_type=%s',mid,state,error)
        return {'status':state,'message_id':mid,'error_type':error}
