"""One archive child per turn of the existing serialized STT scheduler.

The caller holds global STT lock 730303014. Every paid segment goes through
stt_worker.segment_text, including its durable dispatch and unknown-outcome
guard. Successful segments and the one canonical child transcript are retained;
extracted bytes and converted files live only in a private temporary directory.
"""
import asyncio
import os
from pathlib import Path
import re
import shutil
import tempfile
import urllib.error
from contextlib import contextmanager

from psycopg.types.json import Jsonb
from material_description_contract import ContractError
import material_nested_stt_store as ledger

MAINTENANCE_KEY=730303015
PARSER_SLOT_BASE=730303200


@contextmanager
def parser_slot(db):
    """Use the same four parser slots as the description broker."""
    import stt_worker as stt
    owned=None
    for slot in range(4):
        if db.execute('SELECT pg_try_advisory_lock(%s)',(PARSER_SLOT_BASE+slot,)).fetchone()[0]:
            owned=PARSER_SLOT_BASE+slot;break
    db.commit()
    if owned is None:raise stt.STTError('parser_busy')
    try:
        yield
    finally:
        db.rollback()
        db.execute('SELECT pg_advisory_unlock(%s)',(owned,));db.commit()


def reconcile_interrupted(db):
    """Called only while holding the global STT session lock after restart."""
    db.execute('''UPDATE public.hermes_ext_nested_stt_members n SET state='uncertain',
      last_error_type='provider_outcome_unknown',retry_after=NULL,updated_at=now()
      WHERE n.state='running' AND EXISTS(SELECT FROM public.stt_segments s
        WHERE s.message_id=n.message_id AND s.source_sha256=n.member_sha256
          AND s.pipeline_version=n.pipeline_version AND s.model=n.model
          AND s.state IN ('running','uncertain'))''')
    db.execute('''UPDATE public.stt_segments s SET state='uncertain',error_type='provider_outcome_unknown',updated_at=now()
      WHERE s.state='running' AND EXISTS(SELECT FROM public.hermes_ext_nested_stt_members n
      WHERE n.state='uncertain' AND n.message_id=s.message_id AND n.member_sha256=s.source_sha256
      AND n.pipeline_version=s.pipeline_version AND n.model=s.model)''')
    db.execute('''UPDATE public.hermes_ext_nested_stt_members SET state='retry',
      attempts=greatest(0,attempts-1),retry_after=now(),last_error_type='interrupted',updated_at=now()
      WHERE state='running' ''')
    db.execute('''UPDATE public.stt_jobs j SET state='failed',last_error_type='provider_outcome_unknown',
      retry_after=NULL,updated_at=now() WHERE EXISTS(SELECT FROM public.hermes_ext_nested_stt_members n
      WHERE n.message_id=j.message_id AND n.state='uncertain')
      AND NOT EXISTS(SELECT FROM public.hermes_ext_nested_stt_members n WHERE n.message_id=j.message_id
      AND n.state IN ('pending','retry'))''')

    db.execute('''UPDATE public.stt_jobs j SET state='retry',retry_after=now(),last_error_type=NULL,updated_at=now()
      WHERE j.state NOT IN ('pending','running','retry') AND EXISTS(
        SELECT FROM public.hermes_ext_nested_stt_members n JOIN public.hermes_ext_contact_materials a
        ON a.message_id=n.message_id AND a.version=n.source_version
        WHERE n.message_id=j.message_id AND n.state IN ('pending','retry') AND n.attempts<3
        AND n.parent_sha256=a.source_sha256 AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials newer
          WHERE newer.message_id=a.message_id AND newer.version>a.version))''')


def is_nested_job(db,message_id):
    row=db.execute('SELECT media_type FROM public.conversation_messages WHERE id=%s',(message_id,)).fetchone()
    return bool(row and row[0]=='document')


def finish_parent(db,message_id):
    states=db.execute('''SELECT state,min(retry_after) FROM public.hermes_ext_nested_stt_members
      WHERE message_id=%s AND EXISTS(SELECT FROM public.hermes_ext_contact_materials a
        WHERE a.message_id=%s AND a.version=source_version AND a.source_sha256=parent_sha256
        AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version))
      GROUP BY state''',(message_id,message_id)).fetchall()
    values=dict(states)
    if not values:
        state='failed';error='nested_stt_source_changed';retry=None
    elif any(s in values for s in ('pending','running','retry')):
        state='retry';error=None;retry=values.get('retry')
    elif any(s in values for s in ('failed','uncertain')):
        state='failed';error='nested_stt_unresolved';retry=None
    else:
        state='done';error=None;retry=None
    db.execute('''UPDATE public.stt_jobs SET state=%s,last_error_type=%s,retry_after=%s,updated_at=now()
      WHERE message_id=%s''',(state,error,retry,message_id))


def claim_child(db,message_id,owner,peer):
    row=db.execute('''SELECT to_jsonb(n)-'transcript' FROM public.hermes_ext_nested_stt_members n
      JOIN public.hermes_ext_contact_materials a ON a.message_id=n.message_id AND a.version=n.source_version
      JOIN public.contacts c ON c.owner_tg_user_id=n.owner_tg_user_id AND c.peer_tg_user_id=n.peer_tg_user_id
      WHERE n.message_id=%s AND n.owner_tg_user_id=%s AND n.peer_tg_user_id=%s
      AND c.history_enabled AND c.policy='draft_only' AND a.source_sha256=n.parent_sha256
      AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials newer WHERE newer.message_id=a.message_id AND newer.version>a.version)
      AND n.state IN ('pending','retry') AND n.attempts<3
      AND (n.retry_after IS NULL OR n.retry_after<=now())
      ORDER BY n.created_at,n.child_key LIMIT 1 FOR UPDATE OF n''',(message_id,owner,peer)).fetchone()
    if not row:
        finish_parent(db,message_id);db.commit();return None
    child=row[0]
    db.execute('''UPDATE public.hermes_ext_nested_stt_members SET state='running',attempts=attempts+1,
      retry_after=NULL,last_error_type=NULL,updated_at=now() WHERE child_key=%s''',(child['child_key'],))
    db.commit()
    child['attempts']+=1;child['state']='running'
    return child


def current_source(db,child):
    from materials_broker import source
    request=dict(owner=child['owner_tg_user_id'],peer=child['peer_tg_user_id'],
        message_id=child['message_id'],version=child['source_version'],source_sha256=child['parent_sha256'])
    row=source(db,request)
    if ledger.snapshot(db,row)!=child['source_snapshot']:
        raise ContractError('nested_stt_source_changed')
    return row


def checkpoint_terminal(db,child,state,*,text=None,segments=None,error=None,evidence=None):
    current_source(db,child)
    db.execute('''UPDATE public.hermes_ext_nested_stt_members SET state=%s,transcript=%s,
      segment_count=%s,last_error_type=%s,evidence=%s,retry_after=NULL,updated_at=now()
      WHERE child_key=%s AND state='running' ''',
      (state,text,segments,error,Jsonb(evidence or {}),child['child_key']))
    finish_parent(db,child['message_id']);db.commit()


async def process(db,parent,owner,*,python_executable=None,originals=None):
    import stt_worker as stt
    from materials_broker import Originals
    from material_nested_stt_reader import extract_isolated
    from stt_diagnostics import inspect_local
    from media_diagnostics import confirmed_no_audio
    message_id,peer,telegram_mid,attempts=parent
    held=db.execute('SELECT pg_try_advisory_lock_shared(%s)',(MAINTENANCE_KEY,)).fetchone()[0]
    db.commit()
    if not held:
        db.execute('''UPDATE public.stt_jobs SET state='retry',attempts=greatest(0,attempts-1),
          retry_after=now()+interval '15 seconds',last_error_type='maintenance',updated_at=now()
          WHERE message_id=%s''',(message_id,));db.commit();return
    child=None
    try:
        child=claim_child(db,message_id,owner,peer)
        if child is None:return
        if child['model']!=stt.MODEL or child['pipeline_version']!=stt.PIPELINE_VERSION:
            raise stt.STTError('nested_stt_route_changed')
        row=current_source(db,child);db.commit()
        originals=originals or Originals()
        python_executable=python_executable or os.environ.get('HERMES_EXT_DESCRIPTION_PYTHON','/opt/hermes_ext/document-parser/.venv/bin/python')
        with tempfile.TemporaryDirectory(prefix='ns-nested-stt-') as tmp:
            if shutil.disk_usage(tmp).free < child['size_bytes']*2+stt.STORAGE_RESERVE_BYTES:
                raise stt.STTError('storage_reserve')
            extracted=Path(tmp)/'source.bin'
            with parser_slot(db),originals.open(row):
                await asyncio.to_thread(extract_isolated,row,child['source_cursor'],child,extracted,
                                        python_executable=python_executable)
            current_source(db,child);db.commit()
            if stt.file_digest(extracted)!=child['member_sha256'] or extracted.stat().st_size!=child['size_bytes']:
                raise stt.STTError('nested_stt_extracted_source_changed')
            inspection=await inspect_local(extracted,child['size_bytes'])
            current_source(db,child);db.commit()
            media_type='video' if child['media_format'] in ('iso_bmff','avi','matroska','asf') else 'audio'
            no_audio=confirmed_no_audio(inspection,source_sha256=child['member_sha256'],media_type=media_type)
            if no_audio:
                checkpoint_terminal(db,child,'no_audio',error=no_audio,evidence=inspection)
                return
            audio_streams=inspection.get('audio_streams',[])
            # The inspection exposes either a count or per-stream list across
            # historical diagnostic versions. Multiple audio tracks need review.
            count=inspection.get('audio_stream_count')
            if count is None and isinstance(audio_streams,list):count=len(audio_streams)
            if type(count) is int and count>1:
                raise stt.STTError('multiple_audio_streams_require_review')
            parts=await stt.convert_audio(extracted,tmp)
            texts=[];empty=[]
            def ensure(*unused):
                current_source(db,child)
            for index,part in enumerate(parts):
                key=stt.segment_key(message_id,child['member_sha256'],index)
                text,cost=await stt.segment_text(db,part,key,owner,peer,child['source_snapshot'],ensure_current=ensure)
                if text:
                    texts.append(text)
                else:
                    await stt.inspect_empty_segment(db,part,key,owner,peer,child['source_snapshot'],ensure_current=ensure)
                    empty.append(index)
            if empty:
                # Empty chunks are explicitly omitted under the user's standard
                # STT exclusion policy. Their successful neighbouring chunks stay
                # in the full transcript; exclusion is scoped to this child.
                from stt_empty_policy import segment_exclusions
                exclusions = segment_exclusions(db,message_id,child['member_sha256'],
                    stt.PIPELINE_VERSION,stt.MODEL)
                evidence=dict(inspection=inspection,policy='standard-empty-exclusion-v1',
                    validation_policy='recognized-words-v1',
                    empty_segment_indexes=empty,segment_count=len(parts),
                    excluded_segments=exclusions,source_silence_confirmed=False,
                    full_transcript_preserved=bool(texts))
            else:
                evidence=dict(inspection=inspection,segment_count=len(parts))
            if not texts:
                reasons={entry['reason'] for entry in evidence.get('excluded_segments',[])}
                reason=('standard_empty_transcript' if not reasons or reasons=={'empty_transcript'}
                        else next(iter(reasons)) if len(reasons)==1 else 'no_recognized_words')
                checkpoint_terminal(db,child,'excluded',segments=len(parts),
                    error=reason,evidence=evidence)
            else:
                checkpoint_terminal(db,child,'done',segments=len(parts),text='\n'.join(texts),evidence=evidence)
    except asyncio.CancelledError:
        # A dispatched segment already has a durable running checkpoint. The
        # global-lock restart reconciliation changes it to unknown, never retry.
        raise
    except Exception as exc:
        db.rollback()
        if child:
            error=str(exc) if isinstance(exc,(stt.STTError,ContractError)) else (
                'provider_http_'+str(exc.code) if isinstance(exc,urllib.error.HTTPError) else 'nested_stt_processing_failed')
            if not re.fullmatch('[a-z0-9_]{1,120}',error):error='nested_stt_processing_failed'
            uncertain=error=='provider_outcome_unknown'
            hard=uncertain or any(t in error for t in ('changed','denied','multiple_audio','fingerprint','unsafe'))
            state='uncertain' if uncertain else 'failed' if hard or child['attempts']>=3 else 'retry'
            if error in ('storage_reserve','parser_busy'):state='retry'
            db.execute('''UPDATE public.hermes_ext_nested_stt_members SET state=%s,last_error_type=%s,
              attempts=CASE WHEN %s IN ('storage_reserve','parser_busy') THEN greatest(0,attempts-1) ELSE attempts END,
              retry_after=CASE WHEN %s='retry' THEN now()+CASE WHEN %s='parser_busy' THEN interval '15 seconds' ELSE interval '5 minutes' END ELSE NULL END,updated_at=now()
              WHERE child_key=%s AND state='running' ''',(state,error,error,state,error,child['child_key']))
            finish_parent(db,message_id);db.commit()
        else:
            raise
    finally:
        db.rollback()
        db.execute('SELECT pg_advisory_unlock_shared(%s)',(MAINTENANCE_KEY,));db.commit()
