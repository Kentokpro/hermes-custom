"""Sequential, checkpointed STT for approved Telegram dialogs.

The caller owns the existing MTProto client and the global STT advisory lock.
Audio/video originals are temporary. Successful segment texts survive restarts;
unknown provider outcomes require review instead of an unbounded paid retry.
"""
import asyncio
import base64
from decimal import Decimal
import hashlib
import errno
import json
import logging
import os
from pathlib import Path
import subprocess
import shutil
import tempfile
import time
import urllib.error
import urllib.request

from telethon.errors import FloodWaitError
from psycopg.types.json import Jsonb
from stt_diagnostics import (download_fingerprint, download_with_evidence,
                             record_download_mismatch, inspect_local)
from telegram_media_identity import download_document_identity, MediaIdentityError
from media_diagnostics import confirmed_no_audio
from stt_text_quality import classify as classify_speech, KNOWN_EMPTY_ERRORS

LOG = logging.getLogger('hermes_ext-stt')
MODEL = os.getenv('HERMES_EXT_STT_MODEL', 'openai/whisper-large-v3-turbo')
ENDPOINT = 'https://openrouter.ai/api/v1/audio/transcriptions'
STORAGE_RESERVE_BYTES = 1024**3  # Free disk reserve; no source-file size ceiling.
MAX_SEGMENT_BYTES = 24 * 1024 * 1024
PIPELINE_VERSION = 'mp3-mono-16k-48k-600s-v1'
AUDIO_TYPES = ('voice', 'audio', 'video', 'video_note')


class STTError(ValueError):
    """Safe machine-readable failure code; never contains provider payloads."""


def transcribe(filepath):
    key = os.getenv('OPENROUTER_API_KEY', '')
    if not key:
        raise STTError('missing_stt_api_key')
    data = Path(filepath).read_bytes()
    if len(data) > MAX_SEGMENT_BYTES:
        raise STTError('segment_too_large')
    payload = json.dumps({'model': MODEL, 'input_audio': {
        'data': base64.b64encode(data).decode('ascii'), 'format': 'mp3'}},
        ensure_ascii=False).encode()
    request = urllib.request.Request(ENDPOINT, payload, {
        'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json',
        'HTTP-Referer': 'https://__HC_WEB_HOST__', 'X-Title': 'HermesExt STT'})
    with urllib.request.urlopen(request, timeout=100) as response:
        result = json.load(response)
    text = result.get('text')
    if not isinstance(text, str):
        raise STTError('invalid_transcription_response')
    cost = (result.get('usage') or {}).get('cost')
    return text.strip(), cost if isinstance(cost, (int, float)) and not isinstance(cost, bool) else None


def file_digest(path):
    value = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(chunk)
    return value.hexdigest()


def telegram_identity(message):
    """Stable media identity, not a credential or expiring file reference."""
    try:
        return download_document_identity(message)
    except MediaIdentityError as exc:
        raise STTError(str(exc)) from None


def source_snapshot(db, message_id, owner, peer):
    row = db.execute('''SELECT m.tg_message_id,m.media_type,m.body,m.direction,m.sent_at,
        c.history_enabled,c.policy FROM conversation_messages m JOIN contacts c
        ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
        WHERE m.id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s''',
        (message_id, owner, peer)).fetchone()
    if not row:
        raise STTError('source_changed')
    if not row[5] or row[6] != 'draft_only':
        raise STTError('source_permission_revoked')
    if row[1] not in AUDIO_TYPES:
        raise STTError('source_changed')
    return tuple(row[:5])


def ensure_source(db, message_id, owner, peer, expected):
    if source_snapshot(db, message_id, owner, peer) != expected:
        raise STTError('source_changed')


def choose_job(db, owner):
    """Persisted fairness: 3 recent-first selections, then 1 oldest-first.

    This is an ordering rule, not a daily quota. Oldest uses age among all
    eligible jobs so archive work cannot starve while new work keeps arriving.
    The STT session lock held by sync_worker serializes selection.
    """
    db.execute('''INSERT INTO stt_scheduler(owner_tg_user_id) VALUES(%s)
        ON CONFLICT DO NOTHING''', (owner,))
    turn = db.execute('''SELECT selection_count FROM stt_scheduler
        WHERE owner_tg_user_id=%s FOR UPDATE''', (owner,)).fetchone()[0]
    order = 'm.sent_at ASC,m.id ASC' if turn % 4 == 3 else (
        "CASE WHEN m.sent_at >= now()-interval '48 hours' THEN 0 ELSE 1 END,m.sent_at DESC,m.id DESC")
    row = db.execute('''SELECT j.message_id,m.peer_tg_user_id,m.tg_message_id,j.attempts
        FROM stt_jobs j JOIN conversation_messages m ON m.id=j.message_id
        JOIN contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
        WHERE m.owner_tg_user_id=%s AND c.policy='draft_only' AND c.history_enabled
        AND (m.media_type IN ('voice','audio','video','video_note') OR (m.media_type='document'
          AND EXISTS(SELECT FROM public.hermes_ext_nested_stt_members n
          JOIN public.hermes_ext_contact_materials a ON a.message_id=n.message_id AND a.version=n.source_version
          WHERE n.message_id=m.id AND n.owner_tg_user_id=m.owner_tg_user_id
          AND n.peer_tg_user_id=m.peer_tg_user_id AND n.parent_sha256=a.source_sha256
          AND n.state IN ('pending','retry') AND n.attempts<3
          AND (n.retry_after IS NULL OR n.retry_after<=now())
          AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials newer WHERE newer.message_id=a.message_id AND newer.version>a.version))))
        AND j.state IN ('pending','retry') AND (j.retry_after IS NULL OR j.retry_after<=now())
        ORDER BY ''' + order + ' LIMIT 1 FOR UPDATE OF j', (owner,)).fetchone()
    if row:
        db.execute('''UPDATE stt_scheduler SET selection_count=selection_count+1
            WHERE owner_tg_user_id=%s''', (owner,))
        db.execute('''UPDATE stt_jobs SET state='running',attempts=attempts+1,updated_at=now()
            WHERE message_id=%s''', (row[0],))
    db.commit()
    return row


async def convert_audio(path, tmp):
    probe = await asyncio.to_thread(subprocess.run, [
        '/usr/bin/ffprobe', '-v', 'error', '-select_streams', 'a',
        '-show_entries', 'stream=index', '-of', 'json', str(path)],
        capture_output=True, text=True, timeout=60)
    if probe.returncode:
        raise STTError('audio_probe_failed')
    if not json.loads(probe.stdout).get('streams'):
        raise STTError('no_audio_stream')
    pattern = str(Path(tmp) / 'segment_%04d.mp3')
    result = await asyncio.to_thread(subprocess.run, [
        '/usr/bin/ffmpeg', '-nostdin', '-loglevel', 'error', '-y', '-i', str(path),
        '-map', '0:a:0', '-vn', '-ac', '1', '-ar', '16000', '-b:a', '48k',
        '-map_metadata', '-1', '-f', 'segment', '-segment_time', '600', pattern],
        capture_output=True, timeout=900)
    if result.returncode:
        if b'No space left on device' in (result.stderr or b''):
            raise STTError('storage_reserve')
        raise STTError('audio_conversion_failed')
    parts = sorted(Path(tmp).glob('segment_*.mp3'))
    if not parts:
        raise STTError('no_audio_segments')
    return parts


def segment_key(message_id, source_hash, index):
    return (message_id, source_hash, PIPELINE_VERSION, MODEL, index)


def record_segment_failure(db, key, state, error):
    db.execute('''UPDATE stt_segments SET state=%s,error_type=%s,updated_at=now()
        WHERE message_id=%s AND source_sha256=%s AND pipeline_version=%s
        AND model=%s AND segment_index=%s''', (state, error, *key))
    db.commit()


async def segment_text(db, part, key, owner, peer, expected, *, ensure_current=None):
    ensure_current = ensure_current or ensure_source
    if part.stat().st_size > MAX_SEGMENT_BYTES:
        raise STTError('segment_too_large')
    ensure_current(db, key[0], owner, peer, expected)
    part_hash = await asyncio.to_thread(file_digest, part)
    saved = db.execute('''SELECT segment_sha256,state,transcript,cost_usd,error_type FROM stt_segments
        WHERE message_id=%s AND source_sha256=%s AND pipeline_version=%s
        AND model=%s AND segment_index=%s''', key).fetchone()
    if saved:
        # Changed encoder bytes under the same version require review, not a
        # second payment masked as an ordinary retry. Bump pipeline explicitly.
        if saved[0] != part_hash:
            raise STTError('segment_fingerprint_changed')
        if saved[1] == 'done':
            validation = classify_speech(saved[2])
            if not validation['recognized_words']:
                db.execute('''UPDATE stt_segments SET state='failed',error_type=%s,
                    media_evidence=COALESCE(media_evidence,'{}'::jsonb)||%s,updated_at=now()
                    WHERE message_id=%s AND source_sha256=%s AND pipeline_version=%s
                    AND model=%s AND segment_index=%s''',
                    (validation['reason'], Jsonb({'speech_validation':validation}), *key))
                db.commit()
                return '', saved[3]
            db.commit()
            return saved[2], saved[3]
        if saved[1] == 'failed' and saved[4] in KNOWN_EMPTY_ERRORS:
            # A completed empty response is known, not a transport failure.
            # Inspect this part and continue later parts without paying again.
            db.commit()
            return '', saved[3]
        if saved[1] in ('running', 'uncertain'):
            record_segment_failure(db, key, 'uncertain', 'provider_outcome_unknown')
            raise STTError('provider_outcome_unknown')
    db.execute('''INSERT INTO stt_segments
        (message_id,source_sha256,pipeline_version,model,segment_index,segment_sha256,state)
        VALUES(%s,%s,%s,%s,%s,%s,'running')
        ON CONFLICT(message_id,source_sha256,pipeline_version,model,segment_index)
        DO UPDATE SET state='running',error_type=NULL,updated_at=now()''', (*key, part_hash))
    db.commit()  # The attempt exists durably BEFORE the paid request.
    try:
        text, cost = await asyncio.to_thread(transcribe, part)
    except (STTError, urllib.error.HTTPError) as exc:
        # A completed response with an explicit rejection/empty transcript is
        # not a successful paid segment. Retries remain bounded by job attempts.
        error = str(exc) if isinstance(exc, STTError) else 'provider_http_' + str(exc.code)
        state = 'failed'
        if ((isinstance(exc, urllib.error.HTTPError) and exc.code >= 500)
                or isinstance(exc, STTError) and str(exc) == 'invalid_transcription_response'):
            state, error = 'uncertain', 'provider_outcome_unknown'
        record_segment_failure(db, key, state, error)
        if state == 'uncertain':
            raise STTError(error) from None
        if error == 'empty_transcript':
            return '', None
        raise
    except Exception:
        # Timeout, connection loss, malformed response, unexpected adapter error:
        # provider execution may have happened. Never silently retry it.
        record_segment_failure(db, key, 'uncertain', 'provider_outcome_unknown')
        raise STTError('provider_outcome_unknown') from None
    # Checkpoint a known response before source validation. If a source changed
    # during a paid call, its hash-scoped result must still survive for review.
    validation = classify_speech(text)
    db.execute('''UPDATE stt_segments SET state=%s,transcript=%s,cost_usd=%s,
        error_type=%s,media_evidence=COALESCE(media_evidence,'{}'::jsonb)||%s,
        updated_at=now() WHERE message_id=%s AND source_sha256=%s
        AND pipeline_version=%s AND model=%s AND segment_index=%s''',
        ('done' if validation['recognized_words'] else 'failed', text, cost,
         validation['reason'], Jsonb({'speech_validation':validation}), *key))
    db.commit()  # Reuse this successful part even if the next one fails.
    ensure_current(db, key[0], owner, peer, expected)
    return text if validation['recognized_words'] else '', cost


async def inspect_empty_segment(db, part, key, owner, peer, expected, *, ensure_current=None):
    """Retain evidence; lossy/downmixed segment silence is not source silence."""
    ensure_current = ensure_current or ensure_source
    result = await inspect_local(part, part.stat().st_size)
    result['inspection_scope'] = 'converted_mono_segment_not_original_channels'
    result['source_silence_confirmed'] = False
    part_hash = await asyncio.to_thread(file_digest, part)
    ensure_current(db, key[0], owner, peer, expected)
    db.execute('''UPDATE stt_segments SET media_evidence=COALESCE(media_evidence,'{}'::jsonb)||%s,updated_at=now()
        WHERE message_id=%s AND source_sha256=%s AND pipeline_version=%s
        AND model=%s AND segment_index=%s AND segment_sha256=%s
        AND state='failed' AND error_type=ANY(%s) ''',
        (Jsonb(result), *key, part_hash, list(KNOWN_EMPTY_ERRORS)))
    db.commit()
    return False


async def complete_no_audio(tg, db, message_id, owner, peer, mid, identity,
                            expected, fingerprint, source_hash, inspection):
    reason = confirmed_no_audio(inspection, source_sha256=source_hash,
                                media_type=expected[1])
    if not reason:
        return False
    await lock_current_source(tg, db, message_id, owner, peer, mid, identity, expected)
    if download_fingerprint(db, message_id, owner, expected) != fingerprint:
        raise STTError('source_changed')
    db.execute('''INSERT INTO hermes_ext_stt_terminal_evidence
        (message_id,source_sha256,source_fingerprint,document_id,expected_size_bytes,
         outcome,inspection) VALUES(%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT(message_id,source_sha256,source_fingerprint) DO NOTHING''',
        (message_id, source_hash, fingerprint, identity[0], identity[1], reason, Jsonb(inspection)))
    db.execute('''UPDATE stt_jobs SET state='skipped_no_audio',last_error_type=%s,
        retry_after=NULL,updated_at=now() WHERE message_id=%s''', (reason, message_id))
    db.commit()
    LOG.info('STT not required message_id=%s reason=%s', message_id, reason)
    return True


async def lock_current_source(tg, db, message_id, owner, peer, mid, identity, expected):
    """Fence any terminal result against a replaced or revoked source."""
    latest = await tg.get_messages(peer, ids=mid)
    if telegram_identity(latest) != identity:
        raise STTError('source_changed')
    db.execute('''INSERT INTO dialog_source_versions(owner_tg_user_id,peer_tg_user_id)
        VALUES(%s,%s) ON CONFLICT DO NOTHING''', (owner, peer))
    db.execute('''SELECT revision FROM dialog_source_versions
        WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE''', (owner, peer))
    ensure_source(db, message_id, owner, peer, expected)


async def process(tg, db, owner=__HC_ACCOUNT_A__):
    if os.getenv('HERMES_EXT_STT_ENABLED', '0') != '1' or not os.getenv('OPENROUTER_API_KEY'):
        return
    row = choose_job(db, owner)
    if not row:
        return
    message_id, peer, mid, attempts = row
    import material_nested_stt_worker as nested_stt
    if nested_stt.is_nested_job(db, message_id):
        await nested_stt.process(db, row, owner)
        return
    try:
        expected = source_snapshot(db, message_id, owner, peer)
        fingerprint = download_fingerprint(db,message_id,owner,expected)
        db.commit()
        message = await tg.get_messages(peer, ids=mid)
        identity = telegram_identity(message)
        with tempfile.TemporaryDirectory(prefix='ns-stt-') as tmp:
            advertised=identity[1] if type(identity[1]) is int and identity[1]>0 else 0
            if shutil.disk_usage(tmp).free < advertised+STORAGE_RESERVE_BYTES:
                raise STTError('storage_reserve')
            # Passing a filesystem path makes Telethon stream into the temporary file.
            path,download_trace = await download_with_evidence(tg,message,tmp+'/original',db,
                message_id,owner,expected[1],identity,fingerprint,stage='stt')
            if not path:
                raise STTError('download_failed')
            actual_size = Path(path).stat().st_size
            if advertised and actual_size != advertised:
                saved = record_download_mismatch(db, message_id, owner, expected[1], identity[0],
                                         advertised, actual_size, download_trace,fingerprint)
                if not saved:
                    raise STTError('source_changed')
                raise STTError('incomplete_download')
            source_hash = await asyncio.to_thread(file_digest, path)
            inspection = await inspect_local(path, identity[1])
            if inspection.get('status') != 'inspected':
                raise STTError('media_inspection_incomplete')
            if await complete_no_audio(tg, db, message_id, owner, peer, mid,
                    identity, expected, fingerprint, source_hash, inspection):
                return
            if len(inspection.get('audio_streams', [])) > 1:
                raise STTError('multiple_audio_tracks_require_review')
            parts = await convert_audio(path, tmp)
            output, costs, unresolved_empty = [], [], []
            for index, part in enumerate(parts):
                key = segment_key(message_id, source_hash, index)
                text, cost = await segment_text(db, part, key, owner, peer, expected)
                if text:
                    output.append(text)
                elif not await inspect_empty_segment(db, part, key, owner, peer, expected):
                    unresolved_empty.append(index)
                if cost is not None:
                    costs.append(cost)
            # Known non-speech results do not consume another provider request.
            # Only the explicitly approved three contacts use exclusion policy.
            exclusion_allowed = owner==__HC_ACCOUNT_A__ and peer in (__HC_PEER_B__,__HC_PEER_A__,__HC_PEER_C__)
            if unresolved_empty and not output and exclusion_allowed:
                await lock_current_source(tg, db, message_id, owner, peer, mid, identity, expected)
                from stt_empty_policy import exclude_empty
                if exclude_empty(db, message_id, fingerprint, source_hash, len(parts)):
                    return
            if unresolved_empty and not exclusion_allowed:
                raise STTError('empty_segments_require_review')
            if not output:
                # Per-segment downmix cannot prove all original channels/tracks
                # were silent (cancellation is possible); source proof is required.
                raise STTError('no_transcript_requires_review')
            # A caption/media replacement in Telegram can arrive before sync.
            # Re-fetch metadata with the existing client; never re-download here.
            await lock_current_source(tg, db, message_id, owner, peer, mid, identity, expected)
            if unresolved_empty:
                prior = db.execute('SELECT transcript FROM message_transcripts WHERE message_id=%s FOR UPDATE',
                                   (message_id,)).fetchone()
                if prior and prior[0] and prior[0] != '\n'.join(output):
                    raise STTError('existing_transcript_requires_review')
            # Same source row lock as the existing source-change triggers.
            db.execute('''INSERT INTO message_transcripts(message_id,provider,model,transcript)
                VALUES(%s,'openrouter',%s,%s) ON CONFLICT(message_id) DO UPDATE
                SET transcript=EXCLUDED.transcript,model=EXCLUDED.model''',
                (message_id, MODEL, '\n'.join(output)))
            if unresolved_empty:
                # The transcript, partial-exclusion note and job completion share
                # this transaction. No partial transcript is silently complete.
                from stt_empty_policy import exclude_empty
                if not exclude_empty(db, message_id, fingerprint, source_hash, len(parts), commit=False):
                    raise STTError('empty_segments_require_review')
            db.execute('''UPDATE stt_jobs SET state='done',last_cost_usd=%s,
                last_error_type=NULL,retry_after=NULL,updated_at=now() WHERE message_id=%s''',
                (sum(Decimal(str(value)) for value in costs) if costs else None, message_id))
            # Only fresh, still-latest incoming messages may create a candidate.
            # Captions are untouched in conversation_messages.
            db.execute('''INSERT INTO reply_candidates(owner_tg_user_id,peer_tg_user_id,trigger_tg_message_id)
                SELECT m.owner_tg_user_id,m.peer_tg_user_id,m.tg_message_id
                FROM conversation_messages m JOIN contacts c
                ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
                WHERE m.id=%s AND m.direction='incoming'
                AND m.sent_at>now()-interval '15 minutes' AND m.sent_at<=now()
                AND c.history_enabled AND c.policy='draft_only'
                AND NOT EXISTS(SELECT 1 FROM conversation_messages newer
                    WHERE newer.owner_tg_user_id=m.owner_tg_user_id AND newer.peer_tg_user_id=m.peer_tg_user_id
                    AND newer.tg_message_id>m.tg_message_id)
                ON CONFLICT DO NOTHING''', (message_id,))
            db.commit()
        LOG.info('STT completed message_id=%s segments=%s', message_id, len(parts))
    except Exception as exc:
        db.rollback()
        error = ('storage_reserve' if isinstance(exc,OSError) and exc.errno==errno.ENOSPC
                 else str(exc) if isinstance(exc, STTError) else type(exc).__name__)
        if isinstance(exc, FloodWaitError):
            tg._ns_flood_until = max(getattr(tg,'_ns_flood_until',0),time.monotonic()+exc.seconds+5)
            db.execute('''UPDATE stt_jobs SET state='retry',attempts=GREATEST(attempts-1,0),
                retry_after=now()+(%s*interval '1 second'),last_error_type='FloodWaitError',updated_at=now()
                WHERE message_id=%s''', (exc.seconds + 5, message_id))
            db.commit()
            return
        if error == 'storage_reserve':
            # Waiting for actual capacity consumes no paid/provider retry attempt.
            db.execute('''UPDATE stt_jobs SET state='retry',attempts=GREATEST(attempts-1,0),
                retry_after=now()+interval '10 minutes',last_error_type='storage_reserve',updated_at=now()
                WHERE message_id=%s''', (message_id,))
            db.execute('''INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s) ON CONFLICT DO NOTHING''',
                ('stt-storage-wait-'+str(message_id),
                 'STT: сообщение БД '+str(message_id)+': storage_reserve. Требуется проверка.'))
            db.commit()
            return
        terminal = {'no_audio_stream', 'media_unavailable', 'source_permission_revoked',
                    'provider_outcome_unknown', 'segment_fingerprint_changed',
                    'unsupported_audio_media_identity', 'invalid_source_size',
                    'empty_segments_require_review', 'no_transcript_requires_review',
                    'multiple_audio_tracks_require_review', 'existing_transcript_requires_review'}
        state = 'retry' if attempts < 2 and error not in terminal else 'failed'
        db.execute('''UPDATE stt_jobs SET state=%s,last_error_type=%s,
            retry_after=CASE WHEN %s='retry' THEN now()+interval '30 minutes' ELSE NULL END,
            updated_at=now() WHERE message_id=%s''', (state, error, state, message_id))
        if state == 'failed':
            db.execute('''INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s) ON CONFLICT DO NOTHING''',
                ('stt-failed-' + str(message_id),
                 'STT: сообщение БД ' + str(message_id) + ': ' + error + '. Требуется проверка.'))
        db.commit()
        LOG.warning('STT failed message_id=%s type=%s', message_id, error)

