"""Telegram-only durable STT adapter; no provider or bot authorization changes."""
from __future__ import annotations
import asyncio
import hashlib
import json
from pathlib import Path
import stat
import subprocess

STORE_COMMAND = ['/opt/hermes_ext/contact-store/.venv/bin/python', '-B',
                 '/opt/hermes_ext/contact-store/bot_media_store.py']
ALLOWED_ACTORS = frozenset({__HC_ACCOUNT_A__, __HC_ACCOUNT_B__, __HC_ACCOUNT_C__, __HC_ACCOUNT_D__})
def hermes_cache_roots():
    """Active-profile roots plus launch roots used before rehome/pending dispatch."""
    from gateway.platforms.base import get_audio_cache_dir, get_video_cache_dir, get_document_cache_dir
    from hermes_constants import get_routing_process_hermes_home
    roots = [get_audio_cache_dir(), get_video_cache_dir(), get_document_cache_dir()]
    launch = Path(get_routing_process_hermes_home())
    roots += [launch / "cache" / name for name in ("audio", "videos", "documents")]
    roots += [launch / name for name in ("audio_cache", "video_cache", "document_cache")]
    return [root for root in roots if root.is_dir()]



def call_store(payload):
    """One fixed executable, bounded JSON protocol. No shell or input-derived path."""
    try:
        result = subprocess.run(STORE_COMMAND, input=json.dumps(payload, ensure_ascii=False), text=True,
                                capture_output=True, timeout=30)
        response = json.loads(result.stdout)
        if not isinstance(response, dict):
            return {'status': 'unknown'}
        return response
    except (subprocess.TimeoutExpired, OSError, ValueError, TypeError):
        # The database may have committed. The caller only performs a GET next.
        return {'status': 'unknown'}


def source_fingerprint(path, cache_roots, read_guard):
    """Reject paths not issued by Hermes cache, all symlinks and non-files."""
    p = Path(path)
    if not p.is_absolute() or read_guard(str(p)):
        raise ValueError('media_source_denied')
    if any(item.is_symlink() for item in (p, *p.parents)):
        raise ValueError('media_source_denied')
    resolved = p.resolve(strict=True)
    if not any(resolved.is_relative_to(Path(root).resolve(strict=True)) for root in cache_roots):
        raise ValueError('media_source_denied')
    st = resolved.stat()
    if not stat.S_ISREG(st.st_mode):
        raise ValueError('media_source_denied')
    digest = hashlib.sha256()
    with resolved.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _request_identity(origin, kind):
    if not isinstance(origin, dict):
        raise ValueError('media_provenance_missing')
    request = dict(origin)
    for field in ('chat_id', 'actor_tg_user_id', 'message_id', 'source_update_id', 'part_index'):
        if type(request.get(field)) is not int:
            raise ValueError('media_provenance_missing')
    if request['actor_tg_user_id'] not in ALLOWED_ACTORS:
        raise ValueError('media_source_denied')
    if request['message_id'] <= 0 or request['source_update_id'] < 0 or request['part_index'] < 0:
        raise ValueError('media_provenance_missing')
    request['kind'] = request.get('kind') or kind
    request['bot_key'] = 'hermesagentprivatbot'
    return request


async def transcribe_persisted(path, origin, kind, transcribe, cache_roots, read_guard):
    """Claim exactly one transport item; reuse exact cached result after restart.

    transcribe is an async callback returning (transcript_or_None, neutral_note).
    An ambiguous claim never calls STT. An ambiguous completion is reconciled by
    exact key+source hash GET, without repeating the provider request.
    """
    try:
        identity = _request_identity(origin, kind)
        identity['source_sha256'] = await asyncio.to_thread(source_fingerprint, path, cache_roots, read_guard)
    except Exception:
        return None, '[Media STT was not run: its authorized source could not be verified. Do not guess its content.]'
    request = {**identity, 'action': 'upsert', 'status': 'processing'}
    claim = await asyncio.to_thread(call_store, request)
    if claim.get('status') == 'unknown':
        claim = await asyncio.to_thread(call_store, {**identity, 'action': 'get'})
    if claim.get('status') == 'cached' and isinstance(claim.get('transcript'), str):
        transcript = claim['transcript']
        return transcript, f'"{transcript}"'
    if claim.get('status') != 'claimed' or not claim.get('claim_token'):
        return None, '[Media STT is pending or unavailable; no new transcription was attempted. Do not guess its content.]'
    try:
        transcript, note = await transcribe()
    except Exception:
        transcript, note = None, '[Media speech transcription failed; its speech content is unknown.]'
    try:
        unchanged = identity['source_sha256'] == await asyncio.to_thread(
            source_fingerprint, path, cache_roots, read_guard)
    except Exception:
        unchanged = False
    if not unchanged:
        transcript = None
        note = '[The media source changed during processing; its previous transcript must not be used.]'
    completion = {
        **identity, 'action': 'upsert', 'claim_token': claim['claim_token'],
        'status': 'done' if transcript is not None else 'uncertain',
        'method': 'hermes_configured_stt_audio_only', 'method_version': 'e2-20261103',
    }
    if transcript is not None:
        completion['transcript'] = transcript
    else:
        completion['error_type'] = 'stt_unavailable'
    saved = await asyncio.to_thread(call_store, completion)
    if saved.get('status') == 'unknown':
        saved = await asyncio.to_thread(call_store, {**identity, 'action': 'get'})
    if saved.get('status') in {'stale', 'source_changed'}:
        return None, '[The media result is stale and was not used; current source processing is required.]'
    if saved.get('status') == 'cached' and saved.get('transcript') != transcript:
        return None, '[The saved media result differs from this processing result; it was not used.]'
    if saved.get('status') not in {'done', 'failed', 'cached', 'saved'}:
        note += '\n[This media result has not been confirmed in durable memory; do not claim it was saved.]'
    return transcript, note
