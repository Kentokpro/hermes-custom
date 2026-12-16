"""Worker-side speech authorization and native key binding, not a public text API."""
from pathlib import Path
import hashlib
import json
import sqlite3
import sys

from .admission import trusted_json
from .errors import GatewayError
from .schema import canonical, identifier, fields, principal, text
from .speech import OpenRouterSpeechProvider


def native_speech(settings):
    def key_reader():
        from .native_adapter import native_preflight
        native_preflight(settings)
        for path in (settings.code_root, settings.dependency_site_packages):
            if str(path) not in sys.path:
                sys.path.append(str(path))
        from tools.tool_backend_helpers import resolve_provider_secret
        return resolve_provider_secret('OPENROUTER_API_KEY', 'openrouter')
    return OpenRouterSpeechProvider(key_reader)


def speech_permission(path, admission):
    """Re-read the independent root-controlled switch, fail closed."""
    def enabled(actor, cid):
        try:
            config = trusted_json(Path(path))
            approved = tuple(principal(row) for row in config['actors'])
            return (actor in approved and config.get('live_speech', 'disabled') == 'openrouter_on_request'
                    and admission(None).get('allowed') is True)
        except Exception:
            return False
    return enabled


def spoken_turn(server, actor, body):
    fields(body, {"action", "conversation_id", "client_request_id", "text_sha256"})
    cid, rid = identifier(body["conversation_id"]), identifier(body["client_request_id"])
    transcript = server.voice_drafts.verified_live_transcript(actor, cid, rid)
    if hashlib.sha256(transcript.encode()).hexdigest() != body["text_sha256"]:
        raise GatewayError("speech_not_live", 409)
    return {"enabled": server.speech_service._available(actor, cid)}


def authorize_cancel(server, actor, body):
    """An unclaimed cancellation may reserve only an existing owned request."""
    fields(body, {'action', 'conversation_id', 'request_id', 'speech_id'})
    for key in ('conversation_id', 'request_id', 'speech_id'):
        identifier(body[key])
    with server.receipts.db(read_only=True) as db:
        if db.execute('SELECT 1 FROM attempts WHERE request_id=? AND account_id=? AND actor_id=? AND conversation_id=?',
                      (body['request_id'], actor.account_id, actor.actor_id, body['conversation_id'])).fetchone() is None:
            raise GatewayError('not_found', 404)
    return body


def authorize_start(server, actor, body, *, from_publication=False):
    """Require a real completed live-mode receipt and exact owned native result."""
    proof_key = 'published_refs_sha256' if from_publication else 'text'
    fields(body, {'action', 'conversation_id', 'request_id', 'speech_id', proof_key,
                  'native_session_id', 'client_request_id', 'admission_generation'})
    for key in ('conversation_id', 'request_id', 'speech_id', 'client_request_id', 'admission_generation'):
        identifier(body[key])
    cid, rid = body['conversation_id'], body['request_id']
    native = body['native_session_id']
    if not isinstance(native, str) or not 1 <= len(native) <= 256:
        raise GatewayError('speech_invalid')
    with server.receipts.db(read_only=True) as db:
        row = db.execute('SELECT * FROM attempts WHERE request_id=? AND account_id=? AND actor_id=? AND conversation_id=?',
                         (rid, actor.account_id, actor.actor_id, cid)).fetchone()
        client_key = hashlib.sha256(canonical({'account_id': actor.account_id, 'actor_id': actor.actor_id,
            'client_request_id': body['client_request_id']}).encode()).hexdigest()
        if row is None or row['client_key'] != client_key or not row['outcome']:
            raise GatewayError('speech_result_unavailable', 409)
        result = json.loads(row['outcome'])
        if result['status'] != 'result' or result['native_session_id'] != native:
            raise GatewayError('speech_result_unavailable', 409)
    if from_publication and body['published_refs_sha256'] != hashlib.sha256(canonical(result['message_ids']).encode()).hexdigest():
        raise GatewayError('speech_result_unavailable', 409)
    access = server.receipts.history_access(native, (rid,))
    if access is None or access.actor != actor or access.conversation_id != cid:
        raise GatewayError('not_found', 404)
    try:
        connection = sqlite3.connect(server.voice_drafts.path.absolute().as_uri() + '?mode=ro', uri=True, timeout=3)
        try:
            voice = connection.execute('SELECT mode,push_to_talk,status FROM voice WHERE id=? AND account=? AND actor=? AND cid=?',
                                       (body['client_request_id'], actor.account_id, actor.actor_id, cid)).fetchone()
        finally:
            connection.close()
    except sqlite3.Error:
        raise GatewayError('speech_result_unavailable', 409) from None
    if voice is None or voice[0] != 'conversation' or voice[1] != 0 or voice[2] != 'ready':
        raise GatewayError('speech_not_live', 409)
    owned = getattr(server.executor, 'history_owned', None)
    rows = (owned(actor=actor, conversation_id=cid, native_session_id=native, request_ids=(rid,))
            if callable(owned) else server.executor.history(native, (rid,)))
    refs = set(result['message_ids'])
    if from_publication and (not refs.issubset({m.id for m in rows})
            or any(m.request_id != rid or m.author not in ('user', 'hermes') for m in rows)):
        raise GatewayError('speech_result_unavailable', 409)
    candidates = [m for m in rows if m.id in refs and m.request_id == rid and m.author == 'hermes' and m.kind in ('message', 'result')]
    if not candidates or (not from_publication and candidates[-1].text != body['text']):
        raise GatewayError('speech_result_unavailable', 409)
    answer = text(candidates[-1].text, max_bytes=32768)
    check_speech_generation(server, body['admission_generation'])
    return {'action': 'start', 'conversation_id': cid, 'request_id': rid,
            'speech_id': body['speech_id'], 'text': answer}


def check_speech_generation(server, generation):
    grant = server.admission(None)
    if grant.get('allowed') is not True or grant.get('generation') != generation:
        raise GatewayError('speech_disabled', 423)
