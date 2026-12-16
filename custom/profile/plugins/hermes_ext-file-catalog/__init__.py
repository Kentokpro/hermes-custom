"""HermesExt unified file catalogue tools for authenticated managers."""
from __future__ import annotations

import json
import logging
import subprocess
import sys
from pathlib import Path
from typing import Any

from tools.registry import tool_error

logger = logging.getLogger(__name__)
PYTHON = Path('/opt/hermes_ext/contact-store/.venv/bin/python')
SCRIPT = Path(__file__).with_name('hermes_ext_file_catalog.py')
CONTROL_GROUP = '-__HC_ROOM__'
MANAGER_IDS = frozenset({'__HC_ACCOUNT_A__', '__HC_ACCOUNT_B__', '__HC_ACCOUNT_C__', '__HC_ACCOUNT_D__'})


def _session():
    from gateway.session_context import get_session_env
    return {
        'platform': get_session_env('HERMES_SESSION_PLATFORM', ''),
        'source': get_session_env('HERMES_SESSION_SOURCE', ''),
        'user_id': get_session_env('HERMES_SESSION_USER_ID', ''),
        'user_id_alt': get_session_env('HERMES_SESSION_USER_ID_ALT', ''),
        'chat_id': get_session_env('HERMES_SESSION_CHAT_ID', ''),
        'message_id': get_session_env('HERMES_SESSION_MESSAGE_ID', ''),
    }


def _workspace_actors() -> dict[str, int]:
    """Use the currently installed trusted Workspace actor map, not model-supplied identity."""
    path = Path('/etc/hermes_ext-workspace-gateway/worker.json')
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        actors = data.get('actors', [])
        return {item['actor_id']:item['account_id'] for item in actors
                if isinstance(item, dict) and isinstance(item.get('actor_id'), str)
                and type(item.get('account_id')) is int}
    except (OSError, ValueError, TypeError, KeyError):
        return {}


def _authorized() -> bool:
    s = _session()
    platform = s['platform'] or s['source']
    user_id = s['user_id'] or s['user_id_alt']
    if platform == 'telegram':
        return user_id in MANAGER_IDS and s['chat_id'] in ({user_id, CONTROL_GROUP})
    if platform == 'workspace_web':
        return bool(user_id) and user_id in _workspace_actors()
    if platform == 'api_server':
        return user_id in MANAGER_IDS
    if platform in {'cli', 'tui', 'desktop', 'local'}:
        # These are local authenticated Hermes surfaces running under the hermes OS account.
        return True
    return False


def _run(action: str, args: dict[str, Any], *, timeout: int = 60) -> dict:
    if not PYTHON.is_file() or not SCRIPT.is_file():
        raise RuntimeError('file_catalog_runtime_unavailable')
    request = {**args, 'action': action}
    try:
        proc = subprocess.run(
            [str(PYTHON), '-I', '-B', str(SCRIPT)],
            input=json.dumps(request, ensure_ascii=False, separators=(',', ':')).encode('utf-8'),
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout, check=False,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError('file_catalog_operation_timeout') from None
    except OSError:
        raise RuntimeError('file_catalog_runtime_unavailable') from None
    try:
        result = json.loads(proc.stdout)
    except (ValueError, UnicodeError):
        raise RuntimeError('file_catalog_invalid_reply') from None
    if not isinstance(result, dict):
        raise RuntimeError('file_catalog_invalid_reply')
    if proc.returncode or result.get('status') == 'error':
        raise RuntimeError('file_catalog_' + str(result.get('error_type', 'operation_failed')))
    return result


def _attachment_turn(session):
    module = sys.modules.get('workspace_gateway.attachment_history')
    if module is not None:
        return module.active_turn(session.get('message_id',''),session['user_id'] or session['user_id_alt'],session['chat_id'])
    return None


def _linked_native_read(*,tool_name='',args=None,result=None,**_):
    if tool_name in {'read_file','vision_analyze'} and isinstance(args,dict):
        session = _session()
        if session['platform'] == 'workspace_web':
            turn = _attachment_turn(session)
            if turn is not None:
                return turn.native_read(tool_name,args,result)
    return None


def _invoke(action: str, args: dict[str, Any], *, timeout: int = 60):
    if not _authorized():
        return tool_error('HermesExt file access requires an authenticated manager in a private or trusted management session.')
    if not isinstance(args, dict):
        return tool_error('Invalid file catalogue arguments.')
    try:
        session = _session()
        if session['platform'] == 'workspace_web':
            turn = _attachment_turn(session)
            if turn is None:
                return tool_error('workspace_file_turn_unavailable')
            value = _run(action,args,timeout=timeout)
            return turn.capture('hermes_ext_file_'+action,value,args)
        return json.dumps(_run(action, args, timeout=timeout), ensure_ascii=False, indent=2, default=str)
    except RuntimeError as exc:
        logger.warning('HermesExt file catalogue operation failed: %s', exc)
        return tool_error(str(exc))


SEARCH_SCHEMA = {
    'name': 'hermes_ext_file_search',
    'description': 'Find files in the shared HermesExt catalogue by name, text, ID, source, actor, conversation, project or date. Use the returned occurrence ID for info, verify, then read the original. If the catalogue has no match, configured search of authorized sources remains available. A path in a message does not grant access.',
    'parameters': {'type': 'object', 'properties': {
        'query': {'type': 'string', 'description': 'Text, filename fragment or exact occurrence UUID.'},
        'source_kind': {'type': 'string', 'enum': ['telegram_bot','telegram_mtproto','chatgpt_rdc','workspace']},
        'actor_id': {'type': 'string', 'description': 'Uploader/source actor ID.'},
        'mime_type': {'type': 'string'},
        'conversation_id': {'type': 'string', 'description': 'Workspace conversation UUID.'},
        'project_id': {'type': 'string', 'description': 'Linked project UUID.'},
        'created_after': {'type': 'string', 'description': 'ISO-8601 timestamp with timezone.'},
        'created_before': {'type': 'string', 'description': 'Exclusive ISO-8601 timestamp with timezone.'},
        'limit': {'type': 'integer', 'minimum': 1, 'maximum': 100},
        'offset': {'type': 'integer', 'minimum': 0, 'maximum': 1000000},
    }, 'required': []},
}
INFO_SCHEMA = {'name':'hermes_ext_file_info','description':'Get the complete metadata card, provenance, description versions and safe replica status for one file occurrence. Does not expose raw storage locators.',
    'parameters':{'type':'object','properties':{'occurrence_id':{'type':'string','description':'Stable occurrence UUID from catalogue search.'}},'required':['occurrence_id']}}
VERIFY_SCHEMA = {'name':'hermes_ext_file_verify','description':'Verify the original file exists and its size and SHA-256 match the catalogue. Returns a verified local path only for the existing CAS store.',
    'parameters':{'type':'object','properties':{'occurrence_id':{'type':'string'}},'required':['occurrence_id']}}
READ_SCHEMA = {'name':'hermes_ext_file_read','description':'After search, info and verify, read by occurrence ID. Choose original for verified bytes (base64 and readable UTF-8), or extraction with an optional exact PDF page or sheet cell locator. For Workspace audio/video, transcript returns the verified PostgreSQL transcript in character ranges after publication, including after the temporary original is removed. Use original by ID for bytes while available. Continue at next_offset. The model receives the actual result during this turn. On resume, use the stored ID to read the source again.',
    'parameters':{'type':'object','properties':{'occurrence_id':{'type':'string'},'representation':{'type':'string','enum':['original','extraction','transcript']},'locator':{'type':'string','description':'Exact parser part locator for the verified original.'},'offset':{'type':'integer','minimum':0},'limit':{'type':'integer','minimum':1,'maximum':20000}},'required':['occurrence_id']}}
MATERIALIZE_SCHEMA = {'name':'hermes_ext_file_materialize','description':'Obtain the verified original by occurrence ID for native read_file or vision_analyze. Returns a path and, for MTProto, a temporary ID that must be cleaned after reading. Never accepts arbitrary paths.',
    'parameters':{'type':'object','properties':{'occurrence_id':{'type':'string'}},'required':['occurrence_id']}}
CLEANUP_SCHEMA = {'name':'hermes_ext_file_cleanup','description':'Remove only the temporary MTProto copy created by hermes_ext_file_materialize using its returned temp_id. Does not delete catalogue entries or permanent originals.',
    'parameters':{'type':'object','properties':{'temp_id':{'type':'string'}},'required':['temp_id']}}
CONVERSATION_SCHEMA = {'name':'hermes_ext_file_conversation','description':'List registered files in a shared Workspace conversation. In the current conversation, also show the signed-in actor’s incomplete uploads.',
    'parameters':{'type':'object','properties':{'conversation_id':{'type':'string'},'limit':{'type':'integer','minimum':1,'maximum':200}},'required':[]}}


def _search(args): return _invoke('search', args)
def _info(args): return _invoke('info', args)
def _verify(args): return _invoke('verify', args, timeout=3600)
def _read(args): return _invoke('read', args, timeout=3600)
def _materialize(args): return _invoke('materialize', args, timeout=3600)
def _cleanup(args): return _invoke('cleanup', args)

def _conversation(args):
    if not isinstance(args, dict) or set(args) - {'conversation_id','limit'}:
        return tool_error('Invalid file catalogue arguments.')
    data = dict(args)
    s = _session()
    if s['platform'] == 'workspace_web':
        current = s['chat_id']
        if not current:
            return tool_error('The current Workspace conversation is unavailable.')
        data['conversation_id'] = data.get('conversation_id') or current
        if data['conversation_id'] == current:
            actor = s['user_id'] or s['user_id_alt']
            account = _workspace_actors().get(actor)
            if account is not None:
                data.update(actor_id=actor, account_id=account)
    elif not data.get('conversation_id'):
        return tool_error('Provide a Workspace conversation UUID outside the Workspace chat.')
    return _invoke('conversation', data)


def register(ctx) -> None:
    ctx.register_hook('transform_tool_result', _linked_native_read)
    for name, schema, handler in (
        ('hermes_ext_file_search', SEARCH_SCHEMA, _search),
        ('hermes_ext_file_info', INFO_SCHEMA, _info),
        ('hermes_ext_file_verify', VERIFY_SCHEMA, _verify),
        ('hermes_ext_file_read', READ_SCHEMA, _read),
        ('hermes_ext_file_materialize', MATERIALIZE_SCHEMA, _materialize),
        ('hermes_ext_file_cleanup', CLEANUP_SCHEMA, _cleanup),
        ('hermes_ext_file_conversation', CONVERSATION_SCHEMA, _conversation),
    ):
        ctx.register_tool(name=name, toolset='hermes_ext-files', schema=schema,
                          handler=handler, check_fn=_authorized, emoji='')
