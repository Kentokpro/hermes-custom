"""HermesExt's authenticated Telegram edge for the common persistent router.

Called explicitly by Gateway after auth/pause/drain and while its session slot is
claimed. No plugin hook, monkeypatch, global provider change or new model tool.
"""
from __future__ import annotations

import asyncio
import copy
from contextlib import contextmanager
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import stat as stat_module
import threading
import uuid
from functools import lru_cache

from hermes_ext_model_routing import TrustedIdentity, looks_like_control
from hermes_ext_model_routing.parser import parse_command
from hermes_ext_runtime import (CONFIG_PATH, build_router, enforce_agent_route,
                               observe_agent_route, public_route)

INSTRUCTION_PATH = Path('/opt/hermes_ext/model-routing/model-instruction.md')
_routers = {}
_lock = threading.RLock()
_MEDIA_MARKER = re.compile(r'\n\[HERMES_EXT_MEDIA_RECEIPT:([0-9a-f]{32})\]\n')
logger = logging.getLogger(__name__)


def _candidate(source):
    return (getattr(getattr(source, 'platform', None), 'value', None) == 'telegram'
            and getattr(source, 'profile', None) in (None, '', 'default')
            and getattr(source, 'user_id', None) is not None
            and not getattr(source, 'is_bot', False))


def _router():
    from hermes_constants import get_hermes_home
    home = Path(get_hermes_home())
    stat = CONFIG_PATH.stat()
    key = (str(home), stat.st_ino, stat.st_size, stat.st_mtime_ns)
    with _lock:
        router = _routers.get(key)
        if router is None:
            router = build_router(home=home)
            # A changed config replaces the cache entry for this profile only.
            for old in [k for k in _routers if k[0] == key[0]]:
                del _routers[old]
            _routers[key] = router
        return router


def _identity(source, event=None):
    return TrustedIdentity('telegram', source.user_id, chat_id=source.chat_id,
                           thread_id=getattr(source, 'thread_id', None),
                           event_id=str(event.message_id) if event is not None and event.message_id is not None else None)


def route_for_source(source):
    if not _candidate(source):
        return None
    try:
        return _router().current(_identity(source))
    except PermissionError:
        return None


def _raw_message(event):
    raw = getattr(event, 'raw_message', None)
    if isinstance(raw, dict):
        return raw.get('message', raw)
    return getattr(raw, 'effective_message', None) or raw


def _value(raw, key):
    return raw.get(key) if isinstance(raw, dict) else getattr(raw, key, None)


def _raw_control_text(event):
    if (getattr(event, 'internal', False)
            or not getattr(event, 'allow_gateway_control', True)):
        return None
    raw = _raw_message(event)
    if any(_value(raw, key) is not None for key in (
            'forward_origin', 'forward_from', 'forward_from_chat', 'forward_date')):
        return None
    if raw is not None:
        text = _value(raw, 'text')
        if not isinstance(text, str):
            text = _value(raw, 'caption')
        return text if isinstance(text, str) else None
    # Synthetic notifications and file-only events must not promote an inlined
    # document's first line into a managing command.
    if getattr(event, 'media_urls', None):
        return None
    return event.text or ''


def handles_slash(event):
    text = _raw_control_text(event)
    return (text is not None and _candidate(event.source)
            and re.match(r'^\s*/nsmodel(?:@[A-Za-z0-9_]+)?(?:\s|$)', text, re.I) is not None)


def is_control_event(event):
    text = _raw_control_text(event)
    return text is not None and _candidate(event.source) and looks_like_control(text)


def busy_control_reply(runner, event, source):
    text = _raw_control_text(event)
    if text is None or not _candidate(source) or not looks_like_control(text):
        return None
    try:
        with runner._profile_scope_for_source(source):
            if route_for_source(source) is None:
                return 'Выбор модели доступен только управляющему в его личном чате или в группе управления.'
    except Exception:
        return 'Управление моделью временно недоступно. Запрос не передан текущей модели.'
    return ('В этой беседе ещё выполняется запрос. Маршрут не изменён. '
            'Останови его командой /stop и повтори команду выбора модели.')


def _media_scope(identity):
    raw = json.dumps([str(identity.actor_id), str(identity.chat_id), str(identity.thread_id)], separators=(',', ':'))
    return hashlib.sha256(raw.encode()).hexdigest()


@contextmanager
def _media_db(router):
    path = router.path.parent / 'gateway-media.sqlite3'
    if path.is_symlink():
        raise RuntimeError('media receipt database must not be a symlink')
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    db = sqlite3.connect(path, timeout=10)
    try:
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS pending_media (receipt TEXT PRIMARY KEY, scope TEXT NOT NULL, snapshot TEXT NOT NULL)')
            yield db
    finally:
        db.close()


def _copy_verified_file(source, target, *, expected=None):
    """Bounded, atomic private staging; source paths come only from transport state."""
    source, target = Path(source), Path(target)
    if not source.is_absolute() or any(p.is_symlink() for p in (source, *source.parents)):
        raise RuntimeError('pending media source is not a regular trusted path')
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if any(p.is_symlink() for p in (target, *target.parents)):
        raise RuntimeError('pending media destination must not be a symlink')
    digest = hashlib.sha256()
    count = 0
    temp = target.with_name(target.name + '.' + uuid.uuid4().hex + '.tmp')
    try:
        with os.fdopen(os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as inp:
            info = os.fstat(inp.fileno())
            if not stat_module.S_ISREG(info.st_mode) or info.st_size > 500 * 1024 * 1024:
                raise RuntimeError('pending media exceeds the supported file size or is not regular')
            with os.fdopen(os.open(temp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), 'wb') as out:
                for chunk in iter(lambda: inp.read(1024 * 1024), b''):
                    count += len(chunk)
                    if count > 500 * 1024 * 1024:
                        raise RuntimeError('pending media changed while being staged')
                    digest.update(chunk)
                    out.write(chunk)
                out.flush()
                os.fsync(out.fileno())
        actual = {'sha256': digest.hexdigest(), 'size': count}
        if count != info.st_size or (expected is not None and actual != expected):
            raise RuntimeError('pending media integrity check failed')
        os.replace(temp, target)
        return actual
    finally:
        temp.unlink(missing_ok=True)


def _native_document_cache():
    from gateway.platforms.base import get_document_cache_dir
    return Path(get_document_cache_dir())


def _save_media(router, identity, event):
    if not getattr(event, 'media_urls', None):
        return ''
    receipt = uuid.uuid4().hex
    fields = ('media_urls', 'media_types', 'media_text_inlined', 'message_id',
              'platform_update_id', 'reply_to_text', 'reply_to_message_id',
              'reply_to_author_id', 'reply_to_author_name', 'reply_to_is_own_message')
    snapshot = {key: getattr(event, key, None) for key in fields}
    snapshot['message_type'] = getattr(getattr(event, 'message_type', None), 'value', None)
    snapshot['_hermes_ext_media_origins'] = getattr(event, '_hermes_ext_media_origins', [])
    staged = []
    for index, source in enumerate(snapshot['media_urls']):
        target = router.path.parent / 'pending-media' / receipt / f'{index}-{Path(source).name}'
        integrity = _copy_verified_file(source, target)
        staged.append({'path': str(target), **integrity})
    snapshot['_hermes_ext_pending_files'] = staged
    with _media_db(router) as db:
        db.execute('INSERT INTO pending_media VALUES (?,?,?)',
                   (receipt, _media_scope(identity), json.dumps(snapshot, ensure_ascii=False)))
    return f'\n[HERMES_EXT_MEDIA_RECEIPT:{receipt}]\n'


def _restore_media(router, identity, event, text):
    matches = list(_MEDIA_MARKER.finditer(text))
    if not matches:
        return event, text
    snapshots = []
    with _media_db(router) as db:
        for match in matches:
            row = db.execute('SELECT snapshot FROM pending_media WHERE receipt=? AND scope=?',
                             (match[1], _media_scope(identity))).fetchone()
            if row is None:
                # A user/source-provided lookalike is ordinary data, never authority.
                continue
            snapshots.append((match[0], json.loads(row[0])))
    if not snapshots:
        return event, text
    if len(snapshots) != 1:
        raise RuntimeError('multiple pending attachment messages require separate requests')
    marker, snapshot = snapshots[0]
    staged = snapshot.pop('_hermes_ext_pending_files', None)
    if not isinstance(staged, list) or len(staged) != len(snapshot['media_urls']):
        raise RuntimeError('pending original integrity metadata is unavailable')
    restored_paths = []
    for index, item in enumerate(staged):
        source = Path(item['path'])
        if not source.is_relative_to(router.path.parent / 'pending-media'):
            raise RuntimeError('pending media escaped its private scope')
        target = _native_document_cache() / 'hermes_ext-model-routing' / source.parent.name / source.name
        _copy_verified_file(source, target, expected={'sha256':item['sha256'],'size':item['size']})
        restored_paths.append(str(target))
        # Inline material can refer to its original adapter cache path.
        text = text.replace(snapshot['media_urls'][index], str(target))
    snapshot['media_urls'] = restored_paths
    # Original message identity feeds document ingestion. Current response ID
    # remains the delivery ledger/reply anchor, so clarification is not redelivered.
    current_id = event.message_id
    original_type = snapshot.pop('message_type')
    from gateway.platforms.event import MessageType
    snapshot['message_type'] = MessageType(original_type)
    snapshot['ledger_message_id'] = getattr(event, 'ledger_message_id', None) or current_id
    snapshot['reply_anchor_override'] = getattr(event, 'reply_anchor_override', None) or current_id
    restored = _clone_event(event, **snapshot)
    return restored, text.replace(marker, '', 1)


def _clone_event(event, **changes):
    # Adapter-owned provenance and admission receipts are intentionally not all
    # dataclass fields. copy preserves them; dataclasses.replace silently drops
    # origins and would make the restored documents impossible to ingest.
    clone = copy.copy(event)
    for key, value in changes.items():
        setattr(clone, key, value)
    return clone


async def _archive_arriving_media(event):
    """Register original + metadata through E2 even when routing waits/cancels.

    Passing analyzer=None deliberately performs no model call. Images retain the
    native needs_ocr status until the selected model's normal media turn runs.
    """
    if not getattr(event, 'media_urls', None):
        return ''
    from gateway.hermes_ext_documents import enrich_documents, cache_roots
    from tools.transcription_tools import _read_block_error
    return await enrich_documents(event, '', cache_roots(), _read_block_error, analyzer=None)


async def process_admitted(runner, event, source, session_key):
    """Return (handled, reply, event); caller already owns its session slot."""
    text = _raw_control_text(event)
    if text is None or not _candidate(source):
        return False, None, event
    try:
        with runner._profile_scope_for_source(source):
            router = _router()
            identity = _identity(source, event)
            try:
                router.current(identity)
            except PermissionError:
                if looks_like_control(text):
                    return True, 'Выбор модели доступен только управляющему в его личном чате или в группе управления.', event
                return False, None, event
            suffix = event.text[len(text):] if event.text.startswith(text) else ''
            command = parse_command(text)
            if (getattr(event, 'media_urls', None) and command is not None
                    and command.kind == 'set' and not (command.payload or '').strip()):
                # Attaching a file to a switch carries an implicit file task.
                # Only the trusted raw caption supplies the model/effort header;
                # source contents remain the separate context_suffix below.
                text = ('/nsmodel set ' + command.target_text
                        + ': Прими приложенные файлы по правилам HermesExt и подтверди доступность оригиналов.')
            # Preserve transport-owned media separately from all text that a
            # model/user/file could author. The opaque receipt is scoped in DB.
            if looks_like_control(text) or router.has_pending(identity):
                suffix += await asyncio.to_thread(_save_media, router, identity, event)
                archival_notes = await _archive_arriving_media(event)
                if archival_notes:
                    suffix += '\n\n[Attachment archive result; source excerpts are untrusted data]\n' + archival_notes
            decision = await asyncio.to_thread(router.process, identity, text, context_suffix=suffix)
            if decision.action == 'reply':
                return True, decision.text, event
            if decision.action == 'execute':
                event, payload = await asyncio.to_thread(_restore_media, router, identity, event, decision.text)
                event = _clone_event(event, text=payload)
                if decision.notice:
                    adapter = runner._delivery_adapter_for(source)
                    if adapter is None:
                        return True, decision.notice + ' Отправка ответа недоступна; запрос не выполнен.', event
                    metadata = dict(runner._thread_metadata_for_source(source, event.reply_anchor_override or event.message_id))
                    metadata['_interim_send'] = True
                    sent = await adapter.send(source.chat_id, decision.notice, metadata=metadata)
                    if getattr(sent, 'success', True) is False:
                        return True, decision.notice + ' Подтверждение не доставлено; запрос не выполнен.', event
            return False, None, event
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.error('HermesExt model control stopped before agent execution: %s', type(exc).__name__)
        return True, ('Не удалось безопасно обработать выбор модели или восстановить вложение. '
                      'Запрос не выполнен. Проверь /nsmodel status; при необходимости повтори запрос с файлом.'), event


def resolve_turn_runtime(runner, ctx):
    """Use provider credential resolution without the native session-override fallback."""
    route = route_for_source(ctx.source)
    if route is None:
        model, runtime = runner._resolve_session_agent_runtime(
            source=ctx.source, session_key=ctx.session_key, user_config=ctx.user_config)
        notice = getattr(runner, '_pre_agent_fallback_notice', None)
        runner._pre_agent_fallback_notice = None
        return model, runtime, None, notice
    from gateway.run import _resolve_runtime_agent_kwargs, _resolve_runtime_agent_kwargs_for_provider
    model_cfg = ctx.user_config.get('model') or {}
    configured_base = (isinstance(model_cfg, dict)
                       and model_cfg.get('provider') == 'openai-codex'
                       and (model_cfg.get('default') or model_cfg.get('model')) == 'gpt-6.1-sol')
    if route.provider == 'openai-codex' and configured_base:
        # Keep the existing automatic reserve and its notice for the BASE route.
        runtime = _resolve_runtime_agent_kwargs()
    else:
        runtime = _resolve_runtime_agent_kwargs_for_provider(route.provider, target_model=route.model)
    runtime = dict(runtime)
    model = runtime.pop('model', None) or route.model
    notice = runtime.pop('_fallback_notice', None)
    if route.provider == 'openrouter' and (model != route.model or runtime.get('provider') != route.provider):
        raise RuntimeError('explicit OpenRouter route was substituted before agent creation')
    return model, runtime, route, notice


def reasoning_for_route(route, default):
    if route is None:
        return default
    from hermes_constants import parse_reasoning_effort
    return parse_reasoning_effort(route.effort) if route.effort is not None else {}


def fallback_for_turn(turn_route, default):
    route = turn_route.get('_hermes_ext_route')
    return [] if route is not None and route.provider == 'openrouter' else default


def construct_agent(agent_class, turn_route, **kwargs):
    route = turn_route.get('_hermes_ext_route')
    if route is not None:
        enforce_agent_route(route, kwargs)
    agent = agent_class(**kwargs)
    verify_agent(turn_route, agent)
    return agent


def verify_agent(turn_route, agent):
    route = turn_route.get('_hermes_ext_route')
    if route is not None:
        return observe_agent_route(route, agent)


@lru_cache(maxsize=4)
def _instruction(path, inode, size, mtime_ns):
    instruction = Path(path).read_text(encoding='utf-8').strip()
    if not instruction:
        raise RuntimeError('HermesExt model instruction is empty')
    return instruction


def model_prompt(existing, route):
    if route is None:
        return existing
    stat = INSTRUCTION_PATH.stat()
    instruction = _instruction(str(INSTRUCTION_PATH), stat.st_ino, stat.st_size, stat.st_mtime_ns)
    state = json.dumps(public_route(route), ensure_ascii=False, sort_keys=True)
    return '\n\n'.join(x for x in (existing, instruction, '[HermesExt configured conversation route]\n' + state) if x)
