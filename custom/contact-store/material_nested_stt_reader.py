"""Private, hash-bound handoff from archive readers to the existing STT queue.

No database access, provider requests or persistent extracted originals here.
The broker supplies only a bounded canonical transcript slice after validating
the current source. ContextVar keeps recursive readers and concurrent requests
separate. This metadata is never accepted by the external RPC dispatcher.
"""
from contextvars import ContextVar
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import stat

from material_description_contract import ContractError

VERSION = 'nested-stt-v1'
REPLAY_CHARS = 10000
_INTERNAL = ContextVar('hermes_ext_nested_stt_internal', default=None)


def media_format(path, row=None):
    """Recognize media bytes; a suffix/MIME alone never authorizes a paid call."""
    with Path(path).open('rb') as stream:
        h = stream.read(512)
    if h.startswith(b'ID3') and len(h) >= 10 and h[3] in (2, 3, 4):
        return 'mp3'
    if len(h) >= 4 and h[0] == 255 and h[1] & 0xe0 == 0xe0:
        # MPEG audio sync, legal layer/version/bitrate/sample-rate fields.
        if ((h[1] >> 3) & 3) != 1 and ((h[1] >> 1) & 3) and (h[2] >> 4) not in (0, 15) and ((h[2] >> 2) & 3) != 3:
            return 'mp3'
        if h[1] & 0xf6 == 0xf0 and ((h[2] >> 2) & 15) <= 12:
            return 'aac'
    if h[:4] in (b'RIFF', b'RF64') and h[8:12] == b'WAVE':
        return 'wav'
    if h[:4] == b'RIFF' and h[8:12] == b'AVI ':
        return 'avi'
    if h.startswith(b'fLaC'):
        return 'flac'
    if h.startswith(b'OggS'):
        return 'ogg'
    if h[:4] == b'FORM' and h[8:12] in (b'AIFF', b'AIFC'):
        return 'aiff'
    if h[4:8] == b'ftyp' and h[8:12] not in (b'heic', b'heix', b'hevc', b'hevx', b'mif1', b'msf1', b'avif', b'avis'):
        return 'iso_bmff'
    if h.startswith(b'\x1a\x45\xdf\xa3') and (b'webm' in h or b'matroska' in h):
        return 'matroska'
    if h.startswith(bytes.fromhex('3026b2758e66cf11a6d900aa0062ce6c')):
        return 'asf'
    return None


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


@contextmanager
def context(row):
    replay = row.get('_nested_stt_replay')
    extract = row.get('_nested_stt_extract')
    if replay is not None and extract is not None:
        raise ContractError('nested_stt_internal_conflict')
    token = _INTERNAL.set({'replay': replay, 'extract': extract})
    try:
        yield
    finally:
        _INTERNAL.reset(token)


def page(row, path, cursor, reader, detected):
    if cursor and (cursor.get('mode') != 'nested_stt' or cursor.get('format') != detected):
        raise ContractError('nested_stt_cursor_changed')
    sha, size = digest(path), Path(path).stat().st_size
    offset = 0 if cursor is None else cursor.get('offset')
    if type(offset) is not int or offset < 0 or (cursor and cursor.get('source_sha256') != sha):
        raise ContractError('nested_stt_source_changed')
    proof = dict(version=VERSION, source_sha256=sha, size_bytes=size,
                 format=detected, offset=offset)
    next_cursor = dict(v=reader.READER, mode='nested_stt', format=detected,
                       source_sha256=sha, offset=offset)
    internal = _INTERNAL.get() or {}
    extraction = internal.get('extract')
    if extraction is not None:
        if (offset or extraction.get('source_sha256') != sha or extraction.get('size_bytes') != size):
            raise ContractError('nested_stt_extract_identity_changed')
        destination = Path(extraction['destination'])
        parent = destination.parent.lstat()
        if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.geteuid() or parent.st_mode & 0o077 or destination.is_symlink():
            raise ContractError('nested_stt_extract_destination_unsafe')
        fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        try:
            with os.fdopen(fd, 'wb') as target, Path(path).open('rb') as source:
                for block in iter(lambda: source.read(1024*1024), b''):
                    target.write(block)
            if destination.stat().st_size != size or digest(destination) != sha:
                raise ContractError('nested_stt_extract_changed')
        except BaseException:
            destination.unlink(missing_ok=True)
            raise
        proof['extracted'] = True
    replay = internal.get('replay')
    if replay is not None:
        if any(replay.get(k) != proof[k] for k in ('source_sha256', 'size_bytes', 'offset')):
            raise ContractError('nested_stt_replay_identity_changed')
        state = replay.get('state')
        if state == 'done':
            text, total = replay.get('text'), replay.get('total_chars')
            if (not isinstance(text, str) or not text or len(text) > REPLAY_CHARS
                    or type(total) is not int or offset + len(text) > total):
                raise ContractError('nested_stt_replay_invalid')
            next_cursor['offset'] = offset + len(text)
            return reader._page([dict(locator='media:source', text=text,
                content_kind='embedded_media_transcript', transcript_source_sha256=sha,
                character_start=offset, character_end=next_cursor['offset'],
                full_transcript_characters=total)], next_cursor, next_cursor['offset'] == total)
        if state not in ('excluded', 'no_audio') or offset:
            raise ContractError('nested_stt_terminal_invalid')
        proof.update(state=state, reason=replay.get('reason'), child_key=replay.get('child_key'))
        next_cursor['terminal'] = state
        return reader._page([dict(locator='media:source', text='',
            _server_nested_stt=proof)], next_cursor, True, metadata=True)
    return reader._page([dict(locator='media:source', text='',
        _server_nested_stt=proof)], next_cursor, False, metadata=True)


def dependency(page):
    parts = page.get('parts', [])
    marked = [p for p in parts if '_server_nested_stt' in p]
    if not marked:
        return None
    if len(parts) != 1 or len(marked) != 1:
        raise ContractError('nested_stt_mixed_dependency')
    return marked[0]


def extract_isolated(row, cursor, expected, destination, *, python_executable):
    """Recreate the exact descendant through the ordinary sandboxed reader."""
    import material_description_reader as reader
    supplied = dict(row, _nested_stt_extract=dict(source_sha256=expected['member_sha256'],
                    size_bytes=expected['size_bytes'], destination=str(destination)))
    result = reader.isolated(supplied, row['original_path'], cursor, python_executable=python_executable)
    part = dependency(result)
    if (not part or part.get('locator') != expected['member_locator']
            or part['_server_nested_stt'].get('extracted') is not True):
        Path(destination).unlink(missing_ok=True)
        raise ContractError('nested_stt_extract_locator_changed')
    return result
