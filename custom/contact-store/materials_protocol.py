"""Bounded, credential-free IPC for authorized MTProto material originals."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from pathlib import Path
import socket
import stat
import tempfile

SOCKET_PATH = '/run/hermes_ext-materials/broker.sock'
MAX_CHUNK = 196608
MAX_FRAME = 600000
MAX_FILE = None  # Compatibility export; IPC chunks remain bounded.


class MaterialError(ValueError):
    """Public error code only; never include personal data or provider exceptions."""

    def __init__(self, code):
        self.code = code
        super().__init__(code)


def positive(value, name):
    if type(value) is not int or not 0 < value < 2**63:
        raise MaterialError('invalid_' + name)
    return value


def identity(request):
    if not isinstance(request, dict):
        raise MaterialError('invalid_request')
    peer = request.get('peer')
    if type(peer) is not int or not -(2**63) < peer < 2**63 or peer == 0:
        raise MaterialError('invalid_peer')
    return (positive(request.get('owner'),'owner'), peer,
            positive(request.get('message_id'),'message_id'), positive(request.get('version'),'version'))


def receive(stream):
    raw = stream.readline(MAX_FRAME + 1)
    if len(raw) > MAX_FRAME or not raw.endswith(b'\n'):
        raise MaterialError('invalid_frame')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise MaterialError('invalid_frame')
    return value


def send(stream, value):
    raw = json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode() + b'\n'
    if len(raw) > MAX_FRAME:
        raise MaterialError('response_too_large')
    stream.write(raw)
    stream.flush()


def call(request, socket_path=SOCKET_PATH):
    """One RPC, no automatic retry of a claim/dispatch/finish with unknown outcome."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(60)
        connection.connect(socket_path)
        with connection.makefile('rwb') as stream:
            send(stream, request)
            result = receive(stream)
    if result.get('status') == 'error':
        raise MaterialError(result.get('error_type', 'broker_error'))
    return result


def download(request, destination, rpc=call):
    """Return only a completely verified local copy; source is rechecked each chunk."""
    ident = dict(zip(('owner', 'peer', 'message_id', 'version'), identity(request)))
    catalog_occurrence_id = request.get('catalog_occurrence_id')
    if catalog_occurrence_id is not None:
        import uuid
        try:
            catalog_occurrence_id = str(uuid.UUID(str(catalog_occurrence_id)))
        except (ValueError, TypeError, AttributeError):
            raise MaterialError('invalid_catalog_occurrence_id') from None
        ident['catalog_occurrence_id'] = catalog_occurrence_id
    expected = request.get('source_sha256')
    if expected is not None:
        if not isinstance(expected, str) or not re.fullmatch('[0-9a-f]{64}', expected):
            raise MaterialError('original_hash_invalid')
        ident['source_sha256'] = expected
    verified = rpc(dict(ident, action='verify'))
    if verified.get('status') != 'ok' or verified.get('original_verified') is not True:
        raise MaterialError('original_unavailable')
    size, digest = verified['size_bytes'], verified['source_sha256']
    if type(size) is not int or size < 0:
        raise MaterialError('original_size_invalid')
    if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
        raise MaterialError('original_hash_invalid')
    if expected is not None and digest != expected:
        raise MaterialError('source_changed')
    root = Path(destination)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    root_info = root.lstat()
    if (not stat.S_ISDIR(root_info.st_mode) or root_info.st_uid != os.geteuid()
            or root_info.st_mode & 0o077 or any(p.is_symlink() for p in root.parents)):
        raise MaterialError('unsafe_download_directory')
    actual = hashlib.sha256()
    offset = 0
    final = root / digest
    with tempfile.NamedTemporaryFile(dir=root, prefix='.material-', delete=False) as temp:
        temp_path = Path(temp.name)
        try:
            while offset < size:
                part = rpc(dict(ident, action='read_chunk', source_sha256=digest,
                                offset=offset, length=min(MAX_CHUNK, size-offset)))
                if (part.get('status') != 'ok' or part.get('offset') != offset
                        or part.get('source_sha256') != digest or part.get('size_bytes') != size):
                    raise MaterialError('source_changed')
                raw = base64.b64decode(part['data'], validate=True)
                if len(raw) != min(MAX_CHUNK, size-offset):
                    raise MaterialError('invalid_chunk')
                temp.write(raw)
                actual.update(raw)
                offset += len(raw)
            if actual.hexdigest() != digest:
                raise MaterialError('original_hash_mismatch')
            # A policy change after the last chunk must not publish the cached path.
            last = rpc(dict(ident, action='verify', source_sha256=digest))
            if last.get('status') != 'ok' or last.get('source_sha256') != digest:
                raise MaterialError('source_changed')
            temp.flush()
            os.fsync(temp.fileno())
            os.replace(temp_path, final)
        finally:
            temp_path.unlink(missing_ok=True)
    return dict(verified, local_path=str(final), local_copy_verified=True)
