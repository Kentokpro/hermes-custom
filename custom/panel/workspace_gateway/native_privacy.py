"""Read-only exact credential redaction for a fresh native worker process.

The pinned NativeExecutor remains the execution implementation. This wrapper
does not select a credential, resolve a provider, refresh authentication or
alter persisted Hermes history. It supplies current, known credential values
to the existing public-text filter before history recovery as well as a run.

Only current environment credentials and the main profile's known auth store
fields are covered by exact matching. Native/adapter pattern redaction remains
in force; this does not claim classification of arbitrary private information
or recover opaque values removed from all trusted credential sources.
"""

from __future__ import annotations

import errno
import json
import os
import re
import stat
import struct
from collections.abc import Callable, Mapping
from pathlib import Path
from threading import RLock

from .native_adapter import NativeExecutor, NativeRefusal, load_native_bindings

MAIN_HOME = Path("/opt/hermes-profile")
HERMES_UID = 1000
MAX_AUTH_BYTES = 4 * 1024 * 1024
MAX_VALUES = 1024
MAX_SECRET_BYTES = 131072
_SECRET_FIELDS = frozenset({
    "api_key", "access_token", "refresh_token", "id_token", "token",
    "client_secret", "password", "secret",
})
_ENV_SECRET = re.compile(r"(?i)(?:api.?key|token|password|passwd|secret)")


def _need(condition):
    if not condition:
        raise NativeRefusal("native_privacy_sources_unavailable")


def _stable(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _acl(fd, *, private):
    """Check effective access ACLs; masked named entries grant no permission."""
    try:
        raw = os.getxattr(fd, "system.posix_acl_access")
    except OSError as exc:
        _need(exc.errno in {errno.ENODATA, errno.ENOTSUP, errno.EOPNOTSUPP})
        return
    _need(len(raw) >= 4 and (len(raw) - 4) % 8 == 0 and struct.unpack_from("<I", raw)[0] == 2)
    entries = [struct.unpack_from("<HHI", raw, offset) for offset in range(4, len(raw), 8)]
    _need(all(tag in {1, 2, 4, 8, 16, 32} and 0 <= perm <= 7 for tag, perm, _ in entries))
    masks = [perm for tag, perm, _ in entries if tag == 16]
    _need(len(masks) <= 1)
    mask = masks[0] if masks else 7
    for tag, permission, identity in entries:
        if tag in {1, 16}:
            continue  # The owning user was checked; mask grants nothing alone.
        effective = permission & mask if tag in {2, 4, 8} else permission
        if tag == 2 and identity in {0, HERMES_UID}:
            continue
        _need(not effective if private else not effective & 2)


def _directory(fd):
    info = os.fstat(fd)
    _need(stat.S_ISDIR(info.st_mode) and info.st_uid in {0, HERMES_UID}
          and not info.st_mode & 0o022)
    _acl(fd, private=False)
    return _stable(info)


def _read_auth(home: Path) -> bytes:
    """Read one fixed file via no-follow directory descriptors; never list files."""
    _need(Path(home) == MAIN_HOME and os.getuid() == os.geteuid() == HERMES_UID)
    directory = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _directory(directory)
        for component in MAIN_HOME.parts[1:]:
            child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            try:
                _directory(child)
            except BaseException:
                os.close(child)
                raise
            os.close(directory)
            directory = child
        home_identity = _directory(directory)
        fd = os.open("auth.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        try:
            before = os.fstat(fd)
            _need(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and before.st_uid == HERMES_UID
                  and stat.S_IMODE(before.st_mode) == 0o600 and 0 < before.st_size <= MAX_AUTH_BYTES)
            _acl(fd, private=True)
            chunks, length = [], 0
            while length <= MAX_AUTH_BYTES:
                part = os.read(fd, min(65536, MAX_AUTH_BYTES + 1 - length))
                if not part:
                    break
                chunks.append(part)
                length += len(part)
            _need(length == before.st_size and _stable(before) == _stable(os.fstat(fd)))
            # Atomic credential rotation during this read must trigger a fresh
            # operation, not return an obsolete redaction source as current.
            _need(_stable(before) == _stable(os.stat("auth.json", dir_fd=directory, follow_symlinks=False))
                  and home_identity == _directory(directory))
            return b"".join(chunks)
        finally:
            os.close(fd)
    finally:
        os.close(directory)


def _decode(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            _need(key not in value)
            value[key] = item
        return value

    def invalid(_):
        raise NativeRefusal("native_privacy_sources_unavailable")

    value = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid)
    _need(isinstance(value, dict))
    return value


def _values(auth: Mapping, environment: Mapping) -> tuple[str, ...]:
    """Known auth fields only; no provider selection or arbitrary field logging."""
    values = set()

    def add(value):
        _need(value is None or isinstance(value, str))
        if value:
            _need(len(value.encode("utf-8")) <= MAX_SECRET_BYTES)
            # Existing pinned public-text matching has an eight-character
            # floor. Short operational values are not useful exact patterns.
            if len(value) >= 8:
                values.add(value)
                _need(len(values) <= MAX_VALUES)

    def record(value):
        _need(isinstance(value, dict))
        for key in _SECRET_FIELDS:
            if key in value:
                add(value[key])
        tokens = value.get("tokens")
        if tokens is not None:
            _need(isinstance(tokens, dict))
            for key in _SECRET_FIELDS:
                if key in tokens:
                    add(tokens[key])

    providers = auth.get("providers", {})
    pool = auth.get("credential_pool", {})
    _need(isinstance(providers, dict) and isinstance(pool, dict))
    for value in providers.values():
        record(value)
    for rows in pool.values():
        _need(isinstance(rows, list))
        for value in rows:
            record(value)
    for name, value in tuple(environment.items()):
        if isinstance(name, str) and _ENV_SECRET.search(name):
            add(value)
    _need(bool(values))
    return tuple(sorted(values, key=lambda value: (-len(value), value)))


def load_exact_secrets(home: Path, *, environment=None) -> tuple[str, ...]:
    """Only source values in memory; fixed safe failure, no credential hashes."""
    try:
        auth = _decode(_read_auth(home))
        return _values(auth, os.environ if environment is None else environment)
    except Exception:
        raise NativeRefusal("native_privacy_sources_unavailable") from None


class PrivacyGuardedNativeExecutor(NativeExecutor):
    """Preserve the native provider path and add restart-safe current redaction."""

    def __init__(self, settings, *, bindings_loader=load_native_bindings,
                 privacy_loader: Callable[[Path], tuple[str, ...]] = load_exact_secrets):
        self._privacy_lock = RLock()
        self._privacy_values: tuple[str, ...] = ()
        self._runtime_values: tuple[str, ...] = ()
        self._privacy_loader = privacy_loader
        super().__init__(settings, bindings_loader=bindings_loader)

    @property
    def _secrets(self):
        # The pinned _run assigns its provider/env values immediately before
        # constructing _Stream. Merge here so its hold length also covers the
        # auth-store values, not only the final sanitizer callback.
        with self._privacy_lock:
            return tuple(sorted(set(self._runtime_values + self._privacy_values),
                                key=lambda value: (-len(value), value)))

    @_secrets.setter
    def _secrets(self, values):
        with self._privacy_lock:
            self._runtime_values = tuple(values)

    def _refresh_privacy(self):
        try:
            values = self._privacy_loader(self.settings.hermes_home)
            _need(isinstance(values, tuple) and values and len(values) <= MAX_VALUES
                  and all(isinstance(value, str) and 8 <= len(value)
                          and len(value.encode("utf-8")) <= MAX_SECRET_BYTES for value in values))
            with self._privacy_lock:
                self._privacy_values = values
        except Exception:
            raise NativeRefusal("native_privacy_sources_unavailable") from None

    def _prepare_private_read(self):
        if self._bindings is None:
            # Validate the credential source before any native bootstrap. The
            # pinned loader may populate os.environ from the main .env while
            # importing run_agent, so take a second snapshot after that import.
            # This never resolves a provider or refreshes authentication.
            self._refresh_privacy()
            self._native()
        self._refresh_privacy()

    def chat_names(self, actor, scopes, *, titles=True):
        if titles:
            self._prepare_private_read()
        return super().chat_names(actor, scopes, titles=titles)

    def rename_chat(self, actor, cid, native_id, prior, title, register):
        self._prepare_private_read()
        return super().rename_chat(actor, cid, native_id, prior, title, register)

    def history_owned(self, actor, conversation_id, native_session_id, request_ids):
        self._history_scope(actor, conversation_id)
        if request_ids:
            self._prepare_private_read()
        return super().history_owned(actor, conversation_id, native_session_id, request_ids)

    def reconcile(self, job):
        self._validate_job(job)
        self._prepare_private_read()
        return super().reconcile(job)

    def _run(self, job, sink, cancelled):
        self._refresh_privacy()
        return super()._run(job, sink, cancelled)
