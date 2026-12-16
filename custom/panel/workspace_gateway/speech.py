"""Private, on-request Russian speech; independent of ordinary voice/STT."""
from contextlib import contextmanager
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
import base64
import hashlib
import http.client
import io
import json
from email.message import Message
import re
import select
import uuid
import os
import sqlite3
import stat
import socket
import threading
import time
import wave

from .errors import GatewayError
from .voice_timing import record as record_timing
from .schema import fields, identifier, integer, principal, text as checked_text
from .speech_catalog import model_spec, public_models, selected_model
from .speech_language import russian_spoken_text

MAX_SETTINGS = 2048
MAX_ATTEMPTS = 16384  # Retain tombstones; capacity exhaustion fails closed, never permits replay.
MAX_TEXT_BYTES = 32768
MAX_CHUNK_CHARS = 480
MAX_CHUNKS = 256
MAX_AUDIO = 2 * 1024 * 1024
PREFIX_SECONDS = 0.8
IDLE_CONNECTION_SECONDS = 10
MAX_BUFFERED = 2
MAX_MEMORY_ATTEMPTS = 8
MAX_LIVE_JOBS = 4
MAX_WALL_SECONDS = 180
AUDIO_TTL_SECONDS = 300
PROVIDER_WALL_SECONDS = 60
SOCKET_TIMEOUT_SECONDS = 15
_SAFE_ERRORS = {"speech_audio_invalid", "speech_disabled", "speech_cancelled", "speech_model_unavailable",
                "speech_provider_unavailable", "speech_provider_failed", "speech_provider_uncertain",
                "speech_credit_unavailable", "speech_rate_limited", "speech_storage_unavailable"}
_SENTENCE_END = re.compile(r'[.!?…]["»”’)]*\s+|\n+')
_LEDGER_SCHEMA = (
    "CREATE TABLE speech_meta(version INTEGER NOT NULL, ledger_id TEXT NOT NULL)",
    """CREATE TABLE speech_settings(
        account INTEGER NOT NULL, actor TEXT NOT NULL, cid TEXT NOT NULL, model TEXT NOT NULL,
        PRIMARY KEY(account,actor,cid))""",
    """CREATE TABLE speech_attempts(
        id TEXT PRIMARY KEY, account INTEGER NOT NULL, actor TEXT NOT NULL, cid TEXT NOT NULL,
        request_id TEXT NOT NULL, digest TEXT NOT NULL, model TEXT NOT NULL, status TEXT NOT NULL,
        runner TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL, error TEXT,
        UNIQUE(account,actor,request_id))""",
)


def split_text(value, *, max_bytes=MAX_TEXT_BYTES):
    """Partition *all* published text; prefer sentence/word boundaries to cuts."""
    checked_text(value, max_bytes=max_bytes)
    result, start = [], 0
    while start < len(value):
        end = min(start + MAX_CHUNK_CHARS, len(value))
        window = value[start:end]
        boundary = _SENTENCE_END.search(window)
        if boundary:
            end = start + boundary.end()
        elif end < len(value):
            words = [match.end() for match in re.finditer(r"\s+", window)]
            cut = (words or [len(window)])[-1]
            if window[:cut].strip():
                end = start + cut
        result.append(value[start:end])
        start = end
    if len(result) > MAX_CHUNKS:
        raise GatewayError("speech_text_too_large", 413)
    return result


@dataclass
class _Attempt:
    actor: object
    cid: str
    request_id: str
    id: str
    model: str
    lane: object = None
    active: bool = True
    status: str = "running"
    created: float = 0
    began: float = field(default_factory=time.monotonic)
    finished: float = 0
    ended: float = 0
    worker: object = None
    cancelled: threading.Event = field(default_factory=threading.Event)
    audio: deque = field(default_factory=deque)
    prefix: dict | None = None
    delivered: int = 0
    acknowledged: int = 0


class SpeechService:
    def __init__(self, directory: Path, *, synthesize, enabled, clock=time.time, initialize=True):
        if type(initialize) is not bool:
            raise GatewayError('speech_storage_unavailable', 503)
        self.directory = Path(directory)
        self.path = self.directory / "speech.sqlite3"
        self.marker = self.directory / 'speech.initialized'
        self.initialize, self.ledger_id = initialize, None
        self.synthesize, self.enabled, self.clock = synthesize, enabled, clock
        self.lock = threading.RLock()
        self.condition = threading.Condition(self.lock)
        self.instance = str(uuid.uuid4())
        self.attempts = {}
        self.lanes = {}
        self.guard = None
        self.closed = False

    def _available(self, actor, cid):
        try:
            return not self.closed and self.enabled(actor, cid) is True
        except Exception:
            return False

    @staticmethod
    def _private_fd(path, flags):
        fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_nlink != 1):
            os.close(fd)
            raise GatewayError('speech_storage_unavailable', 503)
        return fd

    def _sync_directory(self):
        fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _prepare_ledger(self):
        # A marker is written FIRST. An interrupted initialization is a
        # fail-closed operator incident, never an invitation to erase receipts.
        marker_exists = self.marker.exists() or self.marker.is_symlink()
        database_exists = self.path.exists() or self.path.is_symlink()
        fresh = False
        if not marker_exists and not database_exists:
            if not self.initialize or self.ledger_id is not None:
                raise GatewayError('speech_storage_unavailable', 503)
            if any(Path(str(self.path) + suffix).exists() or Path(str(self.path) + suffix).is_symlink()
                   for suffix in ('-journal', '-wal', '-shm')):
                raise GatewayError('speech_storage_unavailable', 503)
            ledger_id = str(uuid.uuid4())
            fd = self._private_fd(self.marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
            try:
                with os.fdopen(fd, 'wb') as stream:
                    stream.write(('speech-ledger-v1\n' + ledger_id + '\n').encode('ascii'))
                    stream.flush()
                    os.fsync(stream.fileno())
            finally:
                self._sync_directory()
            fd = self._private_fd(self.path, os.O_RDWR | os.O_CREAT | os.O_EXCL)
            os.close(fd)
            self._sync_directory()
            fresh = True
        elif not marker_exists or not database_exists:
            raise GatewayError('speech_storage_unavailable', 503)
        fd = self._private_fd(self.marker, os.O_RDONLY)
        try:
            marker = os.read(fd, 128)
        finally:
            os.close(fd)
        if not re.fullmatch(rb'speech-ledger-v1\n[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\n', marker):
            raise GatewayError('speech_storage_unavailable', 503)
        ledger_id = marker.decode('ascii').splitlines()[1]
        if self.ledger_id is not None and ledger_id != self.ledger_id:
            raise GatewayError('speech_storage_unavailable', 503)
        self.ledger_id = ledger_id
        fd = self._private_fd(self.path, os.O_RDWR)
        os.close(fd)
        return fresh

    def _check_ledger(self, db):
        normalize = lambda value: ' '.join(value.split()).lower()
        actual = {normalize(row[0]) for row in db.execute(
            "SELECT sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")}
        if actual != {normalize(sql) for sql in _LEDGER_SCHEMA}:
            raise GatewayError('speech_storage_unavailable', 503)
        meta = db.execute('SELECT version,ledger_id FROM speech_meta').fetchall()
        if [tuple(row) for row in meta] != [(1, self.ledger_id)]:
            raise GatewayError('speech_storage_unavailable', 503)
        if [row[0] for row in db.execute('PRAGMA quick_check')] != ['ok']:
            raise GatewayError('speech_storage_unavailable', 503)

    @contextmanager
    def _db(self):
        db = None
        try:
            if self.initialize:
                self.directory.mkdir(mode=0o700, exist_ok=True)
            info = self.directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise GatewayError("speech_storage_unavailable", 503)
            fresh = self._prepare_ledger()
            for suffix in ("-journal", "-wal", "-shm"):
                side = Path(str(self.path) + suffix)
                if side.is_symlink():
                    raise GatewayError("speech_storage_unavailable", 503)
                if side.exists():
                    info = side.stat()
                    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                            or info.st_mode & 0o077 or info.st_nlink != 1):
                        raise GatewayError("speech_storage_unavailable", 503)
            db = sqlite3.connect(self.path.absolute().as_uri() + '?mode=rw', uri=True, timeout=3)
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=FULL")
            if fresh:
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    for statement in _LEDGER_SCHEMA:
                        db.execute(statement)
                    db.execute('INSERT INTO speech_meta VALUES(1,?)', (self.ledger_id,))
                self._sync_directory()
            self._check_ledger(db)  # Existing ledgers are NEVER migrated/repaired here.
            db.execute("PRAGMA secure_delete=ON")
            db.execute("PRAGMA max_page_count=4096")
            with db:
                yield db
        except (OSError, sqlite3.Error) as exc:
            raise GatewayError("speech_storage_unavailable", 503) from None
        finally:
            if db is not None:
                db.close()

    def handle(self, actor, body):
        principal({"account_id": actor.account_id, "actor_id": actor.actor_id})
        actions = {"catalog": set(), "settings": {"model_id"},
                   "start": {"request_id", "speech_id", "text"},
                   "poll": {"request_id", "speech_id", "after"},
                   "cancel": {"request_id", "speech_id"}}
        if not isinstance(body, dict) or not isinstance(body.get("action"), str) or body["action"] not in actions:
            raise GatewayError("speech_invalid")
        action = body["action"]
        fields(body, {"action", "conversation_id"} | actions[action], {"audio_after"} if action == "poll" else set())
        cid = identifier(body["conversation_id"])
        with self.condition:
            self._maintain()
        if action in ("catalog", "settings"):
            return self._settings(actor, cid, body)
        identifier(body["request_id"])
        identifier(body["speech_id"])
        if action == "start":
            with self.condition:
                return self._start(actor, cid, body)
        return self._poll(actor, cid, body)

    def cancel_scope(self, actor, cid):
        """Trusted worker-only interrupt; never a new synthesis or browser text endpoint."""
        with self.condition, self._db() as db:
            rows = db.execute("SELECT * FROM speech_attempts WHERE account=? AND actor=? AND cid=? "
                              "AND status IN ('running','done','uncertain')",
                              (actor.account_id, actor.actor_id, cid)).fetchall()
            for row in rows:
                self._cancel_row(db, row)

    def _expire(self, db, state, error):
        state.cancelled.set()
        state.audio.clear()
        state.prefix = None
        state.status = "expired"
        db.execute("UPDATE speech_attempts SET status='expired',error=?,updated=? WHERE id=? AND runner=? "
                   "AND status IN ('running','done')", (error, self.clock(), state.id, self.instance))
        self.condition.notify_all()

    def _maintain(self):
        now, monotonic = self.clock(), time.monotonic()
        expired = []
        for state in list(self.attempts.values()):
            if state.status in ('running', 'done') and not self._available(state.actor, state.cid):
                with self._db() as db:
                    row = db.execute('SELECT * FROM speech_attempts WHERE id=?', (state.id,)).fetchone()
                    if row is not None:
                        self._cancel_row(db, row, 'speech_disabled')
            if state.status == "running" and (now - state.created >= MAX_WALL_SECONDS or monotonic - state.began >= MAX_WALL_SECONDS):
                expired.append((state, "speech_time_limit"))
            elif state.status == "done" and (now - state.finished >= AUDIO_TTL_SECONDS or monotonic - state.ended >= AUDIO_TTL_SECONDS):
                expired.append((state, "speech_audio_expired"))
            elif state.status not in ("running", "done") and not state.active:
                self.attempts.pop(state.id, None)
        if expired:
            with self._db() as db:
                for state, error in expired:
                    self._expire(db, state, error)
                    if not state.active:
                        self.attempts.pop(state.id, None)

    def _make_room(self, db):
        if sum(state.active for state in self.attempts.values()) >= MAX_LIVE_JOBS:
            raise GatewayError("speech_busy", 409)
        while len(self.attempts) >= MAX_MEMORY_ATTEMPTS:
            candidate = next((state for state in self.attempts.values() if not state.active), None)
            if candidate is None:
                raise GatewayError("speech_busy", 409)
            if candidate.status == "done":
                self._expire(db, candidate, "speech_audio_expired")
            self.attempts.pop(candidate.id, None)

    def _guard(self):
        with self.condition:
            while not self.closed and self.attempts:
                try:
                    self._maintain()
                except GatewayError:
                    # Durable state is unavailable: suppress all ephemeral audio.
                    for state in self.attempts.values():
                        state.cancelled.set()
                        state.audio.clear()
                        state.prefix = None
                        state.status = "uncertain"
                self.condition.wait(0.05)
            self.guard = None

    def close(self):
        """Best-effort bounded shutdown; never retry a paid attempt on shutdown."""
        with self.condition:
            self.closed = True
            states = list(self.attempts.values())
            for state in states:
                state.cancelled.set()
                state.audio.clear()
                state.prefix = None
            try:
                if states:
                    with self._db() as db:
                        for state in states:
                            row = db.execute("SELECT * FROM speech_attempts WHERE id=?", (state.id,)).fetchone()
                            if row is not None:
                                self._cancel_row(db, row)
            except GatewayError:
                pass
            self.condition.notify_all()
            threads = [state.worker for state in states if state.worker is not None]
            if self.guard is not None:
                threads.append(self.guard)
        if isinstance(self.synthesize, OpenRouterSpeechProvider):
            self.synthesize.close()
        deadline = time.monotonic() + 0.25
        for thread in threads:
            if thread.is_alive() and thread is not threading.current_thread():
                thread.join(max(0, deadline - time.monotonic()))

    def _settings(self, actor, cid, body):
        action = body["action"]
        owner = (actor.account_id, actor.actor_id, cid)
        if action == "settings":
            model_spec(body["model_id"])
        with self.lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT model FROM speech_settings WHERE account=? AND actor=? AND cid=?", owner).fetchone()
            if action == "settings":
                if not row and db.execute("SELECT count(*) FROM speech_settings").fetchone()[0] >= MAX_SETTINGS:
                    raise GatewayError("speech_storage_full", 409)
                db.execute("INSERT INTO speech_settings VALUES(?,?,?,?) ON CONFLICT(account,actor,cid) "
                           "DO UPDATE SET model=excluded.model", (*owner, body["model_id"]))
                selected = body["model_id"]
            else:
                selected = selected_model(row)
        return {"conversation_id": cid, "model_id": selected, "language": "ru",
                "enabled": self._available(actor, cid), "models": public_models()}

    def _row(self, db, actor, cid, body):
        row = db.execute("SELECT * FROM speech_attempts WHERE id=?", (body["speech_id"],)).fetchone()
        if row is not None and (row["account"], row["actor"], row["cid"], row["request_id"]) != (
                actor.account_id, actor.actor_id, cid, body["request_id"]):
            raise GatewayError("not_found", 404)
        if row is not None:
            state = self.attempts.get(row["id"])
            if row["status"] == "running" and (row["runner"] != self.instance or state is None):
                db.execute("UPDATE speech_attempts SET status='uncertain',error='speech_restart_uncertain' WHERE id=?",
                           (row["id"],))
                row = dict(row, status="uncertain", error="speech_restart_uncertain")
            elif row["status"] == "done" and state is None:
                db.execute("UPDATE speech_attempts SET status='expired',error='speech_audio_expired' WHERE id=?", (row["id"],))
                row = dict(row, status="expired", error="speech_audio_expired")
        return row

    def _cancel_row(self, db, row, error=None):
        state = self.attempts.get(row["id"])
        if state is not None:
            state.cancelled.set()
            state.audio.clear()
            state.prefix = None
            state.status = "cancelled" if row["status"] in ("running", "done", "uncertain") else row["status"]
        if row["status"] in ("running", "done", "uncertain"):
            db.execute("UPDATE speech_attempts SET status='cancelled',error=?,updated=? WHERE id=?",
                       (error, self.clock(), row["id"]))
            row = dict(row, status="cancelled", error=error)
        self.condition.notify_all()
        return row

    @staticmethod
    def _reply(row, chunks=(), cursor=0):
        return {"speech_id": row["id"], "request_id": row["request_id"], "status": row["status"],
                "model_id": row["model"], "language": "ru", "chunks": [dict(chunk) for chunk in chunks],
                "next_cursor": cursor, "error": row["error"]}

    def _start(self, actor, cid, body):
        original = checked_text(body["text"], max_bytes=MAX_TEXT_BYTES)
        spoken = russian_spoken_text(original)
        if not spoken:
            raise GatewayError("speech_answer_language", 409)
        parts = [part for part in split_text(spoken, max_bytes=MAX_CHUNK_CHARS * MAX_CHUNKS * 4)
                 if re.search(r"[А-Яа-яЁё]", part)]
        digest = hashlib.sha256(body["text"].encode()).hexdigest()
        with self.condition, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = self._row(db, actor, cid, body)
            if row is not None:
                # Empty digest is a pre-claim cancellation, bound to this exact
                # owner/request/UUID but deliberately never authorized to run.
                if row["digest"] != digest and not (row["digest"] == '' and row["status"] == 'cancelled'):
                    raise GatewayError("speech_conflict", 409)
                if not self._available(actor, cid):
                    row = self._cancel_row(db, row, "speech_disabled")
                return self._reply(row)
            if db.execute("SELECT 1 FROM speech_attempts WHERE account=? AND actor=? AND request_id=?",
                          (actor.account_id, actor.actor_id, body["request_id"])).fetchone():
                raise GatewayError("speech_conflict", 409)
            if not self._available(actor, cid):
                raise GatewayError("speech_disabled", 423)
            if not callable(self.synthesize):
                raise GatewayError("speech_provider_unavailable", 503)
            if db.execute("SELECT count(*) FROM speech_attempts").fetchone()[0] >= MAX_ATTEMPTS:
                raise GatewayError("speech_storage_full", 409)
            self._make_room(db)
            selected = db.execute("SELECT model FROM speech_settings WHERE account=? AND actor=? AND cid=?",
                                  (actor.account_id, actor.actor_id, cid)).fetchone()
            model = selected_model(selected)
            model_spec(model)
            for previous in db.execute("SELECT * FROM speech_attempts WHERE account=? AND actor=? "
                                       "AND status IN ('running','done')", (actor.account_id, actor.actor_id)).fetchall():
                self._cancel_row(db, previous)
            now = self.clock()
            db.execute("INSERT INTO speech_attempts VALUES(?,?,?,?,?,?,?,'running',?,?,?,NULL)",
                       (body["speech_id"], actor.account_id, actor.actor_id, cid, body["request_id"],
                        digest, model, self.instance, now, now))
            row = dict(db.execute("SELECT * FROM speech_attempts WHERE id=?", (body["speech_id"],)).fetchone())
        # FULL-sync commit has completed before the thread can call the paid provider.
        state = _Attempt(actor, cid, body["request_id"], body["speech_id"], model, created=now)
        with self.condition:
            state.lane = self.lanes.setdefault((actor.account_id, actor.actor_id), threading.Lock())
            self.attempts[state.id] = state
        try:
            if self.guard is None or not self.guard.is_alive():
                self.guard = threading.Thread(target=self._guard, daemon=True, name="speech-guard")
                self.guard.start()
            state.worker = threading.Thread(target=self._run, args=(state, parts), daemon=True, name="workspace-speech")
            state.worker.start()
        except Exception:
            state.active = False
            owner = (actor.account_id, actor.actor_id)
            if not any(other.active and (other.actor.account_id, other.actor.actor_id) == owner
                       for other in self.attempts.values()):
                self.lanes.pop(owner, None)
            self._finish(state, "failed", "speech_worker_unavailable")
            row.update(status="failed", error="speech_worker_unavailable")
        return self._reply(row)

    def _finish(self, state, status, error=None):
        with self.condition, self._db() as db:
            changed = db.execute("UPDATE speech_attempts SET status=?,error=?,updated=? WHERE id=? AND runner=? AND status='running'",
                                 (status, error, self.clock(), state.id, self.instance)).rowcount
            if changed:
                state.status = status
                state.finished, state.ended = self.clock(), time.monotonic()
            self.condition.notify_all()

    def _run(self, state, parts):
        acquired = False
        first_audio_ready = False
        try:
            while not state.cancelled.is_set():
                if state.lane.acquire(timeout=0.1):
                    acquired = True
                    break
            if not acquired:
                return
            for index, value in enumerate(parts, 1):
                with self.condition:
                    self._maintain()
                    while len(state.audio) >= MAX_BUFFERED and not state.cancelled.is_set():
                        self.condition.wait(0.1)
                        self._maintain()
                    if state.cancelled.is_set():
                        return
                if not self._available(state.actor, state.cid):
                    raise GatewayError("speech_disabled", 423)
                with self.condition, self._db() as db:
                    current = db.execute("SELECT status,runner FROM speech_attempts WHERE id=?", (state.id,)).fetchone()
                    if not current or current["status"] != "running" or current["runner"] != self.instance:
                        state.cancelled.set()
                        state.audio.clear()
                        state.prefix = None
                        return
                spec = model_spec(state.model)
                if isinstance(self.synthesize, OpenRouterSpeechProvider):
                    stage = 0
                    def publish(audio, mime, span_ms):
                        nonlocal stage, first_audio_ready
                        stage += 1
                        with self.condition:
                            if state.cancelled.is_set() or not self._available(state.actor, state.cid):
                                raise GatewayError("speech_cancelled", 409)
                            state.prefix = {"index": index, "text": value, "mime": mime,
                                            "stage": stage, "span_ms": span_ms,
                                            "audio": base64.b64encode(audio).decode("ascii")}
                            if not first_audio_ready:
                                first_audio_ready = True
                                record_timing("tts_first_playable", state.id, state.began)
                            self.condition.notify_all()
                    clip = self.synthesize.with_prefix(spec, value, state.cancelled, publish)
                else:
                    clip = self.synthesize(spec, value, state.cancelled)
                if (not isinstance(clip, dict) or type(clip.get("audio")) is not bytes
                        or not 1 <= len(clip["audio"]) <= MAX_AUDIO or clip.get("mime") not in ("audio/mpeg", "audio/wav")):
                    raise GatewayError("speech_audio_invalid", 503)
                checked_audio(clip["audio"], clip["mime"])
                with self.condition:
                    self._maintain()
                    if state.cancelled.is_set():
                        return
                    state.prefix = None
                    state.audio.append({"index": index, "text": value, "mime": clip["mime"],
                                        "audio": base64.b64encode(clip["audio"]).decode("ascii")})
                    self.condition.notify_all()
                    if not first_audio_ready:
                        first_audio_ready = True
                        record_timing("tts_first_playable", state.id, state.began)
                    if index == len(parts):
                        self._finish(state, "done")
        except Exception as exc:
            with self.condition:
                state.audio.clear()
                state.prefix = None
            code = exc.code if isinstance(exc, GatewayError) and exc.code in _SAFE_ERRORS else "speech_provider_failed"
            status = ("uncertain" if code == "speech_provider_uncertain" else
                      "cancelled" if code in ("speech_cancelled", "speech_disabled") else "failed")
            try:
                self._finish(state, status, code)
            except GatewayError:
                state.cancelled.set()
                state.status = "uncertain"
        finally:
            if acquired:
                state.lane.release()
            with self.condition:
                state.active = False
                owner = (state.actor.account_id, state.actor.actor_id)
                if not any(other.active and (other.actor.account_id, other.actor.actor_id) == owner
                           for other in self.attempts.values()):
                    self.lanes.pop(owner, None)
                self.condition.notify_all()

    def _poll(self, actor, cid, body):
        after = integer(body["after"], maximum=MAX_CHUNKS) if body["action"] == "poll" else 0
        progress = integer(body.get("audio_after", 0), maximum=64)
        with self.condition, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = self._row(db, actor, cid, body)
            if row is None:
                if body['action'] != 'cancel':
                    raise GatewayError("not_found", 404)
                if db.execute("SELECT 1 FROM speech_attempts WHERE account=? AND actor=? AND request_id=?",
                              (actor.account_id, actor.actor_id, body['request_id'])).fetchone():
                    raise GatewayError('speech_conflict', 409)
                if db.execute("SELECT count(*) FROM speech_attempts").fetchone()[0] >= MAX_ATTEMPTS:
                    raise GatewayError('speech_storage_full', 409)
                selected = db.execute("SELECT model FROM speech_settings WHERE account=? AND actor=? AND cid=?",
                                      (actor.account_id, actor.actor_id, cid)).fetchone()
                model = selected_model(selected)
                now = self.clock()
                db.execute("INSERT INTO speech_attempts VALUES(?,?,?,?,?,?,?,'cancelled',?,?,?,NULL)",
                           (body['speech_id'], actor.account_id, actor.actor_id, cid, body['request_id'],
                            '', model, self.instance, now, now))
                row = db.execute("SELECT * FROM speech_attempts WHERE id=?", (body['speech_id'],)).fetchone()
            state = self.attempts.get(row["id"])
            if body["action"] == "cancel" or not self._available(actor, cid):
                row = self._cancel_row(db, row, None if body["action"] == "cancel" else "speech_disabled")
                return self._reply(row, cursor=after)
            if row["status"] not in ("running", "done"):
                if state:
                    state.audio.clear()
                    state.prefix = None
                    state.cancelled.set()
                return self._reply(row, cursor=after)
            if state is None:
                return self._reply(row, cursor=after)
            if after > state.delivered:
                raise GatewayError("speech_cursor_invalid", 400)
            if after < state.acknowledged:
                return self._reply(dict(row, status="expired", error="speech_audio_expired"), cursor=after)
            state.acknowledged = after
            while state.audio and state.audio[0]["index"] <= after:
                state.audio.popleft()
            clips = list(state.audio)[:1]
            cursor = clips[0]["index"] if clips else after
            state.delivered = max(state.delivered, cursor)
            self.condition.notify_all()
            reply = self._reply(row, clips, cursor)
            prefix = state.prefix
            if not clips and prefix and row["status"] == "running" and prefix["index"] == after + 1:
                if "audio_after" in body and progress < prefix["stage"]:
                    reply["prefix"] = dict(prefix)
                elif ("audio_after" not in body and after == 0 and prefix["stage"] == 1
                      and len(prefix["audio"]) <= 131072):
                    reply["prefix"] = dict(prefix)
            return reply


def _audio_type(value):
    if not isinstance(value, str) or len(value) > 256 or "\r" in value or "\n" in value:
        raise GatewayError("speech_audio_invalid", 503)
    message = Message()
    message["content-type"] = value
    mime = message.get_content_type()
    pairs = message.get_params()[1:]
    if len({key for key, _value in pairs}) != len(pairs) or any(not isinstance(value, str) for _key, value in pairs):
        raise GatewayError("speech_audio_invalid", 503)
    params = dict(pairs)
    mime = {"audio/mp3": "audio/mpeg", "audio/x-wav": "audio/wav", "audio/wave": "audio/wav"}.get(mime, mime)
    if mime not in ("audio/mpeg", "audio/wav", "audio/pcm"):
        raise GatewayError("speech_audio_invalid", 503)
    return mime, params


def _mpeg_frame(data, offset):
    header = int.from_bytes(data[offset:offset + 4], "big")
    version, layer = (header >> 19) & 3, (header >> 17) & 3
    bitrate, rate_index = (header >> 12) & 15, (header >> 10) & 3
    if (header >> 21 != 0x7ff or version == 1 or layer != 1
            or bitrate in (0, 15) or rate_index == 3):
        raise GatewayError("speech_audio_invalid", 503)
    rates = (44100, 48000, 32000)
    rate = rates[rate_index] // {3: 1, 2: 2, 0: 4}[version]
    table = ((0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320)
             if version == 3 else (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160))
    frame_size = (144000 if version == 3 else 72000) * table[bitrate] // rate + ((header >> 9) & 1)
    return frame_size, (1152 if version == 3 else 576), rate


def checked_audio(data, mime):
    """Validate complete MP3 frame/WAV container, not just vendor MIME claims."""
    if type(data) is not bytes or not 1 <= len(data) <= MAX_AUDIO:
        raise GatewayError("speech_audio_invalid", 503)
    if mime == "audio/mpeg":
        offset = 0
        if data.startswith(b"ID3"):
            if len(data) < 10 or any(value & 0x80 for value in data[6:10]):
                raise GatewayError("speech_audio_invalid", 503)
            offset = 10 + sum(value << shift for value, shift in zip(data[6:10], (21, 14, 7, 0)))
            if data[5] & 0x10:
                offset += 10
        frames = 0
        while offset < len(data):
            if len(data) - offset == 128 and data[offset:offset + 3] == b"TAG":
                offset = len(data)
                break
            if offset + 4 > len(data):
                raise GatewayError("speech_audio_invalid", 503)
            frame_size, _samples, _rate = _mpeg_frame(data, offset)
            offset += frame_size
            frames += 1
            if offset > len(data):
                raise GatewayError("speech_audio_invalid", 503)
        if not frames:
            raise GatewayError("speech_audio_invalid", 503)
    elif mime == "audio/wav":
        if (len(data) < 44 or data[:4] != b"RIFF" or data[8:12] != b"WAVE"
                or int.from_bytes(data[4:8], "little") + 8 != len(data)):
            raise GatewayError("speech_audio_invalid", 503)
        try:
            with wave.open(io.BytesIO(data), "rb") as reader:
                channels, width, rate, frames = (reader.getnchannels(), reader.getsampwidth(),
                                                  reader.getframerate(), reader.getnframes())
                if (channels not in (1, 2) or width not in (1, 2, 3, 4) or not 8000 <= rate <= 192000
                        or frames < 1 or reader.getcomptype() != "NONE"
                        or len(reader.readframes(frames)) != frames * width * channels):
                    raise GatewayError("speech_audio_invalid", 503)
        except (wave.Error, EOFError, ValueError):
            raise GatewayError("speech_audio_invalid", 503) from None
    else:
        raise GatewayError("speech_audio_invalid", 503)
    return data


def _normalize_audio(raw, content_type, *, fixed_pcm=None):
    mime, params = _audio_type(content_type)
    if mime == "audio/pcm":
        # HeyGen publishes a single wire format, including for bare audio/pcm.
        # Unspecified formats elsewhere still require explicit response metadata.
        if fixed_pcm is not None:
            for key, value in zip(("rate", "channels"), fixed_pcm):
                if params.setdefault(key, str(value)) != str(value):
                    raise GatewayError("speech_audio_invalid", 503)
        if (set(params) - {"rate", "channels", "format", "bits", "endian"}
                or not re.fullmatch(r"[0-9]{4,6}", params.get("rate", ""))
                or params.get("channels") not in ("1", "2")
                or params.get("format", "s16le").lower() != "s16le"
                or params.get("bits", "16") != "16"
                or params.get("endian", "little").lower() not in ("little", "le")):
            raise GatewayError("speech_audio_invalid", 503)
        rate, channels = int(params["rate"]), int(params["channels"])
        if (not 8000 <= rate <= 192000 or not raw or len(raw) % (2 * channels)
                or raw.lstrip().removeprefix(b"\xef\xbb\xbf").lstrip().startswith((b"{", b"["))):
            raise GatewayError("speech_audio_invalid", 503)
        wrapped = io.BytesIO()
        with wave.open(wrapped, "wb") as writer:
            writer.setnchannels(channels)
            writer.setsampwidth(2)
            writer.setframerate(rate)
            writer.writeframes(raw)
        raw, mime = wrapped.getvalue(), "audio/wav"
    return checked_audio(raw, mime), mime


def _first_audio_prefix(raw, content_type, *, fixed_pcm=None, all_ready=False):
    """Extract complete original frames; never interpret a partial frame as audio."""
    mime, _params = _audio_type(content_type)
    if len(raw) < 44:
        return None
    if mime == "audio/mpeg":
        pos = 0
        if raw.startswith(b"ID3"):
            if any(value & 0x80 for value in raw[6:10]):
                return None
            pos = 10 + sum(value << shift for value, shift in zip(raw[6:10], (21, 14, 7, 0)))
            if raw[5] & 0x10:
                pos += 10
        duration = 0
        while pos + 4 <= len(raw):
            size, samples, rate = _mpeg_frame(raw, pos)
            if pos + size > len(raw):
                break
            pos += size
            duration += samples / rate
            if not all_ready and duration >= PREFIX_SECONDS:
                break
        if duration >= PREFIX_SECONDS:
            clip = _normalize_audio(bytes(raw[:pos]), content_type)
            return (*clip, round(duration * 1000)) if all_ready else clip
        return None
    if mime == "audio/pcm":
        rate = _params.get("rate", str(fixed_pcm[0]) if fixed_pcm else "")
        channels = _params.get("channels", str(fixed_pcm[1]) if fixed_pcm else "")
        if not rate.isdecimal() or not 8000 <= int(rate) <= 192000 or channels not in ("1", "2"):
            return None
        width = int(channels) * 2
        minimum = int(int(rate) * PREFIX_SECONDS)
        frames = len(raw) // width if all_ready else minimum
        if frames >= minimum and frames * width <= len(raw):
            clip = _normalize_audio(bytes(raw[:frames * width]), content_type, fixed_pcm=fixed_pcm)
            return (*clip, round(frames * 1000 / int(rate))) if all_ready else clip
        return None
    if raw[:4] != b"RIFF" or raw[8:12] != b"WAVE":
        return None
    try:
        with wave.open(io.BytesIO(raw), "rb") as reader:
            channels, width, rate = reader.getnchannels(), reader.getsampwidth(), reader.getframerate()
            if (channels not in (1, 2) or width not in (1, 2, 3, 4) or not 8000 <= rate <= 192000
                    or reader.getcomptype() != "NONE"):
                return None
            frames = int(rate * PREFIX_SECONDS)
            # Read at most the bytes on hand and drop an incomplete sample.
            segment = reader.readframes(reader.getnframes() if all_ready else frames)
            frame_bytes = channels * width
            complete = len(segment) // frame_bytes
            if complete < frames:
                return None
            segment = segment[:complete * frame_bytes]
            if not all_ready and complete != frames:
                return None
        wrapped = io.BytesIO()
        with wave.open(wrapped, "wb") as writer:
            writer.setparams((channels, width, rate, 0, "NONE", "not compressed"))
            writer.writeframes(segment)
        clip = _normalize_audio(wrapped.getvalue(), "audio/wav")
        return (*clip, round(complete * 1000 / rate)) if all_ready else clip
    except (wave.Error, EOFError, ValueError):
        return None


class OpenRouterSpeechProvider:
    """One fixed-endpoint POST per clip. Keys are read only via injected callback."""

    def __init__(self, key_reader):
        self.key_reader = key_reader
        self.pool_lock = threading.Lock()
        self.idle = None
        self.closed = False

    def _connect(self):
        with self.pool_lock:
            cached, self.idle = self.idle, None
        if cached is not None:
            expiry, conn = cached
            try:
                # Catch a server FIN/alert before sending a new paid POST. A
                # failure after sending is uncertain and must never be retried.
                if (time.monotonic() < expiry and conn.sock is not None
                        and not select.select([conn.sock], [], [], 0)[0]):
                    return conn
            except (OSError, ValueError):
                pass
            conn.close()
        return http.client.HTTPSConnection("openrouter.ai", timeout=SOCKET_TIMEOUT_SECONDS)

    def _release(self, conn):
        with self.pool_lock:
            if not self.closed and self.idle is None:
                self.idle = (time.monotonic() + IDLE_CONNECTION_SECONDS, conn)
                return
        conn.close()

    def close(self):
        with self.pool_lock:
            self.closed = True
            cached, self.idle = self.idle, None
        if cached:
            cached[1].close()

    def __call__(self, spec, text, cancelled):
        return self.with_prefix(spec, text, cancelled, None)

    def with_prefix(self, spec, text, cancelled, publish):
        if not isinstance(spec, dict):
            raise GatewayError("speech_model_unavailable", 400)
        chosen = model_spec(spec.get("id"))
        checked_text(text, max_bytes=MAX_CHUNK_CHARS * 4)
        if len(text) > MAX_CHUNK_CHARS:
            raise GatewayError("speech_text_too_large", 413)
        if not re.fullmatch(r"[А-Яа-яЁё .,]+", text) or not re.search(r"[А-Яа-яЁё]", text):
            raise GatewayError("speech_answer_language", 409)
        if cancelled.is_set():
            raise GatewayError("speech_cancelled", 409)
        payload = {"model": chosen["id"], "input": text,
                   "response_format": chosen["response_format"], "stream_format": "audio",
                   "provider": chosen["provider"]}
        if "voice" in chosen:
            payload["voice"] = chosen["voice"]
        try:
            key = self.key_reader()
        except Exception:
            raise GatewayError("speech_provider_unavailable", 503) from None
        if not isinstance(key, str) or not re.fullmatch(r"[!-~]{1,4096}", key):
            raise GatewayError("speech_provider_unavailable", 503)
        if cancelled.is_set():
            raise GatewayError("speech_cancelled", 409)
        connection = response = None
        reuse = False
        finished = threading.Event()
        watcher = None
        deadline = time.monotonic() + PROVIDER_WALL_SECONDS
        sent = False

        def watch():
            while not finished.wait(0.02):
                if cancelled.is_set() or time.monotonic() >= deadline:
                    # shutdown(), not just close(), interrupts blocked response
                    # reads, even when HTTPResponse now owns a detached socket.
                    wire = getattr(connection, "sock", None)
                    if wire is None and response is not None:
                        wire = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
                    if wire is not None:
                        try:
                            wire.shutdown(socket.SHUT_RDWR)
                        except Exception:
                            pass
                    try:
                        connection.close()
                    except Exception:
                        pass
                    return

        def check():
            if cancelled.is_set():
                raise GatewayError("speech_cancelled", 409)
            if time.monotonic() >= deadline:
                raise GatewayError("speech_provider_uncertain", 503)

        try:
            connection = self._connect()
            watcher = threading.Thread(target=watch, daemon=True, name="speech-http-guard")
            watcher.start()
            check()
            sent = True  # Any exception while writing a POST may mean it reached the provider.
            connection.request("POST", "/api/v1/audio/speech", body=json.dumps(payload, ensure_ascii=False).encode(), headers={
                "Content-Type": "application/json", "Accept": "audio/mpeg, audio/wav, audio/pcm",
                "Accept-Encoding": "identity", "Authorization": "Bearer " + key})
            response = connection.getresponse()
            check()
            if response.status != 200:
                code = {400: "speech_model_unavailable", 401: "speech_provider_unavailable",
                        402: "speech_credit_unavailable", 403: "speech_model_unavailable",
                        404: "speech_model_unavailable", 429: "speech_rate_limited"}.get(response.status, "speech_provider_failed")
                raise GatewayError(code, 503)
            content_type = response.getheader("Content-Type")
            _audio_type(content_type)
            if response.getheader("Content-Encoding", "identity").lower() != "identity":
                raise GatewayError("speech_audio_invalid", 503)
            length = response.getheader("Content-Length")
            if length is not None:
                if not re.fullmatch(r"[0-9]{1,10}", length) or not 1 <= int(length) <= MAX_AUDIO:
                    raise GatewayError("speech_audio_invalid", 503)
                length = int(length)
            raw = bytearray()
            next_probe = 2048
            while len(raw) <= MAX_AUDIO:
                check()
                block = response.read1(min(65536, MAX_AUDIO + 1 - len(raw)))
                if not block:
                    break
                raw.extend(block)
                if (publish and next_probe <= len(raw) <= MAX_AUDIO
                        and (length is None or len(raw) < length)):
                    # Each probe examines at least 1.5 times the previous bytes.
                    # The sum of all validated/encoded prefixes stays linear in
                    # the original bounded clip; acknowledge stages independently.
                    try:
                        prefix = _first_audio_prefix(raw, content_type, fixed_pcm=chosen.get("pcm_fixed"),
                                                     all_ready=True)
                    except GatewayError:
                        prefix = None
                    if prefix:
                        publish(*prefix)
                    next_probe = len(raw) + max(1024, len(raw) // 2)
            if len(raw) > MAX_AUDIO or (length is not None and len(raw) != length):
                raise GatewayError("speech_audio_invalid", 503)
            check()
            audio, mime = _normalize_audio(bytes(raw), content_type, fixed_pcm=chosen.get("pcm_fixed"))
            generation = response.getheader("X-Generation-Id")
            if not isinstance(generation, str) or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", generation):
                generation = None
            reuse = (getattr(response, "will_close", True) is False
                     and getattr(connection, "sock", None) is not None)
            return {"audio": audio, "mime": mime, "generation_id": generation}
        except GatewayError:
            check()
            raise
        except Exception:
            check()
            raise GatewayError("speech_provider_uncertain" if sent else "speech_provider_unavailable", 503) from None
        finally:
            finished.set()
            if watcher is not None and watcher.is_alive():
                watcher.join(0.1)
            if response is not None:
                try:
                    response.close()
                except Exception:
                    pass
            if connection is not None:
                try:
                    if reuse and not cancelled.is_set() and watcher is not None and not watcher.is_alive():
                        self._release(connection)
                    else:
                        connection.close()
                except Exception:
                    pass
