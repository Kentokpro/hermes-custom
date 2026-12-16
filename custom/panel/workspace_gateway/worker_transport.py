"""Private Gateway→native-worker UDS transport and durable outcome receipts.

No provider credentials, raw native payload, transcript copy or bridge dependency
crosses this protocol. A dispatched call is never retried automatically.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import queue
import re
import socket
import sqlite3
import stat
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import Event, Lock, Thread

from .chat_catalog import chat_title
from .contracts import Actor, FinalOutcome, HistoryMessage, Job
from .engine import ProcessLock
from .errors import GatewayError
from .diagnostics import diagnostic_step
from .native_adapter import NativeExecutor
from .model_choice import validate_base_profile, validate_catalog
from .peer import check_peer
from .schema import SAFE_CODES, canonical, fields, identifier, principal, text
from .wire import Connection, connect
from .voice import VoiceDrafts, native_recognizer
from .file_uploads import WorkspaceFileUploads
from .speech import SpeechService
from .speech_bridge import authorize_cancel, authorize_start, check_speech_generation, native_speech, spoken_turn

_SESSION = re.compile(r"[A-Za-z0-9_:.-]{1,256}\Z")
_ATTEMPT = re.compile(r"[0-9a-f]{64}\Z")
_HEARTBEAT_SECONDS = 1.0
_HEARTBEAT_DEADLINE = 15.0
_ADMISSION_REASONS = frozenset({
    "admission_unavailable", "execution_not_authorized", "policy_not_approved",
    "permit_expired", "hermes_estop_active", "request_outside_permit",
    "permit_changed", "bounded_native_probe", "native_execution", "workspace_chat", "admission_revoked",
})


def _session(value):
    if not isinstance(value, str) or _SESSION.fullmatch(value) is None:
        raise GatewayError("invalid_worker_session")
    return value


def _job(value, actors=None):
    fields(value, {"request_id", "conversation_id", "native_session_id", "actor", "text", "context", "attempt_token"})
    actor = principal(value["actor"])
    if actors is not None and actor not in actors:
        raise GatewayError("unapproved_identity", 403)
    attempt = value["attempt_token"]
    if not isinstance(attempt, str) or _ATTEMPT.fullmatch(attempt) is None:
        raise GatewayError("invalid_worker_attempt")
    result = Job(identifier(value["request_id"]), identifier(value["conversation_id"]),
                 _session(value["native_session_id"]), actor, text(value["text"]),
                 value["context"], attempt)
    NativeExecutor._validate_job(result)
    return result


def _outcome(value):
    fields(value, {"status", "native_session_id", "message_ids", "safe_error_code", "external_effects_possible"},
           {"reserve_provider"})
    if value["status"] not in {"result", "error", "cancelled", "checking"}:
        raise GatewayError("invalid_worker_outcome", 503)
    refs = value["message_ids"]
    if not isinstance(refs, (list, tuple)) or len(refs) > 4096:
        raise GatewayError("invalid_worker_outcome", 503)
    for ref in refs:
        _session(ref)
    if type(value["external_effects_possible"]) is not bool:
        raise GatewayError("invalid_worker_outcome", 503)
    code = value["safe_error_code"]
    reserve = value.get("reserve_provider")
    if reserve is not None and (reserve != "openrouter" or value["status"] not in {"error", "result"}):
        raise GatewayError("invalid_worker_outcome", 503)
    if code is not None and code not in SAFE_CODES:
        code = "execution_uncertain"
    return FinalOutcome(value["status"], _session(value["native_session_id"]), tuple(refs),
                        code, value["external_effects_possible"], reserve)


def _admission(value):
    if not isinstance(value, dict) or type(value.get("allowed")) is not bool:
        raise GatewayError("invalid_worker_admission", 503)
    generation = value.get("generation")
    if generation is not None:
        identifier(generation)
    allowed = value["allowed"] and generation is not None
    reason = value.get("reason")
    if reason is not None and (not isinstance(reason, str) or reason not in _ADMISSION_REASONS):
        # An unavailable/unknown policy must never masquerade as the specific
        # explicit closed policy used by the private readiness handshake.
        allowed, reason = False, "admission_unavailable"
    return {"allowed": allowed, "generation": generation, "reason": reason}


def _reply(value, kind):
    if not isinstance(value, dict):
        return {"choice": "deny"} if kind == "permission" else {"cancelled": True}
    if kind == "permission":
        return {"choice": "once" if value.get("choice") == "once" and not value.get("cancelled") else "deny"}
    answer = value.get("text")
    if value.get("cancelled") or not isinstance(answer, str):
        return {"cancelled": True}
    return {"text": text(answer, empty=True)}


@dataclass(frozen=True)
class HistoryAccess:
    """Owner and request set derived from the durable worker ledger, never RPC fields."""

    actor: Actor
    conversation_id: str
    request_ids: tuple[str, ...]


class WorkerReceipts:
    """Private execution ledger: hashes and outcome references, never message bodies."""

    def __init__(self, directory: Path, *, initialize=True):
        if type(initialize) is not bool:
            raise GatewayError("unsafe_worker_initialization", 503)
        self.directory = Path(directory)
        if initialize:
            self.directory.mkdir(mode=0o700, parents=False, exist_ok=True)
        info = self.directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise GatewayError("unsafe_worker_directory", 503)
        self.path = self.directory / "receipts.db"
        try:
            fd = os.open(self.path, (os.O_CREAT | os.O_RDWR if initialize else os.O_RDONLY) | os.O_NOFOLLOW, 0o600)
        except FileNotFoundError as exc:
            raise GatewayError("worker_receipts_not_initialized", 503) from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1 or info.st_mode & 0o077:
                raise GatewayError("unsafe_worker_receipts", 503)
        finally:
            os.close(fd)
        if info.st_size:
            # Inspect existing storage before changing its journal or issuing
            # any DDL. There is no implicit migration of an unknown ledger.
            try:
                with self.db(read_only=True) as db:
                    self._check_schema(db)
            except sqlite3.DatabaseError as exc:
                raise GatewayError("worker_receipts_schema_mismatch", 503) from exc
            return
        if not initialize:
            raise GatewayError("worker_receipts_not_initialized", 503)
        if any(Path(str(self.path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
            raise GatewayError("worker_receipts_schema_mismatch", 503)
        with self.db() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS attempts(
                  request_id TEXT PRIMARY KEY, attempt_token TEXT NOT NULL UNIQUE,
                  client_key TEXT NOT NULL UNIQUE,
                  account_id INTEGER NOT NULL, actor_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
                  text_digest TEXT NOT NULL, context_digest TEXT NOT NULL,
                  native_session_id TEXT NOT NULL, outcome TEXT,
                  created REAL NOT NULL, finished REAL
                );
                CREATE TABLE IF NOT EXISTS aliases(
                  native_session_id TEXT PRIMARY KEY, account_id INTEGER NOT NULL,
                  actor_id TEXT NOT NULL, conversation_id TEXT NOT NULL
                );
                PRAGMA user_version=1;
                COMMIT;
            """)
            self._check_schema(db)

    @staticmethod
    def _check_schema(db):
        expected = {
            "attempts": (
                ("request_id", "TEXT", 0, None, 1), ("attempt_token", "TEXT", 1, None, 0),
                ("client_key", "TEXT", 1, None, 0), ("account_id", "INTEGER", 1, None, 0),
                ("actor_id", "TEXT", 1, None, 0), ("conversation_id", "TEXT", 1, None, 0),
                ("text_digest", "TEXT", 1, None, 0), ("context_digest", "TEXT", 1, None, 0),
                ("native_session_id", "TEXT", 1, None, 0), ("outcome", "TEXT", 0, None, 0),
                ("created", "REAL", 1, None, 0), ("finished", "REAL", 0, None, 0),
            ),
            "aliases": (
                ("native_session_id", "TEXT", 0, None, 1), ("account_id", "INTEGER", 1, None, 0),
                ("actor_id", "TEXT", 1, None, 0), ("conversation_id", "TEXT", 1, None, 0),
            ),
        }
        if db.execute("PRAGMA user_version").fetchone()[0] != 1 or db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            raise GatewayError("worker_receipts_schema_mismatch", 503)
        objects = {(row[0], row[1]) for row in db.execute(
            "SELECT name,type FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND type!='index'")}
        if objects != {("attempts", "table"), ("aliases", "table")}:
            raise GatewayError("worker_receipts_schema_mismatch", 503)
        for table, columns in expected.items():
            actual = tuple(tuple(row)[1:] for row in db.execute(f'PRAGMA table_info("{table}")'))
            if actual != columns:
                raise GatewayError("worker_receipts_schema_mismatch", 503)
        unique = set()
        for index in db.execute("PRAGMA index_list(attempts)"):
            if index[2] == 1 and index[4] == 0:
                # Names are database metadata, never concatenate them as SQL.
                columns = db.execute("SELECT name FROM pragma_index_info(?) ORDER BY seqno", (index[1],))
                unique.add(tuple(row[0] for row in columns))
        if not {("request_id",), ("attempt_token",), ("client_key",)}.issubset(unique):
            raise GatewayError("worker_receipts_schema_mismatch", 503)

    @contextlib.contextmanager
    def db(self, *, read_only=False):
        uri = self.path.absolute().as_uri() + ("?mode=ro" if read_only else "?mode=rw")
        connection = sqlite3.connect(uri, uri=True, timeout=3)
        connection.row_factory = sqlite3.Row
        try:
            if read_only:
                connection.execute("PRAGMA query_only=ON")
            else:
                connection.execute("PRAGMA synchronous=FULL")
            yield connection
            if not read_only:
                connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    @staticmethod
    def _client_key(job):
        return hashlib.sha256(canonical({
            "account_id": job.actor.account_id, "actor_id": job.actor.actor_id,
            "client_request_id": job.context["client_request_id"],
        }).encode()).hexdigest()

    @staticmethod
    def _identity(job):
        return (job.attempt_token, WorkerReceipts._client_key(job),
                job.actor.account_id, job.actor.actor_id, job.conversation_id,
                hashlib.sha256(job.text.encode()).hexdigest(),
                hashlib.sha256(canonical(job.context).encode()).hexdigest())

    @staticmethod
    def _match(row, job):
        keys = ("attempt_token", "client_key", "account_id", "actor_id", "conversation_id", "text_digest", "context_digest")
        if tuple(row[key] for key in keys) != WorkerReceipts._identity(job):
            raise GatewayError("worker_attempt_conflict", 409)

    @staticmethod
    def _alias(db, native_id, job):
        row = db.execute("SELECT * FROM aliases WHERE native_session_id=?", (native_id,)).fetchone()
        wanted = job.actor.account_id, job.actor.actor_id, job.conversation_id
        if row and row["conversation_id"] != job.conversation_id:
            raise GatewayError("worker_session_scope_invalid", 403)
        db.execute("INSERT OR IGNORE INTO aliases VALUES(?,?,?,?)", (native_id, *wanted))

    def claim(self, job):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM attempts WHERE request_id=?", (job.request_id,)).fetchone()
            if row:
                self._match(row, job)
                return False, _outcome(json.loads(row["outcome"])) if row["outcome"] else None
            if db.execute("SELECT 1 FROM attempts WHERE client_key=?", (self._client_key(job),)).fetchone():
                raise GatewayError("worker_client_request_reused", 409)
            alias = db.execute("SELECT * FROM aliases WHERE native_session_id=?", (job.native_session_id,)).fetchone()
            if alias is None and job.native_session_id != "workspace_web:" + job.conversation_id:
                raise GatewayError("worker_session_scope_invalid", 403)
            self._alias(db, job.native_session_id, job)
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,NULL,?,NULL)",
                       (job.request_id, *self._identity(job), job.native_session_id, time.time()))
            return True, None

    def finish(self, job, outcome):
        outcome = _outcome(asdict(outcome))
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM attempts WHERE request_id=?", (job.request_id,)).fetchone()
            if row is None:
                raise GatewayError("worker_attempt_missing", 409)
            self._match(row, job)
            if row["outcome"]:
                if _outcome(json.loads(row["outcome"])) != outcome:
                    raise GatewayError("worker_outcome_conflict", 409)
                return
            self._alias(db, outcome.native_session_id, job)
            db.execute("UPDATE attempts SET outcome=?,finished=? WHERE request_id=?",
                       (canonical(asdict(outcome)), time.time(), job.request_id))

    def lookup(self, job):
        with self.db(read_only=True) as db:
            row = db.execute("SELECT * FROM attempts WHERE request_id=?", (job.request_id,)).fetchone()
            if row is None:
                return None
            self._match(row, job)
            return _outcome(json.loads(row["outcome"])) if row["outcome"] else None

    def register_chat(self, actor, cid, native_id, *, allow_new=False):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT conversation_id FROM aliases WHERE native_session_id=?", (native_id,)).fetchone()
            if row:
                return row[0] == cid
            if not allow_new or native_id != "workspace_web:" + cid:
                return False
            db.execute("INSERT INTO aliases VALUES(?,?,?,?)", (native_id, actor.account_id, actor.actor_id, cid))
            return True

    def chat_bindings(self, pairs):
        with self.db(read_only=True) as db:
            db.execute("BEGIN")
            result = []
            if not pairs:
                return result
            cids = tuple(cid for cid, _ in pairs)
            marks = ",".join("?" for _ in cids)
            # A cancelled first turn may finish before Hermes creates the native row.
            # Positive history evidence, a rotated binding, or an uncertain/error outcome
            # with possible effects fences an absent native row. Do not lose the request receipt.
            claiming = {r[0] for r in db.execute(
                f"SELECT conversation_id FROM attempts WHERE conversation_id IN ({marks}) "
                """GROUP BY conversation_id HAVING COUNT(*)>0 AND MAX(CASE
                   WHEN native_session_id != 'workspace_web:'||conversation_id THEN 1
                   WHEN outcome IS NULL THEN 0
                   WHEN json_extract(outcome,'$.native_session_id') != 'workspace_web:'||conversation_id
                        OR json_array_length(outcome,'$.message_ids')>0 THEN 1
                   WHEN json_extract(outcome,'$.status')='cancelled' THEN 0
                   WHEN json_extract(outcome,'$.status')='error'
                        AND json_extract(outcome,'$.external_effects_possible')=0 THEN 0
                   ELSE 1 END)=0""", cids)}
            for cid, native_id in pairs:
                row = db.execute("SELECT conversation_id FROM aliases WHERE native_session_id=?", (native_id,)).fetchone()
                if row is not None and row[0] != cid:
                    continue
                if row is not None or native_id == "workspace_web:" + cid:
                    missing_ok = row is None or cid in claiming
                    result.append((cid, native_id, row is not None, missing_ok))
            return result

    def history_groups(self, native_id, request_ids):
        """Validate each request against its own author before reading shared lineage."""
        groups = {}
        if request_ids:
            with self.db(read_only=True) as db:
                db.execute("BEGIN")
                alias = db.execute("SELECT conversation_id FROM aliases WHERE native_session_id=?", (native_id,)).fetchone()
                for rid in request_ids:
                    row = db.execute("SELECT account_id,actor_id,conversation_id FROM attempts WHERE request_id=?", (rid,)).fetchone()
                    if row is None:
                        continue
                    if alias is None or row["conversation_id"] != alias[0]:
                        raise GatewayError("worker_session_scope_invalid", 403)
                    author = principal({"account_id":row["account_id"], "actor_id":row["actor_id"]})
                    groups.setdefault((author, identifier(row["conversation_id"])), []).append(rid)
        return tuple(HistoryAccess(author, cid, tuple(ids)) for (author,cid),ids in groups.items())

    def history_access(self, native_id, request_ids):
        groups = self.history_groups(native_id, request_ids)
        if len(groups) > 1:
            raise GatewayError("worker_session_scope_invalid", 403)
        return groups[0] if groups else None

    def history_scope(self, native_id, request_ids):
        access = self.history_access(native_id, request_ids)
        return access.request_ids if access is not None else ()

    def expected_refs(self, request_ids):
        expected = set()
        with self.db(read_only=True) as db:
            for rid in request_ids:
                row = db.execute("SELECT outcome FROM attempts WHERE request_id=?", (rid,)).fetchone()
                if row and row["outcome"]:
                    result = _outcome(json.loads(row["outcome"]))
                    expected.update(result.message_ids)
        return expected


class RemoteExecutor:
    def __init__(self, path: Path, expected_gid: int, *, fixture_check=None, diagnostics=None):
        self.path, self.expected_gid, self.fixture_check = Path(path), expected_gid, fixture_check
        self.diagnostics = diagnostics

    def _connect(self):
        with diagnostic_step(self.diagnostics, "worker_connect"):
            return connect(self.path, self.expected_gid, fixture_check=self.fixture_check,
                           diagnostics=self.diagnostics)

    def _rpc(self, operation, body, *, timeout=15):
        connection = self._connect()
        try:
            connection.socket.settimeout(timeout)
            with diagnostic_step(self.diagnostics, "worker_request_send"):
                connection.send({"version": 1, "op": operation, "body": body})
            with diagnostic_step(self.diagnostics, "worker_reply_receive"):
                response = connection.receive()
            with diagnostic_step(self.diagnostics, "worker_reply_validate"):
                fields(response, {"version", "type", "result"})
                if response["version"] != 1 or response["type"] != "reply":
                    raise GatewayError("invalid_worker_reply", 503)
            return response["result"]
        finally:
            connection.close()

    def admission(self, job=None):
        response = self._rpc("admission", {"job": asdict(job) if job is not None else None})
        with diagnostic_step(self.diagnostics, "worker_reply_validate"):
            return _admission(response)

    def voice(self, actor, body):
        result = self._rpc("voice", {"actor": asdict(actor), "draft": body})
        if isinstance(result, dict) and "error" in result:
            code = result["error"]
            status = {"voice_invalid": 400, "voice_conflict": 409, "voice_storage_full": 409, "voice_permission_unavailable": 423,
                      "not_found": 404, "voice_repeat_required": 409}.get(code, 503)
            raise GatewayError(code if status != 503 else "voice_storage_unavailable", status)
        return fields(result, {"can_transcribe", "recording"})

    def file_upload(self, actor, body):
        timeout = 3600 if isinstance(body, dict) and body.get('action') == 'finish' else 90
        result = self._rpc('file_upload', {'actor': asdict(actor), 'draft': body}, timeout=timeout)
        if isinstance(result, dict) and result.get('file_error'):
            raise GatewayError(result['file_error'], result.get('http_status', 503))
        if not isinstance(result, dict):
            raise GatewayError('file_service_invalid_reply', 503)
        return result

    def link_message_files(self, actor, conversation_id, request_id, ids):
        result = self._rpc("link_message_files", {"actor": asdict(actor), "conversation_id": conversation_id,
                           "request_id": request_id, "occurrence_ids": ids}, timeout=15)
        if (not isinstance(result, dict) or result.get("status") != "linked"
                or result.get("request_id") != request_id or result.get("count") != len(ids)):
            raise GatewayError("file_service_unavailable", 503)
        return result

    def registry(self, actor, request):
        result = self._rpc("registry", {"actor": asdict(actor), "request": request})
        if not isinstance(result, dict) or type(result.get("ok")) is not bool:
            raise GatewayError("invalid_worker_reply", 503)
        return result

    def file_catalog(self, actor, conversation_id, *, occurrence_ids=None):
        request = {'actor': asdict(actor), 'conversation_id': conversation_id}
        if occurrence_ids is not None:
            request['occurrence_ids'] = occurrence_ids
        result = self._rpc('file_catalog', request, timeout=60)
        if isinstance(result, dict) and result.get('file_error'):
            raise GatewayError(result['file_error'], result.get('http_status', 503))
        if not isinstance(result, dict) or result.get('status') != 'ok' or not isinstance(result.get('items'), list):
            raise GatewayError('file_catalog_unavailable', 503)
        return result

    def speech(self, actor, body):
        result = self._rpc('speech', {'actor': asdict(actor), 'draft': body})
        return self._speech_result(result)

    @staticmethod
    def _speech_result(result):
        if not isinstance(result, dict):
            raise GatewayError('speech_provider_unavailable', 503)
        if 'speech_error' in result:
            code, status = result['speech_error'], result.get('http_status', 503)
            if not isinstance(code, str) or not (code.startswith('speech_') or code == 'not_found'):
                code, status = 'speech_provider_unavailable', 503
            raise GatewayError(code, status if type(status) is int and status in (400,403,404,409,413,423,503) else 503)
        return result

    def start_published_speech(self, actor, grant, recheck):
        """Revalidate publication after Worker resolves the exact native text, before billing."""
        connection = self._connect()
        try:
            connection.send({'version': 1, 'op': 'speech_start_verified',
                             'body': {'actor': asdict(actor), 'draft': grant}})
            frame = connection.receive()
            if (isinstance(frame, dict) and type(frame.get('version')) is int
                    and frame == {'version': 1, 'type': 'speech_ready', 'speech_id': grant['speech_id']}):
                recheck()
                connection.send({'version': 1, 'type': 'speech_go', 'speech_id': grant['speech_id']})
                frame = connection.receive()
            elif not (isinstance(frame, dict) and isinstance(frame.get('result'), dict)
                      and 'speech_error' in frame['result']):
                raise GatewayError('speech_provider_unavailable', 503)
            fields(frame, {'version', 'type', 'result'})
            if type(frame['version']) is not int or frame['version'] != 1 or frame['type'] != 'reply':
                raise GatewayError('speech_provider_unavailable', 503)
            return self._speech_result(frame['result'])
        finally:
            connection.close()

    def speech_interrupt(self, actor, conversation_id):
        result = self._rpc('speech_interrupt', {'actor': asdict(actor), 'conversation_id': conversation_id})
        return fields(result, {'cancelled'})

    def chat_names(self, actor, pairs):
        return self._chat_names(actor, pairs, titles=True)

    def chat_visible(self, actor, pairs):
        return self._chat_names(actor, pairs, titles=False)

    def _chat_names(self, actor, pairs, *, titles):
        result = self._rpc("chat_names", {"actor":asdict(actor), "scopes":[list(p) for p in pairs], "titles":titles})
        fields(result, {"titles"})
        titles = result["titles"]
        if not isinstance(titles, dict) or set(titles) - {cid for cid, _ in pairs}:
            raise GatewayError("chat_catalog_unavailable", 503)
        return {key:text(value,max_bytes=4096,empty=True) if value is not None else None for key,value in titles.items()}

    def rename_chat(self, actor, cid, native_id, prior, title):
        result = self._rpc("rename_chat", {"actor":asdict(actor),"conversation_id":cid,
                           "native_session_id":native_id,"prior":prior,"title":title})
        if isinstance(result,dict) and result.get("error") in {
            "invalid_chat_title","chat_version_conflict","chat_title_conflict","not_found"}:
            code = result["error"]
            raise GatewayError(code, 404 if code == "not_found" else 400 if code == "invalid_chat_title" else 409)
        if result != {"saved":True}:
            raise GatewayError("chat_catalog_unavailable",503)
        return result

    def base_profile(self, actor):
        reply = fields(self._rpc("base_profile", {"actor": asdict(actor)}), {"profile"})
        return validate_base_profile(reply["profile"])

    def model_catalog(self):
        response = fields(self._rpc("model_catalog", {}), {"model_catalog"})
        return validate_catalog(response["model_catalog"])

    def history(self, native_session_id, request_ids):
        if len(request_ids) > 8:
            raise GatewayError("output_limit", 413)
        allowed, messages = set(request_ids), []
        connection = self._connect()
        try:
            connection.send({"version": 1, "op": "history", "body": {
                "native_session_id": native_session_id, "request_ids": list(request_ids)}})
            while True:
                frame = connection.receive()
                if not isinstance(frame, dict) or type(frame.get("version")) is not int or frame["version"] != 1:
                    raise GatewayError("invalid_worker_history", 503)
                if frame.get("type") == "history_done":
                    fields(frame, {"version", "type", "count"})
                    if type(frame["count"]) is not int or frame["count"] != len(messages):
                        raise GatewayError("invalid_worker_history", 503)
                    return messages
                if frame.get("type") == "error":
                    raise GatewayError("output_limit" if frame.get("error") == "output_limit" else "native_history_unavailable", 503)
                fields(frame, {"version", "type", "message"})
                if frame["type"] != "history_message":
                    raise GatewayError("invalid_worker_history", 503)
                value = frame["message"]
                fields(value, {"id", "request_id", "author", "text", "kind"})
                if value["request_id"] not in allowed or value["author"] not in {"user", "hermes"} or value["kind"] not in {"message", "clarification", "decision", "error", "result"}:
                    raise GatewayError("invalid_worker_history", 503)
                messages.append(HistoryMessage(_session(value["id"]), identifier(value["request_id"]),
                                               value["author"], text(value["text"], max_bytes=1048576, empty=True), value["kind"]))
        finally:
            connection.close()

    def reconcile(self, job):
        result = self._rpc("reconcile", {"job": asdict(job)})
        fields(result, {"outcome"})
        return _outcome(result["outcome"]) if result["outcome"] is not None else None

    def run(self, job, sink, cancelled):
        if cancelled.is_set():
            return FinalOutcome("cancelled", job.native_session_id, external_effects_possible=False)
        connection = None
        stop, failed = Event(), Event()
        inbox = queue.Queue(maxsize=128)
        reader = watcher = None
        transmitted = False
        last_seen = [time.monotonic()]
        remote_done, waiting_question = [None], Event()

        def terminate():
            failed.set()
            cancelled.set()
            if connection is not None:
                with contextlib.suppress(OSError):
                    connection.socket.shutdown(socket.SHUT_RDWR)

        def read():
            try:
                while not stop.is_set():
                    message = connection.receive()
                    if not isinstance(message, dict) or type(message.get("version")) is not int or message["version"] != 1:
                        raise GatewayError("invalid_worker_reply")
                    last_seen[0] = time.monotonic()
                    if message.get("type") == "heartbeat":
                        fields(message, {"version", "type"})
                        continue
                    inbox.put(message, timeout=1)
                    if message.get("type") == "done":
                        remote_done[0] = message.get("outcome")
                        if waiting_question.is_set():
                            cancelled.set()
                        return
            except Exception:
                if not stop.is_set():
                    terminate()

        def watch():
            sent_cancel = False
            while not stop.wait(0.1):
                if cancelled.is_set() and not sent_cancel:
                    try:
                        connection.send({"version": 1, "type": "cancel", "request_id": job.request_id,
                                         "attempt_token": job.attempt_token})
                        sent_cancel = True
                    except Exception:
                        terminate()
                        return
                if time.monotonic() - last_seen[0] > _HEARTBEAT_DEADLINE:
                    terminate()
                    return

        try:
            connection = self._connect()
            connection.socket.settimeout(None)
            transmitted = True
            connection.send({"version": 1, "op": "run", "body": {"job": asdict(job)}})
            reader, watcher = Thread(target=read, daemon=True), Thread(target=watch, daemon=True)
            reader.start()
            watcher.start()
            while not failed.is_set():
                try:
                    message = inbox.get(timeout=0.1)
                except queue.Empty:
                    continue
                kind = message.get("type")
                if kind == "delta":
                    fields(message, {"version", "type", "text"})
                    sink.delta(text(message["text"], max_bytes=1048576, empty=True))
                elif kind == "question":
                    fields(message, {"version", "type", "question_id", "kind", "text", "options"})
                    qid = identifier(message["question_id"])
                    if message["kind"] not in {"permission", "clarification"} or not isinstance(message["options"], list):
                        raise GatewayError("invalid_worker_question")
                    options = tuple(text(item, empty=True) for item in message["options"])
                    waiting_question.set()
                    try:
                        answer = sink.question(message["kind"], text(message["text"]), options)
                    finally:
                        waiting_question.clear()
                    if remote_done[0] is not None:
                        return _outcome(remote_done[0])
                    if cancelled.is_set() or (isinstance(answer, dict) and answer.get("cancelled") is True):
                        # A cancelled question is a cancellation of this bound
                        # execution, not a permission denial followed later by
                        # an asynchronous cancel. Sending an answer first could
                        # let the native turn complete before the watcher runs.
                        cancelled.set()
                        connection.send({"version": 1, "type": "cancel", "request_id": job.request_id,
                                         "attempt_token": job.attempt_token})
                        continue
                    connection.send({"version": 1, "type": "answer", "request_id": job.request_id,
                                     "attempt_token": job.attempt_token, "question_id": qid,
                                     "reply": _reply(answer, message["kind"])})
                elif kind == "done":
                    fields(message, {"version", "type", "outcome"})
                    return _outcome(message["outcome"])
                else:
                    raise GatewayError("invalid_worker_reply")
        except Exception:
            if transmitted:
                terminate()
        finally:
            stop.set()
            if connection is not None:
                with contextlib.suppress(OSError):
                    connection.socket.shutdown(socket.SHUT_RDWR)
                connection.close()
            for thread in (reader, watcher):
                if thread is not None:
                    thread.join(timeout=2)
        return FinalOutcome("checking" if transmitted else "error", job.native_session_id,
                            safe_error_code="execution_uncertain" if transmitted else "native_start_failed",
                            external_effects_possible=transmitted)


class _RunChannel:
    def __init__(self, connection, job, admission, stop_event):
        self.connection, self.job, self.admission = connection, job, admission
        self.stop_event, self.cancelled, self.finished = stop_event, Event(), Event()
        self.pending, self.lock = {}, Lock()
        self.reader = Thread(target=self._read, daemon=True)
        self.watcher = Thread(target=self._watch, daemon=True)

    def start(self):
        self.reader.start()
        self.watcher.start()

    def _read(self):
        try:
            while not self.finished.is_set():
                value = self.connection.receive()
                common = {"version", "type", "request_id", "attempt_token"}
                kind = value.get("type") if isinstance(value, dict) else None
                fields(value, common | ({"question_id", "reply"} if kind == "answer" else set()))
                if type(value["version"]) is not int or value["version"] != 1 or value["request_id"] != self.job.request_id or value["attempt_token"] != self.job.attempt_token:
                    raise GatewayError("worker_control_scope_invalid")
                if kind == "cancel":
                    self.cancelled.set()
                elif kind == "answer":
                    with self.lock:
                        question = self.pending.get(identifier(value["question_id"]))
                        if question is None or question["event"].is_set():
                            raise GatewayError("worker_question_stale")
                        question["reply"] = _reply(value["reply"], question["kind"])
                        question["event"].set()
                else:
                    raise GatewayError("worker_control_invalid")
        except Exception:
            if not self.finished.is_set():
                self.cancelled.set()

    def _watch(self):
        next_heartbeat = 0.0
        while not self.finished.wait(0.1):
            try:
                policy = _admission(self.admission(self.job))
                if self.stop_event.is_set() or not policy["allowed"] or policy["generation"] != self.job.context["admission_generation"]:
                    self.cancelled.set()
                if time.monotonic() >= next_heartbeat:
                    self.connection.send({"version": 1, "type": "heartbeat"})
                    next_heartbeat = time.monotonic() + _HEARTBEAT_SECONDS
            except Exception:
                self.cancelled.set()
                return

    def delta(self, value):
        if self.cancelled.is_set():
            raise GatewayError("execution_interrupted", 409)
        self.connection.send({"version": 1, "type": "delta", "text": text(value, max_bytes=1048576, empty=True)})

    def question(self, kind, value, options=()):
        if kind not in {"permission", "clarification"}:
            raise GatewayError("invalid_worker_question")
        qid = str(uuid.uuid4())
        question = {"kind": kind, "event": Event(), "reply": None}
        with self.lock:
            self.pending[qid] = question
        try:
            self.connection.send({"version": 1, "type": "question", "question_id": qid,
                                  "kind": kind, "text": text(value), "options": [text(item, empty=True) for item in options]})
            while not self.cancelled.wait(0.1):
                if question["event"].is_set():
                    return question["reply"]
            return {"choice": "deny", "cancelled": True}
        finally:
            with self.lock:
                self.pending.pop(qid, None)

    def close(self):
        self.finished.set()
        with contextlib.suppress(OSError):
            self.connection.socket.shutdown(socket.SHUT_RDWR)
        for thread in (self.reader, self.watcher):
            thread.join(timeout=2)


class WorkerServer:
    """One execution lane, independent history/admission/reconciliation connections."""

    def __init__(self, executor, directory: Path, actors: tuple[Actor, ...], admission,
                 expected_uid: int, expected_cgroup: str, *, fixture_peer_check=None, initialize=True, diagnostics=None,
                 voice_permit=None, voice_recognize=None, voice_archive=None,
                 speech_permit=None, speech_synthesize=None):
        self.executor, self.admission = executor, admission
        self.diagnostics = diagnostics
        self.actors = frozenset(actors)
        if not self.actors or len({actor.account_id for actor in actors}) != len(actors):
            raise GatewayError("invalid_server_identity_map", 503)
        self.receipts = WorkerReceipts(directory, initialize=initialize)
        recognize_live = None
        if voice_recognize is None and isinstance(executor, NativeExecutor):
            voice_recognize = native_recognizer(executor.settings)
            recognize_live = native_recognizer(executor.settings, language=None)
        self.voice_drafts = VoiceDrafts(self.receipts.directory, permit=voice_permit,
                                       recognize=voice_recognize, recognize_live=recognize_live, archive=voice_archive)
        self.file_uploads = WorkspaceFileUploads()
        if speech_synthesize is None and isinstance(executor, NativeExecutor):
            speech_synthesize = native_speech(executor.settings)
        def enabled(actor, cid):
            return (callable(speech_permit) and speech_permit(actor, cid) is True
                    and self.admission(None).get('allowed') is True)
        self.speech_service = SpeechService(self.receipts.directory, synthesize=speech_synthesize, enabled=enabled,
                                            initialize=initialize)
        self.process_lock = ProcessLock(self.receipts.directory / "worker.lock")
        self.expected_uid, self.expected_cgroup = expected_uid, expected_cgroup
        self.fixture_peer_check = fixture_peer_check
        self.lane, self.guard = Lock(), Lock()
        self.stop_event = Event()
        self.connections, self.threads = set(), set()
        self.listener = None

    def _recover_file_uploads(self):
        while not self.stop_event.is_set():
            try:
                if self.admission(None).get("allowed"):
                    # Re-evaluate OFF between individual uploads. A full batch
                    # must not outlive the one admission check at boot.
                    result = self.file_uploads.recover()
                    if not result.get("remaining_finalizing"):
                        return
                    if result.get("recovered"):
                        continue
            except Exception:
                logging.getLogger(__name__).warning("Workspace file-upload recovery did not complete", exc_info=True)
            self.stop_event.wait(10)

    def serve(self, listener=None):
        # Publish only a fully configured listener. close() takes the same
        # guard, so it cannot close the descriptor between validation and
        # settimeout, nor can a late serve() resurrect a stopped worker.
        with self.guard:
            if self.stop_event.is_set():
                if listener is not None:
                    listener.close()
                return
            if self.listener is not None:
                if listener is not None and listener is not self.listener:
                    listener.close()
                raise GatewayError("worker_already_serving", 503)
            if listener is None:
                if os.environ.get("LISTEN_PID") != str(os.getpid()) or os.environ.get("LISTEN_FDS") != "1":
                    raise GatewayError("worker_socket_activation_required", 503)
                listener = socket.fromfd(3, socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                if listener.family != socket.AF_UNIX or listener.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM:
                    raise GatewayError("worker_socket_invalid", 503)
                listener.settimeout(0.2)
            except BaseException:
                listener.close()
                raise
            self.listener = listener
        if self.file_uploads.available:
            Thread(target=self._recover_file_uploads, name="workspace-file-upload-recovery", daemon=True).start()
        while not self.stop_event.is_set():
            try:
                sock, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                if self.stop_event.is_set():
                    return
                raise
            connection = Connection(sock)
            with self.guard:
                if self.stop_event.is_set():
                    connection.close()
                    return
                self.connections.add(connection)
                thread = Thread(target=self._handle, args=(connection,), daemon=True)
                self.threads.add(thread)
                thread.start()

    def _handle(self, connection):
        channel = None
        op = None
        try:
            connection.socket.settimeout(15)
            with diagnostic_step(self.diagnostics, "worker_peer_check"):
                if self.fixture_peer_check is None:
                    check_peer(connection.socket, self.expected_uid, self.expected_cgroup, diagnostics=self.diagnostics)
                else:
                    self.fixture_peer_check(connection.socket)
            with diagnostic_step(self.diagnostics, "worker_receive"):
                request = connection.receive()
            with diagnostic_step(self.diagnostics, "worker_request_validate"):
                fields(request, {"version", "op", "body"})
                if type(request["version"]) is not int or request["version"] != 1:
                    raise GatewayError("unsupported_protocol")
                op, body = request["op"], request["body"]
                if op == "file_upload" and isinstance(body, dict) and isinstance(body.get("draft"), dict):
                    connection.socket.settimeout(3600 if body["draft"].get("action") == "finish" else 90)
                elif op == "file_catalog":
                    connection.socket.settimeout(60)
                if op in {"run", "reconcile", "admission"}:
                    fields(body, {"job"})
                    job = _job(body["job"], self.actors) if body["job"] is not None else None
                    if op != "admission" and job is None:
                        raise GatewayError("invalid_worker_request")
            if op == "admission":
                with diagnostic_step(self.diagnostics, "worker_admission"):
                    result = _admission(self.admission(job))
            elif op == "voice":
                try:
                    fields(body, {"actor", "draft"})
                    actor = principal(body["actor"])
                    if actor not in self.actors or not isinstance(body["draft"], dict):
                        raise GatewayError("not_found", 404)
                    result = self.voice_drafts.handle(actor, body["draft"])
                except GatewayError as exc:
                    result = {"error": exc.code}
            elif op == "file_upload":
                try:
                    fields(body, {"actor", "draft"})
                    actor = principal(body["actor"])
                    if actor not in self.actors or not isinstance(body["draft"], dict):
                        raise GatewayError("not_found", 404)
                    if not self.admission(None).get('allowed'):
                        raise GatewayError('admission_denied', 423)
                    result = self.file_uploads.upload(actor, body["draft"])
                except GatewayError as exc:
                    result = {"file_error": exc.code, "http_status": exc.http_status}
            elif op == "link_message_files":
                try:
                    fields(body, {"actor", "conversation_id", "request_id", "occurrence_ids"})
                    actor = principal(body["actor"])
                    if actor not in self.actors or not self.admission(None).get("allowed"):
                        raise GatewayError("admission_denied", 423)
                    result = self.file_uploads.link_message(actor, body["conversation_id"],
                                                           body["request_id"], body["occurrence_ids"])
                except GatewayError as exc:
                    result = {"file_error": exc.code, "http_status": exc.http_status}
            elif op == "registry":
                fields(body, {"actor","request"})
                actor = principal(body["actor"])
                if actor not in self.actors:
                    raise GatewayError("unapproved_identity", 403)
                if callable(getattr(self, "e5_dispatch", None)):
                    result = self.e5_dispatch(actor, body["request"])
                elif callable(getattr(self, "e5_factory", None)):
                    from ns_e5.transport import worker_handler
                    result = worker_handler(self, actor, body["request"])
                else:
                    result = {"ok": False, "error": "not_configured"}
            elif op == "file_catalog":
                try:
                    fields(body, {"actor", "conversation_id"}, {"occurrence_ids"})
                    actor = principal(body["actor"])
                    if actor not in self.actors:
                        raise GatewayError("not_found", 404)
                    result = self.file_uploads.conversation(actor, identifier(body["conversation_id"]),
                                                            occurrence_ids=body.get("occurrence_ids"))
                except GatewayError as exc:
                    result = {"file_error": exc.code, "http_status": exc.http_status}
            elif op in ("chat_names", "rename_chat"):
                fields(body, {"actor","scopes","titles"} if op == "chat_names" else
                             {"actor","conversation_id","native_session_id","prior","title"})
                actor = principal(body["actor"])
                if actor not in self.actors:
                    raise GatewayError("unapproved_identity", 403)
                if op == "chat_names":
                    scopes = body["scopes"]
                    if not isinstance(scopes,list) or len(scopes)>51 or any(not isinstance(p,list) or len(p)!=2 for p in scopes):
                        raise GatewayError("invalid_request")
                    pairs = [(identifier(cid),_session(sid)) for cid,sid in scopes]
                    if type(body["titles"]) is not bool:
                        raise GatewayError("invalid_request")
                    scopes = self.receipts.chat_bindings(pairs)
                    result = {"titles":self.executor.chat_names(actor, scopes, titles=body["titles"])}
                else:
                    cid = identifier(body["conversation_id"])
                    sid = _session(body["native_session_id"])
                    try:
                        prior = text(body["prior"], max_bytes=4096, empty=True) if body["prior"] is not None else None
                        result = self.executor.rename_chat(actor, cid, sid, prior, chat_title(body["title"]),
                                    lambda *,allow_new: self.receipts.register_chat(actor,cid,sid,allow_new=allow_new))
                    except GatewayError as exc:
                        result = {"error":exc.code}
            elif op == "base_profile":
                fields(body, {"actor"})
                if principal(body["actor"]) not in self.actors:
                    raise GatewayError("unapproved_identity", 403)
                result = {"profile": validate_base_profile(self.executor.base_profile())}
            elif op == "model_catalog":
                fields(body, set())
                result = {"model_catalog": validate_catalog(self.executor.model_catalog())}
            elif op in ('speech', 'speech_start_verified'):
                try:
                    fields(body, {'actor', 'draft'})
                    actor = principal(body['actor'])
                    if actor not in self.actors or not isinstance(body['draft'], dict):
                        raise GatewayError('not_found', 404)
                    draft = body['draft']
                    if op == 'speech_start_verified':
                        if draft.get('action') != 'start':
                            raise GatewayError('speech_invalid')
                        generation = draft.get('admission_generation')
                        draft = authorize_start(self, actor, draft, from_publication=True)
                        connection.send({'version': 1, 'type': 'speech_ready', 'speech_id': draft['speech_id']})
                        confirm = connection.receive()
                        if (not isinstance(confirm, dict) or type(confirm.get('version')) is not int or
                                confirm != {'version': 1, 'type': 'speech_go', 'speech_id': draft['speech_id']}):
                            raise GatewayError('speech_invalid')
                        check_speech_generation(self, generation)
                    elif draft.get('action') == 'start':
                        draft = authorize_start(self, actor, draft)
                    elif draft.get('action') == 'cancel':
                        draft = authorize_cancel(self, actor, draft)
                    if draft.get("action") == "spoken_turn":
                        result = spoken_turn(self, actor, draft)
                    else:
                        result = self.speech_service.handle(actor, draft)
                except GatewayError as exc:
                    result = {'speech_error': exc.code, 'http_status': exc.http_status}
            elif op == 'speech_interrupt':
                fields(body, {'actor', 'conversation_id'})
                actor = principal(body['actor'])
                if actor not in self.actors:
                    raise GatewayError('not_found', 404)
                self.speech_service.cancel_scope(actor, identifier(body['conversation_id']))
                result = {'cancelled': True}
            elif op == "reconcile":
                receipt = self.receipts.lookup(job)
                result = {"outcome": asdict(receipt) if receipt is not None else None}
                if receipt is None:
                    native = self.executor.reconcile(job)
                    result["outcome"] = asdict(_outcome(asdict(native))) if native is not None else None
            elif op == "history":
                fields(body, {"native_session_id", "request_ids"})
                native_id = _session(body["native_session_id"])
                if not isinstance(body["request_ids"], list) or len(body["request_ids"]) > 8:
                    raise GatewayError("invalid_worker_request")
                ids = tuple(identifier(value) for value in body["request_ids"])
                groups = self.receipts.history_groups(native_id, ids)
                known = tuple(rid for access in groups for rid in access.request_ids)
                rows = []
                for access in groups:
                    from ns_e5.mvp import receipt_scope
                    with receipt_scope(self.receipts.expected_refs(access.request_ids)):
                        owned = getattr(self.executor, "history_owned", None)
                        if callable(owned):
                            rows.extend(owned(actor=access.actor, conversation_id=access.conversation_id,
                                        native_session_id=native_id, request_ids=access.request_ids))
                        else:
                            rows.extend(self.executor.history(native_id, access.request_ids))
                if not self.receipts.expected_refs(known).issubset({row.id for row in rows}):
                    raise GatewayError("native_history_unavailable", 503)
                for row in rows:
                    if row.request_id not in known or row.author not in {"user", "hermes"}:
                        raise GatewayError("invalid_worker_history", 503)
                    try:
                        text(row.text, max_bytes=1048576, empty=True)
                    except GatewayError as exc:
                        raise GatewayError("output_limit", 413) from exc
                    connection.send({"version": 1, "type": "history_message", "message": asdict(row)})
                connection.send({"version": 1, "type": "history_done", "count": len(rows)})
                return
            elif op == "run":
                connection.socket.settimeout(None)
                if not self.lane.acquire(blocking=False):
                    self._done(connection, FinalOutcome("error", job.native_session_id,
                                                       safe_error_code="native_executor_busy", external_effects_possible=False))
                    return
                try:
                    policy = _admission(self.admission(job))
                    if not policy["allowed"] or policy["generation"] != job.context["admission_generation"]:
                        self._done(connection, FinalOutcome("error", job.native_session_id,
                                                           safe_error_code="execution_not_authorized", external_effects_possible=False))
                        return
                    claimed, previous = self.receipts.claim(job)
                    if not claimed:
                        self._done(connection, previous or FinalOutcome("checking", job.native_session_id,
                                                                        safe_error_code="execution_uncertain"))
                        return
                    channel = _RunChannel(connection, job, self.admission, self.stop_event)
                    channel.start()
                    try:
                        outcome = _outcome(asdict(self.executor.run(job, channel, channel.cancelled)))
                    except Exception:
                        outcome = FinalOutcome("checking", job.native_session_id, safe_error_code="execution_uncertain")
                    self.receipts.finish(job, outcome)
                    self._done(connection, outcome)
                finally:
                    self.lane.release()
                return
            else:
                raise GatewayError("unknown_worker_operation")
            with diagnostic_step(self.diagnostics, "worker_send"):
                connection.send({"version": 1, "type": "reply", "result": result})
        except Exception as exc:
            # No exception text or payload in protocol/logs. EOF forces explicit
            # unknown-outcome handling; the private receipt remains queryable.
            if op == "history":
                code = "output_limit" if isinstance(exc, GatewayError) and exc.code in {"frame_too_large", "output_limit"} else "native_history_unavailable"
                with contextlib.suppress(Exception):
                    connection.send({"version": 1, "type": "error", "error": code})
        finally:
            if channel is not None:
                channel.close()
            connection.close()
            from threading import current_thread
            with self.guard:
                self.connections.discard(connection)
                self.threads.discard(current_thread())

    @staticmethod
    def _done(connection, outcome):
        connection.send({"version": 1, "type": "done", "outcome": asdict(outcome)})

    def close(self):
        self.speech_service.close()
        with self.guard:
            self.stop_event.set()
            listener, self.listener = self.listener, None
            connections, threads = list(self.connections), list(self.threads)
        if listener is not None:
            listener.close()
        for connection in connections:
            with contextlib.suppress(OSError):
                connection.socket.shutdown(socket.SHUT_RDWR)
        for thread in threads:
            thread.join(timeout=5)
        if any(thread.is_alive() for thread in threads):
            raise GatewayError("worker_stop_unconfirmed", 503)
        self.process_lock.close()
