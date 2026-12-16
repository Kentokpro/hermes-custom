"""Durable transport receipts and fenced execution, separate from native history.

No native tool result, reasoning item, prompt or provider payload is stored here.
Final answers are references into the canonical Hermes message store. A known
execution outcome and permission to publish its native rows are separate facts.

The publication fence serializes *observed* admission decisions with this Store.
An arbitrary root policy writer does not participate in this SQLite transaction:
this is not an atomic global OFF controller or a promise to retract sent bytes.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import secrets
import sqlite3
import stat
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from threading import Event, Lock

from .chat_catalog import ChatCatalog
from .contracts import Actor, FinalOutcome, Job
from .errors import GatewayError, StaleAttempt
from .schema import (
    ACTIVE,
    SAFE_CODES,
    TERMINAL,
    canonical,
    frozen_context,
    identifier,
    submission_digest,
    text,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS conversations(
 id TEXT PRIMARY KEY, account_id INTEGER NOT NULL, actor_id TEXT NOT NULL,
 scope TEXT NOT NULL DEFAULT 'general', native_session_id TEXT NOT NULL UNIQUE,
 created REAL NOT NULL, projection_revision INTEGER NOT NULL DEFAULT 0,
 UNIQUE(account_id,actor_id,scope));
CREATE TABLE IF NOT EXISTS requests(
 id TEXT PRIMARY KEY, client_id TEXT NOT NULL, conversation_id TEXT NOT NULL REFERENCES conversations(id),
 account_id INTEGER NOT NULL, actor_id TEXT NOT NULL, body TEXT NOT NULL, body_sha TEXT NOT NULL,
 context TEXT NOT NULL, status TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL,
 attempt_token TEXT, epoch TEXT, final_refs TEXT, safe_error TEXT,
 cancel_requested INTEGER NOT NULL DEFAULT 0, external_effects_possible INTEGER NOT NULL DEFAULT 0,
 publication_state TEXT NOT NULL DEFAULT 'pending', publication_reason TEXT,
 published_refs TEXT NOT NULL DEFAULT '[]',
 UNIQUE(account_id,actor_id,client_id));
CREATE TABLE IF NOT EXISTS events(
 conversation_id TEXT NOT NULL REFERENCES conversations(id), ordinal INTEGER NOT NULL,
 request_id TEXT NOT NULL REFERENCES requests(id), kind TEXT NOT NULL, payload TEXT NOT NULL,
 created REAL NOT NULL, PRIMARY KEY(conversation_id,ordinal));
CREATE TABLE IF NOT EXISTS questions(
 id TEXT PRIMARY KEY, request_id TEXT NOT NULL REFERENCES requests(id),
 attempt_token TEXT NOT NULL, kind TEXT NOT NULL, text TEXT NOT NULL,
 options TEXT NOT NULL, status TEXT NOT NULL, response TEXT,
 created REAL NOT NULL, updated REAL NOT NULL);
CREATE INDEX IF NOT EXISTS request_queue ON requests(status,created,id);
CREATE INDEX IF NOT EXISTS request_conversation ON requests(conversation_id,created,id);
CREATE INDEX IF NOT EXISTS question_request ON questions(request_id,status);
"""

PUBLICATION_REASONS = frozenset({"admission_revoked", "admission_unavailable", "permit_changed"})
STATE_SCHEMA = "2"


def stamp(value: float) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


class Store(ChatCatalog):
    def __init__(self, directory: Path, *, clock=time.time, initialize=True):
        if type(initialize) is not bool:
            raise GatewayError("unsafe_state_initialization", 503)
        self.directory, self.clock = Path(directory), clock
        self._rename_locks = tuple(Lock() for _ in range(64))
        self._notice_lock = Lock()
        self._notice_waiters = {}
        info = self.directory.lstat()
        if (
            not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise GatewayError("unsafe_state_directory", 503)
        self.path = self.directory / "transport.sqlite3"
        fresh = False
        try:
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY if initialize else os.O_RDONLY
            fd = os.open(self.path, flags | os.O_NOFOLLOW, 0o600)
        except FileNotFoundError as exc:
            raise GatewayError("state_not_initialized", 503) from exc
        except FileExistsError:
            info = self.path.lstat()
            if (
                not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid() or info.st_mode & 0o077
            ):
                raise GatewayError("unsafe_state_file", 503)
        else:
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.geteuid() or info.st_mode & 0o077
                        or not initialize and info.st_size == 0):
                    raise GatewayError("unsafe_state_file", 503)
            finally:
                os.close(fd)
            fresh = initialize
        if not fresh and self.path.stat().st_size:
            # A committed migration may still be in WAL when the service starts.
            # Inspect SQLite's current snapshot before any DDL or journal-mode change.
            uri = self.path.as_uri() + "?mode=ro"
            with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=5)) as check:
                check.execute("PRAGMA query_only=ON")
                try:
                    version = check.execute("SELECT value FROM meta WHERE key='schema'").fetchone()
                except sqlite3.DatabaseError as exc:
                    raise GatewayError("unsupported_state_schema", 503) from exc
                if version is None or version[0] != STATE_SCHEMA:
                    raise GatewayError("unsupported_state_schema", 503)
        if not initialize:
            return  # Gate/open-existing mode never creates or migrates schema.
        with self.db() as db:
            db.executescript(SCHEMA)
            version = db.execute("SELECT value FROM meta WHERE key='schema'").fetchone()
            if version is not None and version[0] != STATE_SCHEMA:
                raise GatewayError("unsupported_state_schema", 503)
            db.execute("INSERT OR IGNORE INTO meta VALUES('schema',?)", (STATE_SCHEMA,))
        self.initialize_chat_catalog()

    @classmethod
    def migrate_empty_v1(cls, directory: Path, *, expected_snapshot=None) -> dict:
        """Migrate only an empty v1. Production must match its verified backup.

        Standalone legacy callers without a backup retain the quiescent-file
        contract. Production reads normal WAL snapshots under SQLite locking.
        """
        directory = Path(directory)
        path = directory / "transport.sqlite3"

        def preflight():
            info, file_info = directory.lstat(), path.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077
                    or not stat.S_ISREG(file_info.st_mode) or file_info.st_nlink != 1
                    or file_info.st_uid != os.geteuid() or file_info.st_mode & 0o077):
                raise GatewayError("unsafe_state_file", 503)
            for suffix in ("-wal", "-shm", "-journal"):
                try:
                    sidecar = Path(str(path) + suffix).lstat()
                except FileNotFoundError:
                    continue
                if expected_snapshot is None:
                    raise GatewayError("state_migration_requires_quiescence", 503)
                if (not stat.S_ISREG(sidecar.st_mode) or sidecar.st_nlink != 1
                        or sidecar.st_uid != os.geteuid() or sidecar.st_gid != os.getegid()
                        or sidecar.st_mode & 0o077):
                    raise GatewayError("unsafe_state_file", 503)
                if suffix == "-journal" and sidecar.st_size:
                    raise GatewayError("rollback_journal_requires_recovery", 503)
            identity = (file_info.st_dev, file_info.st_ino)
            if expected_snapshot is not None and identity != (
                    expected_snapshot["device"], expected_snapshot["inode"]):
                raise GatewayError("state_migration_identity_changed", 503)
            read_mode = "?mode=ro" if expected_snapshot is not None else "?mode=ro&immutable=1"
            with contextlib.closing(sqlite3.connect(path.absolute().as_uri() + read_mode, uri=True)) as db:
                db.execute("PRAGMA trusted_schema=OFF")
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                check_empty(db)
            return identity

        def check_empty(db):
            try:
                version = db.execute("SELECT value FROM meta WHERE key='schema'").fetchone()
                if version != ("1",):
                    raise GatewayError("unsupported_state_schema", 503)
                tables = {v[0] for v in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
                if tables != {"meta", "conversations", "requests", "events", "questions"} or db.execute(
                    "SELECT 1 FROM sqlite_schema WHERE type IN ('view','trigger') LIMIT 1"
                ).fetchone():
                    raise GatewayError("unsupported_state_schema", 503)
                if any(db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0]
                       for table in ("conversations", "requests", "events", "questions")):
                    raise GatewayError("publication_provenance_missing", 503)
            except sqlite3.DatabaseError as exc:
                raise GatewayError("unsupported_state_schema", 503) from exc

        identity = preflight()
        from .engine import ProcessLock
        lock = ProcessLock(directory / "gateway.lock")
        try:
            if preflight() != identity:
                raise GatewayError("state_migration_identity_changed", 503)
            with contextlib.closing(sqlite3.connect(path.absolute().as_uri() + "?mode=rw", uri=True,
                                                   timeout=5, isolation_level=None)) as db:
                db.execute("PRAGMA trusted_schema=OFF")
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                try:
                    check_empty(db)
                    if expected_snapshot is not None:
                        current = path.lstat()
                        if (current.st_dev, current.st_ino) != identity:
                            raise GatewayError("state_migration_identity_changed", 503)
                        size = db.execute("PRAGMA page_count").fetchone()[0] * db.execute("PRAGMA page_size").fetchone()[0]
                        if size > 8*1024*1024 or hashlib.sha256(db.serialize()).hexdigest() != expected_snapshot["state_sha256"]:
                            raise GatewayError("snapshot_changed_since_backup", 503)
                    db.execute("ALTER TABLE conversations ADD COLUMN projection_revision INTEGER NOT NULL DEFAULT 0")
                    db.execute("ALTER TABLE requests ADD COLUMN publication_state TEXT NOT NULL DEFAULT 'pending'")
                    db.execute("ALTER TABLE requests ADD COLUMN publication_reason TEXT")
                    db.execute("ALTER TABLE requests ADD COLUMN published_refs TEXT NOT NULL DEFAULT '[]'")
                    db.execute("UPDATE meta SET value=? WHERE key='schema'", (STATE_SCHEMA,))
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
        finally:
            lock.close()
        return {"status": "migrated", "from_schema": 1, "to_schema": 2, "empty_state_verified": True}

    @contextlib.contextmanager
    def db(self):
        # Creation belongs to the explicit initializer above. A disappeared
        # database must never silently become a new, empty queue on reconnect.
        db = sqlite3.connect(self.path.absolute().as_uri() + "?mode=rw", uri=True,
                             timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        try:
            yield db
        finally:
            db.close()

    @contextlib.contextmanager
    def tx(self):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @staticmethod
    def _model_choice(db, conversation_id):
        row = db.execute("SELECT value FROM meta WHERE key=?",
                         ("model_choice:" + conversation_id,)).fetchone()
        if row is None:
            return None, None
        saved = json.loads(row[0])
        return saved["choice"], saved["model_id"]

    def model_choice(self, actor: Actor, conversation_id: str):
        with self.db() as db:
            db.execute("BEGIN")
            self._conversation(db, actor, conversation_id)
            return self._model_choice(db, conversation_id)

    def set_model_choice(self, actor: Actor, conversation_id: str, choice, model_id):
        """One preference per owned conversation, also on existing v2 databases."""
        with self.tx() as db:
            row = self._conversation(db, actor, conversation_id)
            revision = row["projection_revision"]
            if self._model_choice(db, conversation_id) != (choice, model_id):
                key = "model_choice:" + conversation_id
                if choice is None:
                    db.execute("DELETE FROM meta WHERE key=?", (key,))
                else:
                    db.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)",
                               (key, canonical({"choice": choice, "model_id": model_id})))
                self._chat_action(db, actor, conversation_id, "model", detail={"choice":choice, "model_id":model_id})
                revision += 1
                db.execute("UPDATE conversations SET projection_revision=? WHERE id=?",
                           (revision, conversation_id))
            return {"conversation_id": conversation_id, "model_choice": choice, "selected_model_id": model_id,
                    "projection_revision": revision}

    def _event(self, db, row, kind: str, payload: dict):
        cid = row["conversation_id"]
        ordinal = db.execute(
            "SELECT COALESCE(MAX(ordinal),0)+1 FROM events WHERE conversation_id=?", (cid,)
        ).fetchone()[0]
        db.execute(
            "INSERT INTO events VALUES(?,?,?,?,?,?)",
            (cid, ordinal, row["id"], kind, canonical(payload), self.clock()),
        )
        db.execute("UPDATE conversations SET projection_revision=projection_revision+1 WHERE id=?", (cid,))
        return ordinal

    @staticmethod
    def _job_from_row(db, row) -> Job:
        native = db.execute("SELECT native_session_id FROM conversations WHERE id=?",
                            (row["conversation_id"],)).fetchone()[0]
        return Job(row["id"], row["conversation_id"], native,
                   Actor(row["account_id"], row["actor_id"]), row["body"],
                   json.loads(row["context"]), row["attempt_token"] or "0" * 64)

    @staticmethod
    def _same_job(row, job):
        return (row is not None and (row["attempt_token"] or "0" * 64) == job.attempt_token
                and row["account_id"] == job.actor.account_id and row["actor_id"] == job.actor.actor_id
                and row["conversation_id"] == job.conversation_id and row["body"] == job.text
                and row["context"] == canonical(job.context))

    @staticmethod
    def _publication_decision(publication, job):
        """Only a fresh, same-generation affirmative decision can release rows."""
        try:
            value = publication(job) if callable(publication) else None
            if not isinstance(value, dict) or type(value.get("allowed")) is not bool:
                return False, "admission_unavailable"
            expected = job.context.get("admission_generation")
            generation = value.get("generation")
            if generation is not None and generation != expected:
                return False, "permit_changed"
            if value["allowed"] is True and generation == expected and isinstance(expected, str):
                return True, None
            if generation is None or value.get("reason") == "admission_unavailable":
                return False, "admission_unavailable"
            return False, "admission_revoked"
        except Exception:
            return False, "admission_unavailable"

    def _block_publication(self, db, row, reason):
        if reason not in PUBLICATION_REASONS:
            reason = "admission_unavailable"
        if row["publication_state"] in {"published", "withheld"}:
            return
        now = self.clock()
        db.execute("UPDATE requests SET publication_state='withheld',publication_reason=?,updated=? WHERE id=?",
                   (reason, now, row["id"]))
        db.execute("UPDATE questions SET status='expired',updated=? WHERE request_id=? AND status='pending'",
                   (now, row["id"]))
        self._event(db, row, "snapshot_changed", {"status": row["status"],
                    "publication_state": "withheld", "publication_reason": reason})

    def _publication_gate(self, db, row, job, publication):
        if row["publication_state"] == "withheld":
            return False
        if row["publication_state"] == "published":
            return True  # Previously committed public history remains readable.
        allowed, reason = self._publication_decision(publication, job)
        if not allowed:
            self._block_publication(db, row, reason)
        return allowed

    def observe_publication(self, job: Job, publication) -> bool:
        """Persist a denied/unknown observation; ordinary cancellation is separate."""
        with self.tx() as db:
            row = db.execute("SELECT * FROM requests WHERE id=?", (job.request_id,)).fetchone()
            if not self._same_job(row, job):
                return False
            return self._publication_gate(db, row, job, publication)

    def _request(self, db, actor: Actor, request_id: str, *, own=False):
        row = db.execute("SELECT * FROM requests WHERE id=?", (request_id,)).fetchone()
        if row is None or own and (row["account_id"], row["actor_id"]) != (actor.account_id, actor.actor_id):
            raise GatewayError("not_found", 404)
        self._conversation(db, actor, row["conversation_id"])
        return row

    def request_conversation(self, actor, rid):
        with self.db() as db:
            return self._request(db, actor, rid)["conversation_id"]

    def voice_notice(self, actor, cid, rid, *, wait_seconds=6):
        """Read-only invalidation for one authenticated live turn. At most one waiter per actor."""
        signal = Event()
        with self._notice_lock:
            if actor in self._notice_waiters:
                return "fallback"
            self._notice_waiters[actor] = (rid, signal)
        try:
            # Register before reading to cover a commit during the initial check.
            # No DB handle/transaction survives the wait.
            with self.db() as db:
                row = self._request(db, actor, rid, own=True)
                if row["conversation_id"] != cid:
                    raise GatewayError("not_found", 404)
                if json.loads(row["context"]).get("spoken_reply") is not True:
                    return "fallback"
                if row["status"] in TERMINAL or row["cancel_requested"] or row["publication_state"] == "withheld":
                    return "refresh"
            return "refresh" if signal.wait(wait_seconds) else "waiting"
        finally:
            with self._notice_lock:
                del self._notice_waiters[actor]

    def speech_scope(self, actor, conversation_id, request_id, *, final=True):
        """Private grant for the exact latest published response, never caller text."""
        identifier(conversation_id)
        identifier(request_id)
        with self.db() as db:
            db.execute("BEGIN")
            self._conversation(db, actor, conversation_id)
            row = self._request(db, actor, request_id, own=True)
            if row['conversation_id'] != conversation_id:
                raise GatewayError('not_found', 404)
            if final:
                latest = db.execute('SELECT id FROM requests WHERE conversation_id=? ORDER BY rowid DESC LIMIT 1',
                                    (conversation_id,)).fetchone()
                if (latest is None or latest[0] != request_id or row['status'] != 'result'
                        or row['publication_state'] != 'published' or row['cancel_requested']):
                    raise GatewayError('speech_result_unavailable', 409)
            return self._job_from_row(db, row), tuple(json.loads(row['published_refs']))

    def lookup_receipt(self, actor: Actor, conversation_id: str, client_id: str, body: str, *, attachment_ids=()):
        """An already committed ACK remains recoverable even after admission closes."""
        identifier(conversation_id)
        identifier(client_id)
        text(body)
        with self.db() as db:
            self._conversation(db, actor, conversation_id)
            row = db.execute(
                "SELECT * FROM requests WHERE account_id=? AND actor_id=? AND client_id=?",
                (actor.account_id, actor.actor_id, client_id),
            ).fetchone()
            if row is None:
                return None
            if row["body_sha"] != submission_digest(conversation_id, body, attachment_ids):
                raise GatewayError("idempotency_conflict", 409)
            return self._receipt(row, replay=True)

    def submit(self, actor: Actor, conversation_id: str, client_id: str, body: str, *,
               admission_generation: str = "00000000-0000-0000-0000-000000000001",
               expected_model_choice=..., spoken_reply=False, base_profile=None,
               workspace_attachments=None, workspace_attachments_state=None, project_snapshot=None, e5_clock=False, e5_route=None) -> dict:
        identifier(conversation_id)
        identifier(client_id)
        text(body)
        identifier(admission_generation)
        ids = [item["occurrence_id"] for item in workspace_attachments or ()]
        digest = submission_digest(conversation_id, body, ids)
        now = self.clock()
        with self.tx() as db:
            self._conversation(db, actor, conversation_id)
            old = db.execute(
                "SELECT * FROM requests WHERE account_id=? AND actor_id=? AND client_id=?",
                (actor.account_id, actor.actor_id, client_id),
            ).fetchone()
            if old is not None:
                if old["body_sha"] != digest or old["conversation_id"] != conversation_id:
                    raise GatewayError("idempotency_conflict", 409)
                return self._receipt(old, replay=True)
            choice, model_id = self._model_choice(db, conversation_id)
            if expected_model_choice is not ... and (choice, model_id) != expected_model_choice:
                raise GatewayError("model_choice_changed", 409)
            rid = str(uuid.uuid4())
            context = frozen_context(actor, rid, conversation_id)
            from ns_e5.mvp import active as mvp_active, guard_plain
            if mvp_active():
                guard_plain(db, conversation_id, project_snapshot)
            elif e5_clock:
                from ns_e5.chat_route import check_queue
                check_queue(db, conversation_id, e5_route)
                context["e5_received"] = int(now)
            if project_snapshot:
                from .schema import fields, integer
                fields(project_snapshot, {"schema", "project_id", "binding_rev"})
                context.update(project_snapshot)
                identifier(context["project_id"])
                integer(context["binding_rev"], minimum=1)
                if context["schema"] != 2:
                    raise GatewayError("invalid_context")
            context["admission_generation"] = admission_generation
            context["client_request_id"] = client_id
            if spoken_reply:
                context["spoken_reply"] = True
            if choice is not None:
                context["model_choice"] = choice
                context["model_id"] = model_id
            elif base_profile is not None:
                context["base_profile"] = dict(base_profile)
            if workspace_attachments is not None:
                context["workspace_attachments"] = list(workspace_attachments)
                context["workspace_attachments_state"] = workspace_attachments_state or "ready"
            db.execute(
                "INSERT INTO requests(id,client_id,conversation_id,account_id,actor_id,body,body_sha,"
                "context,status,created,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (rid, client_id, conversation_id, actor.account_id, actor.actor_id, body, digest,
                 canonical(context), "queued", now, now),
            )
            row = db.execute("SELECT * FROM requests WHERE id=?", (rid,)).fetchone()
            if ids:
                # The durable receipt and the intent to publish its PG links commit together.
                db.execute("INSERT INTO meta(key,value) VALUES(?,?)", ("file-message-links:" + rid, rid))
            self._chat_action(db, actor, conversation_id, "submit", detail={"request_id":rid})
            self._event(db, row, "accepted", {"status": "accepted"})
            self._event(db, row, "snapshot_changed", {"status": "queued"})
            receipt = self._receipt(row)
        # The acknowledgement is constructed only after COMMIT succeeded.
        return receipt

    def publish_file_links(self, executor, *, request_id=None, limit=8):
        with self.db() as db:
            if request_id is not None:
                rows = db.execute("""SELECT r.* FROM meta m JOIN requests r ON r.id=m.value
                    WHERE m.key=?""", ("file-message-links:" + request_id,)).fetchall()
            else:
                rows = db.execute("""SELECT r.* FROM meta m JOIN requests r ON r.id=m.value
                    WHERE m.key GLOB 'file-message-links:*' ORDER BY m.rowid LIMIT ?""", (limit,)).fetchall()
        delivered = True
        for row in rows:
            ids = [item["occurrence_id"] for item in json.loads(row["context"])["workspace_attachments"]]
            try:
                executor.link_message_files(Actor(row["account_id"], row["actor_id"]), row["conversation_id"], row["id"], ids)
            except Exception:
                delivered = False
                # A failed item stays durable; rotate it behind other pending requests.
                with self.tx() as db:
                    db.execute("INSERT OR REPLACE INTO meta(key,value) SELECT key,value FROM meta WHERE key=?",
                               ("file-message-links:" + row["id"],))
                continue
            with self.tx() as db:
                db.execute("DELETE FROM meta WHERE key=?", ("file-message-links:" + row["id"],))
        return delivered

    def _receipt(self, row, replay=False):
        context = json.loads(row["context"])
        return {
            "request_id": row["id"], "client_request_id": row["client_id"],
            "conversation_id": row["conversation_id"], "receipt": "workspace:" + row["id"],
            "status": row["status"], "accepted_at": stamp(row["created"]), "replayed": replay,
            "author_actor_id":row["actor_id"], "author_account_id":row["account_id"],
            **({"spoken_reply": True} if context.get("spoken_reply") is True else {}),
            "publication_state": row["publication_state"], "publication_reason": row["publication_reason"],
            "model_choice": context.get("model_choice"), "selected_model_id": context.get("model_id"),
        }

    def new_epoch(self) -> str:
        """Caller must hold the exclusive process lock before startup recovery."""
        epoch = secrets.token_hex(32)
        with self.tx() as db:
            db.execute("INSERT OR REPLACE INTO meta VALUES('epoch',?)", (epoch,))
            for row in db.execute(
                "SELECT * FROM requests WHERE status IN ('running','clarification','decision','cancelling')"
            ).fetchall():
                status = "checking"
                db.execute(
                    "UPDATE requests SET status=?,safe_error='worker_restarted',updated=? WHERE id=?",
                    (status, self.clock(), row["id"]),
                )
                db.execute("UPDATE questions SET status='expired',updated=? WHERE request_id=? AND status='pending'",
                           (self.clock(), row["id"]))
                self._event(db, row, "snapshot_changed", {"status": status, "reason": "worker_restarted"})
        return epoch

    def claim(self, epoch: str) -> Job | None:
        with self.tx() as db:
            current = db.execute("SELECT value FROM meta WHERE key='epoch'").fetchone()
            if current is None or current[0] != epoch:
                raise StaleAttempt()
            # An unknown earlier turn blocks later execution in that conversation.
            row = db.execute(
                "SELECT r.* FROM requests r WHERE r.status='queued' AND NOT EXISTS("
                "SELECT 1 FROM requests earlier WHERE earlier.conversation_id=r.conversation_id "
                "AND earlier.status IN ('running','clarification','decision','cancelling','checking')) "
                "ORDER BY r.created,r.rowid LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            token = secrets.token_hex(32)
            db.execute(
                "UPDATE requests SET status='running',attempt_token=?,epoch=?,updated=?,external_effects_possible=1 WHERE id=?",
                (token, epoch, self.clock(), row["id"]),
            )
            self._event(db, row, "snapshot_changed", {"status": "running"})
            native = db.execute("SELECT native_session_id FROM conversations WHERE id=?",
                                (row["conversation_id"],)).fetchone()[0]
            return Job(row["id"], row["conversation_id"], native,
                       Actor(row["account_id"], row["actor_id"]), row["body"],
                       json.loads(row["context"]), token)

    def _attempt(self, db, job: Job):
        row = db.execute("SELECT * FROM requests WHERE id=?", (job.request_id,)).fetchone()
        current = db.execute("SELECT value FROM meta WHERE key='epoch'").fetchone()
        if (
            not self._same_job(row, job) or current is None
            or row["epoch"] != current[0] or row["status"] not in ACTIVE
        ):
            raise StaleAttempt()
        return row

    def delta(self, job: Job, value: str, *, publication=None):
        text(value, max_bytes=16384, empty=True)
        if not value:
            return
        denied = False
        with self.tx() as db:
            row = self._attempt(db, job)
            if row["cancel_requested"]:
                raise GatewayError("execution_interrupted", 409)
            denied = not self._publication_gate(db, row, job, publication)
            if not denied:
                total = db.execute(
                    "SELECT COALESCE(SUM(length(CAST(payload AS BLOB))),0) FROM events "
                    "WHERE request_id=? AND kind='delta'", (job.request_id,)
                ).fetchone()[0]
                if total + len(value.encode()) > 1048576:
                    raise GatewayError("output_limit", 409)
                self._event(db, row, "delta", {"status": "running", "text": value})
        if denied:
            # The denied observation must be committed, not rolled back with
            # the exception returned to the native producer.
            raise GatewayError("admission_revoked", 423)

    def question(self, job: Job, kind: str, prompt: str, options: tuple[str, ...] = (), *, publication=None) -> str:
        if kind not in {"clarification", "decision"} or not isinstance(options, tuple):
            raise GatewayError("invalid_question", 503)
        text(prompt, max_bytes=8192)
        if len(options) > 10:
            raise GatewayError("invalid_question", 503)
        for option in options:
            text(option, max_bytes=512)
        denied = False
        qid = None
        with self.tx() as db:
            row = self._attempt(db, job)
            if row["cancel_requested"]:
                raise GatewayError("execution_interrupted", 409)
            denied = not self._publication_gate(db, row, job, publication)
            if not denied:
                if db.execute("SELECT 1 FROM questions WHERE request_id=? AND status='pending'", (job.request_id,)).fetchone():
                    raise GatewayError("question_already_pending", 409)
                qid = str(uuid.uuid4())
                now = self.clock()
                db.execute("INSERT INTO questions VALUES(?,?,?,?,?,?,?,?,?,?)",
                           (qid, job.request_id, job.attempt_token, kind, prompt, canonical(options),
                            "pending", None, now, now))
                db.execute("UPDATE requests SET status=?,updated=? WHERE id=?", (kind, now, job.request_id))
                self._event(db, row, "snapshot_changed", {"status": kind})
        if denied:
            raise GatewayError("admission_revoked", 423)
        return qid

    def respond(self, actor: Actor, request_id: str, question_id: str, choice, reply, *, publication=None) -> dict:
        identifier(request_id)
        identifier(question_id)
        denied = False
        result = None
        with self.tx() as db:
            row = self._request(db, actor, request_id)
            question = db.execute("SELECT * FROM questions WHERE id=? AND request_id=?",
                                  (question_id, request_id)).fetchone()
            if question is None:
                raise GatewayError("not_found", 404)
            if question["kind"] == "decision" and question["text"].startswith(("Подтвердите действие · ", "HermesExt · E5 · ")):
                self._request(db, actor, request_id, own=True)
            if question["kind"] == "decision":
                if choice not in {"approve", "deny"} or reply is not None:
                    raise GatewayError("invalid_decision")
                response = {"choice": "once" if choice == "approve" else "deny"}
            else:
                if choice is not None:
                    raise GatewayError("invalid_clarification")
                response = {"text": text(reply, max_bytes=32768)}
            encoded = canonical(response)
            if question["status"] == "answered":
                if question["response"] != encoded:
                    raise GatewayError("response_conflict", 409)
                return {"status": "recorded", "question_id": question_id, "replayed": True}
            if (
                question["status"] != "pending" or row["status"] not in {"decision", "clarification"}
                or row["cancel_requested"] or row["attempt_token"] != question["attempt_token"]
            ):
                raise GatewayError("question_expired", 409)
            if choice != "deny":
                denied = not self._publication_gate(db, row, self._job_from_row(db, row), publication)
            if not denied:
                now = self.clock()
                self._chat_action(db, actor, row["conversation_id"], "respond", detail={"request_id":request_id, "question_id":question_id, "choice":choice})
                db.execute("UPDATE questions SET status='answered',response=?,updated=? WHERE id=?",
                           (encoded, now, question_id))
                self._event(db, row, "snapshot_changed", {"status": row["status"]})
                result = {"status": "recorded", "question_id": question_id, "replayed": False}
        if denied:
            raise GatewayError("admission_denied", 423)
        return result

    def answer(self, job: Job, question_id: str) -> dict | None:
        with self.tx() as db:
            row = self._attempt(db, job)
            if row["cancel_requested"] or row["publication_state"] == "withheld":
                return {"choice": "deny", "cancelled": True}
            q = db.execute("SELECT * FROM questions WHERE id=? AND request_id=? AND attempt_token=?",
                           (question_id, job.request_id, job.attempt_token)).fetchone()
            if q is None or q["status"] == "expired":
                return {"choice": "deny", "expired": True}
            if q["status"] != "answered":
                return None
            db.execute("UPDATE requests SET status='running',updated=? WHERE id=?", (self.clock(), job.request_id))
            self._event(db, row, "snapshot_changed", {"status": "running"})
            return json.loads(q["response"])

    def cancel(self, actor: Actor, request_id: str) -> dict:
        identifier(request_id)
        with self.tx() as db:
            row = self._request(db, actor, request_id)
            if row["status"] in TERMINAL:
                return {"request_id": request_id, "status": row["status"], "already_terminal": True}
            if row["cancel_requested"]:
                return {"request_id": request_id, "status":row["status"], "external_actions_undone":False}
            self._chat_action(db, actor, row["conversation_id"], "cancel", detail={"request_id":request_id})
            status = ("checking" if row["status"] == "checking" else
                      "cancelled" if row["status"] in {"queued", "accepted"} else "cancelling")
            now = self.clock()
            db.execute("UPDATE requests SET cancel_requested=1,status=?,updated=? WHERE id=?", (status, now, request_id))
            db.execute("UPDATE questions SET status='expired',updated=? WHERE request_id=? AND status='pending'", (now, request_id))
            self._event(db, row, "snapshot_changed", {"status": status})
            return {"request_id": request_id, "status": status, "external_actions_undone": False}

    def cancelled(self, job: Job) -> bool:
        with self.db() as db:
            row = db.execute("SELECT cancel_requested,attempt_token,epoch,status FROM requests WHERE id=?",
                             (job.request_id,)).fetchone()
            epoch = db.execute("SELECT value FROM meta WHERE key='epoch'").fetchone()
            return bool(row is None or row[0] or row[1] != job.attempt_token
                        or epoch is None or row[2] != epoch[0] or row[3] not in ACTIVE)

    def finish(self, job: Job, outcome: FinalOutcome, *, publication=None, _reconcile_epoch=None) -> bool:
        if outcome.status not in {"result", "error", "cancelled", "checking"}:
            raise GatewayError("invalid_outcome", 503)
        if outcome.safe_error_code is not None and outcome.safe_error_code not in SAFE_CODES:
            raise GatewayError("invalid_outcome", 503)
        if outcome.reserve_provider is not None and (outcome.reserve_provider != "openrouter"
                                                    or outcome.status not in {"result", "error"}):
            raise GatewayError("invalid_outcome", 503)
        if not isinstance(outcome.native_session_id, str) or len(outcome.native_session_id) > 256:
            raise GatewayError("invalid_outcome", 503)
        if not isinstance(outcome.message_ids, tuple) or any(
            not isinstance(x, str) or not x or len(x) > 256 for x in outcome.message_ids
        ):
            raise GatewayError("invalid_outcome", 503)
        with self.tx() as db:
            if _reconcile_epoch is None:
                try:
                    row = self._attempt(db, job)
                except StaleAttempt:
                    return False
            else:
                current = db.execute("SELECT value FROM meta WHERE key='epoch'").fetchone()
                row = db.execute("SELECT * FROM requests WHERE id=?", (job.request_id,)).fetchone()
                if (current is None or current[0] != _reconcile_epoch or not self._same_job(row, job)
                        or row["status"] != "checking"):
                    return False
            # Always retain a validated, known outcome. A failed publication
            # decision is neither an execution error nor a cancellation proof.
            allowed = self._publication_gate(db, row, job, publication)
            status = outcome.status  # A cancel request does not prove that already-finished work was undone.
            now = self.clock()
            db.execute(
                "UPDATE requests SET status=?,updated=?,final_refs=?,safe_error=?,external_effects_possible=? WHERE id=?",
                (status, now, canonical(outcome.message_ids), outcome.safe_error_code,
                 int(outcome.external_effects_possible), job.request_id),
            )
            db.execute("UPDATE conversations SET native_session_id=? WHERE id=?",
                       (outcome.native_session_id, job.conversation_id))
            db.execute("UPDATE questions SET status='expired',updated=? WHERE request_id=? AND status='pending'",
                       (now, job.request_id))
            if status in TERMINAL:
                self._chat_action(db, job.actor, job.conversation_id, "outcome",
                                  detail={"request_id":job.request_id,"status":status})
                if allowed:
                    db.execute("UPDATE requests SET publication_state='published',publication_reason=NULL,published_refs=? WHERE id=?",
                               (canonical(outcome.message_ids), job.request_id))
                # Final native rows become the sole answer source; remove transient duplicates.
                db.execute(
                    "UPDATE events SET kind='snapshot_changed',payload=? WHERE request_id=? AND kind='delta'",
                    (canonical({"status": status}), job.request_id),
                )
            current = db.execute("SELECT publication_state,publication_reason FROM requests WHERE id=?",
                                 (job.request_id,)).fetchone()
            event = {"status": status, "publication_state": current[0], "publication_reason": current[1]}
            if allowed and outcome.reserve_provider:
                event["reserve_provider"] = outcome.reserve_provider
            self._event(db, row, "snapshot_changed", event)
        if status in TERMINAL and job.context.get("spoken_reply") is True:
            # tx() has committed. The browser still needs a fresh authorized snapshot.
            with self._notice_lock:
                waiting = self._notice_waiters.get(job.actor)
                if waiting is not None and waiting[0] == job.request_id:
                    waiting[1].set()
        return True

    def unresolved(self, *, limit=32) -> list[Job]:
        """Only a worker receipt can settle these; this method never queues a retry."""
        with self.db() as db:
            return [Job(row["id"], row["conversation_id"], row["native_session_id"],
                        Actor(row["account_id"], row["actor_id"]), row["body"],
                        json.loads(row["context"]), row["attempt_token"])
                    for row in db.execute(
                        "SELECT r.*,c.native_session_id FROM requests r JOIN conversations c "
                        "ON c.id=r.conversation_id WHERE r.status='checking' "
                        "AND r.attempt_token IS NOT NULL ORDER BY r.updated LIMIT ?", (limit,))]

    def reconcile(self, epoch: str, job: Job, outcome: FinalOutcome, *, publication=None) -> bool:
        """Accept proof of the exact old attempt atomically, without another execution."""
        if outcome.status not in TERMINAL:
            return False
        return self.finish(job, outcome, publication=publication, _reconcile_epoch=epoch)

    def sent_occurrences(self, actor, cid, candidates):
        remaining = set(candidates)
        if not remaining:
            return set()
        with self.db() as db:
            db.execute("BEGIN")
            self._conversation(db, actor, cid)
            rows = db.execute(
                "SELECT context,body_sha,body FROM requests WHERE conversation_id=? "
                "AND json_array_length(context,'$.workspace_attachments')>0 ORDER BY rowid DESC", (cid,))
            for row in rows:
                ids = [f["occurrence_id"] for f in json.loads(row["context"])["workspace_attachments"]]
                if not remaining.isdisjoint(ids) and row["body_sha"] == submission_digest(cid, row["body"], ids):
                    remaining.difference_update(ids)
                    if not remaining:
                        break
        return set(candidates) - remaining

    def snapshot(self, actor: Actor, conversation_id: str, *, limit=100, before=None, publication=None) -> dict:
        # An observed page uses one serialization point for its selected rows,
        # denied latches, raw partials/questions and revision. A fresh request
        # cannot join the published response between authorization and SELECT.
        guarded = callable(publication)
        with (self.tx() if guarded else self.db()) as db:
            if not guarded:
                db.execute("BEGIN")
            conversation = self._conversation(db, actor, conversation_id)
            cutoff = 2 ** 63 - 1
            if before is not None:
                identifier(before)
                old = self._request(db, actor, before)
                if old["conversation_id"] != conversation_id:
                    raise GatewayError("not_found", 404)
                cutoff = db.execute("SELECT rowid FROM requests WHERE id=?", (before,)).fetchone()[0]
            all_rows = db.execute(
                "SELECT * FROM requests WHERE conversation_id=? AND rowid<? ORDER BY rowid DESC LIMIT ?",
                (conversation_id, cutoff, limit + 1),
            ).fetchall()
            if guarded:
                for row in all_rows[:limit]:
                    if row["publication_state"] == "pending":
                        self._publication_gate(db, row, self._job_from_row(db, row), publication)
                all_rows = [self._request(db, actor, row["id"]) for row in all_rows]
                conversation = self._conversation(db, actor, conversation_id)
            requests = []
            for row in reversed(all_rows[:limit]):
                question = db.execute(
                    "SELECT * FROM questions WHERE request_id=? AND status='pending' ORDER BY created DESC LIMIT 1",
                    (row["id"],),
                ).fetchone()
                partial = "".join(
                    json.loads(e[0]).get("text", "") for e in db.execute(
                        "SELECT payload FROM events WHERE request_id=? AND kind='delta' ORDER BY ordinal", (row["id"],)
                    )
                )
                # A caller without an admission observer can inspect receipts
                # and prior publication grants, never transient pending output.
                withheld = row["publication_state"] == "withheld" or not guarded and row["publication_state"] == "pending"
                reserve = None
                if row["publication_state"] == "published":
                    final_event = db.execute(
                        "SELECT payload FROM events WHERE request_id=? AND kind='snapshot_changed' "
                        "ORDER BY ordinal DESC LIMIT 1", (row["id"],)
                    ).fetchone()
                    if final_event and json.loads(final_event[0]).get("reserve_provider") == "openrouter":
                        reserve = "openrouter"
                files = json.loads(row["context"]).get("workspace_attachments") or []
                selected = [{"occurrence_id": item["occurrence_id"], "filename": item["filename"]}
                            for item in files]
                # Older receipts may carry ambient conversation context. Only an explicit
                # selection contributed attachment IDs to the immutable submission digest.
                if selected and row["body_sha"] != submission_digest(
                    conversation_id, row["body"], [item["occurrence_id"] for item in selected]
                ):
                    selected = []
                requests.append({
                    **self._receipt(row), "created_at": stamp(row["created"]), "updated_at": stamp(row["updated"]),
                    "text": row["body"], "partial_text": "" if withheld else partial, "safe_error_code": row["safe_error"],
                    "external_effects_possible": bool(row["external_effects_possible"]),
                    "reserve_provider": reserve,
                    "message_attachments": selected,
                    "cancel_requested": bool(row["cancel_requested"]),
                    "question": None if question is None or withheld else {
                        "id": question["id"], "kind": question["kind"], "text": question["text"],
                        "options": json.loads(question["options"]),
                    },
                })
            last = db.execute("SELECT COALESCE(MAX(ordinal),0) FROM events WHERE conversation_id=?",
                              (conversation_id,)).fetchone()[0]
            choice, model_id = self._model_choice(db, conversation_id)
            return {"conversation_id": conversation_id, "native_session_id": conversation["native_session_id"],
                    "model_choice": choice, "selected_model_id": model_id,
                    "requests": requests, "last_event_id": last, "has_older": len(all_rows) > limit,
                    "projection_revision": conversation["projection_revision"],
                    # Internal projection grant, deliberately omitted by Core's
                    # public response. A request ID alone is not a history grant.
                    "published_refs": {row["id"]: json.loads(row["published_refs"])
                                       for row in all_rows[:limit] if row["publication_state"] == "published"}}

    def events(self, actor: Actor, conversation_id: str, after: int, *, limit=100, publication=None) -> list[dict]:
        guarded = callable(publication)
        with (self.tx() if guarded else self.db()) as db:
            if not guarded:
                db.execute("BEGIN")
            self._conversation(db, actor, conversation_id)
            last = db.execute("SELECT COALESCE(MAX(ordinal),0) FROM events WHERE conversation_id=?",
                              (conversation_id,)).fetchone()[0]
            if after > last:
                raise GatewayError("invalid_cursor")
            if guarded:
                ids = [row[0] for row in db.execute(
                    "SELECT request_id FROM events WHERE conversation_id=? AND ordinal>? ORDER BY ordinal LIMIT ?",
                    (conversation_id, after, limit))]
                for rid in dict.fromkeys(ids):
                    row = self._request(db, actor, rid)
                    if row["publication_state"] == "pending":
                        self._publication_gate(db, row, self._job_from_row(db, row), publication)
            result = []
            for row in db.execute(
                "SELECT e.*,r.publication_state,r.publication_reason,r.status FROM events e "
                "JOIN requests r ON r.id=e.request_id WHERE e.conversation_id=? AND e.ordinal>? "
                "ORDER BY e.ordinal LIMIT ?", (conversation_id, after, limit)):
                if row["kind"] == "delta" and (row["publication_state"] == "withheld"
                                                or not guarded and row["publication_state"] != "published"):
                    # Keep every ordinal so an SSE replay cannot get stuck or
                    # disclose a stale raw delta after an observed revocation.
                    result.append({"event_id": row["ordinal"], "request_id": row["request_id"],
                                   "type": "snapshot_changed", "status": row["status"],
                                   "publication_state": row["publication_state"],
                                   "publication_reason": row["publication_reason"]})
                else:
                    result.append({"event_id": row["ordinal"], "request_id": row["request_id"],
                                   "type": row["kind"], **json.loads(row["payload"])})
            return result

