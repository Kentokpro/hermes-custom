"""Durable jobs, conversation identity and explicit human decisions for the bridge."""
from __future__ import annotations

import contextlib
import hashlib
import json
import pathlib
import sqlite3
import threading
import uuid
from datetime import datetime, timezone


def now():
    return datetime.now(timezone.utc).isoformat()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


class Jobs:
    def __init__(self, path):
        self.path = pathlib.Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(str(self.path), timeout=15, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA busy_timeout=15000')
        self.db.executescript('''
          CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,request_id TEXT NOT NULL UNIQUE,kind TEXT NOT NULL,
            prompt TEXT NOT NULL,status TEXT NOT NULL,created TEXT NOT NULL,
            updated TEXT NOT NULL,result TEXT,error_type TEXT,source TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS conversations (
            id TEXT PRIMARY KEY,name TEXT NOT NULL UNIQUE,hermes_session_id TEXT,
            created TEXT NOT NULL,updated TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS conversation_sessions (
            session_id TEXT PRIMARY KEY,conversation_id TEXT NOT NULL,created TEXT NOT NULL);
          CREATE INDEX IF NOT EXISTS conversation_sessions_owner
            ON conversation_sessions(conversation_id);
          CREATE TABLE IF NOT EXISTS decisions (
            id TEXT PRIMARY KEY,job_id TEXT NOT NULL,kind TEXT NOT NULL,description TEXT NOT NULL,
            details TEXT NOT NULL,digest TEXT NOT NULL,status TEXT NOT NULL,
            decision TEXT,created TEXT NOT NULL,updated TEXT NOT NULL,expiry_reason TEXT);
          CREATE INDEX IF NOT EXISTS decisions_job ON decisions(job_id,created);
        ''')
        with self.transaction() as db:
            columns = {r[1] for r in db.execute('PRAGMA table_info(jobs)')}
            for name, sql_type in {
                'payload_id': 'TEXT', 'options': 'TEXT', 'fingerprint': 'TEXT',
                'conversation_id': 'TEXT', 'session_id': 'TEXT', 'result_payload_id': 'TEXT',
                'stage': 'TEXT', 'progress_at': 'TEXT', 'started': 'TEXT', 'finished': 'TEXT',
                'error_detail': 'TEXT', 'cancel_requested': 'INTEGER NOT NULL DEFAULT 0',
                'execution_pid': 'INTEGER', 'execution_started': 'TEXT',
            }.items():
                if name not in columns:
                    db.execute(f'ALTER TABLE jobs ADD COLUMN {name} {sql_type}')
            decision_columns = {r[1] for r in db.execute('PRAGMA table_info(decisions)')}
            if 'expiry_reason' not in decision_columns:
                db.execute('ALTER TABLE decisions ADD COLUMN expiry_reason TEXT')
            # Preserve predecessor ownership when upgrading an existing jobs DB.
            # A compacted session remains part of its original conversation.
            known = db.execute('''
                SELECT hermes_session_id AS sid,id AS cid FROM conversations
                  WHERE hermes_session_id IS NOT NULL
                UNION
                SELECT session_id AS sid,conversation_id AS cid FROM jobs
                  WHERE session_id IS NOT NULL AND conversation_id IS NOT NULL
            ''').fetchall()
            for binding in known:
                prior = db.execute('SELECT conversation_id FROM conversation_sessions WHERE session_id=?',
                                   (binding['sid'],)).fetchone()
                if prior is not None and prior[0] != binding['cid']:
                    raise ValueError('Hermes session belongs to multiple conversations')
                db.execute('INSERT OR IGNORE INTO conversation_sessions(session_id,conversation_id,created) VALUES(?,?,?)',
                           (binding['sid'], binding['cid'], now()))

    @contextlib.contextmanager
    def transaction(self):
        with self.lock:
            self.db.execute('BEGIN IMMEDIATE')
            try:
                yield self.db
                self.db.execute('COMMIT')
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute('ROLLBACK')
                raise

    def close(self):
        with self.lock:
            self.db.close()

    def interrupted_on_start(self):
        # A tool may have committed an external action before the process stopped.
        # NEVER requeue these jobs automatically.
        with self.transaction() as db:
            db.execute("UPDATE jobs SET status='interrupted',stage='requires_review',"
                       "error_type='InterruptedExecution',error_detail=?,updated=?,finished=?,progress_at=? "
                       "WHERE status IN ('running','waiting_approval')",
                       ('Execution stopped; inspect completed effects before submitting a continuation.', now(), now(), now()))
            db.execute("UPDATE decisions SET status='expired',expiry_reason='execution_interrupted',updated=? WHERE status='pending' "
                       "AND job_id IN (SELECT id FROM jobs WHERE status='interrupted')", (now(),))

    def create(self, request_id, payload_id, options, source='chatgpt_rdc_owner_1'):
        request_id, payload_id = str(uuid.UUID(request_id)), str(uuid.UUID(payload_id))
        if not isinstance(options, dict):
            raise ValueError('options must be an object')
        name = options.get('conversation', 'main')
        if not isinstance(name, str) or not name.strip() or len(name.encode()) > 250:
            raise ValueError('invalid conversation name')
        fingerprint = hashlib.sha256(canonical({'payload_id': payload_id, 'options': options,
                                                'source': source}).encode()).hexdigest()
        with self.transaction() as db:
            old = db.execute('SELECT * FROM jobs WHERE request_id=?', (request_id,)).fetchone()
            if old:
                if old['fingerprint'] != fingerprint:
                    raise ValueError('request_id content conflict')
                return dict(old)
            conv = db.execute('SELECT * FROM conversations WHERE name=?', (name,)).fetchone()
            if conv is None:
                cid = str(uuid.uuid4())
                db.execute('INSERT INTO conversations(id,name,created,updated) VALUES(?,?,?,?)',
                           (cid, name, now(), now()))
            else:
                cid = conv['id']
            jid = str(uuid.uuid4())
            db.execute('''INSERT INTO jobs(id,request_id,kind,prompt,status,created,updated,
                       source,payload_id,options,fingerprint,conversation_id,stage,progress_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                       (jid, request_id, 'ask', '', 'queued', now(), now(), source,
                        payload_id, canonical(options), fingerprint, cid, 'queued', now()))
            return dict(db.execute('SELECT * FROM jobs WHERE id=?', (jid,)).fetchone())

    def get(self, jid):
        with self.lock:
            row = self.db.execute('SELECT * FROM jobs WHERE id=?', (str(uuid.UUID(jid)),)).fetchone()
            return dict(row) if row else None

    def claim(self):
        with self.transaction() as db:
            # A conversation has one advancing history, even when independent
            # conversations are processed by several workers/connections.
            row = db.execute("SELECT q.* FROM jobs q WHERE q.status='queued' AND q.cancel_requested=0 "
                             "AND NOT EXISTS (SELECT 1 FROM jobs active "
                             "WHERE active.conversation_id=q.conversation_id "
                             "AND active.status IN ('running','waiting_approval')) "
                             "ORDER BY q.created,q.id LIMIT 1").fetchone()
            if not row:
                return None
            db.execute("UPDATE jobs SET status='running',stage='starting',started=?,updated=?,progress_at=? WHERE id=?",
                       (now(), now(), now(), row['id']))
            return dict(db.execute('SELECT * FROM jobs WHERE id=?', (row['id'],)).fetchone())

    def active_count(self):
        """Started jobs, including cancellation requests not yet stopped by a worker."""
        with self.lock:
            return self.db.execute(
                "SELECT count(*) FROM jobs WHERE status IN ('running','waiting_approval')"
            ).fetchone()[0]

    def conversation(self, cid):
        with self.lock:
            row = self.db.execute('SELECT * FROM conversations WHERE id=?', (cid,)).fetchone()
            return dict(row) if row else None

    def bind_session(self, jid, session_id, previous_session_id=None):
        """Bind/resume a session or record a trusted compaction successor with CAS.

        A changed ID requires the runtime's previously observed ID. Historical
        ownership is retained; old job records are not rewritten. Repeating the
        same successfully committed rotation is harmless.
        """
        if not isinstance(session_id, str) or not session_id or len(session_id) > 250:
            raise ValueError('invalid Hermes session identifier')
        if previous_session_id is not None and (
                not isinstance(previous_session_id, str) or not previous_session_id
                or len(previous_session_id) > 250):
            raise ValueError('invalid previous Hermes session identifier')
        with self.transaction() as db:
            row = db.execute('SELECT conversation_id,session_id,status,cancel_requested FROM jobs WHERE id=?', (jid,)).fetchone()
            if not row:
                raise ValueError('unknown job')
            if row['status'] not in ('running', 'waiting_approval') or row['cancel_requested']:
                raise ValueError('job no longer running')
            conv = db.execute('SELECT hermes_session_id FROM conversations WHERE id=?',
                              (row['conversation_id'],)).fetchone()
            if conv is None:
                raise ValueError('unknown conversation')
            owner = db.execute('SELECT conversation_id FROM conversation_sessions WHERE session_id=?',
                               (session_id,)).fetchone()
            if owner is not None and owner[0] != row['conversation_id']:
                raise ValueError('Hermes session belongs to another conversation')
            current = conv['hermes_session_id']
            if current is None:
                if previous_session_id is not None:
                    raise ValueError('session rotation predecessor is not current')
            elif current != session_id:
                if previous_session_id is None:
                    raise ValueError('different Hermes session requires explicit rotation predecessor')
                if current != previous_session_id or row['session_id'] not in (None, previous_session_id):
                    raise ValueError('session rotation predecessor is not current')
            elif previous_session_id is not None and previous_session_id != current:
                # Retry after a lost acknowledgement of an already committed rotation.
                prior = db.execute('SELECT conversation_id FROM conversation_sessions WHERE session_id=?',
                                   (previous_session_id,)).fetchone()
                if prior is None or prior[0] != row['conversation_id']:
                    raise ValueError('session rotation predecessor is not current')
            if row['session_id'] not in (None, session_id, previous_session_id):
                raise ValueError('job already bound to a different Hermes session')
            db.execute('INSERT OR IGNORE INTO conversation_sessions(session_id,conversation_id,created) VALUES(?,?,?)',
                       (session_id, row['conversation_id'], now()))
            db.execute('UPDATE jobs SET session_id=?,updated=? WHERE id=?', (session_id, now(), jid))
            db.execute('UPDATE conversations SET hermes_session_id=?,updated=? WHERE id=?',
                       (session_id, now(), row['conversation_id']))

    def progress(self, jid, stage, **fields):
        # Only controlled, content-free fields become the public status.
        with self.transaction() as db:
            row = db.execute('SELECT status,cancel_requested FROM jobs WHERE id=?', (jid,)).fetchone()
            if row is None or row['status'] not in ('running', 'waiting_approval'):
                return
            # Cancellation remains visible while the worker confirms termination.
            # Still record a just-created PID so it can be found and stopped.
            db.execute('UPDATE jobs SET stage=CASE WHEN cancel_requested=1 THEN stage ELSE ? END, '
                       'progress_at=?,updated=? WHERE id=?', (stage, now(), now(), jid))
            if 'pid' in fields:
                db.execute('UPDATE jobs SET execution_pid=?,execution_started=? WHERE id=?',
                           (int(fields['pid']), fields.get('process_start'), jid))

    def finish(self, jid, result_payload_id=None, error_type=None, error_detail=None, status=None):
        final_status = status or ('failed' if error_type else 'completed')
        if final_status not in ('completed', 'failed', 'cancelled', 'interrupted'):
            raise ValueError('invalid final status')
        with self.transaction() as db:
            row = db.execute('SELECT * FROM jobs WHERE id=?', (jid,)).fetchone()
            if row is None:
                raise ValueError('unknown job')
            if row['status'] in ('completed', 'failed', 'cancelled', 'interrupted'):
                # A delayed callback cannot resurrect or rewrite an ended job.
                return dict(row)
            db.execute('UPDATE jobs SET status=?,stage=?,result_payload_id=?,error_type=?,error_detail=?, '
                       'updated=?,finished=?,progress_at=? WHERE id=?',
                       (final_status, final_status, result_payload_id, error_type, error_detail, now(), now(), now(), jid))
            db.execute("UPDATE decisions SET status='expired',expiry_reason=?,updated=? WHERE job_id=? AND status='pending'",
                       ('job_' + final_status, now(), jid))
            return dict(db.execute('SELECT * FROM jobs WHERE id=?', (jid,)).fetchone())

    def cancel(self, jid):
        with self.transaction() as db:
            row = db.execute('SELECT status FROM jobs WHERE id=?', (jid,)).fetchone()
            if not row:
                raise ValueError('job not found')
            if row['status'] == 'queued':
                db.execute("UPDATE jobs SET status='cancelled',stage='cancelled_before_start',"
                           "cancel_requested=1,updated=?,finished=?,progress_at=? WHERE id=?", (now(), now(), now(), jid))
            elif row['status'] in ('running', 'waiting_approval'):
                db.execute("UPDATE jobs SET cancel_requested=1,stage='cancellation_requested',"
                           "updated=?,progress_at=? WHERE id=?", (now(), now(), jid))
            db.execute("UPDATE decisions SET status='expired',expiry_reason='cancellation_requested',updated=? WHERE job_id=? AND status='pending'", (now(), jid))
            return dict(db.execute('SELECT * FROM jobs WHERE id=?', (jid,)).fetchone())

    def pending(self, jid, *, limit=None, offset=0):
        if type(offset) is not int or offset < 0:
            raise ValueError('invalid pending offset')
        if limit is not None and (type(limit) is not int or limit <= 0):
            raise ValueError('invalid pending limit')
        with self.lock:
            return [dict(r) for r in self.db.execute(
                "SELECT * FROM decisions WHERE job_id=? AND status='pending' ORDER BY created,id LIMIT ? OFFSET ?",
                (jid, -1 if limit is None else limit, offset))]

    def pending_count(self, jid):
        with self.lock:
            return self.db.execute("SELECT count(*) FROM decisions WHERE job_id=? AND status='pending'",
                                   (jid,)).fetchone()[0]

    def request_decision(self, jid, kind, description, details):
        aid = str(uuid.uuid4())
        raw = canonical(details)
        digest = hashlib.sha256(raw.encode()).hexdigest()
        with self.transaction() as db:
            row = db.execute('SELECT status,cancel_requested FROM jobs WHERE id=?', (jid,)).fetchone()
            if not row or row['status'] not in ('running', 'waiting_approval') or row['cancel_requested']:
                raise RuntimeError('job no longer running')
            db.execute('INSERT INTO decisions(id,job_id,kind,description,details,digest,status,decision,created,updated) '
                       'VALUES(?,?,?,?,?,?,?,?,?,?)',
                       (aid, jid, kind, description, raw, digest, 'pending', None, now(), now()))
            db.execute("UPDATE jobs SET status='waiting_approval',stage='waiting_approval',updated=?,progress_at=? WHERE id=?", (now(), now(), jid))
        return aid

    def decision(self, aid):
        with self.lock:
            row = self.db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def _settle_waiting(db, jid, stage):
        """Release a wait only when all decisions settled and work is still live."""
        job = db.execute('SELECT status,cancel_requested FROM jobs WHERE id=?', (jid,)).fetchone()
        if job is None or job['status'] != 'waiting_approval' or job['cancel_requested']:
            return
        remaining = db.execute("SELECT 1 FROM decisions WHERE job_id=? AND status='pending' LIMIT 1",
                               (jid,)).fetchone()
        next_status = 'waiting_approval' if remaining else 'running'
        next_stage = 'waiting_approval' if remaining else stage
        db.execute('UPDATE jobs SET status=?,stage=?,updated=?,progress_at=? WHERE id=?',
                   (next_status, next_stage, now(), now(), jid))

    def expire_decision(self, aid, reason=None):
        """Expire an unanswered request; do not retract an already audited answer."""
        aid = str(uuid.UUID(aid))
        if reason is not None and not isinstance(reason, str):
            raise ValueError('invalid decision expiry reason')
        with self.transaction() as db:
            row = db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone()
            if row is None:
                return None
            if row['status'] != 'pending':
                return dict(row)
            db.execute("UPDATE decisions SET status='expired',expiry_reason=?,updated=? WHERE id=?",
                       (reason, now(), aid))
            self._settle_waiting(db, row['job_id'], 'decision_expired')
            return dict(db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone())

    def answer_clarification(self, aid, answers, digest):
        """Answer native Hermes clarification questions, never a tool approval."""
        aid = str(uuid.UUID(aid))
        if not isinstance(answers, dict) or any(not isinstance(key, str) for key in answers):
            raise ValueError('clarification answers must be a JSON object')
        try:
            raw = json.dumps(answers, ensure_ascii=False, sort_keys=True,
                             separators=(',', ':'), allow_nan=False)
            raw.encode('utf-8')
        except (TypeError, ValueError, UnicodeError):
            raise ValueError('clarification answers must be valid UTF-8 JSON') from None
        with self.transaction() as db:
            row = db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone()
            if row is None:
                raise ValueError('decision not found')
            if row['kind'] != 'clarification':
                raise ValueError('not a clarification request')
            if row['digest'] != digest:
                raise ValueError('clarification details changed')
            if row['status'] == 'answered' and row['decision'] == raw:
                return dict(row)
            job = db.execute('SELECT status,cancel_requested FROM jobs WHERE id=?', (row['job_id'],)).fetchone()
            if row['status'] != 'pending' or job is None or job['status'] != 'waiting_approval' or job['cancel_requested']:
                raise ValueError('clarification expired or job not waiting')
            db.execute("UPDATE decisions SET status='answered',decision=?,updated=? WHERE id=?", (raw, now(), aid))
            self._settle_waiting(db, row['job_id'], 'clarification_received')
            return dict(db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone())

    def answer_decision(self, aid, decision, digest):
        if decision not in ('once', 'deny'):
            raise ValueError('only once or deny is allowed; no permanent blanket approval')
        aid = str(uuid.UUID(aid))
        with self.transaction() as db:
            row = db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone()
            if not row:
                raise ValueError('decision not found')
            if row['kind'] not in ('approval', 'tool'):
                raise ValueError('not an approval request; clarification requires textual answers')
            if row['digest'] != digest:
                raise ValueError('approval details changed')
            if row['status'] == 'answered' and row['decision'] == decision:
                return dict(row)
            job = db.execute('SELECT status,cancel_requested FROM jobs WHERE id=?', (row['job_id'],)).fetchone()
            if row['status'] != 'pending' or job is None or job['status'] != 'waiting_approval' or job['cancel_requested']:
                raise ValueError('approval expired or job not waiting')
            db.execute("UPDATE decisions SET status='answered',decision=?,updated=? WHERE id=?", (decision, now(), aid))
            self._settle_waiting(db, row['job_id'], 'approval_received')
            return dict(db.execute('SELECT * FROM decisions WHERE id=?', (aid,)).fetchone())
