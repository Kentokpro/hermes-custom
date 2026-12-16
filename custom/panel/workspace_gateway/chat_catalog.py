"""Workspace conversation metadata on the existing transport store. History stays in Hermes."""
import base64
import hashlib
import json
import re
import uuid
import sqlite3
from datetime import datetime, timezone

from .contracts import Actor
from .errors import GatewayError
from .schema import canonical, integer, text


DEFAULT_TITLE = "Новый чат"
PAGE_SIZE = 50


def chat_title(value):
    try:
        cleaned = text(value, max_bytes=640).strip()
    except GatewayError:
        raise GatewayError("invalid_chat_title") from None
    if not 1 <= len(cleaned) <= 100 or any(ord(c) < 32 or ord(c) == 127 for c in cleaned):
        raise GatewayError("invalid_chat_title")
    return cleaned


def _cursor(seq, before):
    return base64.urlsafe_b64encode(f"{seq}:{before}".encode()).decode().rstrip("=")


def _decode(value):
    try:
        if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", value):
            raise ValueError()
        stamp, before = base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True).decode().split(":")
        return integer(int(stamp)), integer(int(before))
    except (ValueError, UnicodeError, GatewayError):
        raise GatewayError("invalid_cursor") from None


class ChatCatalog:
    def initialize_chat_catalog(self):
        with self.tx() as db:
            if db.execute("SELECT value FROM meta WHERE key='schema'").fetchone()[0] != "2":
                raise GatewayError("unsupported_state_schema", 503)
            installed = db.execute("SELECT value FROM meta WHERE key='workspace_chat_catalog'").fetchone()
            expected = ("seq", "conversation_id", "account_id", "actor_id", "kind", "created",
                        "client_id", "digest", "detail", "state")
            if installed:
                columns = tuple(row[1] for row in db.execute("PRAGMA table_info(chat_actions)"))
                if installed[0] != "1" or columns != expected:
                    raise GatewayError("chat_schema_incompatible", 503)
                # R28 may have accepted traffic while a release was rolled back.
                db.execute("""INSERT INTO chat_actions(conversation_id,account_id,actor_id,kind,created)
                    SELECT c.id,c.account_id,c.actor_id,'legacy',COALESCE(MAX(r.updated),c.created)
                    FROM conversations c LEFT JOIN requests r ON r.conversation_id=c.id
                    WHERE c.scope='general' GROUP BY c.id
                    HAVING COALESCE(MAX(r.updated),c.created)>COALESCE((SELECT MAX(a.created) FROM chat_actions a
                               WHERE a.conversation_id=c.id AND a.state='done'),-1) ORDER BY 5,c.id""")
                return
            db.execute("""CREATE TABLE chat_actions(
                seq INTEGER PRIMARY KEY, conversation_id TEXT NOT NULL REFERENCES conversations(id),
                account_id INTEGER NOT NULL, actor_id TEXT NOT NULL, kind TEXT NOT NULL, created REAL NOT NULL,
                client_id TEXT, digest TEXT, detail TEXT, state TEXT NOT NULL DEFAULT 'done',
                UNIQUE(account_id,actor_id,client_id))""")
            db.execute("CREATE INDEX chat_activity ON chat_actions(conversation_id,seq)")
            db.execute("""INSERT INTO chat_actions(conversation_id,account_id,actor_id,kind,created)
                       SELECT c.id,c.account_id,c.actor_id,'legacy',COALESCE(MAX(r.updated),c.created)
                       FROM conversations c LEFT JOIN requests r ON r.conversation_id=c.id
                       WHERE c.scope='general' GROUP BY c.id ORDER BY 5,c.id""")
            db.execute("INSERT INTO meta VALUES('workspace_chat_catalog','1')")

    def _chat_action(self, db, actor, cid, kind, *, detail=None, client=None, digest=None, state="done"):
        return db.execute("""INSERT INTO chat_actions(conversation_id,account_id,actor_id,kind,created,
                    client_id,digest,detail,state) VALUES(?,?,?,?,?,?,?,?,?)""",
                    (cid, actor.account_id, actor.actor_id, kind, self.clock(), client, digest,
                     None if detail is None else canonical(detail), state)).lastrowid

    def _conversation(self, db, actor, conversation_id):
        row = db.execute("SELECT * FROM conversations WHERE id=? AND (scope='general' OR scope='chat:'||id)",
                         (conversation_id,)).fetchone()
        if row is None:
            raise GatewayError("not_found", 404)
        return row

    def _make_conversation(self, db, actor, *, client=None, default=False):
        cid = str(uuid.uuid4())
        db.execute("""INSERT INTO conversations(id,account_id,actor_id,scope,native_session_id,created)
                      VALUES(?,?,?,?,?,?)""", (cid, actor.account_id, actor.actor_id, "general" if default else "chat:"+cid,
                                              "workspace_web:"+cid, self.clock()))
        self._chat_action(db, actor, cid, "create", client=client)
        return cid

    def conversation(self, actor, conversation_id=None):
        with self.tx() as db:
            if conversation_id is None:
                # The shared legacy conversation is the compatibility default for R28 clients.
                row = db.execute("""SELECT id FROM conversations WHERE scope='general' OR scope='chat:'||id
                                    ORDER BY (scope='general') DESC, created,id LIMIT 1""").fetchone()
                conversation_id = row[0] if row else self._make_conversation(db, actor, default=True)
            return dict(self._conversation(db, actor, conversation_id))

    def _chat_row(self, db, cid, native_title, *, seq=None):
        activity = db.execute("""SELECT created FROM chat_actions WHERE conversation_id=? AND state='done'
                               AND seq<=COALESCE(?,seq) ORDER BY seq DESC LIMIT 1""", (cid, seq)).fetchone()
        version = db.execute("""SELECT COUNT(*) FROM chat_actions WHERE conversation_id=?
                              AND kind='rename' AND state='done'""", (cid,)).fetchone()[0]
        return {"conversation_id": cid, "title": native_title or DEFAULT_TITLE, "title_version": version,
                "last_activity_at": datetime.fromtimestamp(activity[0], timezone.utc).isoformat()}

    def create_conversation(self, actor, client):
        with self.tx() as db:
            prev = db.execute("SELECT * FROM chat_actions WHERE account_id=? AND actor_id=? AND client_id=?",
                              (actor.account_id, actor.actor_id, client)).fetchone()
            if prev and prev["kind"] != "create":
                raise GatewayError("idempotency_conflict", 409)
            return prev["conversation_id"] if prev else self._make_conversation(db, actor, client=client)

    @staticmethod
    def _visible_titles(db, actor, pairs, names):
        titles = names(actor, pairs)
        # A committed native rename proves a native row existed even before the
        # first text turn. An absent row may never downgrade that chat to a draft.
        missing = [cid for cid, title in titles.items() if title is None]
        if missing:
            marks = ",".join("?" for _ in missing)
            confirmed = db.execute(
                f"SELECT DISTINCT conversation_id FROM chat_actions WHERE conversation_id IN ({marks}) "
                "AND kind='rename' AND state='done'", missing)
            for row in confirmed:
                titles.pop(row[0], None)
        return titles

    def describe_chat(self, actor, cid, names):
        with self.db() as db:
            db.execute("BEGIN")
            row = self._conversation(db, actor, cid)
            titles = self._visible_titles(db, actor, [(cid, row["native_session_id"])], names)
            if cid not in titles:
                raise GatewayError("not_found", 404)
            return self._chat_row(db, cid, titles[cid])

    def list_chats(self, actor, cursor, names):
        with self.db() as db:
            db.execute("BEGIN")
            if cursor is None:
                cutoff = db.execute("SELECT COALESCE(MAX(seq),0) FROM chat_actions").fetchone()[0]
                before = cutoff + 1
            else:
                cutoff, before = _decode(cursor)
            result = []
            while True:
                rows = db.execute("""SELECT c.id,c.native_session_id,MAX(a.seq) AS pos FROM chat_actions a
                               JOIN conversations c ON c.id=a.conversation_id WHERE a.seq<=? AND a.state='done'
                               AND (c.scope='general' OR c.scope='chat:'||c.id)
                               AND NOT EXISTS (SELECT 1 FROM chat_actions h WHERE h.conversation_id=c.id
                                               AND h.kind='hide' AND h.state='done')
                               GROUP BY c.id HAVING MAX(a.seq) < ? ORDER BY pos DESC LIMIT ?""",
                                  (cutoff, before, PAGE_SIZE + 1)).fetchall()
                if not rows:
                    break
                titles = self._visible_titles(db, actor, [(r["id"], r["native_session_id"]) for r in rows], names)
                for row in rows:
                    if row["id"] in titles:
                        if len(result) == PAGE_SIZE:
                            return {"conversations":result, "next_cursor":_cursor(cutoff, before)}
                        result.append(self._chat_row(db, row["id"], titles[row["id"]], seq=cutoff))
                    before = row["pos"]
                if len(rows) < PAGE_SIZE + 1:
                    break
            return {"conversations": result, "next_cursor": None}

    def hide_conversation(self, actor, cid, client):
        """Hide a shared chat from the Workspace catalog; preserve native history and all receipts."""
        digest = hashlib.sha256(canonical([cid, "hide_from_workspace_list"]).encode()).hexdigest()
        self.conversation(actor, cid)
        with self.tx() as db:
            old = db.execute("SELECT * FROM chat_actions WHERE account_id=? AND actor_id=? AND client_id=?",
                             (actor.account_id, actor.actor_id, client)).fetchone()
            if old:
                if old["kind"] != "hide" or old["digest"] != digest:
                    raise GatewayError("idempotency_conflict", 409)
                return {"conversation_id": cid, "hidden": old["state"] == "done"}
            if db.execute("SELECT 1 FROM chat_actions WHERE conversation_id=? AND kind='hide' AND state='done'",
                          (cid,)).fetchone():
                return {"conversation_id": cid, "hidden": True}
            self._chat_action(db, actor, cid, "hide", client=client, digest=digest)
        return {"conversation_id": cid, "hidden": True}

    def _settle_rename(self, intent, row, write_title):
        if intent["state"] != "pending":
            return None if intent["state"] == "done" else "chat_title_conflict"
        author = Actor(intent["account_id"], intent["actor_id"])
        detail = json.loads(intent["detail"])
        code = None
        try:
            write_title(author, row["id"], row["native_session_id"], detail["old"], detail["title"])
        except GatewayError as error:
            if error.code not in ("invalid_chat_title", "chat_title_conflict", "chat_version_conflict", "not_found"):
                raise
            code = error.code
        with self.tx() as db:
            # A pending action does not participate in the ordering until it commits. Give
            # that commit a new high-water sequence to preserve already issued page cursors.
            db.execute("""UPDATE chat_actions SET state=?, seq=(SELECT MAX(seq)+1 FROM chat_actions),
                          created=? WHERE seq=? AND state='pending'""",
                       ("conflict" if code else "done", self.clock(), intent["seq"]))
        return code

    def rename_conversation(self, actor, cid, client, title, version, names, write_title, *, expected_title=None):
        # The service has one Gateway process (exclusive Engine process lock). Striped locks bound
        # memory. The durable per-conversation pending intent survives a process or RPC failure.
        with self._rename_locks[uuid.UUID(cid).int % len(self._rename_locks)]:
            return self._rename_conversation(actor, cid, client, title, version, names, write_title, expected_title)

    def _rename_conversation(self, actor, cid, client, title, version, names, write_title, expected_title):
        operation = [cid, title, version]
        if expected_title is not None:
            operation.append(expected_title)
        digest = hashlib.sha256(canonical(operation).encode()).hexdigest()
        row = self.conversation(actor, cid)
        with self.db() as db:
            old = db.execute("SELECT * FROM chat_actions WHERE account_id=? AND actor_id=? AND client_id=?",
                             (actor.account_id, actor.actor_id, client)).fetchone()
            pending = db.execute("SELECT * FROM chat_actions WHERE conversation_id=? AND state='pending'",
                                 (cid,)).fetchone()
        if old and (old["kind"] != "rename" or old["digest"] != digest):
            raise GatewayError("idempotency_conflict", 409)
        # Reconcile a lost acknowledgement before applying a newer edit, independently of
        # whether the original browser returns. No Worker RPC runs in a SQLite write transaction.
        if pending:
            code = self._settle_rename(pending, row, write_title)
            if code and old and pending["seq"] == old["seq"]:
                raise GatewayError(code, {"not_found": 404, "invalid_chat_title": 400}.get(code, 409))
        if old:
            if old["state"] == "conflict":
                raise GatewayError("chat_title_conflict", 409)
            return self.describe_chat(actor, cid, names)
        with self.db() as db:
            titles = self._visible_titles(db, actor, [(cid, row["native_session_id"])], names)
        if cid not in titles:
            raise GatewayError("not_found", 404)
        with self.tx() as db:
            current = self._chat_row(db, cid, titles[cid])
            if (current["title_version"] != version
                    or expected_title is not None and current["title"] != expected_title):
                raise GatewayError("chat_version_conflict", 409)
            if db.execute("SELECT 1 FROM chat_actions WHERE conversation_id=? AND state='pending'", (cid,)).fetchone():
                raise GatewayError("chat_version_conflict", 409)
            try:
                seq = self._chat_action(db, actor, cid, "rename", detail={"old":titles[cid], "title":title},
                                        client=client, digest=digest, state="pending")
            except sqlite3.IntegrityError:
                raise GatewayError("idempotency_conflict", 409) from None
            intent = db.execute("SELECT * FROM chat_actions WHERE seq=?", (seq,)).fetchone()
        code = self._settle_rename(intent, row, write_title)
        if code:
            raise GatewayError(code, {"not_found": 404, "invalid_chat_title": 400}.get(code, 409))
        return self.describe_chat(actor, cid, names)
