"""Private durable SSO transport state, separate from canonical HermesExt data."""

from __future__ import annotations

import os
import secrets
import sqlite3
import stat
from contextlib import contextmanager

from .config import ConfigurationError, Settings
from .source import Denied, Identity, SourceAuth, Unavailable, digest

FLOW_SECONDS = 600
TICKET_SECONDS = 60
SESSION_SECONDS = 12 * 3600


def csrf_for(session_token: str) -> str:
    # Stable per session for parallel tabs; only its second hash is stored.
    return digest("desk-workspace-csrf-v1:" + session_token)


class State:
    def __init__(self, settings: Settings):
        self.settings = settings
        path = settings.state_db
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.is_symlink():
            raise ConfigurationError("State database cannot be a symbolic link")
        if path.exists():
            if os.path.samefile(path, settings.auth_db):
                raise ConfigurationError("Workspace state cannot alias the source database")
            info = path.stat()
            if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
                raise ConfigurationError("State database must be a private regular file")
        else:
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(descriptor)
        with self.connection() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version not in {0, 2}:
                raise ConfigurationError("Unsupported state schema version")
            if version == 0:
                existing = connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
                if existing:
                    raise ConfigurationError("Refusing an unversioned nonempty state database")
            connection.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS flows (
                    flow_id TEXT PRIMARY KEY,
                    browser_hash TEXT NOT NULL,
                    origin TEXT NOT NULL,
                    expires INTEGER NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('pending','issued','consumed','revoked')),
                    source_hash TEXT,
                    source_id INTEGER,
                    resume_hash TEXT UNIQUE,
                    ip_hash TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS flow_source ON flows(source_hash);
                CREATE INDEX IF NOT EXISTS flow_browser ON flows(browser_hash);
                CREATE INDEX IF NOT EXISTS flow_ip ON flows(ip_hash, expires);
                CREATE TABLE IF NOT EXISTS tickets (
                    ticket_hash TEXT PRIMARY KEY,
                    flow_id TEXT NOT NULL REFERENCES flows(flow_id) ON DELETE CASCADE,
                    source_hash TEXT NOT NULL,
                    source_id INTEGER NOT NULL,
                    recipient TEXT NOT NULL,
                    expires INTEGER NOT NULL,
                    consumed INTEGER
                );
                CREATE INDEX IF NOT EXISTS ticket_flow ON tickets(flow_id);
                CREATE TABLE IF NOT EXISTS desk_sessions (
                    token_hash TEXT PRIMARY KEY,
                    source_hash TEXT NOT NULL,
                    source_id INTEGER NOT NULL,
                    origin TEXT NOT NULL,
                    expires INTEGER NOT NULL,
                    csrf_hash TEXT NOT NULL,
                    browser_hash TEXT NOT NULL,
                    flow_serial INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS desk_source ON desk_sessions(source_hash);
                CREATE INDEX IF NOT EXISTS desk_browser ON desk_sessions(browser_hash, flow_serial);
                PRAGMA user_version=2;
                COMMIT;
            """)

    @contextmanager
    def connection(self):
        connection = None
        try:
            connection = sqlite3.connect(
                self.settings.state_db.as_uri() + "?mode=rw", uri=True, timeout=0.2
            )
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("PRAGMA busy_timeout=200")
            yield connection
        except sqlite3.Error as exc:
            raise Unavailable("Workspace authorization unavailable") from exc
        finally:
            if connection is not None:
                connection.close()

    @contextmanager
    def transaction(self):
        with self.connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.rollback()
                raise
            else:
                connection.commit()

    @staticmethod
    def _cleanup(connection, now: int) -> None:
        connection.execute("DELETE FROM flows WHERE expires<=?", (now,))
        connection.execute("DELETE FROM tickets WHERE expires<=?", (now,))
        connection.execute("DELETE FROM desk_sessions WHERE expires<=?", (now,))

    def new_flow(self, origin: str, ip: str, now: int, browser_token: str = "") -> tuple[str, str]:
        flow_id = secrets.token_urlsafe(24)
        with self.transaction() as connection:
            self._cleanup(connection, now)
            binding = connection.execute(
                "SELECT 1 FROM flows WHERE browser_hash=? AND status!='revoked' AND expires>? LIMIT 1",
                (digest(browser_token), now),
            ).fetchone()
            if not browser_token or binding is None:
                browser_token = secrets.token_urlsafe(32)
            count = connection.execute(
                "SELECT count(*) FROM flows WHERE ip_hash=?", (digest(ip),)
            ).fetchone()[0]
            if count >= 64:
                raise Denied("Access denied")
            connection.execute(
                "INSERT INTO flows(flow_id,browser_hash,origin,expires,status,ip_hash) "
                "VALUES(?,?,?,?, 'pending',?)",
                (flow_id, digest(browser_token), origin, now + FLOW_SECONDS, digest(ip)),
            )
        return flow_id, browser_token

    @staticmethod
    def _flow(connection, flow_id: str, origin: str, now: int):
        row = connection.execute("SELECT *,rowid AS serial FROM flows WHERE flow_id=?", (flow_id,)).fetchone()
        if row is None or row["origin"] != origin or row["expires"] <= now:
            raise Denied("Access denied")
        if row["status"] not in {"pending", "issued"}:
            raise Denied("Access denied")
        return row

    def set_resume(self, flow_id: str, origin: str, now: int) -> str:
        resume_token = secrets.token_urlsafe(32)
        with self.transaction() as connection:
            row = self._flow(connection, flow_id, origin, now)
            if row["status"] != "pending" or row["source_hash"] is not None:
                raise Denied("Access denied")
            connection.execute(
                "UPDATE flows SET resume_hash=? WHERE flow_id=?",
                (digest(resume_token), flow_id),
            )
        return resume_token

    def resume_flow(self, resume_token: str, origin: str, now: int) -> str:
        with self.connection() as connection:
            row = connection.execute(
                "SELECT flow_id FROM flows WHERE resume_hash=?", (digest(resume_token),)
            ).fetchone()
            if row is None:
                raise Denied("Access denied")
            flow = self._flow(connection, row["flow_id"], origin, now)
            if flow["status"] != "pending":
                raise Denied("Access denied")
            return row["flow_id"]

    def issue(self, flow_id: str, identity: Identity, now: int) -> str:
        ticket = secrets.token_urlsafe(40)
        with self.transaction() as connection:
            row = self._flow(connection, flow_id, identity.source_origin, now)
            if row["source_hash"] is not None and (
                row["source_hash"] != identity.source_hash or row["source_id"] != identity.account_id
            ):
                raise Denied("Access denied")
            # A source-page refresh supersedes a ticket; raw tickets are never recovered.
            connection.execute("DELETE FROM tickets WHERE flow_id=?", (flow_id,))
            connection.execute(
                "UPDATE flows SET status='issued',source_hash=?,source_id=?,resume_hash=NULL "
                "WHERE flow_id=?",
                (identity.source_hash, identity.account_id, flow_id),
            )
            connection.execute(
                "INSERT INTO tickets(ticket_hash,flow_id,source_hash,source_id,recipient,expires) "
                "VALUES(?,?,?,?,?,?)",
                (
                    digest(ticket), flow_id, identity.source_hash, identity.account_id,
                    self.settings.desk_origin,
                    min(now + TICKET_SECONDS, row["expires"], identity.source_expires),
                ),
            )
        return ticket

    def consume(
        self, ticket: str, browser_token: str, origin: str,
        ip: str, now: int, source: SourceAuth,
    ) -> tuple[str, int, Identity]:
        token = secrets.token_urlsafe(40)
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM tickets WHERE ticket_hash=?", (digest(ticket),)
            ).fetchone()
            if (
                row is None or row["consumed"] is not None or row["expires"] <= now
                or row["recipient"] != self.settings.desk_origin
            ):
                raise Denied("Access denied")
            flow = self._flow(connection, row["flow_id"], origin, now)
            if (
                flow["status"] != "issued"
                or not secrets.compare_digest(flow["browser_hash"], digest(browser_token))
                or flow["source_hash"] != row["source_hash"]
                or flow["source_id"] != row["source_id"]
            ):
                raise Denied("Access denied")
            # Recheck source inside the same local transaction as one-time consumption.
            identity = source.identity(row["source_hash"], ip, now, origin)
            if identity.account_id != row["source_id"]:
                raise Denied("Access denied")
            # A newer explicit login may change the account. A delayed older tab
            # cannot subsequently restore another identity into the shared cookie.
            # Same-source parallel tabs remain valid and independently one-time.
            connection.execute(
                "UPDATE flows SET status='revoked',resume_hash=NULL "
                "WHERE browser_hash=? AND rowid<? AND (source_hash IS NULL OR source_hash!=?)",
                (flow["browser_hash"], flow["serial"], identity.source_hash),
            )
            connection.execute(
                "DELETE FROM desk_sessions WHERE browser_hash=? AND flow_serial<? AND source_hash!=?",
                (flow["browser_hash"], flow["serial"], identity.source_hash),
            )
            expires = min(now + SESSION_SECONDS, identity.source_expires)
            connection.execute(
                "INSERT INTO desk_sessions(token_hash,source_hash,source_id,origin,expires,csrf_hash,browser_hash,flow_serial) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (
                    digest(token), identity.source_hash, identity.account_id, origin,
                    expires, digest(csrf_for(token)),
                    flow["browser_hash"], flow["serial"],
                ),
            )
            connection.execute(
                "UPDATE tickets SET consumed=? WHERE ticket_hash=? AND consumed IS NULL",
                (now, digest(ticket)),
            )
            connection.execute(
                "UPDATE flows SET status='consumed',resume_hash=NULL WHERE flow_id=?", (row["flow_id"],)
            )
        return token, expires, identity

    def session(self, token: str, source: SourceAuth, ip: str, now: int) -> Identity:
        with self.connection() as connection:
            row = connection.execute(
                "SELECT source_hash,source_id,origin,expires FROM desk_sessions WHERE token_hash=?",
                (digest(token),),
            ).fetchone()
        if row is None or row["expires"] <= now or row["origin"] not in self.settings.source_origins:
            raise Denied("Access denied")
        identity = source.identity(row["source_hash"], ip, now, row["origin"])
        if identity.account_id != row["source_id"]:
            raise Denied("Access denied")
        return identity

    def logout(self, token: str, csrf: str, browser_token: str, now: int) -> str:
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT source_hash,origin,csrf_hash,expires FROM desk_sessions WHERE token_hash=?",
                (digest(token),),
            ).fetchone()
            if row is None or row["expires"] <= now:
                raise Denied("Access denied")
            if not secrets.compare_digest(row["csrf_hash"], digest(csrf)):
                raise Denied("Access denied")
            connection.execute("DELETE FROM desk_sessions WHERE source_hash=?", (row["source_hash"],))
            connection.execute("DELETE FROM tickets WHERE source_hash=?", (row["source_hash"],))
            connection.execute(
                "UPDATE flows SET status='revoked',resume_hash=NULL "
                "WHERE source_hash=? OR browser_hash=?",
                (row["source_hash"], digest(browser_token)),
            )
            return row["origin"]
