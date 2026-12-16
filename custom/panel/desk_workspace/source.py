"""Read-only adapter to the observed existing HermesExt authentication schema.

Every decision uses a fresh SQLite connection. This module never selects password
hashes, modifies the source database, or maintains a positive authentication cache.
Future MFA must extend this adapter only after the source's full-auth contract is
verified. The approved source-code digest is checked with every read: a changed
gateway cannot silently reuse the current interpretation of a source session.
"""

from __future__ import annotations

import hashlib
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass

from .config import ConfigurationError, Settings


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class Denied(Exception):
    """A credential, account, binding, or network identity is not authorized."""


class Unavailable(Exception):
    """An authentication dependency could not be checked; fail closed."""


class NoSession(Denied):
    """No current source session; the normal source login can be offered."""


@dataclass(frozen=True)
class Identity:
    account_id: int
    username: str
    actor_id: str
    source_hash: str
    source_expires: int
    source_origin: str
    role: str = "manager"


class SourceAuth:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.accounts = {a.account_id: a for a in settings.accounts}

    def verify_contract(self) -> None:
        try:
            with self.settings.auth_code_path.open("rb") as handle:
                content = handle.read(1024 * 1024 + 1)
        except OSError as exc:
            raise Unavailable("Source authorization contract unavailable") from exc
        if len(content) > 1024 * 1024 or hashlib.sha256(content).hexdigest() != self.settings.auth_code_sha256:
            raise Unavailable("Source authorization contract changed")

    @contextmanager
    def connection(self):
        connection = None
        try:
            self.verify_contract()
            # Do not use immutable=1: source revocation and WAL updates must be visible.
            uri = self.settings.auth_db.as_uri() + "?mode=ro&cache=private"
            connection = sqlite3.connect(uri, uri=True, timeout=0.2)
            connection.execute("PRAGMA query_only=ON")
            connection.execute("PRAGMA busy_timeout=200")
            yield connection
        except sqlite3.Error as exc:
            raise Unavailable("Source authorization unavailable") from exc
        finally:
            if connection is not None:
                connection.close()

    def validate_mappings(self) -> None:
        """Startup preflight: verify identifiers, without reading passwords/sessions."""
        with self.connection() as connection:
            connection.execute("SELECT token_hash, user_id, expires FROM sessions LIMIT 0")
            connection.execute("SELECT ip, banned_at FROM ip_attempts LIMIT 0")
            for account in self.accounts.values():
                row = connection.execute(
                    "SELECT id, username FROM users WHERE id=?", (account.account_id,)
                ).fetchone()
                if row != (account.account_id, account.username):
                    raise ConfigurationError("Approved account mapping does not match source users")

    @staticmethod
    def _check_ip(connection, ip: str) -> None:
        row = connection.execute(
            "SELECT banned_at FROM ip_attempts WHERE ip=?", (ip,)
        ).fetchone()
        # Match the existing gateway exactly: zero is also a ban; NULL alone is not.
        if row is not None and row[0] is not None:
            raise Denied("Access denied")

    def check_ip(self, ip: str) -> None:
        with self.connection() as connection:
            self._check_ip(connection, ip)

    def identity(self, source_hash: str, ip: str, now: int, origin: str) -> Identity:
        with self.connection() as connection:
            connection.execute("BEGIN")
            self._check_ip(connection, ip)
            row = connection.execute(
                "SELECT u.id, u.username, s.expires "
                "FROM sessions s JOIN users u ON u.id=s.user_id "
                "WHERE s.token_hash=? AND s.expires>?",
                (source_hash, now),
            ).fetchone()
        if row is None:
            raise NoSession("Access denied")
        account = self.accounts.get(row[0])
        if account is None or account.username != row[1] or type(row[2]) is not int:
            raise Denied("Access denied")
        return Identity(row[0], row[1], account.actor_id, source_hash, row[2], origin)
