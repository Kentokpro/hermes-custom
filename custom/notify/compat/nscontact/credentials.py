"""Read-only Codex credentials, independent of Hermes' agent and credential mutators.

The caller supplies the allowed source and route.  This module neither searches
other user homes nor refreshes, rotates, writes or prints credentials.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
import stat
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

CODEX_BASE_URL = "https://chatgpt.com/backend-api/codex"


class CredentialError(ValueError):
    """A non-secret, stable reason code; raw file contents are never included."""


def _jwt_claims(token: str) -> dict:
    try:
        parts = token.split(".")
        if len(parts) != 3:
            raise ValueError
        middle = parts[1] + "=" * (-len(parts[1]) % 4)
        value = json.loads(base64.urlsafe_b64decode(middle))
        if not isinstance(value, dict):
            raise ValueError
        return value
    except (ValueError, TypeError, UnicodeError):
        raise CredentialError("codex_access_token_not_jwt") from None


def validate_base_url(value: str, allowed_base_urls: tuple[str, ...]) -> str:
    """No redirects or implicit movement of a token to a different authority."""
    if not isinstance(value, str):
        raise CredentialError("codex_route_invalid")
    base = value.rstrip("/")
    parsed = urlsplit(base)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment
            or base not in {item.rstrip('/') for item in allowed_base_urls}):
        raise CredentialError("codex_route_not_allowed")
    try:
        parsed.port
    except ValueError:
        raise CredentialError("codex_route_invalid") from None
    return base


@dataclass(frozen=True)
class CodexCredentials:
    access_token: str = field(repr=False)
    base_url: str = CODEX_BASE_URL
    account_id: str | None = field(default=None, repr=False)
    residency: str | None = field(default=None, repr=False)
    expires_at: float | None = None
    source: str = "explicit"

    @property
    def route_key(self) -> str:
        # Stable through a refresh of the same account; the account identifier is
        # not exported. For a route without account identity, bind to this token.
        identity = self.account_id or hashlib.sha256(self.access_token.encode()).hexdigest()
        return hashlib.sha256((self.base_url + "\0" + identity).encode()).hexdigest()

    def headers(self) -> dict[str, str]:
        result = {
            "Authorization": "Bearer " + self.access_token,
            "User-Agent": "HermesExtContact/1.0",
            "originator": "hermes_ext-contact",
            "Accept": "text/event-stream",
            "Accept-Encoding": "identity",
            "Content-Type": "application/json",
        }
        if self.account_id:
            result["ChatGPT-Account-ID"] = self.account_id
        if self.residency:
            result["x-openai-internal-codex-residency"] = self.residency
        return result

    def validate(self, *, now: float, allowed_base_urls: tuple[str, ...]) -> None:
        validate_base_url(self.base_url, allowed_base_urls)
        if not isinstance(self.access_token, str) or not self.access_token.strip():
            raise CredentialError("codex_access_token_missing")
        for value in (self.access_token, self.account_id, self.residency):
            if value and any(c in value for c in ("\r", "\n", "\x00")):
                raise CredentialError("codex_credential_invalid_header")
        if self.expires_at is not None:
            if not math.isfinite(self.expires_at) or now >= self.expires_at:
                raise CredentialError("codex_access_token_expired")


@dataclass(frozen=True)
class HermesAuthFile:
    """An explicitly authorized auth.json; unique credential or exact configured ID.

    A nonempty pool is authoritative. We do not silently bypass exhausted/dead
    rows with a singleton or select another account when an ID was configured.
    Multiple eligible rows require explicit selection instead of implementing
    Hermes' mutating account rotation in the contact worker.
    """

    path: Path = Path("/opt/hermes-profile/auth.json")
    credential_id: str | None = field(default=None, repr=False)
    allowed_base_urls: tuple[str, ...] = (CODEX_BASE_URL,)

    def load(self, *, now: float | None = None) -> CodexCredentials:
        now = time.time() if now is None else now
        try:
            metadata = self.path.stat()
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 8 * 1024 * 1024:
                raise CredentialError("auth_store_invalid_file")
            if metadata.st_mode & 0o022:
                raise CredentialError("auth_store_writable_by_other_users")
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except CredentialError:
            raise
        except (OSError, UnicodeError, ValueError):
            raise CredentialError("auth_store_unreadable") from None
        if not isinstance(data, dict):
            raise CredentialError("auth_store_invalid_structure")
        pool = data.get("credential_pool", {})
        if not isinstance(pool, dict):
            raise CredentialError("auth_pool_invalid_structure")
        rows = pool.get("openai-codex", [])
        if not isinstance(rows, list):
            raise CredentialError("auth_pool_invalid_structure")
        suppressed = data.get("suppressed_sources", {})
        suppressed = suppressed.get("openai-codex", []) if isinstance(suppressed, dict) else []
        if rows:
            candidates = []
            for row in rows:
                if not isinstance(row, dict):
                    raise CredentialError("auth_pool_invalid_structure")
                if self.credential_id is not None and row.get("id") != self.credential_id:
                    continue
                if row.get("source") in suppressed:
                    continue
                if row.get("last_status") not in (None, "", "ok") or row.get("disabled") is True:
                    continue
                if row.get("auth_type") != "oauth":
                    continue
                if isinstance(row.get("access_token"), str) and row["access_token"].strip():
                    candidates.append(row)
            if len(candidates) != 1:
                raise CredentialError("codex_credential_unavailable" if not candidates else "codex_credential_ambiguous")
            row = candidates[0]
            token = row["access_token"].strip()
            base = row.get("base_url") or CODEX_BASE_URL
            source = "hermes_auth_pool_readonly"
        else:
            if self.credential_id is not None:
                raise CredentialError("codex_credential_unavailable")
            providers = data.get("providers", {})
            state = providers.get("openai-codex", {}) if isinstance(providers, dict) else {}
            tokens = state.get("tokens", {}) if isinstance(state, dict) else {}
            token = tokens.get("access_token") if isinstance(tokens, dict) else None
            if not isinstance(token, str) or not token.strip():
                raise CredentialError("codex_credential_unavailable")
            token = token.strip()
            base = state.get("base_url") or CODEX_BASE_URL
            source = "hermes_auth_singleton_readonly"
        base = validate_base_url(base, self.allowed_base_urls)
        claims = _jwt_claims(token)
        expiry = claims.get("exp")
        if isinstance(expiry, bool) or not isinstance(expiry, (int, float)) or not math.isfinite(expiry):
            raise CredentialError("codex_access_token_expiry_missing")
        auth = claims.get("https://api.openai.com/auth", {})
        if not isinstance(auth, dict):
            raise CredentialError("codex_access_token_account_invalid")
        account = auth.get("chatgpt_account_id")
        residency = auth.get("chatgpt_data_residency") or auth.get("chatgpt_compute_residency")
        if account is not None and not isinstance(account, str):
            raise CredentialError("codex_access_token_account_invalid")
        if residency is not None and not isinstance(residency, str):
            raise CredentialError("codex_access_token_account_invalid")
        result = CodexCredentials(token, base, account, residency, float(expiry), source)
        result.validate(now=now, allowed_base_urls=self.allowed_base_urls)
        return result
