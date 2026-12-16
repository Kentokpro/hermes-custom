"""Strict operator-owned configuration; no authentication identity from requests."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


class ConfigurationError(ValueError):
    """An incomplete or ambiguous configuration must not start a service."""


def canonical_origin(value: object) -> str:
    if not isinstance(value, str) or not value.isascii():
        raise ConfigurationError("Origins must be ASCII HTTPS origins")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as exc:
        raise ConfigurationError("Invalid origin port") from exc
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
        or "?" in value
        or "#" in value
        or value != value.lower()
        or any(c.isspace() for c in value)
        or "\\" in value
        or value.endswith(":")
        or port == 0
        or port == 443
        or parsed.hostname.endswith(".")
        or len(parsed.hostname) > 253
        or re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*", parsed.hostname) is None
        or value != f"https://{parsed.hostname}" + (f":{port}" if port is not None else "")
    ):
        raise ConfigurationError("Origins must be exact HTTPS origins without a path")
    return value


@dataclass(frozen=True)
class Account:
    account_id: int
    username: str
    actor_id: str

    def __post_init__(self) -> None:
        if type(self.account_id) is not int or self.account_id < 1:
            raise ConfigurationError("account_id must be a positive integer")
        for field in (self.username, self.actor_id):
            if (
                not isinstance(field, str)
                or not 1 <= len(field) <= 128
                or not field.isprintable()
                or field != field.strip()
            ):
                raise ConfigurationError("Account identifiers must be nonempty exact strings")


@dataclass(frozen=True)
class Settings:
    source_origin: str
    source_origins: tuple[str, ...]
    desk_origin: str
    auth_db: Path
    state_db: Path
    accounts: tuple[Account, ...]
    auth_code_path: Path
    auth_code_sha256: str
    environment: str = "production"
    schema_version: int = 1
    # Constructor only. JSON cannot enable a direct TCP/ASGI transport.
    test_mode: bool = False

    def __post_init__(self) -> None:
        if type(self.schema_version) is not int or self.schema_version != 1:
            raise ConfigurationError("Unsupported configuration schema")
        if self.environment not in {"production", "testing"}:
            raise ConfigurationError("Unknown environment")
        if type(self.test_mode) is not bool:
            raise ConfigurationError("Invalid transport mode")
        if self.test_mode and self.environment != "testing":
            raise ConfigurationError("Direct ASGI transport is only available to isolated tests")
        canonical_origin(self.source_origin)
        canonical_origin(self.desk_origin)
        sources = tuple(canonical_origin(origin) for origin in self.source_origins)
        if (
            not sources
            or len(sources) > 4
            or len(sources) != len(set(sources))
            or self.source_origin not in sources
            or self.desk_origin in sources
        ):
            raise ConfigurationError("Source origins must be explicit, distinct, and include default")
        hostnames = [urlsplit(origin).hostname for origin in (*sources, self.desk_origin)]
        if len(set(hostnames)) != len(hostnames):
            raise ConfigurationError("Host-only cookies require distinct source and desk hostnames")
        object.__setattr__(self, "source_origins", sources)
        if not isinstance(self.auth_db, Path):
            object.__setattr__(self, "auth_db", Path(self.auth_db))
        if not isinstance(self.state_db, Path):
            object.__setattr__(self, "state_db", Path(self.state_db))
        if not isinstance(self.auth_code_path, Path):
            object.__setattr__(self, "auth_code_path", Path(self.auth_code_path))
        if not self.auth_db.is_absolute() or not self.state_db.is_absolute():
            raise ConfigurationError("Database paths must be absolute")
        if not self.auth_code_path.is_absolute() or (
            not isinstance(self.auth_code_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", self.auth_code_sha256) is None
        ):
            raise ConfigurationError("Approved auth source path and SHA-256 are required")
        if self.auth_db.resolve() == self.state_db.resolve():
            raise ConfigurationError("Source authentication and workspace state must be separate")
        accounts = tuple(self.accounts)
        if not accounts or any(not isinstance(a, Account) for a in accounts):
            raise ConfigurationError("At least one approved account mapping is required")
        for name in ("account_id", "username", "actor_id"):
            if len({getattr(a, name) for a in accounts}) != len(accounts):
                raise ConfigurationError("Each account and actor mapping must be unique")
        object.__setattr__(self, "accounts", accounts)

    @classmethod
    def from_json(cls, path: str | Path) -> Settings:
        try:
            content = Path(path).read_text(encoding="utf-8")
            if len(content) > 65536:
                raise ConfigurationError("Configuration is too large")

            def no_duplicates(pairs):
                result = {}
                for key, value in pairs:
                    if key in result:
                        raise ConfigurationError("Duplicate configuration key")
                    result[key] = value
                return result

            raw = json.loads(content, object_pairs_hook=no_duplicates)
            required = {
                "schema_version", "environment", "source_origin", "source_origins",
                "desk_origin", "auth_db", "state_db", "accounts",
                "auth_code_path", "auth_code_sha256",
            }
            if not isinstance(raw, dict) or set(raw) != required:
                raise ConfigurationError("Missing or unknown configuration fields")
            if not isinstance(raw["accounts"], list) or not isinstance(raw["source_origins"], list):
                raise ConfigurationError("Accounts and origins must be arrays")
            accounts = []
            for entry in raw["accounts"]:
                if not isinstance(entry, dict) or set(entry) != {"account_id", "username", "actor_id"}:
                    raise ConfigurationError("Invalid account mapping fields")
                accounts.append(Account(**entry))
            return cls(**{**raw, "accounts": tuple(accounts), "source_origins": tuple(raw["source_origins"])})
        except (OSError, UnicodeError, json.JSONDecodeError, TypeError) as exc:
            raise ConfigurationError("Cannot read valid workspace configuration") from exc

    @property
    def origins_by_host(self) -> dict[str, str]:
        return {urlsplit(value).netloc: value for value in (*self.source_origins, self.desk_origin)}
