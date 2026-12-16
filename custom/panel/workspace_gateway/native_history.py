"""Read-only admission checks for the existing, canonical Hermes history.

No database is created here, including an in-memory schema database. The small
column contract is derived from the pinned native SCHEMA_SQL literal. This is
an admission check, not a migration, repair, backup or independent transcript.
"""

from __future__ import annotations

import ast
import errno
import grp
import os
import pwd
import re
import sqlite3
import stat
import struct
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class NativeHistoryRefusal(RuntimeError):
    """Fixed safe code; never includes database contents or a raw SQL error."""


@dataclass(frozen=True)
class HistoryContract:
    schema_version: int
    fts_storage_version: int
    columns: dict[str, dict[str, tuple[str, bool, int]]]
    indexes: frozenset[str]
    triggers: frozenset[str]


def _literal_assignments(source: str, names: set[str]) -> dict[str, Any]:
    found = {}
    try:
        tree = ast.parse(source)
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in names:
                    found[target.id] = ast.literal_eval(node.value)
    except (ValueError, TypeError, SyntaxError) as exc:
        raise NativeHistoryRefusal("native_history_contract_invalid") from exc
    if set(found) != names:
        raise NativeHistoryRefusal("native_history_contract_missing")
    return found


def history_contract(code_root: Path) -> HistoryContract:
    """Parse the audited declarative SQL subset without importing native code.

    Source hashes must already have been checked by native_preflight. Unsupported
    declaration changes fail closed instead of silently constructing a new DB.
    """
    data = _literal_assignments(
        (code_root / "hermes_state_common.py").read_text(encoding="utf-8"),
        {"SCHEMA_VERSION", "FTS_STORAGE_VERSION", "SCHEMA_SQL", "DEFERRED_INDEX_SQL", "_FTS_TRIGGERS"},
    )
    if (type(data["SCHEMA_VERSION"]) is not int or type(data["FTS_STORAGE_VERSION"]) is not int
            or not isinstance(data["SCHEMA_SQL"], str) or not isinstance(data["DEFERRED_INDEX_SQL"], str)):
        raise NativeHistoryRefusal("native_history_contract_invalid")
    sql = re.sub(r"--[^\n]*", "", data["SCHEMA_SQL"])
    columns = {}
    blocks = list(re.finditer(r"CREATE TABLE IF NOT EXISTS ([a-z_][a-z0-9_]*)\s*\((.*?)\n\);", sql, re.S))
    if not blocks or len(blocks) != len(re.findall(r"\bCREATE TABLE\b", sql)):
        raise NativeHistoryRefusal("native_history_contract_invalid")
    for block in blocks:
        name, body = block.groups()
        fields = {}
        for line in body.splitlines():
            line = line.strip().rstrip(",")
            if not line or line.startswith(("PRIMARY KEY", "FOREIGN KEY", "UNIQUE", "CHECK")):
                continue
            match = re.fullmatch(r"([a-z_][a-z0-9_]*)\s+(TEXT|INTEGER|REAL|BLOB|NUMERIC)(.*)", line)
            if match is None:
                raise NativeHistoryRefusal("native_history_contract_invalid")
            field, kind, constraints = match.groups()
            fields[field] = (kind, "NOT NULL" in constraints, int("PRIMARY KEY" in constraints))
        composite = re.search(r"PRIMARY KEY\s*\(([^)]+)\)", body)
        if composite:
            for ordinal, field in enumerate(composite[1].split(","), 1):
                field = field.strip()
                if field not in fields:
                    raise NativeHistoryRefusal("native_history_contract_invalid")
                kind, nullable, _ = fields[field]
                fields[field] = (kind, nullable, ordinal)
        if not fields or name in columns:
            raise NativeHistoryRefusal("native_history_contract_invalid")
        columns[name] = fields
    if not {"sessions", "messages", "schema_version", "state_meta"}.issubset(columns):
        raise NativeHistoryRefusal("native_history_contract_invalid")
    indexes = set(re.findall(
        r"CREATE\s+(?:UNIQUE\s+)?INDEX IF NOT EXISTS ([a-z_][a-z0-9_]*)",
        sql + "\n" + data["DEFERRED_INDEX_SQL"],
    ))
    indexes.add("idx_sessions_title_unique")
    triggers = data["_FTS_TRIGGERS"]
    if not isinstance(triggers, tuple) or not all(isinstance(item, str) for item in triggers):
        raise NativeHistoryRefusal("native_history_contract_invalid")
    return HistoryContract(data["SCHEMA_VERSION"], data["FTS_STORAGE_VERSION"], columns,
                           frozenset(indexes), frozenset((*triggers, "messages_message_uid_insert")))


def _group_trusted(gid: int, owner_uid: int) -> bool:
    try:
        members = {entry.pw_uid for entry in pwd.getpwall() if entry.pw_gid == gid}
        members.update(pwd.getpwnam(name).pw_uid for name in grp.getgrgid(gid).gr_mem)
    except KeyError:
        return False
    return members.issubset({0, owner_uid})


def _check_acl(path: Path, owner_uid: int, group_id: int) -> None:
    """Linux POSIX ACL effective write access, including the ACL mask."""
    try:
        data = os.getxattr(path, "system.posix_acl_access", follow_symlinks=False)
    except OSError as exc:
        if exc.errno in {errno.ENODATA, errno.ENOTSUP, errno.EOPNOTSUPP}:
            return
        raise NativeHistoryRefusal("native_history_acl_unreadable") from exc
    if len(data) < 4 or (len(data) - 4) % 8 or struct.unpack_from("<I", data)[0] != 2:
        raise NativeHistoryRefusal("native_history_acl_invalid")
    entries = [struct.unpack_from("<HHI", data, offset) for offset in range(4, len(data), 8)]
    mask = next((permissions for tag, permissions, _ in entries if tag == 0x10), 7)
    for tag, permissions, identity in entries:
        effective = permissions & mask if tag in {0x02, 0x04, 0x08} else permissions
        if not effective & 2:
            continue
        if (tag == 0x02 and identity not in {0, owner_uid}
                or tag == 0x04 and not _group_trusted(group_id, owner_uid)
                or tag == 0x08 and not _group_trusted(identity, owner_uid)
                or tag == 0x20):
            raise NativeHistoryRefusal("native_history_unsafe_write_access")


def _guard_path(db_path: Path, hermes_home: Path, owner_uid: int) -> os.stat_result:
    if (not hermes_home.is_absolute() or db_path != hermes_home / "state.db"
            or ".." in db_path.parts):
        raise NativeHistoryRefusal("native_history_must_use_primary")
    # lstat every component; resolving first would hide a symlink substitution.
    for path in reversed(db_path.parents):
        metadata = path.lstat()
        if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid not in {0, owner_uid}:
            raise NativeHistoryRefusal("native_history_unsafe_ancestry")
        mode = stat.S_IMODE(metadata.st_mode)
        if mode & 2 or mode & 0o020 and not _group_trusted(metadata.st_gid, owner_uid):
            raise NativeHistoryRefusal("native_history_unsafe_write_access")
        _check_acl(path, owner_uid, metadata.st_gid)
    metadata = db_path.lstat()
    for path, current in [(db_path, metadata)] + [
        (Path(str(db_path) + suffix), Path(str(db_path) + suffix).lstat())
        for suffix in ("-wal", "-shm") if Path(str(db_path) + suffix).exists()
        or Path(str(db_path) + suffix).is_symlink()
    ]:
        if (not stat.S_ISREG(current.st_mode) or current.st_uid != owner_uid
                or current.st_nlink != 1 or stat.S_IMODE(current.st_mode) != 0o600):
            raise NativeHistoryRefusal("native_history_unsafe_file")
        _check_acl(path, owner_uid, current.st_gid)
    if metadata.st_size < 100:
        raise NativeHistoryRefusal("native_history_missing_or_invalid")
    return metadata


def _metadata_check(db: Any, contract: HistoryContract) -> dict[str, Any]:
    if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
        raise NativeHistoryRefusal("native_history_wal_required")
    versions = db.execute("SELECT version FROM schema_version LIMIT 2").fetchall()
    if len(versions) != 1 or versions[0][0] != contract.schema_version:
        raise NativeHistoryRefusal("native_history_migration_required")
    objects = {row[0]: (row[1], row[2] or "") for row in db.execute(
        "SELECT name,type,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
    )}
    for name, expected in contract.columns.items():
        if objects.get(name, (None,))[0] != "table":
            raise NativeHistoryRefusal("native_history_schema_repair_required")
        rows = db.execute("SELECT name,type,\"notnull\",pk FROM pragma_table_info(?)", (name,)).fetchall()
        actual = {row[0]: (str(row[1]).upper(), bool(row[2]), row[3]) for row in rows}
        if any(actual.get(field) != declaration for field, declaration in expected.items()):
            raise NativeHistoryRefusal("native_history_schema_repair_required")
    if any(objects.get(name, (None,))[0] != "index" for name in contract.indexes):
        raise NativeHistoryRefusal("native_history_schema_repair_required")
    if any(objects.get(name, (None,))[0] != "trigger" for name in contract.triggers):
        raise NativeHistoryRefusal("native_history_fts_repair_required")
    for table in ("messages_fts", "messages_fts_trigram"):
        kind, ddl = objects.get(table, (None, ""))
        if (kind != "table" or not re.search(r"USING\s+fts5\s*\(", ddl, re.I)
                or not re.search(r"content\s*=\s*['\"]" + table + r"_src['\"]", ddl)
                or objects.get(table + "_src", (None,))[0] != "view"):
            raise NativeHistoryRefusal("native_history_fts_repair_required")
    # No transcript SELECT, count, integrity scan or FTS rebuild on the live DB.
    markers = dict(db.execute("SELECT key,value FROM state_meta WHERE key LIKE 'fts_%' "
                              "OR key LIKE 'message_uid_backfill%'"))
    if (markers.get("fts_storage_version") != str(contract.fts_storage_version)
            or markers.get("message_uid_backfill") != "1"
            or any(name in markers for name in ("fts_stale", "fts_cjk_stale", "fts_rebuild_deferral",
                "fts_rebuild_high_water", "fts_rebuild_progress", "message_uid_backfill_id"))
            or any("trash" in name or "rebuild" in name for name in objects)):
        raise NativeHistoryRefusal("native_history_maintenance_pending")
    unique_title = next((row for row in db.execute("PRAGMA index_list(sessions)")
                         if row[1] == "idx_sessions_title_unique"), None)
    if unique_title is None or unique_title[2] != 1 or unique_title[4] != 1:
        raise NativeHistoryRefusal("native_history_schema_repair_required")
    return {"schema_version": contract.schema_version, "journal_mode": "wal",
            "tables_checked": len(contract.columns), "transcript_rows_read": 0}


def primary_history_preflight(db_path: Path, *, hermes_home: Path, code_root: Path) -> dict[str, Any]:
    """Refuse drift/known repair conditions before the native writer is opened.

    This does not claim that a concurrent external process can never change the
    database after this check. Hermes retains its own WAL/generation fences.
    The read connection uses mode=ro and query_only; only metadata is selected.
    """
    try:
        owner_uid = os.geteuid()
        before = _guard_path(db_path, hermes_home, owner_uid)
        contract = history_contract(code_root)
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
            db.execute("PRAGMA query_only=ON")
            deadline = time.monotonic() + 3
            db.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
            db.execute("BEGIN")
            result = _metadata_check(db, contract)
            db.rollback()
        after = _guard_path(db_path, hermes_home, owner_uid)
        if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino):
            raise NativeHistoryRefusal("native_history_generation_changed")
        return {"status": "passed", **result, "read_only_sql_connections": 1,
                "database_created": False, "database_writes": 0}
    except NativeHistoryRefusal:
        raise
    except (OSError, sqlite3.Error, ValueError, TypeError) as exc:
        raise NativeHistoryRefusal("native_history_preflight_failed") from exc
