"""Ephemeral metadata proof for the installed fixed-source reader contract.

This module is a proposed fix, not an installed runtime. One SQL statement
observes every visible row version in the reader's fixed owner/peer/through
scope. It does not render source text, read originals, call a model, write to
PostgreSQL, acquire locks, or grant dispatch/publication permissions.

Integration must compare F0 -> full existing selected_current -> F1 in one
REPEATABLE READ preparation transaction before TLS. This binds the full
multi-statement validation to the same database snapshot as its fingerprints,
including dependencies whose writers do not take the legacy source lock.
That transaction must end before TLS. F2 then requires a fresh READ COMMITTED
statement snapshot before the normal OFF/config/lease/dispatch gate. The
separate preparation/final APIs reject the wrong isolation phase. Publication
retains the full existing checks; no transaction may span TLS or HTTP.

Eighteen application-readable relations are covered. The three private import
relations are represented by their exact existing STABLE SECURITY DEFINER
readiness result, not by expanded privileges. dialog_source_versions is only
a mutex/presence input: the reader explicitly discards its revision value.
Hashing its tuple version would spuriously invalidate a fixed source whenever
a later message outside ``through`` arrives. That exception is deliberate.

All message-linked rows are included, including older versions, unready rows,
waivers, parts and exclusions; no current-version/readiness filter is used.
Membership changes, tuple changes and source moves therefore invalidate the
observation. Scope is deliberately wider than readiness's ``after`` boundary,
because selected_current loads all messages through the frozen upper bound
to compute the fresh-day boundary. after_key only binds the caller's scope.

The observed SQL functions and RLS contracts are pinned to the inspected
2026-11-26 runtime. A changed contract fails closed and requires review of the
dependency graph. Fingerprints are not durable content identifiers: xmin/ctid
are only used within one short preflight/dispatch lifecycle. Equality proves
the observed database state at the final statement snapshot, not atomicity
between PostgreSQL and an external HTTP request. Original-file integrity and
publication freshness remain the existing independent gates.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import time


VERSION = "source-metadata-ticket-v1"

# Complete scoped relation identities observed in the installed read closure.
# All relations except the contact/mutex/message tables join by message_id.
PRIMARY_KEYS = {
    "contacts": ("id",),
    "conversation_messages": ("id",),
    "message_transcripts": ("message_id",),
    "stt_jobs": ("message_id",),
    "hermes_ext_contact_materials": ("message_id", "version"),
    "hermes_ext_material_description_jobs": ("message_id", "source_version"),
    "hermes_ext_material_description_parts": ("message_id", "source_version", "stage", "part_index"),
    "hermes_ext_material_description_overviews": ("message_id", "source_version"),
    "hermes_ext_nested_stt_members": ("child_key",),
    "hermes_ext_material_exclusions": ("message_id", "source_id"),
    "hermes_ext_material_binary_exclusions": ("message_id", "source_version"),
    "hermes_ext_material_element_exclusions": ("message_id", "source_version", "position_sha256"),
    "hermes_ext_stt_empty_exclusions": ("message_id", "source_fingerprint"),
    "hermes_ext_stt_terminal_evidence": ("message_id", "source_sha256", "source_fingerprint"),
    "hermes_ext_compaction_historical_waivers": ("message_id", "scope"),
    "hermes_ext_compaction_media_waivers": ("message_id",),
    "hermes_ext_photo_recovery_requests": ("request_id",),
    "dialog_source_versions": ("owner_tg_user_id", "peer_tg_user_id"),
}
RELATIONS = tuple(sorted(PRIMARY_KEYS))

FUNCTION_SIGNATURES = {
    "hermes_ext_compaction_historical_waived": "bigint,text",
    "hermes_ext_compaction_media_waived": "bigint,integer",
    "hermes_ext_contact_import_state": "bigint,bigint",
    "hermes_ext_material_binary_excluded": "bigint,integer,text",
    "hermes_ext_material_binary_exclusion_note": "bigint,integer,text",
    "hermes_ext_material_element_excluded": "bigint,integer,text",
    "hermes_ext_material_element_exclusion_note": "bigint,integer,text",
    "hermes_ext_nested_stt_content": "bigint,integer,text,boolean",
    "hermes_ext_nested_stt_excluded": "bigint,integer,text",
    "hermes_ext_stt_empty_excluded": "bigint",
    "hermes_ext_stt_no_audio_outcome": "bigint",
}

_EXPECTED_FUNCTION_HASHES = {
    "hermes_ext_compaction_historical_waived": "2b55791207c896b753a257c0a9803e228db1fbcc27904871b33c6b4e3cc4a5b2",
    "hermes_ext_compaction_media_waived": "e34c8897c355ca790cf97dbd8046bd04a3910e7eed814e0e8da8350f9999a7fc",
    "hermes_ext_contact_import_state": "3508c36e490ca09e6d654f070d9c68d2c55d4a5eec0213e40d6de08bb79d8329",
    "hermes_ext_material_binary_excluded": "d2900f01488b14d4957a64131e65029179ab8c2da55ac87d4ab493477d9f7e21",
    "hermes_ext_material_binary_exclusion_note": "cf730540f5e413f685dc7d37d3b4e01a1dae38e2c4dd3b118f229d0cdc1c5acb",
    "hermes_ext_material_element_excluded": "73d11671bce065923a191261f7153c977d5b2674813e7167d9dc2983fe0bf67e",
    "hermes_ext_material_element_exclusion_note": "16db257cda0b2a98ba369b2a96bcf8d3d3384a2f60b82f7482fe79a839943230",
    "hermes_ext_nested_stt_content": "07a2aae23230bffbef7705325926a2fb26097aeaecce62ac4bac9c72c5732c26",
    "hermes_ext_nested_stt_excluded": "deecee108df261741570e17b1eaf74818d6c3d1b983a3ee765f3e9226076ad76",
    "hermes_ext_stt_empty_excluded": "4d7f6e60fe272f7e2972b79627456277eed952a684339033de420468e3520026",
    "hermes_ext_stt_no_audio_outcome": "6926e984b28cb841b062c0da31e3d5242686aeaa73badb780a6f1e7d280d7a58",
}
_EXPECTED_POLICIES_SHA256 = "c7fd8aa704e959ac765b6dbfa22fdf1b19dc037cb5101a8bdd2b9f1ed0f9c07e"
_RLS_RELATIONS = frozenset({
    "hermes_ext_contact_materials", "hermes_ext_material_description_jobs",
    "hermes_ext_material_description_parts", "hermes_ext_material_description_overviews",
    "hermes_ext_nested_stt_members", "hermes_ext_material_exclusions",
    "hermes_ext_material_binary_exclusions", "hermes_ext_material_element_exclusions",
    "hermes_ext_stt_empty_exclusions", "hermes_ext_stt_terminal_evidence",
    "hermes_ext_photo_recovery_requests",
})


_ERROR_CODES = frozenset({
    "source_ticket_after_key_invalid", "source_ticket_query_failed",
    "source_ticket_observation_missing", "source_ticket_execution_context_invalid",
    "source_ticket_read_function_contract_changed", "source_ticket_rls_contract_changed",
    "source_ticket_relation_contract_changed", "source_ticket_read_access_contract_changed",
    "source_ticket_contract_query_failed", "source_ticket_scope_invalid",
    "source_ticket_components_invalid", "source_ticket_import_state_invalid",
    "source_ticket_query_temporary_failure", "source_ticket_error",
})
_TEMPORARY_SQLSTATES = frozenset({"40001", "40P01", "55P03", "57014"})


class SourceTicketError(RuntimeError):
    """Stable code only; narrow retries prove a failed local pre-HTTP query."""
    def __init__(self, code, *, retryable=False, sqlstate=None):
        self.sqlstate = sqlstate if (sqlstate in _TEMPORARY_SQLSTATES
            or (isinstance(sqlstate,str) and len(sqlstate)==5 and sqlstate[:2] in ('23','42'))) else None
        self.code = code if isinstance(code, str) and code in _ERROR_CODES else "source_ticket_error"
        self.retryable = (retryable is True
                          and self.code == "source_ticket_query_temporary_failure")
        super().__init__(self.code)


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha(value):
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _after(value):
    if value is None:
        return None
    # Existing jobs store the full PreparedMessage.evidence() mapping here.
    # The reader uses only these chronological fields; never mutate the input
    # or reject the retained id/version/hash/chars evidence carried alongside.
    if not isinstance(value, Mapping) or not {"sent_at", "telegram_id"}.issubset(value):
        raise SourceTicketError("source_ticket_after_key_invalid")
    mid = value["telegram_id"]
    if type(mid) is not int or mid <= 0:
        raise SourceTicketError("source_ticket_after_key_invalid")
    try:
        stamp = value["sent_at"]
        parsed = stamp if isinstance(stamp, datetime) else datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError
        return parsed.astimezone(timezone.utc).isoformat(), mid
    except (AttributeError, TypeError, ValueError):
        raise SourceTicketError("source_ticket_after_key_invalid") from None


@dataclass(frozen=True)
class SourceFingerprint:
    owner: int
    peer: int
    through_message_id: int
    after_key: tuple[str, int] | None
    sha256: str
    counts: tuple[tuple[str, int], ...]
    import_state: str
    read_contract_sha256: str
    elapsed_seconds: float = field(compare=False)
    version: str = VERSION

    def same_as(self, other):
        return isinstance(other, SourceFingerprint) and self == other

    def diagnostic(self):
        """Content-free observations suitable for receipts and benchmarks."""
        return {"version": self.version, "sha256": self.sha256,
                "counts": dict(self.counts), "rows": sum(n for _, n in self.counts),
                "import_state": self.import_state,
                "read_contract_sha256": self.read_contract_sha256,
                "elapsed_seconds": self.elapsed_seconds}


_CONTRACT_FIELDS = ("function_hashes", "policies", "relation_contract",
                    "column_contract", "functions_executable", "effective_role",
                    "transaction_isolation", "row_security")


def _required_columns():
    types = {"id": "bigint", "message_id": "bigint", "owner_tg_user_id": "bigint",
             "peer_tg_user_id": "bigint", "tg_message_id": "bigint",
             "version": "integer", "source_version": "integer", "stage": "integer",
             "part_index": "integer", "request_id": "uuid"}
    required = {name: set(keys) for name, keys in PRIMARY_KEYS.items()}
    for name in RELATIONS:
        if name not in ("contacts", "conversation_messages", "dialog_source_versions"):
            required[name].add("message_id")
    for name in ("contacts", "conversation_messages"):
        required[name].update(("owner_tg_user_id", "peer_tg_user_id"))
    required["conversation_messages"].add("tg_message_id")
    return tuple((name, column, types.get(column, "text")) for name in RELATIONS
                 for column in sorted(required[name]))


REQUIRED_COLUMNS = _required_columns()


def _registries():
    relations = ",".join("('" + name + "')" for name in RELATIONS)
    functions = ",".join("('" + name + "','public." + name + "(" + args + ")')"
                         for name, args in sorted(FUNCTION_SIGNATURES.items()))
    columns = ",".join("('" + name + "','" + column + "','" + kind + "')"
                       for name, column, kind in REQUIRED_COLUMNS)
    return (f"relation_names(relation) AS (VALUES {relations}), "
            f"read_functions(name,signature) AS (VALUES {functions}), "
            f"required_columns(relation,column_name,expected_type) AS (VALUES {columns})")


_CONTRACT_SELECT = """
      (SELECT jsonb_object_agg(f.name,CASE WHEN fn.oid IS NULL THEN NULL ELSE
          encode(sha256(convert_to(pg_get_functiondef(fn.oid),'UTF8')),'hex') END)
       FROM read_functions f LEFT JOIN pg_catalog.pg_proc fn
       ON fn.oid=to_regprocedure(f.signature)) AS function_hashes,
      (SELECT jsonb_agg(jsonb_build_object('schemaname',q.schemaname,
          'tablename',q.tablename,'policyname',q.policyname,'permissive',q.permissive,
          'roles',q.roles,'cmd',q.cmd,'qual',q.qual,'with_check',q.with_check)
          ORDER BY q.tablename,q.policyname)
       FROM pg_catalog.pg_policies q JOIN relation_names n ON n.relation=q.tablename
       WHERE q.schemaname='public') AS policies,
      (SELECT jsonb_agg(jsonb_build_object('relation',n.relation,'oid',c.oid,
          'kind',c.relkind,'rls',c.relrowsecurity,'force_rls',c.relforcerowsecurity,
          'owner',pg_get_userbyid(c.relowner),'acl',c.relacl::text,
          'selectable',has_table_privilege(current_user,c.oid,'SELECT'))
          ORDER BY n.relation)
       FROM relation_names n LEFT JOIN pg_catalog.pg_class c
          ON c.oid=to_regclass('public.'||n.relation)) AS relation_contract,
      (SELECT jsonb_agg(jsonb_build_array(r.relation,r.column_name,
          pg_catalog.format_type(a.atttypid,a.atttypmod))
          ORDER BY r.relation,r.column_name)
       FROM required_columns r LEFT JOIN pg_catalog.pg_attribute a
       ON a.attrelid=to_regclass('public.'||r.relation)
          AND a.attname=r.column_name AND a.attnum>0 AND NOT a.attisdropped) AS column_contract,
      (SELECT COALESCE(bool_and(COALESCE(has_function_privilege(current_user,
          to_regprocedure(f.signature),'EXECUTE'),false)),false)
       FROM read_functions f) AS functions_executable,
      current_user::text AS effective_role,
      current_setting('transaction_isolation') AS transaction_isolation,
      current_setting('row_security') AS row_security
"""


CONTRACT_SQL = "WITH " + _registries() + " SELECT " + _CONTRACT_SELECT


def _statement():
    # Every identifier below is a fixed reviewed constant, never caller input.
    arms = []
    for name in RELATIONS:
        key = "jsonb_build_array(" + ",".join("r." + col for col in PRIMARY_KEYS[name]) + ")"
        if name == "conversation_messages":
            source = "message_scope r"
            version = "jsonb_build_array(" + key + ",r._xmin,r._ctid,r._tableoid)"
        elif name == "hermes_ext_material_description_parts":
            # A normal join was measured scanning all 450k wide part rows
            # before the owner/message filter. Preserve the exact row set but
            # force a parameterized lookup through the existing PK prefix.
            # OFFSET 0 prevents flattening into that large unscoped scan.
            selected_keys = ",".join("part." + col for col in PRIMARY_KEYS[name])
            source = ("message_scope s JOIN LATERAL (SELECT " + selected_keys +
                      ",part.xmin::text AS _xmin,part.ctid::text AS _ctid," +
                      "part.tableoid::oid AS _tableoid FROM public." + name +
                      " part WHERE part.message_id=s.id OFFSET 0) r ON true")
            version = "jsonb_build_array(" + key + ",r._xmin,r._ctid,r._tableoid)"
        else:
            if name in ("contacts", "dialog_source_versions"):
                source = (f"public.{name} r CROSS JOIN parameters p WHERE "
                          "r.owner_tg_user_id=p.owner AND r.peer_tg_user_id=p.peer")
            else:
                source = f"public.{name} r JOIN message_scope s ON s.id=r.message_id"
            version = (key if name == "dialog_source_versions" else
                       "jsonb_build_array(" + key + ",r.xmin::text,r.ctid::text,r.tableoid::oid)")
        arms.append(f"SELECT '{name}'::text AS relation, {key}::text AS row_key, "
                    f"{version}::text AS row_version FROM {source}")
    return f"""WITH parameters AS (
      SELECT %s::bigint AS owner,%s::bigint AS peer,%s::bigint AS through_id
    ), message_scope AS MATERIALIZED (
      SELECT m.id,m.xmin::text AS _xmin,m.ctid::text AS _ctid,m.tableoid::oid AS _tableoid
      FROM public.conversation_messages m CROSS JOIN parameters p
      WHERE m.owner_tg_user_id=p.owner AND m.peer_tg_user_id=p.peer
        AND m.tg_message_id<=p.through_id
    ), {_registries()},
    version_rows AS ({' UNION ALL '.join(arms)}),
    relation_hashes AS (
      SELECT relation,count(*)::bigint AS count,
        encode(sha256(convert_to(string_agg(row_version,E'\\n' ORDER BY row_key COLLATE "C"),'UTF8')),'hex') AS sha256
      FROM version_rows GROUP BY relation
    )
    SELECT
      (SELECT jsonb_agg(jsonb_build_object('relation',n.relation,
          'count',COALESCE(h.count,0),'sha256',COALESCE(h.sha256,
             encode(sha256(convert_to('','UTF8')),'hex'))) ORDER BY n.relation)
       FROM relation_names n LEFT JOIN relation_hashes h USING(relation)) AS components,
      public.hermes_ext_contact_import_state(p.owner,p.peer) AS import_state,
      {_CONTRACT_SELECT}
    FROM parameters p"""


SQL = _statement()


def _validate_contract(row, *, expected_isolation="read committed"):
    if (row["effective_role"] != "hermes" or row["row_security"] != "on"
            or row["transaction_isolation"] != expected_isolation):
        raise SourceTicketError("source_ticket_execution_context_invalid")
    if row["function_hashes"] != _EXPECTED_FUNCTION_HASHES:
        raise SourceTicketError("source_ticket_read_function_contract_changed")
    policies = row["policies"] or []
    for policy in policies:
        policy["roles"] = sorted(policy["roles"])
    policies.sort(key=lambda item: (item["tablename"], item["policyname"]))
    if _sha(policies) != _EXPECTED_POLICIES_SHA256:
        raise SourceTicketError("source_ticket_rls_contract_changed")
    contract = row["relation_contract"]
    if (not isinstance(contract, list) or len(contract) != len(RELATIONS)
            or tuple(item["relation"] for item in contract) != RELATIONS
            or any(item["oid"] is None or item["kind"] != "r" or item["force_rls"]
                   or item["selectable"] is not True
                   or item["rls"] != (item["relation"] in _RLS_RELATIONS) for item in contract)):
        raise SourceTicketError("source_ticket_relation_contract_changed")
    if (row["column_contract"] != [list(item) for item in REQUIRED_COLUMNS]
            or row["functions_executable"] is not True):
        raise SourceTicketError("source_ticket_read_access_contract_changed")
    return _sha({"functions": row["function_hashes"], "policies": policies,
                 "relations": contract, "columns": row["column_contract"],
                 "graph_version": VERSION})


def validate_contract(db):
    """Metadata-only installer gate; one SELECT and no contact/source reads.

    Returns a 64-character SHA-256 or raises SourceTicketError. It executes
    neither the import-state function nor any source/readiness predicate.
    """
    try:
        row = db.execute(CONTRACT_SQL).fetchone()
    except Exception:
        raise SourceTicketError("source_ticket_contract_query_failed") from None
    if row is None:
        raise SourceTicketError("source_ticket_observation_missing")
    if not isinstance(row, Mapping):
        row = dict(zip(_CONTRACT_FIELDS, row))
    return _validate_contract(row)


def _source_observation(db, args):
    # The data observation is still exactly one coherent SELECT. SHOW/SET are
    # session-planner controls, not source snapshots. JIT compilation alone was
    # measured adding seconds to this metadata query. Restore the caller's GUC
    # even when we run inside its existing transaction; a failed SELECT rolls
    # back this nested transaction/savepoint and restores the original GUC.
    with db.transaction():
        old_row = db.execute("SHOW jit").fetchone()
        old = old_row["jit"] if isinstance(old_row, Mapping) else old_row[0]
        if old != "off":
            db.execute("SET LOCAL jit = off")
        try:
            row = db.execute(SQL, args).fetchone()
        except Exception as exc:
            # Only the actual source SELECT gets this classification, not
            # setup/restore, malformed SQL, missing rights or contract gates.
            # No SQL error text or payload is persisted. The outer transaction
            # context rolls back this failed statement before callers record
            # the proven-not-sent attempt under the existing retry budget.
            if getattr(exc, "sqlstate", None) in _TEMPORARY_SQLSTATES:
                raise SourceTicketError("source_ticket_query_temporary_failure",
                                        retryable=True, sqlstate=exc.sqlstate) from None
            raise
        if old != "off":
            db.execute("SELECT pg_catalog.set_config('jit',%s,true)", (old,))
        return row


def _fingerprint(db, owner, peer, through_message_id, after_key, *, expected_isolation):
    if (any(type(v) is not int for v in (owner, peer, through_message_id))
            or owner <= 0 or peer == 0 or through_message_id < 0):
        raise SourceTicketError("source_ticket_scope_invalid")
    after = _after(after_key)
    started = time.monotonic()
    try:
        row = _source_observation(db, (owner, peer, through_message_id))
    except SourceTicketError:
        raise
    except Exception as exc:
        raise SourceTicketError("source_ticket_query_failed",sqlstate=getattr(exc,'sqlstate',None)) from None
    if row is None:
        raise SourceTicketError("source_ticket_observation_missing")
    if not isinstance(row, Mapping):
        row = dict(zip(("components", "import_state") + _CONTRACT_FIELDS, row))
    contract_hash = _validate_contract(row, expected_isolation=expected_isolation)
    components = row["components"]
    if (not isinstance(components, list) or len(components) != len(RELATIONS)
            or tuple(item["relation"] for item in components) != RELATIONS
            or any(type(item["count"]) is not int or item["count"] < 0
                   or not isinstance(item["sha256"], str) or len(item["sha256"]) != 64
                   for item in components)):
        raise SourceTicketError("source_ticket_components_invalid")
    imported = row["import_state"]
    if not isinstance(imported, str) or not imported or len(imported) > 80:
        raise SourceTicketError("source_ticket_import_state_invalid")
    digest = _sha({"scope": [owner, peer, through_message_id, after],
                   "components": components, "import_state": imported,
                   "read_contract_sha256": contract_hash, "version": VERSION})
    return SourceFingerprint(owner, peer, through_message_id, after, digest,
                             tuple((item["relation"], item["count"]) for item in components),
                             imported, contract_hash, round(time.monotonic() - started, 6))


def fingerprint(db, owner, peer, through_message_id, after_key=None):
    """Observe final F2 with a fresh READ COMMITTED statement snapshot.

    REPEATABLE READ is deliberately rejected here: reusing the preparation
    snapshot would hide changes before dispatch. The effective application
    role must be hermes with its existing RLS and SELECT grants. The caller
    owns transactions/locks and all permission gates. No source pre-query or
    follow-up is hidden in this helper.
    """
    return _fingerprint(db, owner, peer, through_message_id, after_key,
                        expected_isolation="read committed")


def preparation_fingerprint(db, owner, peer, through_message_id, after_key=None):
    """Observe F0/F1 in the caller's single REPEATABLE READ preparation.

    The caller must run its complete selected-source/readiness validation in
    that same transaction and end it before opening TLS. READ COMMITTED is
    rejected to prevent an ABA state change between the multiple reader SQL
    statements from producing a misleading matching ticket. Isolation is not
    part of the digest: the same semantic state compares equal to fresh F2.
    """
    return _fingerprint(db, owner, peer, through_message_id, after_key,
                        expected_isolation="repeatable read")
