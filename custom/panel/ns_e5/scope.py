"""Short-lived source grants and per-response provenance. No ACL or file content cache."""

import hashlib
import json
from uuid import UUID


def generation_hash(value):
    """The trusted controller generation, never a request parameter."""
    if not value or type(value) not in (str, int):
        return None
    return hashlib.sha256(json.dumps(value, ensure_ascii=False).encode()).hexdigest()


READABLE = {
    "telegram_bot": {"complete", "needs_ocr", "failed", "unsupported", "pending"},
    "telegram_mtproto": {"complete", "needs_ocr", "failed", "unsupported", "pending"},
    "chatgpt_rdc": {"external_binary", "external_utf8"},
    "workspace": {"uploaded", "complete"},
}


class AllowedRows(list):
    """Keep revocation stamps out of material payloads and shared policy state."""

    def __init__(self, rows, current):
        super().__init__(r for r in rows if current.get(str(r["occurrence_id"]), ())[:-1] == fingerprint(r))
        self.versions = {str(r["occurrence_id"]): current[str(r["occurrence_id"])] for r in self}


class SourceScope:
    """Check exact grants against a fresh catalog snapshot, never the turn's initial ACL."""

    def __init__(self, connect, *, admission_generation=None):
        self.connect = connect
        self.generation_hash = generation_hash(admission_generation)

    def allowed(self, principal, rows):
        from .mvp import active

        if active() or not rows:
            return AllowedRows([], {})
        with self.connect() as db:
            db.execute("SET TRANSACTION READ ONLY")
            db.execute("SET LOCAL statement_timeout='2s'")
            grants = db.execute(
                """SELECT c.occurrence_id,c.source_kind,c.source_ref,c.account_ref,c.sha256,c.source_status,
                          s.grant_epoch
                   FROM e5.source_scope s
                   JOIN e5.identity i USING(channel,account,actor)
                   JOIN e5.writer w ON w.id=i.manager
                   LEFT JOIN e5.manager m ON m.id=w.manager
                   JOIN public.hermes_ext_file_catalog c
                     ON c.occurrence_id=s.occurrence_id AND s.source_ref=c.source_ref
                     AND s.source_kind=c.source_kind AND s.account_ref IS NOT DISTINCT FROM c.account_ref
                     AND s.pinned_sha IS NOT DISTINCT FROM c.sha256 AND s.pinned_status=c.source_status
                     AND s.pinned_route=jsonb_build_array(c.actor_kind,c.actor_id,c.conversation_ref,
                                                          c.message_ref,c.thread_ref)
                   WHERE s.channel=%s AND s.account=%s AND s.actor=%s
                     AND (s.audience IS NULL OR s.audience=%s)
                     AND w.enabled AND (m.enabled OR w.provisional) AND NOT i.pending_auth
                     AND s.writer_epoch=i.auth_epoch
                     AND (i.generation_hash IS NULL OR i.generation_hash=%s)
                     AND s.occurrence_id=ANY(%s::uuid[]) AND s.valid_until>clock_timestamp()""",
                (
                    principal.channel,
                    principal.account,
                    principal.actor,
                    principal.chat,
                    self.generation_hash,
                    [str(r["occurrence_id"]) for r in rows],
                ),
            ).fetchall()
        return AllowedRows(
            rows,
            {
                str(r["occurrence_id"]): (*fingerprint(r), r["grant_epoch"])
                for r in grants
                if r["source_status"] in READABLE.get(r["source_kind"], ())
            },
        )

    def __call__(self, principal, row):
        return bool(self.allowed(principal, [row]))


def fingerprint(row):
    return tuple(row[k] for k in ("source_kind", "source_ref", "account_ref", "sha256", "source_status"))


def objects(value):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from objects(item)
    elif isinstance(value, list):
        for item in value:
            yield from objects(item)


def occurrence(item):
    return item.get("occurrence", item.get("occurrence_id"))


def task_key(item):
    if "current_result" in item or (item.get("kind") == "task" and "operation_id" in item):
        return item.get("id")
    if "evidence" in item and "version" in item:
        return item.get("task_id")
    return None


def key(value):
    """Only canonical references reach SQL, including on malformed conflict payloads."""
    try:
        if isinstance(value, str) and str(UUID(value)) == value:
            return value
    except ValueError:
        pass
    return None


class Disclosure:
    """One per transaction. Keep only the identities used for the pending response."""

    def __init__(self, db, principal, policy):
        self.db = db
        self.principal = principal
        self.policy = policy
        self.used = {}

    def _versions(self, rows):
        if isinstance(self.policy, SourceScope):
            return self.policy.allowed(self.principal, rows).versions
        return {
            str(row["occurrence_id"]): fingerprint(row)
            for row in rows
            if self.policy(self.principal, row) is True
        }

    def allowed(self, rows):
        current = self._versions(rows)
        for oid, version in current.items():
            self.used.setdefault(oid, version)
        return [row for row in rows if str(row["occurrence_id"]) in current]

    def catalog(self, ids):
        if not ids:
            return []
        return self.db.execute(
            """SELECT occurrence_id,source_kind,source_ref,account_ref,registered,sha256,source_status
                 FROM public.hermes_ext_file_catalog WHERE occurrence_id=ANY(%s::uuid[])""",
            (sorted(ids),),
        ).fetchall()

    def still_allowed(self):
        # Also recheck off-page rows that contributed to "visible" and "next".
        return self.used == self._versions(self.catalog(self.used))

    def filter(self, answer):
        # Compact task projections and receipts carry a result version or a
        # previous return reason but omit the evidence. Resolve it in one batch.
        nodes = list(objects(answer))
        tasks = {key(task_key(node)) for node in nodes} - {None}
        proofs = []
        if tasks:
            proofs = self.db.execute(
                """SELECT r.task_id,r.version,r.evidence->>'occurrence' occurrence,
                          r.evidence->>'sha256' sha256,v.basis
                     FROM e5.result r LEFT JOIN e5.verdict v USING(task_id,version)
                     WHERE r.task_id=ANY(%s::uuid[]) AND r.evidence ? 'occurrence'""",
                (sorted(tasks),),
            ).fetchall()
        ids = {key(occurrence(node)) for node in nodes + proofs} - {None}
        allowed = {str(r["occurrence_id"]): r["sha256"] for r in self.allowed(self.catalog(ids))}

        def restricted(node):
            oid = key(occurrence(node))
            return oid not in allowed or ("sha256" in node and node["sha256"] != allowed[oid])

        blocked = set()
        remarks = set()
        for proof in proofs:
            if restricted(proof):
                task = str(proof["task_id"])
                blocked.add((task, proof["version"]))
                if proof["basis"]:
                    remarks.add((task, proof["basis"]))

        def redact(node):
            if isinstance(node, list):
                return [redact(x) for x in node]
            if not isinstance(node, dict):
                return node
            if ("occurrence" in node or "occurrence_id" in node) and restricted(node):
                return {"restricted": True}
            data = {k: redact(v) for k, v in node.items()}
            if isinstance(data.get("source"), dict) and "origin" in data["source"]:
                data["source"] = {
                    k: data["source"][k]
                    for k in ("channel", "at", "via_hermes", "fragment")
                    if k in data["source"]
                }
            if isinstance(data.get("evidence"), dict) and data["evidence"].get("restricted"):
                for k in ("summary", "basis", "limitations"):
                    if k in data:
                        data[k] = None
                data["restricted"] = True
            task = key(task_key(node))
            if task:
                if (task, node.get("current_result")) in blocked and "result_summary" in data:
                    data.update(result_summary=None, restricted=True)
                # result.return copies the owner's remark into the next action.
                for container in (data, data.get("data")):
                    if isinstance(container, dict) and (task, container.get("next")) in remarks:
                        container["next"] = None
            if "after_value" in data and "op" in data:
                after = data["after_value"]
                effect = after.get("effect", {})
                if effect.get("restricted") or (data["subject"], effect.get("version")) in blocked:
                    data.update(basis="Материал недоступен", source_event=None, restricted=True)
            return data

        return redact(answer)
