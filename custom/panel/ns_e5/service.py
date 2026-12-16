"""Transactional registry. No fallback file, no network side effects."""

import json

import psycopg
from psycopg.types.json import Jsonb

from .base import Rejected, digest, fields, ident, new, plain, require, string
from .legacy import flags, held, resolve_entry
from .mvp import permitted
from .tasks import Tasks

READS = frozenset(
    "project.list project.get project.pulse task.get task.list result.list manager.list direction.list person.list series.get home conversation.get operation.get evidence.list evidence.open evidence.read history report.prepare intake.resolve control.inspect legacy.review legacy.lookup legacy.history".split()
)
CREATES = {"project.create": "create_project", "task.capture": "create_task", "person.create": "add_person"}
COMMON = {"wait.record", "wait.check", "decision.record", "dependency.set", "evidence.link"}
PROJECT = {
    "part.save",
    "role.confirm",
    "project.direction",
    "project.revise",
    "project.archive",
    "project.check",
    "project.transition",
    "report.save",
}
TASK = {
    "task.revise",
    "task.link",
    "task.transition",
    "task.assign",
    "task.repeat",
    "task.reopen",
    "task.check",
    "task.personal",
    "plan.hide",
    "result.submit",
    "result.accept",
    "result.return",
}
WRITES = COMMON | PROJECT | TASK | set(CREATES) | {"conversation.bind", "series.pause", "legacy.resolve"}


class Operation(Tasks):
    def evidence_link(self, kind, key, d):
        self.human()
        fields(d, "occurrence")
        oid = ident(d["occurrence"])
        row = self.one(
            """SELECT occurrence_id,source_kind,source_ref,account_ref,registered,sha256,source_status
                   FROM public.hermes_ext_file_catalog WHERE occurrence_id=%s""",
            oid,
        )
        require(row and self.can_read(self.p, row) is True, "not_found")
        require(row["registered"], "registration_required")
        self.run(
            """INSERT INTO public.hermes_ext_file_links(link_id,occurrence_id,target_kind,target_id,relation,created_by_kind,created_by_id)
             VALUES(%s,%s,%s,%s,'confirmed','manager',%s) ON CONFLICT(occurrence_id,target_kind,target_id,relation) DO NOTHING""",
            new(),
            oid,
            kind,
            key,
            self.actor,
        )
        return {"occurrence": oid}

    def decision(self, kind, key, d):
        fields(d, "type body", "refers_to")
        t = d["type"]
        require(
            t
            in (
                "claim",
                "idea",
                "candidate",
                "decision",
                "question",
                "comment",
                "suggestion",
                "document",
                "message",
                "transcript",
                "excerpt",
            )
        )
        if t == "decision":
            self.human()
        ref = ident(d["refers_to"]) if "refers_to" in d else None
        if ref:
            parent = self.one("SELECT * FROM e5.decision WHERE id=%s", ref)
            require(parent and str(parent[kind + "_id"]) == key, "wrong_version")
        oid = new()
        self.run(
            """INSERT INTO e5.decision(id,project_id,task_id,kind,body,basis,refers_to,author)
           VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",
            oid,
            key if kind == "project" else None,
            key if kind == "task" else None,
            t,
            string(d["body"]),
            self.basis,
            ref,
            self.actor,
        )
        return {"decision": oid}

    def alter(self, kind, key, row, d):
        op = self.op
        if op == "report.save":
            fields(d, "format source_revision body")
            prepared = self.read("report.prepare", {"project": key, "format": d["format"]})
            require(
                type(d["source_revision"]) is int and d["source_revision"] == prepared["revision"],
                "report_stale",
            )
            previous = self.one(
                """SELECT version,document_id FROM e5.edition
                   WHERE project_id=%s AND format=%s ORDER BY version DESC LIMIT 1""",
                key,
                d["format"],
            )
            version = previous["version"] + 1 if previous else 1
            rev = {"type": "document", "body": d["body"]}
            if previous:
                rev["refers_to"] = str(previous["document_id"])
            doc = self.decision("project", key, rev)["decision"]
            self.run(
                """INSERT INTO e5.edition VALUES (%s,%s,%s,%s,%s,%s::uuid[])""",
                doc,
                key,
                d["format"],
                version,
                d["source_revision"],
                [v["id"] for v in prepared["decisions"]],
            )
            return dict(document=doc, version=version, sent=False)
        if op in PROJECT:
            return self.change_project(op, key, row, d)
        if op == "plan.hide":
            self.plan(key, d)
            return {"hidden": d["hidden"]}
        if op.startswith("result.") or op == "task.personal":
            return self.result(op, key, row, d)
        if op in TASK:
            return self.change_task(op, key, row, d)
        if op.startswith("wait."):
            return self.wait(op, kind, key, row, d)
        if op == "dependency.set":
            return self.dependency(kind, key, d)
        if op == "decision.record":
            return self.decision(kind, key, d)
        if op == "evidence.link":
            return self.evidence_link(kind, key, d)
        if op == "series.pause":
            self.human()
            fields(d, "paused")
            require(type(d["paused"]) is bool)
            self.run("UPDATE e5.series SET paused=%s,rev=rev+1 WHERE id=%s", d["paused"], key)
            return {"paused": d["paused"]}
        raise Rejected("unknown_operation")

    def write(self, op, cmd):
        require(op in WRITES, "unknown_operation")
        fields(cmd, "key data basis", "target id revision")
        self.op = op
        self.basis = string(cmd["basis"], 800)
        opkey = string(cmd["key"], 128)
        d = cmd["data"]
        require(isinstance(d, dict))
        fingerprint = digest({k: v for k, v in cmd.items() if k != "key"})
        # Shared lock also protects against opposite graph writes. Always READ COMMITTED, re-read after lock.
        self.run("SELECT pg_advisory_xact_lock(17450405, 1)")
        self.check()
        self.validate_binding()
        prior = self.one(
            "SELECT digest,answer FROM e5.receipt WHERE manager=%s AND op=%s AND key=%s",
            self.actor,
            op,
            opkey,
        )
        if prior:
            require(prior["digest"] == fingerprint, "key_reused")
            return prior["answer"]
        require(
            self.one("SELECT 1 FROM e5.releases WHERE component='registry' AND version=1 AND writable"),
            "registry_read_only",
        )
        source_key = None
        if op in ("project.create", "task.capture", "task.repeat", "wait.record"):
            source_key = digest([op, self.source["origin"], self.source["fragment"]])
            prior = self.one("SELECT manager,digest,answer FROM e5.receipt WHERE source_key=%s", source_key)
            if prior:
                require(str(prior["manager"]) == self.actor, "prior_author_mismatch")
                require(prior["digest"] == fingerprint, "source_conflict", existing=prior["answer"]["id"])
                receipt = prior["answer"]
                self.run(
                    "INSERT INTO e5.receipt(id,manager,op,key,digest,answer) VALUES(%s,%s,%s,%s,%s,%s)",
                    new(),
                    self.actor,
                    op,
                    opkey,
                    fingerprint,
                    Jsonb(receipt),
                )
                return receipt
        self.oid = new()
        if op in CREATES:
            fields(cmd, "data key basis")
            kind, key, extra = getattr(self, CREATES[op])(d)
            before = None
            self.collect(kind, key)
        elif op == "conversation.bind":
            fields(cmd, "data key basis")
            key, before, after = self.bind(d)
            kind = "conversation"
            extra = after
        elif op == "legacy.resolve":
            kind, key, before, extra = resolve_entry(self, cmd)
        else:
            fields(cmd, "key data basis id revision", "target")
            kind = (
                "project"
                if op in PROJECT
                else "task"
                if op in TASK
                else "series"
                if op == "series.pause"
                else cmd.get("target")
            )
            require(
                kind in ("project", "task", "series", "part")
                and (
                    op not in COMMON
                    or kind in ("project", "task")
                    or (kind == "part" and op == "dependency.set")
                )
            )
            require("target" not in cmd or cmd["target"] == kind)
            key = ident(cmd["id"])
            before = self.get(kind, key)
            require(
                type(cmd["revision"]) is int and cmd["revision"] == before["rev"],
                "version_conflict",
                current=before,
                proposed=d,
            )
            # A paused task cannot advance via a previous periodic signal or delivered answer.
            if kind == "task" and held(flags(before["data"])):
                require(
                    op
                    in (
                        "task.link",
                        "task.check",
                        "task.revise",
                        "plan.hide",
                        "decision.record",
                        "dependency.set",
                        "evidence.link",
                    ),
                    "legacy_hold",
                )
            self.collect(kind, key)
            if before.get("parent"):
                self.collect("task", str(before["parent"]))
            if op != "plan.hide":
                self.bump(kind, key)
                if kind == "part":
                    self.run("UPDATE e5.part SET rev=rev+1 WHERE id=%s", key)
            extra = self.alter(kind, key, before, d)
        if kind != "conversation":
            after = self.get(kind, key)
        if op != "plan.hide":
            self.event(key, before, {"record": after, "change": d, "effect": extra}, self.basis)
        response = plain(
            {
                "operation_id": self.oid,
                "kind": kind,
                "id": key,
                "rev": after["rev"],
                "state": after.get("state", "saved"),
                "number": after.get("number"),
                "next": after.get("data", {}).get("next"),
                "affected": sorted(self.affected),
                "effect": extra,
            }
        )
        self.run(
            "INSERT INTO e5.receipt VALUES(%s,%s,%s,%s,%s,%s,%s)",
            self.oid,
            self.actor,
            op,
            opkey,
            fingerprint,
            source_key,
            Jsonb(response),
        )
        return response


class Registry:
    def __init__(self, connect, gate, can_read, verify, reader=None):
        self.connect, self.gate, self.can_read, self.verify = connect, gate, can_read, verify
        self.reader = reader
        self._on_release = None

    def execute(self, principal, op, request):
        try:
            require(permitted(op, request), "mvp_unavailable")
            require(isinstance(op, str) and op in READS | WRITES, "unknown_operation")
            require(
                isinstance(request, dict)
                and len(json.dumps(request, allow_nan=False, ensure_ascii=False).encode()) <= 65536,
                "invalid_payload",
            )
            with self.connect() as db:
                if op in READS:
                    db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                else:
                    db.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                db.execute("SET LOCAL lock_timeout='2s'")
                db.execute("SET LOCAL statement_timeout='5s'")
                tx = Operation(db, principal, self.gate, self.can_read, self.verify, self.reader)
                if self._on_release is not None:
                    # Check the writer pinned by the channel *before* any change.
                    # A second check after commit alone cannot undo a wrong author.
                    self._on_release(tx)
                tx.authorize_operation(op)
                failure = None
                try:
                    if op in READS:
                        tx.validate_binding()
                        answer = plain(tx.read(op, request))
                    else:
                        answer = tx.write(op, request)
                except Rejected as exc:
                    if not exc.details:
                        raise
                    # Conflicts can carry a previous row and proposed evidence.
                    # Roll back first, then protect this diagnostic as a read.
                    db.rollback()
                    db.execute("SET TRANSACTION READ ONLY")
                    db.execute("SET LOCAL statement_timeout='5s'")
                    failure, answer = exc, exc.details
                answer = tx.filter_files(answer)
                tx.check()
                if op in WRITES and not failure:
                    tx.revalidate("permission_unavailable")
                # End the original snapshot. A revoked grant, a changed identity
                # or a different conversation binding must not survive publication.
                db.commit()
                require(self.gate(principal) is True, "publication_withheld")
                db.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
                db.execute("SET LOCAL lock_timeout='2s'")
                db.execute("SET LOCAL statement_timeout='5s'")
                tx.revalidate("publication_withheld")
                if self._on_release is not None:
                    self._on_release(tx)
                if failure:
                    failure.details = answer
                    raise failure
            return answer
        except Rejected:
            raise
        except psycopg.errors.UniqueViolation:
            raise Rejected("already_exists") from None
        except psycopg.errors.CheckViolation as exc:
            if exc.diag.constraint_name in (
                "hermes_ext_projects_created_by_check",
                "hermes_ext_project_documents_linked_by_check",
                "hermes_ext_project_topics_linked_by_check",
            ):
                raise Rejected("legacy_actor_restricted") from None
            raise Rejected("constraint_failed") from None
        except psycopg.errors.ForeignKeyViolation:
            raise Rejected("missing_link") from None
        except psycopg.Error:
            raise Rejected("storage_unavailable", outcome="unknown") from None
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
            raise Rejected("invalid_input") from None
