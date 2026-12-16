"""Consistent read models, shared by Workspace and the main Hermes."""

import re

from . import legacy, mvp
from .base import Rejected, Tx, digest, due_state, fields, ident, namekey, plain, require, string
from .intake import DIRECT, resolve


def page(rows, limit, start):
    return {"items": rows[:limit], "next": start + limit if len(rows) > limit else None}


def blocked(rows):
    return [e for e in rows if e["kind"] == "depends" and not e["resolved"]]


def describe_wait(row):
    """One stable, shared question keyed by the wait, not a notification per read."""
    row["needs_control"] = (
        row["state"] in ("open", "partial")
        and not row["check_at"]
        and not row["promised_at"]
        and not row["policy"].get("interval_hours")
    )
    row["control"] = (
        {"id": row["id"], "question": "Когда проверить ответ или какое правило контроля применить?"}
        if row["needs_control"]
        else None
    )
    return row


class Reader(Tx):
    def materials(self, kind, key, q="", occurrence=None, limit=25, offset=0):
        if mvp.active():
            require(not occurrence, "mvp_unavailable")
            return dict(page([], limit, offset), visible=0, available=False)
        self.get(kind, key)
        require(kind in ("project", "task"))
        rows = self.many(
            """SELECT c.occurrence_id,c.source_kind,c.source_ref,c.account_ref,c.original_name,c.source_status,
                  c.registered,c.sha256,c.created_at,v.routes
            FROM (SELECT occurrence_id,array_agg(DISTINCT route ORDER BY route) routes
                  FROM e5.material WHERE target_kind=%s AND target_id=%s GROUP BY occurrence_id) v
            JOIN public.hermes_ext_file_catalog c USING(occurrence_id)
            WHERE (%s::uuid IS NULL OR c.occurrence_id=%s::uuid)
              AND strpos(lower(coalesce(c.original_name,'')),lower(%s))>0
            ORDER BY c.created_at DESC,c.occurrence_id""",
            kind,
            key,
            occurrence,
            occurrence,
            q,
        )
        allowed = self.files.allowed(rows)
        result = page(allowed[offset:], limit, offset)
        result["visible"] = len(allowed)
        if occurrence:
            require(allowed, "not_found")
            result["verified"] = self.verify(self.p, allowed[0]) is True
        for r in allowed:
            r.pop("account_ref")
        return result

    def filter_files(self, value):
        """Check direct references and derived summaries with the same authority."""
        return legacy.protect(self.files.filter(value), self.actor)

    def edges(self, kind, key):
        return self.many(
            """SELECT * FROM e5.edge WHERE (source_kind=%s AND source_id=%s)
            OR (target_kind=%s AND target_id=%s) ORDER BY id""",
            kind,
            key,
            kind,
            key,
        )

    def dependencies(self, kind, key):
        return blocked(
            [e for e in self.edges(kind, key) if str(e["source_id"]) == key and e["source_kind"] == kind]
        )

    def waits(self, kind, key, active=True):
        rows = self.many(
            """SELECT * FROM e5.wait WHERE ((%s='project' AND project_id=%s) OR (%s='task' AND task_id=%s))
            AND (NOT %s OR state IN ('open','partial')) ORDER BY check_at NULLS LAST,id""",
            kind,
            key,
            kind,
            key,
            active,
        )
        return [describe_wait(row) for row in rows]

    def inspect_control(self, d):
        """Reconcile a scheduled observation with current facts. Never send or open work."""
        fields(d, "kind id revision", "wait")
        kind, key, revision = d["kind"], ident(d["id"]), d["revision"]
        require(kind in ("task", "project") and type(revision) is int and revision >= 0)
        row = self.get(kind, key)
        response = dict(id=key, revision=row["rev"], state=row["state"], external_actions=0)

        def suppressed(reason):
            return dict(response, status="suppressed", reason=reason)

        if row["state"] in ("done", "cancelled", "completed"):
            return suppressed("terminal")
        if row["rev"] != revision:
            return suppressed("stale_revision")
        if kind == "project":
            if row["archived"] or row["state"] != "active":
                return suppressed("project_inactive")
        else:
            if legacy.flags(row["data"]).get("silenced") or legacy.held(legacy.flags(row["data"])):
                return suppressed("legacy_silenced")
            if row["state"] in ("candidate", "review"):
                return suppressed("decision_required")
            links = self.many(
                """SELECT p.state,p.archived FROM e5.task_project l JOIN e5.projects p ON p.id=l.project_id
                WHERE l.task_id=%s AND l.active""",
                key,
            )
            if links and not any(p["state"] == "active" and not p["archived"] for p in links):
                return suppressed("project_inactive")
        if "wait" in d:
            wid = ident(d["wait"])
            item = self.one("SELECT * FROM e5.wait WHERE id=%s", wid)
            require(item and str(item[kind + "_id"]) == key, "wrong_wait")
            if item["state"] not in ("open", "partial"):
                return suppressed("wait_finished")
            item = describe_wait(item)
            response.update(wait=wid, remaining=item["remaining"], control=item["control"])
            if item["needs_control"]:
                return dict(response, status="needs_control")
            if not item["check_at"]:
                return suppressed("no_check_date")
            now = self.one("SELECT transaction_timestamp() AS instant")["instant"]
            return dict(
                response,
                check_at=item["check_at"],
                status="not_due" if item["check_at"] > now else "manual_review",
            )
        if kind != "task" or row["due"] is None:
            return suppressed("no_deadline")
        timing = due_state(row)
        return dict(response, status="manual_review" if timing else "not_due", timing=timing)

    def history(self, key, limit=25, start=0):
        return page(
            self.many(
                """SELECT seq,id,manager,op,at_time,subject,basis,source->>'channel' channel,
          source->>'event' AS source_event,before_value,after_value FROM e5.event
          WHERE affected @> ARRAY[%s]::uuid[] ORDER BY seq DESC LIMIT %s OFFSET %s""",
                key,
                limit + 1,
                start,
            ),
            limit,
            start,
        )

    def detail(self, kind, key):
        data = self.get(kind, key)
        if kind not in ("task", "project"):
            return data
        data["edges"] = self.edges(kind, key)
        data["waits"] = self.waits(kind, key, False)
        data["decisions"] = self.many(
            "SELECT * FROM e5.decision WHERE task_id=%s OR project_id=%s ORDER BY at_time DESC,id LIMIT 50",
            key,
            key,
        )
        data["materials"] = self.materials(kind, key)
        data["history"] = self.history(key, 10)
        if kind == "task":
            data["timing"] = None if legacy.held(legacy.flags(data["data"])) else due_state(data)
            if legacy.available(self):
                data["legacy"] = legacy.projection(self, "legacy.lookup", {"task": key}, 10, 0)
            data["assignments"] = self.many(
                "SELECT a.*,p.name,p.is_hermes FROM e5.assignment a JOIN e5.person p ON p.id=a.person_id WHERE task_id=%s ORDER BY p.id",
                key,
            )
            data["projects"] = self.many(
                "SELECT l.project_id,l.stage_id,l.module_id,p.name FROM e5.task_project l JOIN e5.projects p ON l.project_id=p.id WHERE l.task_id=%s AND active ORDER BY p.id",
                key,
            )
            data["children"] = self.many(
                "SELECT id,title,number,state,required FROM e5.task WHERE parent=%s ORDER BY number", key
            )
            data["results"] = self.many(
                """SELECT r.*,v.action,v.manager AS decided_by,v.basis,v.decided_at FROM e5.result r
               LEFT JOIN e5.verdict v USING(task_id,version) WHERE task_id=%s ORDER BY version DESC""",
                key,
            )
        else:
            data["editions"] = self.many(
                """SELECT a.*,d.body,d.at_time,d.author,d.refers_to,d.basis
                   FROM e5.edition a JOIN e5.decision d ON d.id=a.document_id
                   WHERE a.project_id=%s ORDER BY d.at_time DESC,d.id LIMIT 40""",
                key,
            )
            data["parts"] = self.many(
                "SELECT * FROM e5.part WHERE project_id=%s ORDER BY kind,title,id", key
            )
            data["roles"] = self.many(
                """SELECT r.*,p.name FROM e5.role r JOIN e5.person p ON r.person_id=p.id
             WHERE r.project_id=%s AND r.until_at IS NULL ORDER BY p.name,p.id,r.role""",
                key,
            )
            data["directions"] = self.many(
                "SELECT d.*,l.main FROM e5.direction d JOIN e5.direction_link l ON l.direction_id=d.id WHERE project_id=%s AND active ORDER BY main DESC,name",
                key,
            )
            data["conversations"] = (
                []
                if mvp.active()
                else self.many(
                    "SELECT conversation_id,rev FROM e5.binding WHERE project_id=%s ORDER BY changed_at DESC",
                    key,
                )
            )
            data["pulse"] = self.pulse(key)
        return data

    def pulse(self, key):
        project = self.get("project", key)
        tasks = self.task_rows({"project": key}, None, 0)
        inactive = {t["id"] for t in tasks if t.get("on_hold")}
        pending = self.many(
            """SELECT w.*
              FROM e5.wait w JOIN e5.task_project l USING(task_id) WHERE l.project_id=%s AND l.active AND w.state IN ('open','partial')
              ORDER BY w.check_at NULLS LAST,w.id""",
            key,
        )
        waits = self.waits("project", key) + [
            describe_wait(w) for w in pending if w["task_id"] not in inactive
        ]
        waits.sort(key=lambda w: (w["check_at"] is None, w["check_at"], w["id"]))
        stages = self.many(
            """SELECT p.*, (SELECT id FROM e5.event WHERE affected @> ARRAY[p.id] AND op='part.save'
            ORDER BY seq DESC LIMIT 1) AS last_event_id
            FROM e5.part p WHERE project_id=%s AND kind='stage' AND state='active' ORDER BY id""",
            key,
        )
        dependencies = self.dependencies("project", key)
        q = self.many(
            """SELECT id,body,basis,task_id,author,at_time FROM e5.decision d
            WHERE (project_id=%s OR task_id IN (SELECT task_id FROM e5.task_project WHERE active AND project_id=%s))
            AND kind='question'
            AND NOT EXISTS(SELECT FROM e5.decision WHERE refers_to=d.id AND kind='decision') ORDER BY at_time,id""",
            key,
            key,
        )
        decisions = self.many(
            """SELECT d.id,d.body,d.basis,d.author,d.at_time,d.task_id FROM e5.decision d
            WHERE (project_id=%s OR task_id IN (SELECT task_id FROM e5.task_project WHERE active AND project_id=%s))
            AND kind='decision' ORDER BY at_time DESC,id LIMIT 10""",
            key,
            key,
        )
        roles = self.many(
            """SELECT p.name,p.id,r.role,r.responsibility,r.basis FROM e5.role r JOIN e5.person p ON p.id=r.person_id
            WHERE r.project_id=%s AND r.until_at IS NULL ORDER BY p.name,p.id,r.role""",
            key,
        )
        buckets = {
            k: [] for k in ("review", "dated", "available", "waiting", "done", "cancelled", "archived")
        }
        for row in tasks:
            state = row["state"]
            group = (
                state
                if state in ("done", "cancelled")
                else "archived"
                if row.get("archived")
                else "waiting"
                if row.get("on_hold")
                else "review"
                if state in ("candidate", "review")
                else (
                    "waiting"
                    if row["blocked"]
                    or state == "waiting"
                    or dependencies
                    or project["state"] != "active"
                    or project["archived"]
                    else "dated"
                    if row["due"]
                    else "available"
                )
            )
            buckets[group].append(row)
        event = self.one(
            """SELECT id,subject,seq,at_time,op FROM e5.event WHERE affected @> ARRAY[%s]::uuid[]
            ORDER BY seq DESC LIMIT 1""",
            key,
        )
        priority = next(
            iter(
                [question for question in q if question["task_id"] not in inactive]
                + buckets["review"]
                + buckets["dated"]
                + buckets["available"]
                + waits
                + [r for r in buckets["waiting"] if not r.get("on_hold")]
            ),
            None,
        )
        assembled = self.one("SELECT transaction_timestamp() AS assembled")["assembled"]
        return dict(
            project=project,
            decisions=decisions,
            roles=roles,
            attention=priority,
            freshness=dict(
                assembled=assembled,
                last_event=event["at_time"] if event else None,
                last_event_id=event["id"] if event else None,
                verified_after_last_change=bool(
                    project["checked_at"]
                    and event
                    and str(event["subject"]) == key
                    and event["op"] in ("project.check", "project.transition")
                ),
            ),
            revision=event["seq"] if event else 0,
            checked_at=project["checked_at"],
            questions=q,
            stages=stages,
            dependencies=dependencies,
            waits=waits,
            counts={k: len(v) for k, v in buckets.items()},
            next_action=next(iter(buckets["dated"] + buckets["available"]), None),
            **{k: v[:25] for k, v in buckets.items()},
        )

    def task_rows(self, d, limit, start):
        clauses = ["TRUE"]
        vals = []
        order, order_args = "", []
        # Internal filters for intake.resolve. Match the task ID exactly, never via substring.
        if "task_id" in d:
            clauses.append("t.id=%s")
            vals.append(ident(d["task_id"]))
        if "task_number" in d:
            clauses.append("t.number::text=%s")
            vals.append(d["task_number"])
        if d.get("open_only"):
            clauses.append("t.state NOT IN ('done','cancelled')")
        if "period" in d:
            clauses.append("t.period=%s")
            vals.append(d["period"])
        if "outcome" in d:
            clauses.append("""casefold((t.data->>'outcome') COLLATE pg_catalog."pg_unicode_fast")=%s""")
            vals.append(d["outcome"].casefold())
        if "subject" in d:
            term = d["subject"].casefold()
            match, args = legacy.key_term(self, d["subject"])
            clauses.append(
                """(strpos(casefold(t.title COLLATE pg_catalog."pg_unicode_fast"),%s)>0
                OR strpos(casefold(t.original COLLATE pg_catalog."pg_unicode_fast"),%s)>0
                OR t.number::text=%s OR t.id::text=%s OR """
                + match
                + ")"
            )
            vals.extend([term, term, term.lstrip("№").strip(), term, *args])
        if "project" in d:
            clauses.append(
                "EXISTS(SELECT FROM e5.task_project WHERE active AND task_id=t.id AND project_id=%s)"
            )
            vals.append(ident(d["project"]))
        if d.get("standalone"):
            clauses.append("NOT EXISTS(SELECT FROM e5.task_project WHERE active AND task_id=t.id)")
        if "person" in d:
            person = ident(d["person"])
            assigned = (
                "EXISTS(SELECT FROM e5.assignment WHERE person_id=%s AND task_id=t.id AND state<>'removed')"
            )
            if mvp.active():
                clauses.append(f"({assigned} OR t.responsible=%s OR t.next_actor=%s)")
                vals.extend([person, person, person])
            else:
                clauses.append(assigned)
                vals.append(person)
        if "state" in d:
            clauses.append("t.state=%s")
            vals.append(string(d["state"], 32))
        if "day" in d:
            clause, args = legacy.in_plan(self.actor, d["day"])
            clauses.append(clause)
            vals.extend(args)
        if "legacy_key" in d:
            match, args = legacy.key_term(self, d["legacy_key"], d.get("source"), d.get("scope"))
            clauses.append(match)
            vals.extend(args)
        if "q" in d and d["q"]:
            raw = string(d["q"], 4096)
            q = raw.lstrip("№").strip() or raw
            match, args = legacy.key_term(self, raw)
            clauses.append(
                """(strpos(casefold(t.title COLLATE pg_catalog."pg_unicode_fast"),%s)>0 OR t.number::text=%s OR t.id::text=%s OR """
                + match
                + ")"
            )
            vals.extend([q.casefold(), q, q, *args])
            order = (
                "(t.id::text=%s) DESC, "
                + (f"({match}) DESC, " if args else "")
                + "(t.number::text=%s) DESC,"
            )
            order_args = [q, *args, q]
        if d.get("roots"):
            clauses.append("t.parent IS NULL")
        rows = self.many(
            """SELECT t.id,t.number,t.rev,t.parent,t.title,t.state,t.receiver,t.responsible,t.next_actor,t.current_result,
            t.due,t.due_at,t.due_info,t.checked_at,t.priority,t.data->>'next' AS next,t.data->>'blocker' AS blocker,
            t.data->>'progress' AS progress,t.data->>'outcome' AS outcome,t.changed_at,t.previous,t.period,
            t.data->'legacy' AS legacy_flags,
            (SELECT id FROM e5.event ev WHERE ev.affected @> ARRAY[t.id] ORDER BY seq DESC LIMIT 1) AS last_event_id,
            (SELECT summary FROM e5.result WHERE task_id=t.id AND version=t.current_result) AS result_summary,
            (coalesce(t.data->>'blocker','')<>'' OR deps.conditions IS NOT NULL) AS blocked,
            coalesce(deps.conditions,'[]'::jsonb) AS conditions,
            (SELECT array_agg(p.name ORDER BY p.id) FROM e5.assignment a JOIN e5.person p ON p.id=a.person_id
             WHERE a.task_id=t.id AND a.state<>'removed') AS assignees,
            EXISTS(SELECT FROM e5.assignment a JOIN e5.person p ON p.id=a.person_id WHERE a.task_id=t.id AND p.is_hermes AND a.state='working') AS hermes_work,
            EXISTS(SELECT FROM e5.person p WHERE p.id=t.next_actor AND p.manager=%s) AS my_turn
            FROM e5.task t CROSS JOIN LATERAL (
                SELECT jsonb_agg(jsonb_build_object('id',e.id,'condition',e.condition,'source_id',e.source_id,
                    'source_kind',e.source_kind,'target_id',e.target_id,'target_kind',e.target_kind) ORDER BY e.id)
                    AS conditions
                FROM e5.edge e WHERE e.kind='depends' AND NOT e.resolved AND
                  ((e.source_kind='task' AND e.source_id=t.id) OR EXISTS(
                    SELECT FROM e5.task_project l WHERE l.active AND l.task_id=t.id
                    AND ((e.source_kind='part' AND e.source_id IN(l.stage_id,l.module_id))
                         OR (e.source_kind='project' AND e.source_id=l.project_id))))
            ) deps WHERE """
            + " AND ".join(clauses)
            + " ORDER BY "
            + order
            + " t.priority DESC,t.due NULLS LAST,t.due_at NULLS LAST,t.number LIMIT %s OFFSET %s",
            self.actor,
            *vals,
            *order_args,
            limit,
            start,
        )
        for t in rows:
            meta = t.pop("legacy_flags")
            if meta:
                t["on_hold"] = legacy.held(meta)
                t["archived"] = bool(meta.get("archived"))
                t["silenced"] = bool(meta.get("silenced"))
                if t["on_hold"]:
                    t["blocked"] = True
            t["timing"] = None if t.get("on_hold") else due_state(t)
        if limit is not None:
            legacy.annotate(self, rows)
        return rows

    def accepted_results(self, d, limit, start, *, home=False):
        """One current, explicitly accepted version per task, regardless of project count.

        Keep id/current_result/result_summary intact for Disclosure.filter and
        revalidation. Never use attachment-derived text as a search oracle.
        """
        clauses = [
            "t.state='done'",
            "v.action='accept'",
            "coalesce(t.data#>>'{legacy,paused}', 'false')='false'",
            "coalesce(t.data#>>'{legacy,archived}', 'false')='false'",
            "coalesce(t.data#>>'{legacy,manual_only}', 'false')='false'",
        ]
        params = []
        if "day" in d:
            clause, args = legacy.in_plan(self.actor, d["day"])
            clauses.append("(" + clause + ")")
            params.extend(args)
        if "task" in d:
            clauses.append("t.id=%s")
            params.append(ident(d["task"]))
        if "q" in d:
            raw = string(d["q"], 4096)
            q = raw.casefold()
            clauses.append(
                """(t.id::text=%s OR t.number::text=%s OR
                     strpos(casefold(t.title COLLATE pg_catalog."pg_unicode_fast"),%s)>0 OR
                     (NOT (r.evidence ? 'occurrence') AND r.evidence ? 'text' AND
                      strpos(casefold(r.summary COLLATE pg_catalog."pg_unicode_fast"),%s)>0))"""
            )
            params.extend([q, raw.lstrip("№").strip(), q, q])
        # A file may be readable through the catalog but still outside the
        # functionality of a text-only deployment. Match the task detail view.
        summary = "r.summary"
        if mvp.active():
            summary = """CASE WHEN NOT (r.evidence ? 'occurrence') AND
                        nullif(btrim(r.evidence->>'text'),'') IS NOT NULL THEN r.summary END"""
        count = ", count(*) OVER () AS total" if home else ""
        return self.many(
            f"""SELECT t.id,t.title,t.number,t.state,t.current_result,
                       v.action AS result_action,v.decided_at,v.manager AS decided_by,
                       {summary} AS result_summary {count}
                  FROM e5.task t
                  JOIN e5.result r ON r.task_id=t.id AND r.version=t.current_result
                  JOIN e5.verdict v ON v.task_id=r.task_id AND v.version=r.version
                 WHERE """
            + " AND ".join(clauses)
            + " ORDER BY v.decided_at DESC,t.number DESC LIMIT %s OFFSET %s",
            *params,
            limit,
            start,
        )

    def read(self, op, d):
        require(isinstance(d, dict))
        d = dict(d)
        n = d.pop("limit", 25)
        start = d.pop("offset", 0)
        require(type(n) is int and 0 < n <= 100 and type(start) is int and 0 <= start <= 1000000)
        if op == "intake.resolve":
            origin = digest(["task.capture", self.source["origin"], self.source["fragment"]])
            prior = self.one("SELECT manager FROM e5.receipt WHERE source_key=%s", origin)
            require(not prior or str(prior["manager"]) == self.actor, "prior_author_mismatch")
            suggested = resolve(self, d)
            if (
                not prior
                and "task" not in d
                and suggested["action"]
                in (
                    "task.capture",
                    "task.revise",
                    "task.repeat",
                    "create_linked",
                    "propose_candidate",
                    "ask",
                )
                and legacy.available(self)
            ):
                message = d["message"]
                if "segment" in suggested:
                    message = suggested["segments"][suggested["segment"]]["text"]
                term = d.get("subject") or re.sub(DIRECT, "", message, flags=re.IGNORECASE).strip(" ,.?!:")
                if not term or not isinstance(term, str) or len(term) > 4096:
                    return suggested
                disputed = legacy.projection(self, "legacy.review", {"q": term}, 1, 0)
                if disputed["items"]:
                    return dict(
                        action="ask",
                        intent="ambiguous",
                        persisted=False,
                        candidates=suggested.get("candidates", []),
                        question="Есть запись на сверке. Сначала проверьте её прежний ключ.",
                        review=disputed,
                    )
            return suggested
        if op in ("legacy.review", "legacy.lookup", "legacy.history"):
            return legacy.projection(self, op, d, n, start)
        if op == "control.inspect":
            return self.inspect_control(d)
        if op == "project.list":
            fields(d, "", "q archived state person direction")
            q = string(d["q"], 200) if d.get("q") else ""
            s = namekey(q)[1] if q else ""
            clauses = [
                "p.archived=%s",
                """(p.id::text=%s OR strpos(p.name_key,%s)>0 OR strpos(lower(p.data->>'goal'),lower(%s))>0
             OR EXISTS(SELECT FROM e5.alias a WHERE a.project_id=p.id AND strpos(a.normalized,%s)>0))""",
            ]
            vals = [d.get("archived", False), q, s, q, s]
            if d.get("state"):
                clauses.append("p.state=%s")
                vals.append(string(d["state"], 24))
            if d.get("person"):
                clauses.append(
                    "EXISTS(SELECT FROM e5.role WHERE project_id=p.id AND person_id=%s AND until_at IS NULL)"
                )
                vals.append(ident(d["person"]))
            if d.get("direction"):
                clauses.append(
                    "EXISTS(SELECT FROM e5.direction_link WHERE active AND project_id=p.id AND direction_id=%s)"
                )
                vals.append(ident(d["direction"]))
            return page(
                self.many(
                    "SELECT p.* FROM e5.projects p WHERE "
                    + " AND ".join(clauses)
                    + " ORDER BY p.name_key,p.id LIMIT %s OFFSET %s",
                    *vals,
                    n + 1,
                    start,
                ),
                n,
                start,
            )
        if op == "result.list":
            fields(d, "", "q task")
            return page(self.accepted_results(d, n + 1, start), n, start)
        if op == "task.list":
            fields(d, "", "q state person project standalone day roots legacy_key source scope")
            require("legacy_key" in d or not d.keys() & {"source", "scope"}, "invalid_fields")
            return page(self.task_rows(d, n + 1, start), n, start)
        if op == "person.list":
            fields(d, "", "q project")
            q = string(d["q"], 200) if d.get("q") else ""
            pid = ident(d["project"]) if d.get("project") else None
            return page(
                self.many(
                    """SELECT p.*, (SELECT jsonb_agg(jsonb_build_object('role',role,'basis',basis,'responsibility',responsibility))
              FROM e5.role WHERE person_id=p.id AND until_at IS NULL AND project_id=%s) AS suggested_for
              FROM e5.person p WHERE strpos(lower(name),lower(%s))>0 OR EXISTS(SELECT FROM unnest(aliases) a WHERE strpos(lower(a),lower(%s))>0)
              ORDER BY name,id LIMIT %s OFFSET %s""",
                    pid,
                    q,
                    q,
                    n + 1,
                    start,
                ),
                n,
                start,
            )
        if op == "manager.list":
            fields(d)
            return {
                "items": self.many(
                    "SELECT id,label,is_owner FROM e5.manager WHERE enabled ORDER BY label,id"
                ),
                "self": self.actor,
                "provisional": self.provisional,
                "web_authors": self.many(
                    "SELECT id,web_label AS label FROM e5.writer WHERE provisional ORDER BY web_label,id"
                ),
            }
        if op == "direction.list":
            fields(d)
            return page(
                self.many("SELECT * FROM e5.direction ORDER BY name,id LIMIT %s OFFSET %s", n + 1, start),
                n,
                start,
            )
        if op in ("project.get", "task.get", "project.pulse", "series.get"):
            fields(d, "id")
            key = ident(d["id"])
            return self.pulse(key) if op == "project.pulse" else self.detail(op.split(".")[0], key)
        if op == "conversation.get":
            fields(d, "id")
            return self.one(
                """SELECT b.project_id,b.rev,p.name FROM e5.binding b LEFT JOIN e5.projects p ON p.id=b.project_id WHERE conversation_id=%s""",
                ident(d["id"]),
            ) or {"rev": 0, "project_id": None}
        if op == "history":
            fields(d, "kind id")
            self.get(d["kind"], d["id"])
            return self.history(d["id"], n, start)
        if op == "operation.get":
            fields(d, "key operation")
            r = self.one(
                "SELECT answer FROM e5.receipt WHERE manager=%s AND op=%s AND key=%s",
                self.actor,
                string(d["operation"], 64),
                string(d["key"], 128),
            )
            return r["answer"] if r else {"state": "unknown"}
        if op == "evidence.read":
            fields(d, "kind id occurrence", "start length")
            require(callable(self.reader), "source_unavailable")
            off, length = d.get("start", 0), d.get("length", 3000)
            require(type(off) is int and off >= 0 and type(length) is int and 1 <= length <= 10000)
            material = self.materials(d["kind"], ident(d["id"]), occurrence=ident(d["occurrence"]))
            require(material["verified"], "unverified_evidence")
            row = self.one(
                """SELECT occurrence_id,source_kind,source_ref,account_ref,
                           registered,sha256,source_status FROM public.hermes_ext_file_catalog
                           WHERE occurrence_id=%s""",
                d["occurrence"],
            )
            return self.reader(self.p, row, off, length)
        if op in ("evidence.list", "evidence.open"):
            fields(d, "kind id", "q occurrence")
            oid = ident(d.get("occurrence")) if op == "evidence.open" else None
            return self.materials(
                d["kind"], ident(d["id"]), string(d["q"], 200) if d.get("q") else "", oid, n, start
            )
        if op == "home":
            fields(d, "", "day")
            rows = [r for r in self.task_rows(d, None, 0) if not r.get("on_hold")]
            listed = {r["id"] for r in rows}
            groups = {
                "next": [
                    r
                    for r in rows
                    if r["my_turn"] and r["state"] in ("working", "accepted") and not r["blocked"]
                ],
                "running": [r for r in rows if r["hermes_work"] and r["state"] == "working"],
                "waiting": [
                    describe_wait(w)
                    for w in self.many(
                        "SELECT * FROM e5.wait WHERE state IN ('open','partial') ORDER BY check_at NULLS LAST,id"
                    )
                    if w["task_id"] is None or w["task_id"] in listed
                ],
                "decision": [r for r in rows if r["state"] in ("candidate", "review")],
            }
            cards = {k: dict(items=v[:n], count=len(v)) for k, v in groups.items()}
            accepted = self.accepted_results(d, n, 0, home=True)
            total = accepted[0]["total"] if accepted else 0
            for entry in accepted:
                del entry["total"]
            cards["results"] = dict(items=accepted, count=total)
            return cards
        if op == "report.prepare":
            fields(d, "project format")
            require(d["format"] in ("ТЗ", "Повестка", "Итог", "Поручение", "Запрос обратной связи"))
            project = plain(self.detail("project", ident(d["project"])))
            basis = project["pulse"]["decisions"]
            sections = {
                "Цель": "goal",
                "Результат": "outcome",
                "Ограничения": "constraints",
                "Критерии": "criteria",
            }
            body = [d["format"] + " · " + project["name"], "Ревизия " + str(project["pulse"]["revision"])]
            body.extend(
                name + " — " + (project["data"].get(field) or "Не указано")
                for name, field in sections.items()
            )
            body += ["Решения"] + [(v["body"] + " · " + str(v["id"])) for v in basis]
            body += ["Открытые вопросы"] + [
                (v["body"] + " · " + str(v["id"])) for v in project["pulse"]["questions"]
            ]
            return {
                "format": d["format"],
                "id": d["project"],
                "revision": project["pulse"]["revision"],
                "name": project["name"],
                "fields": {
                    k: project["data"].get(k) for k in ("goal", "outcome", "constraints", "criteria")
                },
                "open_questions": project["pulse"]["questions"],
                "body": "\n".join(body),
                "decisions": basis,
                "materials": project["materials"],
                "sent": False,
            }
        raise Rejected("unknown_operation")
