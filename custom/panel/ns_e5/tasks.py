from datetime import datetime
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb

from .base import Rejected, calendar_date, due, fields, ident, new, require, string, when
from .projects import Projects
from .read import describe_wait

DETAILS = "outcome criteria constraints next blocker progress"


def revised_due(value, row, sent):
    """Calendar-only edit in Workspace. Keep the existing wall time or ask about a DST gap/fold."""
    if not isinstance(value, dict) or "keep_time" not in value:
        return due(value, sent)
    fields(value, "text keep_time")
    require(value["keep_time"] is True and row["due_at"] is not None, "invalid_instant")
    zone = row["due_info"]["zone"]
    tz = ZoneInfo(zone)
    old = row["due_at"].astimezone(tz)
    local = datetime.combine(calendar_date(value["text"]), old.time(), tzinfo=tz)
    require(local.replace(fold=0).utcoffset() == local.replace(fold=1).utcoffset(), "ambiguous_instant")
    return due({"text": value["text"], "instant": local.isoformat(), "zone": zone}, sent)


def details(d):
    return {k: string(d[k]) if d[k] is not None else None for k in DETAILS.split() if k in d}


class Tasks(Projects):
    def blocked_by_work(self, key):
        # Apply the same dependency rules to mutations as the visible task list.
        return self.one(
            """SELECT EXISTS(
            SELECT 1 FROM e5.edge e WHERE e.kind='depends' AND NOT e.resolved AND
            ((e.source_kind='task' AND e.source_id=%s) OR EXISTS (
              SELECT 1 FROM e5.task_project l WHERE l.task_id=%s AND l.active AND
               ((e.source_kind='project' AND e.source_id=l.project_id) OR
                (e.source_kind='part' AND e.source_id IN(l.stage_id,l.module_id))))))
            AS blocked""",
            key,
            key,
        )["blocked"]

    def reviewer(self, who):
        if who is None:
            return None
        require(
            self.one("SELECT 1 FROM e5.manager WHERE id=%s AND enabled AND is_owner", ident(who)),
            "owner_required",
        )
        return who

    def parent(self, tid, parent):
        if parent is None:
            return None
        self.get("task", ident(parent))
        path = self.one(
            """WITH RECURSIVE tree AS (
           SELECT id,parent,ARRAY[id] path FROM e5.task WHERE id=%s
           UNION ALL SELECT t.id,t.parent,x.path||t.id FROM e5.task t JOIN tree x ON t.id=x.parent WHERE NOT t.id=ANY(x.path))
           SELECT path FROM tree WHERE id=%s""",
            parent,
            tid,
        )
        if path:
            raise Rejected("cycle", path=[tid] + path["path"])
        self.collect("task", parent)
        return parent

    def create_task(self, d):
        fields(
            d,
            "title original intent",
            "projects parent required responsible next_actor receiver personal priority due related "
            + DETAILS,
        )
        intent = d["intent"]
        require(intent in ("direct", "candidate"), "not_an_instruction")
        if intent == "direct":
            self.human()
        receiver = self.reviewer(d.get("receiver", self.actor if self.is_owner else None))
        personal = self.reviewer(d.get("personal"))
        if personal:
            receiver = personal
        tid = new()
        day, moment, info = due(d.get("due"), self.p.sent)
        projects = d.get("projects", [])
        require(
            isinstance(projects, list) and len(projects) <= 50 and type(d.get("required", True)) is bool
        )
        priority = d.get("priority", 0)
        require(type(priority) is int and -100 <= priority <= 100)
        self.run(
            """INSERT INTO e5.task(id,title,original,author,state,source,data,parent,required,receiver,personal,
          responsible,next_actor,due,due_at,due_info,priority) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            tid,
            string(d["title"], 300),
            string(d["original"]),
            self.actor,
            "accepted" if intent == "direct" else "candidate",
            Jsonb(self.source),
            Jsonb(details(d)),
            self.parent(tid, d.get("parent")),
            d.get("required", True),
            receiver,
            personal,
            ident(d["responsible"]) if d.get("responsible") else None,
            ident(d["next_actor"]) if d.get("next_actor") else None,
            day,
            moment,
            Jsonb(info),
            priority,
        )
        for pid in projects:
            self.link(tid, {"project": ident(pid)})
        effect = {}
        if "related" in d:
            require(intent == "direct", "not_an_instruction")
            effect = self.dependency(
                "task",
                tid,
                dict(target_kind="task", target=ident(d["related"]), kind="related", condition=self.basis),
            )
        return "task", tid, effect

    def link(self, key, d):
        fields(d, "project", "module stage active")
        pid = ident(d["project"])
        self.get("project", pid)
        self.affected.add(pid)
        active = d.get("active", True)
        require(type(active) is bool)
        for kind in ("module", "stage"):
            if d.get(kind):
                part = self.get("part", ident(d[kind]))
                require(str(part["project_id"]) == pid and part["kind"] == kind, "wrong_project")
        self.run(
            """INSERT INTO e5.task_project(task_id,project_id,active,module_id,stage_id) VALUES(%s,%s,%s,%s,%s)
           ON CONFLICT(task_id,project_id) DO UPDATE SET active=excluded.active,module_id=excluded.module_id,stage_id=excluded.stage_id""",
            key,
            pid,
            active,
            d.get("module"),
            d.get("stage"),
        )

    def repeat(self, key, row, d):
        self.human()
        fields(d, "", "period rule due")
        tid = new()
        sid = row["series_id"]
        period = string(d["period"], 120) if d.get("period") else None
        if period and not sid:
            sid = new()
            self.run("INSERT INTO e5.series(id,rule) VALUES(%s,%s)", sid, string(d.get("rule"), 500))
            self.run("UPDATE e5.task SET series_id=%s,period=%s WHERE id=%s", sid, "initial:" + key, key)
        elif period:
            require(not self.get("series", str(sid))["paused"], "series_paused")
            earlier = self.one(
                "SELECT id,number FROM e5.task WHERE series_id=%s AND period=%s", sid, period
            )
            require(not earlier, "duplicate_period", existing=earlier)
        else:
            require("rule" not in d)
            sid = None
        day, instant, info = due(d.get("due"), self.p.sent)
        self.run(
            """INSERT INTO e5.task(id,title,original,author,state,source,data,responsible,receiver,personal,previous,series_id,period,due,due_at,due_info)
          SELECT %s,title,original,%s,'accepted',%s,data-'progress'-'blocker'-'next'-'legacy',responsible,receiver,personal,id,%s,%s,%s,%s,%s
          FROM e5.task WHERE id=%s""",
            tid,
            self.actor,
            Jsonb(self.source),
            sid,
            period,
            day,
            instant,
            Jsonb(info),
            key,
        )
        self.run(
            """INSERT INTO e5.task_project(task_id,project_id,active,module_id,stage_id)
          SELECT %s,project_id,true,module_id,stage_id FROM e5.task_project WHERE task_id=%s AND active""",
            tid,
            key,
        )
        self.collect("task", tid)
        return {
            "created": tid,
            "number": self.get("task", tid)["number"],
            "series": sid,
            "period": period,
            "previous": key,
        }

    def change_task(self, op, key, row, d):
        state = row["state"]
        if op == "task.repeat":
            return self.repeat(key, row, d)
        if op == "task.link":
            self.human()
            self.link(key, d)
            return {}
        if op == "task.reopen":
            self.human()
            fields(d, "next")
            require(state in ("cancelled", "done"), "invalid_transition")
            require(
                not self.one(
                    """SELECT 1 FROM e5.event WHERE subject=%s AND source->'origin'=%s
                    AND source->>'fragment'=%s LIMIT 1""",
                    key,
                    Jsonb(self.source["origin"]),
                    self.source["fragment"],
                ),
                "new_basis_required",
            )
            self.run(
                "UPDATE e5.task SET state='working',current_result=NULL,data=data||%s WHERE id=%s",
                Jsonb({"next": string(d["next"])}),
                key,
            )
            return {}
        require(state not in ("done", "cancelled"), "terminal")
        if op == "task.revise":
            self.human()
            fields(d, "", "title due priority parent required responsible next_actor receiver " + DETAILS)
            require(d)
            if state == "review":
                require(
                    not d.keys() & {"criteria", "outcome", "constraints", "parent", "required"},
                    "return_first",
                )
            priority = d.get("priority", row["priority"])
            require(
                type(priority) is int and -100 <= priority <= 100 and type(d.get("required", True)) is bool
            )
            if "due" in d:
                day, moment, info = revised_due(d["due"], row, self.p.sent)
                self.run(
                    "UPDATE e5.task SET due=%s,due_at=%s,due_info=%s WHERE id=%s",
                    day,
                    moment,
                    Jsonb(info),
                    key,
                )
            if "parent" in d:
                if row["parent"]:
                    self.collect("task", str(row["parent"]))
                self.run("UPDATE e5.task SET parent=%s WHERE id=%s", self.parent(key, d["parent"]), key)
            if "receiver" in d:
                require(not row["personal"], "personal_owner_only")
                self.run("UPDATE e5.task SET receiver=%s WHERE id=%s", self.reviewer(d["receiver"]), key)

            def who(k):
                if k not in d:
                    return row[k]
                return ident(d[k]) if d[k] is not None else None

            self.run(
                """UPDATE e5.task SET title=%s,data=data||%s,priority=%s,required=%s,responsible=%s,next_actor=%s WHERE id=%s""",
                string(d.get("title", row["title"]), 300),
                Jsonb(details(d)),
                priority,
                d.get("required", row["required"]),
                who("responsible"),
                who("next_actor"),
                key,
            )
        elif op == "task.assign":
            self.human()
            fields(d, "person contribution state", "waiting delivered")
            require(d["state"] in ("assigned", "working", "waiting", "delivered", "removed"))
            person = ident(d["person"])
            self.get("person", person)
            self.run(
                """INSERT INTO e5.assignment VALUES(%s,%s,%s,%s,%s,%s,%s)
              ON CONFLICT(task_id,person_id) DO UPDATE SET contribution=excluded.contribution,state=excluded.state,
              waiting=excluded.waiting,delivered=excluded.delivered,basis=excluded.basis""",
                key,
                person,
                string(d["contribution"]),
                d["state"],
                string(d["waiting"]) if d.get("waiting") else None,
                string(d["delivered"]) if d.get("delivered") else None,
                self.basis,
            )
        elif op == "task.transition":
            fields(d, "state")
            target = d["state"]
            allowed = {
                "candidate": ("accepted", "cancelled"),
                "accepted": ("working", "waiting", "cancelled"),
                "working": ("waiting", "cancelled"),
                "waiting": ("working", "cancelled"),
                "review": ("cancelled",),
            }
            require(target in allowed.get(state, ()), "invalid_transition")
            if target in ("accepted", "cancelled"):
                self.human()
            if target == "waiting":
                require(self.waits("task", key), "no_wait")
            if target == "working":
                require(not self.blocked_by_work(key) and not row["data"].get("blocker"), "blocked")
            if target == "cancelled":
                if state == "review":
                    self.verdict(key, row["current_result"], "supersede")
                self.stop_checks(key)
            self.run("UPDATE e5.task SET state=%s,checked_at=clock_timestamp() WHERE id=%s", target, key)
        elif op == "task.check":
            self.human()
            fields(d)
            self.run("UPDATE e5.task SET checked_at=clock_timestamp() WHERE id=%s", key)
        else:
            raise Rejected("unknown_operation")
        return {}

    def stop_checks(self, key):
        self.run(
            """UPDATE e5.wait SET check_at=NULL,state='cancelled',changed_at=clock_timestamp()
                WHERE task_id=%s AND state IN ('open','partial')""",
            key,
        )

    def plan(self, key, d):
        fields(d, "hidden day")
        self.human()
        require(type(d["hidden"]) is bool)
        self.run(
            "INSERT INTO e5.plan VALUES(%s,%s,%s,%s) ON CONFLICT(manager,task_id,day) DO UPDATE SET hidden=excluded.hidden",
            self.actor,
            key,
            calendar_date(d["day"]),
            d["hidden"],
        )

    def wait_policy(self, policy):
        fields(policy, "", "interval_hours maximum hours escalate")
        for field, minimum in (("interval_hours", 1), ("maximum", 0)):
            if field in policy:
                require(type(policy[field]) is int and policy[field] >= minimum)
        for field in ("hours", "escalate"):
            if field in policy:
                string(policy[field], 500)
        return Jsonb(policy)

    def wait(self, op, kind, key, row, d):
        require(row["state"] not in ("completed", "done", "cancelled", "candidate"), "terminal")
        if op == "wait.record":
            fields(d, "party subject", "transferred_at promised_at check_at method policy")
            wid = new()
            if d.get("policy") or d.get("method"):
                self.human()
            policy = self.wait_policy(d.get("policy", {}))
            self.run(
                """INSERT INTO e5.wait(id,project_id,task_id,party,subject,transferred_at,promised_at,check_at,method,policy,state,basis)
              VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'open',%s)""",
                wid,
                key if kind == "project" else None,
                key if kind == "task" else None,
                string(d["party"], 200),
                string(d["subject"]),
                when(d.get("transferred_at")),
                when(d.get("promised_at")),
                when(d.get("check_at")),
                string(d["method"]) if d.get("method") else None,
                policy,
                self.basis,
            )
        else:
            fields(d, "wait state", "received remaining check_at promised_at method policy")
            wid = ident(d["wait"])
            old = self.one("SELECT * FROM e5.wait WHERE id=%s", wid)
            require(
                old and str(old[kind + "_id"]) == key and old["state"] in ("open", "partial"), "wrong_wait"
            )
            state = d["state"]
            require(state in ("open", "partial", "received", "cancelled"))
            require(state != "open" or old["state"] == "open", "partial_outstanding")
            received = old["received"]
            if state in ("partial", "received"):
                received = string(d.get("received", received if state == "partial" else None))
                require(
                    received.casefold().rstrip("!. ") not in ("готово", "выполнено", "done", ""),
                    "evidence_required",
                )
            if state == "open":
                require(not d.get("received") and not d.get("remaining"), "select_partial_or_received")
            if state == "received":
                require(
                    not d.get("remaining") and (old["state"] != "partial" or received != old["received"]),
                    "partial_outstanding",
                )
            remaining = None
            if state == "partial":
                remaining = string(d.get("remaining", old["remaining"]))
            if state == "cancelled" or "policy" in d or "method" in d:
                self.human()
            check = when(d["check_at"]) if "check_at" in d else old["check_at"]
            promised = when(d["promised_at"]) if "promised_at" in d else old["promised_at"]
            method = d.get("method", old["method"])
            self.run(
                """UPDATE e5.wait SET state=%s,received=%s,remaining=%s,check_at=%s,promised_at=%s,
                   method=%s,policy=%s,changed_at=clock_timestamp(),basis=%s WHERE id=%s""",
                state,
                received,
                remaining,
                check if state in ("open", "partial") else None,
                promised,
                string(method) if method is not None else None,
                self.wait_policy(d.get("policy", old["policy"])),
                self.basis,
                wid,
            )
            if kind == "task" and row["state"] == "waiting" and not self.waits(kind, key):
                self.run("UPDATE e5.task SET state='working' WHERE id=%s", key)
        current = describe_wait(self.one("SELECT * FROM e5.wait WHERE id=%s", wid))
        return {"wait": wid, "control": current["control"], "external_actions": 0}

    def verdict(self, key, version, action):
        self.run(
            "INSERT INTO e5.verdict(task_id,version,manager,basis,action) VALUES(%s,%s,%s,%s,%s)",
            key,
            version,
            self.actor,
            self.basis,
            action,
        )

    def check_evidence(self, key, proof):
        fields(proof, "", "text occurrence sha256")
        if "occurrence" in proof:
            result = self.materials("task", key, occurrence=ident(proof["occurrence"]))
            require(
                result["verified"] and result["items"][0]["sha256"] == string(proof.get("sha256"), 64),
                "unverified_evidence",
            )
        else:
            require(
                set(proof) == {"text"}
                and string(proof["text"]).casefold().rstrip("!. ")
                not in ("готово", "выполнено", "done", ""),
                "evidence_required",
            )

    def result(self, op, key, row, d):
        require(row["state"] in ("accepted", "working", "waiting", "review"), "invalid_transition")
        personal = False
        if op in ("result.submit", "task.personal"):
            fields(d, "summary evidence", "limitations")
            personal = op == "task.personal"
            if personal:
                self.human()
                require(
                    str(row["personal"]) == self.actor and row["state"] != "review", "personal_owner_only"
                )
            self.check_evidence(key, d["evidence"])
            version = self.one("SELECT coalesce(max(version),0)+1 n FROM e5.result WHERE task_id=%s", key)[
                "n"
            ]
            if row["state"] == "review":
                self.verdict(key, row["current_result"], "supersede")
            self.run(
                """INSERT INTO e5.result(task_id,version,author,via_hermes,summary,evidence,limitations,criteria)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",
                key,
                version,
                self.actor,
                self.p.via_hermes,
                string(d["summary"]),
                Jsonb(d["evidence"]),
                string(d["limitations"]) if d.get("limitations") else None,
                Jsonb({k: row["data"].get(k) for k in ("criteria", "constraints", "outcome")}),
            )
            self.run("UPDATE e5.task SET current_result=%s,state='review' WHERE id=%s", version, key)
            if not personal:
                return {"version": version, "pending_acceptance": True}
            op = "result.accept"
        else:
            fields(d, "version")
            self.human()
            version = d["version"]
            require(
                type(version) is int and row["state"] == "review" and version == row["current_result"],
                "obsolete_result",
                current=row["current_result"],
            )
            require(str(row["receiver"]) == self.actor and self.is_owner, "receiver_required")
        if op == "result.return":
            self.verdict(key, version, "return")
            self.run(
                "UPDATE e5.task SET state='working',data=data||%s WHERE id=%s",
                Jsonb({"next": self.basis}),
                key,
            )
        else:
            if not personal:
                self.check_evidence(
                    key,
                    self.one(
                        "SELECT evidence FROM e5.result WHERE task_id=%s AND version=%s", key, version
                    )["evidence"],
                )
            require(
                not self.one("SELECT 1 FROM e5.task WHERE parent=%s AND required AND state<>'done'", key),
                "unfinished_children",
            )
            require(
                not self.blocked_by_work(key)
                and not self.waits("task", key)
                and not row["data"].get("blocker"),
                "unresolved_conditions",
            )
            self.verdict(key, version, "accept")
            self.run("UPDATE e5.task SET state='done',checked_at=clock_timestamp() WHERE id=%s", key)
            self.stop_checks(key)
        return {"version": version, "pending_acceptance": False}
