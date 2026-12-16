from psycopg.types.json import Jsonb

from .base import Rejected, fields, ident, namekey, new, require, string, strings
from .read import Reader


class Projects(Reader):
    def name_available(self, name):
        label, norm = namekey(name)
        other = self.one(
            "SELECT project_id FROM public.hermes_ext_projects WHERE name_key=%s UNION SELECT project_id FROM e5.alias WHERE normalized=%s",
            norm,
            norm,
        )
        require(not other, "existing_project", match=other)
        return label, norm

    def profile_values(self, d):
        profile = {}
        for k in ("goal", "outcome", "criteria", "constraints", "context", "next", "conclusion"):
            if k in d:
                profile[k] = string(d[k]) if d[k] is not None else None
        return profile

    def create_project(self, d):
        self.human()
        fields(d, "name", "kind goal outcome criteria constraints context next")
        name, norm = self.name_available(d["name"])
        pid = new()
        require(d.get("kind") in ("finite", "ongoing", None))
        self.run(
            "INSERT INTO public.hermes_ext_projects(project_id,name,name_key,created_by) VALUES(%s,%s,%s,%s)",
            pid,
            name,
            norm,
            self.telegram,
        )
        self.run(
            "INSERT INTO e5.profile(project_id,rev,kind,state,data) VALUES(%s,1,%s,'draft',%s)",
            pid,
            d.get("kind"),
            Jsonb(self.profile_values(d)),
        )
        return "project", pid, {}

    def change_project(self, op, key, row, d):
        self.human()
        if op == "project.revise":
            fields(d, "", "kind goal outcome criteria constraints context next alias name")
            require(d)
            if "name" in d:
                label, norm = self.name_available(d["name"])
                # Optional owner-approved routine. No table-wide UPDATE on 017.
                require(
                    self.one(
                        "SELECT to_regprocedure('e5.rename_project(uuid,text,text,text)') IS NOT NULL available"
                    )["available"],
                    "rename_not_enabled",
                )
                self.run("SELECT e5.rename_project(%s,%s,%s,%s)", key, row["name_key"], label, norm)
                self.run("INSERT INTO e5.alias VALUES(%s,%s,%s)", row["name_key"], row["name"], key)
            if "alias" in d:
                alias, norm = self.name_available(d["alias"])
                self.run("INSERT INTO e5.alias VALUES(%s,%s,%s)", norm, alias, key)
            kind = d.get("kind", row["kind"])
            require(kind in ("finite", "ongoing", None))
            self.run(
                "UPDATE e5.profile SET kind=%s,data=data||%s WHERE project_id=%s",
                kind,
                Jsonb(self.profile_values(d)),
                key,
            )
        elif op == "project.archive":
            fields(d, "archived")
            require(type(d["archived"]) is bool)
            self.run("UPDATE e5.profile SET archived=%s WHERE project_id=%s", d["archived"], key)
        elif op == "project.check":
            fields(d, "", "impact_revision")
            latest = self.one(
                """SELECT seq,subject FROM e5.event WHERE affected @> ARRAY[%s]::uuid[]
                   ORDER BY seq DESC LIMIT 1""",
                key,
            )
            revision = latest["seq"] if latest else 0
            # S5 checks without a pulse revision can only attest to the project's own last edit.
            if "impact_revision" in d:
                valid = type(d["impact_revision"]) is int and revision == d["impact_revision"]
            else:
                valid = not latest or str(latest["subject"]) == key
            require(valid, "review_impact", revision=revision)
            self.run("UPDATE e5.profile SET checked_at=clock_timestamp() WHERE project_id=%s", key)
        elif op == "project.transition":
            fields(d, "state", "conclusion impact_revision disposition")
            state = d["state"]
            allowed = {
                "unknown": ("draft", "active", "paused", "completed", "cancelled"),
                "draft": ("active", "cancelled"),
                "active": ("paused", "completed", "cancelled"),
                "paused": ("active", "completed", "cancelled"),
                "cancelled": ("active",),
                "completed": ("active",),
            }
            require(not row["archived"] and state in allowed[row["state"]], "invalid_transition")
            if state in ("paused", "completed", "cancelled"):
                pulse = self.pulse(key)
                require(
                    type(d.get("impact_revision")) is int and pulse["revision"] == d["impact_revision"],
                    "review_impact",
                    impact=pulse,
                )
                unresolved = (
                    any(pulse["counts"][k] for k in ("available", "waiting", "dated", "review"))
                    or pulse["waits"]
                    or pulse["dependencies"]
                    or pulse["questions"]
                )
                if unresolved and state in ("completed", "cancelled"):
                    string(d.get("disposition"))
            if state == "completed":
                string(d.get("conclusion"))
                require(row["kind"] is not None, "project_type_required")
            self.run(
                "UPDATE e5.profile SET state=%s,data=data||%s,checked_at=clock_timestamp() WHERE project_id=%s",
                state,
                Jsonb(self.profile_values(d)),
                key,
            )
        elif op == "project.direction":
            fields(d, "name", "main active")
            label, norm = namekey(d["name"])
            active = d.get("active", True)
            main = d.get("main", False)
            require(type(active) is bool and type(main) is bool and (active or not main))
            self.run(
                "INSERT INTO e5.direction VALUES(%s,%s,%s) ON CONFLICT(normalized) DO NOTHING",
                new(),
                label,
                norm,
            )
            did = self.one("SELECT id FROM e5.direction WHERE normalized=%s", norm)["id"]
            if main:
                self.run("UPDATE e5.direction_link SET main=false WHERE project_id=%s AND main", key)
            self.run(
                "INSERT INTO e5.direction_link VALUES(%s,%s,%s,%s) ON CONFLICT(project_id,direction_id) DO UPDATE SET active=excluded.active,main=excluded.main",
                key,
                did,
                main,
                active,
            )
        elif op == "role.confirm":
            fields(d, "person role", "responsibility remove")
            person = ident(d["person"])
            self.get("person", person)
            role = string(d["role"], 100)
            self.run(
                "UPDATE e5.role SET until_at=clock_timestamp() WHERE project_id=%s AND person_id=%s AND role=%s AND until_at IS NULL",
                key,
                person,
                role,
            )
            if d.get("remove") is not True:
                self.run(
                    "INSERT INTO e5.role(project_id,person_id,role,responsibility,basis) VALUES(%s,%s,%s,%s,%s)",
                    key,
                    person,
                    role,
                    string(d.get("responsibility")),
                    self.basis,
                )
            self.affected.add(person)
        elif op == "part.save":
            fields(d, "kind title state", "part responsible entry exit checkpoint outcome")
            require(
                d["kind"] in ("stage", "module")
                and d["state"] in ("planned", "active", "paused", "completed", "cancelled")
            )
            pid = ident(d["part"]) if d.get("part") else new()
            if d.get("part"):
                part = self.get("part", pid)
                require(str(part["project_id"]) == key and part["kind"] == d["kind"], "wrong_project")
            if d["state"] == "active":
                require(not self.dependencies("part", pid), "blocked")
            if d["state"] == "completed":
                string(d.get("outcome"))
            details = {k: string(d[k]) for k in ("entry", "exit", "checkpoint", "outcome") if d.get(k)}
            self.run(
                """INSERT INTO e5.part(id,project_id,kind,title,state,details,responsible) VALUES(%s,%s,%s,%s,%s,%s,%s)
              ON CONFLICT(id) DO UPDATE SET title=excluded.title,state=excluded.state,details=excluded.details,
               responsible=excluded.responsible,rev=e5.part.rev+1""",
                pid,
                key,
                d["kind"],
                string(d["title"], 240),
                d["state"],
                Jsonb(details),
                ident(d["responsible"]) if d.get("responsible") else None,
            )
            self.affected.add(pid)
            return {"part": pid}
        else:
            raise Rejected("unknown_operation")
        return {}

    def add_person(self, d):
        self.human()
        fields(d, "name", "aliases categories identity")
        pid = new()
        self.run(
            "INSERT INTO e5.person(id,name,aliases,categories) VALUES(%s,%s,%s,%s)",
            pid,
            string(d["name"], 180),
            strings(d.get("aliases", [])),
            strings(d.get("categories", [])),
        )
        if "identity" in d:
            identity = d["identity"]
            fields(identity, "channel account external_id")
            self.run(
                "INSERT INTO e5.person_identity VALUES(%s,%s,%s,%s,%s)",
                *[string(identity[k], 128) for k in ("channel", "account", "external_id")],
                pid,
                self.basis,
            )
        return "person", pid, {}

    def dependency(self, kind, key, d):
        self.human()
        fields(d, "", "target_kind target kind condition edge proof")
        if "edge" in d:
            e = self.one(
                "UPDATE e5.edge SET proof=%s,resolved=true WHERE id=%s AND source_kind=%s AND source_id=%s AND NOT resolved RETURNING *",
                string(d.get("proof")),
                ident(d["edge"]),
                kind,
                key,
            )
            require(e, "edge_missing")
            self.collect(e["target_kind"], str(e["target_id"]))
            if e["kind"] == "depends":
                self.affected_by_dependency(kind, key)
            return {"edge": d["edge"]}
        target = ident(d.get("target"))
        tk = d.get("target_kind")
        require(tk in ("project", "part", "task") and kind in ("project", "part", "task"))
        self.get(tk, target)
        self.collect(tk, target)
        require((kind, key) != (tk, target), "cycle", path=[key, key])
        require(d.get("kind") in ("depends", "related"))
        if d["kind"] == "depends":
            self.affected_by_dependency(kind, key)
            path = self.one(
                """WITH RECURSIVE paths(k,node,path) AS (
                SELECT %s::text,%s::uuid,ARRAY[%s::uuid]
                UNION ALL SELECT e.target_kind,e.target_id,x.path||e.target_id FROM paths x JOIN e5.edge e
                ON e.source_id=x.node AND e.source_kind=x.k
                WHERE e.kind='depends' AND NOT e.resolved AND NOT e.target_id=ANY(x.path))
                SELECT path FROM paths WHERE k=%s AND node=%s LIMIT 1""",
                tk,
                target,
                target,
                kind,
                key,
            )
            if path:
                raise Rejected("cycle", path=[key] + path["path"])
        edge = new()
        self.run(
            """INSERT INTO e5.edge(id,kind,source_kind,source_id,target_kind,target_id,condition,basis)
             VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",
            edge,
            d["kind"],
            kind,
            key,
            tk,
            target,
            string(d.get("condition")),
            self.basis,
        )
        return {"edge": edge}

    def affected_by_dependency(self, kind, key):
        """A project or stage blocker can change what is possible in another linked project."""
        if kind not in ("project", "part"):
            return
        rows = self.many(
            """SELECT DISTINCT scope.task_id,scope.project_id FROM e5.task_project l
               JOIN e5.task_project scope ON scope.task_id=l.task_id AND scope.active
               WHERE l.active AND ((%s='project' AND l.project_id=%s)
                   OR (%s='part' AND %s IN(l.module_id,l.stage_id)))""",
            kind,
            key,
            kind,
            key,
        )
        for row in rows:
            self.affected.update((str(row["task_id"]), str(row["project_id"])))

    def bind(self, d):
        self.human()
        fields(d, "conversation project revision")
        cid = ident(d["conversation"])
        pid = ident(d["project"]) if d["project"] else None
        before = self.read("conversation.get", {"id": cid})
        require(type(d["revision"]) is int and d["revision"] == before["rev"], "binding_changed")
        if before["project_id"]:
            self.affected.add(str(before["project_id"]))
        if pid:
            self.get("project", pid)
            self.affected.add(pid)
        self.run(
            """INSERT INTO e5.binding(conversation_id,project_id,rev,manager) VALUES(%s,%s,1,%s)
           ON CONFLICT(conversation_id) DO UPDATE SET project_id=excluded.project_id,rev=e5.binding.rev+1,
           manager=excluded.manager,changed_at=clock_timestamp()""",
            cid,
            pid,
            self.actor,
        )
        return cid, before, self.read("conversation.get", {"id": cid})
