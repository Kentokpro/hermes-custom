"""Shared projections and explicit review for the S7 import. Never read old files here."""

from psycopg.types.json import Jsonb

from .base import calendar_date, fields, ident, require, string


def available(tx):
    from .mvp import active

    if active():
        return False
    # Before compatible readers are installed there is no map; UUID/title search still works.
    if not hasattr(tx, "_legacy_available"):
        tx._legacy_available = tx.one("SELECT to_regclass('e5.legacy_map') IS NOT NULL AS ready")["ready"]
    return tx._legacy_available


def flags(data):
    return data.get("legacy") or {}


def held(meta):
    return any(meta.get(k) for k in ("paused", "archived", "manual_only"))


def in_plan(manager, day):
    # Filter inside SQL, before LIMIT/OFFSET and before calculating counters.
    # A missing optional rule is different from an explicit empty whitelist.
    day = calendar_date(day).isoformat()
    query = """
    NOT EXISTS (SELECT FROM e5.plan p WHERE p.manager=%s AND p.task_id=t.id AND p.day=%s AND p.hidden)
    AND NOT coalesce((t.data->'legacy'->'hidden_for') ? %s, false)
    AND coalesce(t.data#>>'{legacy,paused}', 'false')='false'
    AND coalesce(t.data#>>'{legacy,archived}', 'false')='false'
    AND coalesce(t.data#>>'{legacy,manual_only}', 'false')='false'
    AND NOT EXISTS (
      SELECT FROM (SELECT t.data#>'{legacy,plan_filter}' AS rule) src
      WHERE rule IS NOT NULL AND rule NOT IN ('null'::jsonb, '{}'::jsonb) AND (
        rule->>'manager' IS NULL OR (rule->>'manager'=%s AND (
          coalesce(rule->>'visibility','all')<>'all'
          OR coalesce(rule->>'daily_brief_include','true')<>'true'
          OR (rule ? 'only_dates' AND NOT coalesce((rule->'only_dates') ? %s,false))
          OR coalesce(rule->>'suppressed_until','') >= %s
        ))
      )
    )"""
    return query, [manager, day, manager, manager, day, day]


def aliases(term):
    """The importer escapes reserved offline.invalid. Search both the display ID and exact stored ID."""
    string(term, 4096)
    return [term, "@key:" + term] if term.startswith("@") else [term]


def key_term(tx, term, source=None, scope=None):
    args = [aliases(term), term]
    if not available(tx):
        return "FALSE", []
    filters = [
        "m.task_id=t.id",
        "(m.legacy_key=ANY(%s::text[]) OR m.summary->>'original_key'=%s)",
        "m.disposition<>'excluded'",
    ]
    for field, value in (("source", source), ("scope", scope)):
        if value is not None:
            filters.append(f"m.{field}=%s")
            args.append(string(value, 256))
    return "EXISTS (SELECT FROM e5.legacy_map m WHERE " + " AND ".join(filters) + ")", args


def annotate(tx, rows):
    if not rows or not available(tx):
        return
    by_id = {str(r["id"]): r for r in rows}
    keys = tx.many(
        """SELECT task_id,source,scope,coalesce(summary->>'original_key',legacy_key) AS key,disposition FROM e5.legacy_map
        WHERE task_id=ANY(%s::uuid[]) AND disposition<>'excluded'
        ORDER BY source,scope,legacy_key""",
        list(by_id),
    )
    for k in keys:
        by_id[str(k.pop("task_id"))].setdefault("legacy_keys", []).append(k)


def protect(value, actor):
    """Do not publish another person's exceptions in cards, history, receipts or conflict details."""
    if isinstance(value, list):
        return [protect(v, actor) for v in value]
    if not isinstance(value, dict):
        return value
    answer = {}
    for k, v in value.items():
        if k == "hidden_for":
            if isinstance(v, list) and actor in v:
                answer["hidden_for_me"] = True
        elif k == "hidden" and isinstance(v, list):
            days = [
                i["day"]
                for i in v
                if isinstance(i, dict) and i.get("manager") == actor and isinstance(i.get("day"), str)
            ]
            if days:
                answer["my_hidden_dates"] = sorted(set(days))
        elif k == "plan_filter":
            if isinstance(v, dict) and v.get("manager") == actor:
                answer["my_plan_filter"] = {
                    f: v[f]
                    for f in ("only_dates", "suppressed_until", "visibility", "daily_brief_include")
                    if f in v
                }
        elif k not in ("raw", "legacy_raw"):
            answer[k] = protect(v, actor)
    return answer


def projection(tx, op, d, n, start):
    where = ["TRUE"]
    args = []
    if op == "legacy.history":
        fields(d, "id")
        key = ident(d["id"])
        require(available(tx) and tx.one("SELECT 1 FROM e5.legacy_map WHERE id=%s", key), "not_found")
        rows = tx.many(
            """SELECT map_id,revision AS rev,version,digest,task_id,summary,reason,disposition,basis,at_time
            FROM e5.legacy_history WHERE map_id=%s ORDER BY revision DESC LIMIT %s OFFSET %s""",
            key,
            n + 1,
            start,
        )
        return dict(available=True, items=rows[:n], next=start + n if len(rows) > n else None)
    if op == "legacy.review":
        fields(d, "", "q active_risk source scope")
        where.append("disposition='review'")
        if "active_risk" in d:
            require(type(d["active_risk"]) is bool)
            where.append("active_risk=%s")
            args.append(d["active_risk"])
        if d.get("q"):
            q = string(d["q"], 4096)
            where.append("""(legacy_key=ANY(%s::text[]) OR summary->>'original_key'=%s OR id::text=%s OR task_id::text=%s
                        OR strpos(casefold((summary->>'title') COLLATE pg_catalog."pg_unicode_fast"),%s)>0)""")
            args.extend((aliases(q), q, q, q, q.casefold()))
    else:
        fields(d, "", "legacy_key task source scope")
        require("legacy_key" in d or "task" in d, "invalid_fields")
        where.append("disposition <> 'excluded'")
        if "task" in d:
            where.append("task_id=%s")
            args.append(ident(d["task"]))
        if "legacy_key" in d:
            where.append("(legacy_key=ANY(%s::text[]) OR summary->>'original_key'=%s)")
            args.extend((aliases(d["legacy_key"]), d["legacy_key"]))
    for k in ("source", "scope"):
        if k in d:
            where.append(k + "=%s")
            args.append(string(d[k], 256))
    if not available(tx):
        return dict(available=False, items=[], next=None, total=0, active=0)
    # This view hides restricted entries and exposes a whitelisted summary, never source JSON.
    suffix = " FROM e5.legacy_map WHERE " + " AND ".join(where)
    count = tx.one("SELECT count(*) AS total,count(*) FILTER (WHERE active_risk) AS active" + suffix, *args)
    rows = tx.many(
        """SELECT id,source,scope,legacy_key AS key,version,digest,task_id,disposition,reason,
           revision AS rev,summary,active_risk,basis,run_id"""
        + suffix
        + " ORDER BY active_risk DESC,source,scope,legacy_key,id LIMIT %s OFFSET %s",
        *args,
        n + 1,
        start,
    )
    return dict(available=True, items=rows[:n], next=start + n if len(rows) > n else None, **count)


def restrictions(tx, summary):
    """Reject any unresolved identity/date before treating source exclusions as personal rules."""
    rule, hidden, forever = (summary.get(k) for k in ("plan_filter", "hidden", "hidden_for"))
    require(rule is None or isinstance(rule, dict), "legacy_policy_conflict")
    require(hidden is None or isinstance(hidden, list), "legacy_policy_conflict")
    require(forever is None or isinstance(forever, list), "legacy_policy_conflict")
    people = {ident(v) for v in forever or []}
    exclusions = set()
    for row in hidden or []:
        fields(row, "manager day")
        who = ident(row["manager"])
        people.add(who)
        exclusions.add((who, calendar_date(row["day"])))
    if rule:
        fields(rule, "manager", "only_dates suppressed_until visibility daily_brief_include")
        people.add(ident(rule["manager"]))
        require(rule.get("visibility", "all") in ("hidden", "all"), "legacy_policy_conflict")
        require(type(rule.get("daily_brief_include", True)) is bool, "legacy_policy_conflict")
        if rule.get("suppressed_until") is not None:
            calendar_date(rule["suppressed_until"])
        if "only_dates" in rule:
            require(isinstance(rule["only_dates"], list), "legacy_policy_conflict")
            for day in rule["only_dates"]:
                calendar_date(day)
    if people:
        known = tx.many("SELECT id FROM e5.writer WHERE id=ANY(%s::uuid[]) AND enabled", list(people))
        require(len(known) == len(people), "legacy_policy_conflict")
    return exclusions


def compatible(tx, before, summary, excluded):
    meta = flags(before["data"])
    if "period" in summary:
        require(summary["period"] == before["period"], "legacy_policy_conflict")
    if "series_id" in summary:
        series_id = str(before["series_id"]) if before["series_id"] else None
        require(summary["series_id"] == series_id, "legacy_policy_conflict")
    if before["state"] not in ("done", "cancelled"):
        require(summary.get("state") not in ("completed", "done", "cancelled"), "legacy_policy_conflict")
        for field in ("paused", "archived", "manual_only"):
            require(not summary.get(field) or meta.get(field), "legacy_policy_conflict")
    require(
        set(summary.get("hidden_for") or []) <= set(meta.get("hidden_for") or []), "legacy_policy_conflict"
    )
    if summary.get("plan_filter"):
        require(summary["plan_filter"] == meta.get("plan_filter"), "legacy_policy_conflict")
    if excluded:
        actual = tx.many("SELECT manager,day FROM e5.plan WHERE task_id=%s AND hidden", before["id"])
        require(excluded <= {(str(row["manager"]), row["day"]) for row in actual}, "legacy_policy_conflict")


def resolve_entry(tx, cmd):
    """Perform the choice, revision checks, task mutation and map change in the receipt transaction."""
    tx.human()
    require(not tx.provisional, "identity_unresolved")
    fields(cmd, "key basis data id revision")
    mid = ident(cmd["id"])
    require(available(tx), "not_found")
    item = tx.one("SELECT id,revision AS rev,summary,disposition FROM e5.legacy_map WHERE id=%s", mid)
    require(item, "not_found")
    require(
        type(cmd["revision"]) is int and cmd["revision"] == item["rev"] and item["disposition"] == "review",
        "legacy_changed",
    )
    d = cmd["data"]
    action = d.get("action")
    require(action in ("clarify", "link", "split"), "invalid_fields")
    summary = item["summary"]
    excluded = restrictions(tx, summary)
    if action == "split":
        fields(d, "action title", "original projects due")
        # A separate candidate requires a subsequent, explicit decision to start work.
        candidate = {k: v for k, v in d.items() if k != "action"}
        candidate.setdefault("original", d["title"])
        if "projects" not in candidate and summary.get("projects"):
            # Only proven references. An unresolved legacy alias is retained in the source history.
            project_ids = summary["projects"]
            require(isinstance(project_ids, list), "legacy_policy_conflict")
            known = tx.many(
                "SELECT id FROM e5.projects WHERE id::text=ANY(%s::text[])",
                [pid for pid in project_ids if isinstance(pid, str)],
            )
            candidate["projects"] = [str(row["id"]) for row in known]
        for field, attr in (("goal", "outcome"), ("next_step", "next")):
            if summary.get(field):
                candidate[attr] = summary[field]
        if "due" not in candidate and (summary.get("due_at") or summary.get("due")):
            candidate["due"] = {
                "text": summary.get("due_at") or summary["due"],
                "zone": summary.get("zone") or "Asia/Bangkok",
            }
            if summary.get("due_at"):
                candidate["due"]["instant"] = summary["due_at"]
        series, period = summary.get("series_id"), summary.get("period")
        if series is not None or period is not None:
            require(series and period, "legacy_policy_conflict")
            require(tx.one("SELECT 1 FROM e5.series WHERE id=%s", ident(series)), "legacy_policy_conflict")
            require(
                not tx.one(
                    "SELECT 1 FROM e5.task WHERE series_id=%s AND period=%s", series, string(period, 120)
                ),
                "legacy_policy_conflict",
            )
        _, key, _ = tx.create_task(dict(candidate, intent="candidate", receiver=None))
        meta = {
            k: summary[k]
            for k in ("state", "paused", "archived", "manual_only", "hidden_for", "plan_filter")
            if k in summary
        }
        if meta.get("state") in ("completed", "done", "cancelled"):
            meta["archived"] = True
        meta.update(silenced=True, split_from=mid)
        tx.run(
            "UPDATE e5.task SET data=data||%s,series_id=%s,period=%s WHERE id=%s",
            Jsonb({"legacy": meta}),
            series,
            period,
            key,
        )
        for who, day in excluded:
            tx.run("INSERT INTO e5.plan(manager,task_id,day,hidden) VALUES(%s,%s,%s,true)", who, key, day)
        before = None
        tx.collect("task", key)
    else:
        fields(d, "action task task_revision" + (" changes" if action == "clarify" else ""))
        key = ident(d["task"])
        before = tx.get("task", key)
        require(
            type(d["task_revision"]) is int and d["task_revision"] == before["rev"],
            "version_conflict",
            current=before,
        )
        compatible(tx, before, summary, excluded)
        tx.bump("task", key)
        if action == "clarify":
            fields(d["changes"], "", "title next progress blocker outcome criteria due")
            tx.change_task("task.revise", key, before, d["changes"])
    result = tx.one(
        "SELECT e5.legacy_resolve(%s,%s,%s,%s,%s) AS id", mid, item["rev"], key, tx.actor, tx.basis
    )
    require(str(result["id"]) == key, "legacy_changed")
    return "task", key, before, dict(legacy_entry=mid, resolution=action)
