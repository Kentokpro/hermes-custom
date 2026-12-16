"""Queue-side proof of a free conversation. Only the authenticated Gateway can change bindings.

The local token is invalidated BEFORE any write RPC, not after its reply. The
commit check is inside the existing queue transaction. No network calls take
place under SQLite locks. Protected queue restores must invalidate this prefix.
"""

import hashlib
import json
from uuid import UUID, uuid4

PREFIX = "e5:route:1:"


def identity(actor, generation):
    data = [actor.account_id, actor.actor_id, generation]
    return hashlib.sha256(json.dumps(data, ensure_ascii=True).encode()).hexdigest()


def current(db, cid):
    r = db.execute("SELECT value FROM meta WHERE key=?", (PREFIX + cid,)).fetchone()
    return r[0] if r else None


def save(db, cid, value):
    db.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (PREFIX + cid, value))


def parsed(text):
    if not text:
        return {}
    try:
        data = json.loads(text)
        if isinstance(data, dict):
            return data
    except (TypeError, ValueError):
        pass
    return {}


def stamp(kind, revision, **extra):
    return json.dumps(dict(state=kind, rev=revision, nonce=uuid4().hex, **extra), sort_keys=True)


def fail():
    from workspace_gateway.errors import GatewayError

    raise GatewayError("binding_unverified", 503)


def observed(value):
    if not isinstance(value, dict) or "project_id" not in value or type(value.get("rev")) is not int:
        fail()
    pid, rev = value["project_id"], value["rev"]
    if rev < 0 or (pid is not None and (not isinstance(pid, str) or rev == 0)):
        fail()
    if pid is not None:
        try:
            if str(UUID(pid)) != pid:
                fail()
        except ValueError:
            fail()
    return pid, rev


def mutate(store, executor, actor, body):
    d = body["args"]["data"]
    cid = d["conversation"]
    rev = d.get("revision")
    if type(rev) is not int or rev < 0:
        fail()
    key = hashlib.sha256(
        json.dumps([actor.account_id, actor.actor_id, body], sort_keys=True).encode()
    ).hexdigest()
    with store.tx() as db:
        state = parsed(current(db, cid))
        if state.get("state") == "pending" and state.get("key") != key:
            fail()
        token = stamp("pending", rev, key=key)
        save(db, cid, token)
    # A connection loss leaves 'pending'. Reconcile via a fresh observed
    # revision, or the exact same idempotent bind. No implicit retry.
    result = executor.registry(actor, body)
    if isinstance(result, dict) and (
        result.get("ok") is True
        or (
            result.get("ok") is False
            and result.get("error")
            in {
                "binding_changed",
                "not_found",
                "invalid_fields",
                "forbidden",
                "invalid_request",
                "invalid_payload",
                "invalid_context",
                "permission_unavailable",
                "confirmation_required",
                "revision_conflict",
            }
        )
    ):
        with store.tx() as db:
            if current(db, cid) == token:
                # A replayed receipt is not a fresh proof of absence.
                save(db, cid, stamp("unverified", 0))
    return result


def resolve(store, executor, actor, cid, generation):
    with store.db() as db:
        before = current(db, cid)
    state = parsed(before)
    result = executor.registry(actor, {"op": "conversation.get", "args": {"id": cid}})
    who = identity(actor, generation)
    if not isinstance(result, dict) or result.get("ok") is not True:
        if (
            isinstance(result, dict)
            and result.get("ok") is False
            and result.get("error") in {"outcome_unknown", "storage_unavailable"}
            and state.get("state") == "plain"
            and state.get("who") == who
            and type(state.get("rev")) is int
            and state["rev"] >= 0
            and state.get("cid") == cid
            and type(state.get("nonce")) is str
            and len(state["nonce"]) == 32
        ):
            return {}, (before, before)
        fail()
    pid, rev = observed(result.get("value"))
    if state.get("state") == "pending" and rev <= state["rev"]:
        fail()
    if state.get("state") in {"plain", "bound"} and (
        rev < state["rev"] or (rev == state["rev"] and state.get("project") != pid)
    ):
        fail()
    snapshot = {"schema": 2, "project_id": pid, "binding_rev": rev} if pid else {}
    if (
        state.get("cid") == cid
        and state.get("who") == who
        and state.get("rev") == rev
        and state.get("project") == pid
        and state.get("state") == ("bound" if pid else "plain")
    ):
        return snapshot, (before, before)
    return snapshot, (before, stamp("bound" if pid else "plain", rev, who=who, cid=cid, project=pid))


def check_queue(db, cid, route):
    if not route or current(db, cid) != route[0]:
        fail()
    if route[0] != route[1]:
        save(db, cid, route[1])
