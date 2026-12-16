"""MVP boundaries shared by the isolated stdlib Gateway and the R33 Worker."""

import os
from contextlib import contextmanager
from contextvars import ContextVar


def active():
    return os.environ.get("HERMES_EXT_E5_MVP") == "1"


def permitted(op, args):
    """Keep disabled features inaccessible even with a hand-crafted RPC."""
    if not active():
        return True
    if not isinstance(op, str) or not isinstance(args, dict):
        return False
    if op == "operation.get":
        op = args.get("operation")
        if not isinstance(op, str):
            return False
    if op == "project.create" or op.startswith(("conversation.", "legacy.", "evidence.")):
        return False
    if op == "task.list" and {"source", "scope", "legacy_key"}.intersection(args):
        return False
    data = args.get("data")
    if isinstance(data, dict):
        if op == "project.revise" and "name" in data:
            return False
        evidence = data.get("evidence")
        if isinstance(evidence, dict) and "occurrence" in evidence:
            return False
    return True


def guard_plain(db, conversation_id, project_snapshot):
    """Fresh, binding-free deployment only. Check again under the R33 insert lock.

    The release requires an empty, write-protected binding table. Any evidence
    of a prior bound or unresolved chat on this queue still fails closed.
    """
    from .chat_route import fail

    if (
        project_snapshot
        or db.execute(
            "SELECT 1 FROM meta WHERE key GLOB 'e5:route:*:' || ? LIMIT 1", (conversation_id,)
        ).fetchone()
        or db.execute(
            """SELECT 1 FROM requests WHERE conversation_id=? AND CASE WHEN json_valid(context)
            THEN json_type(context,'$.schema') IS NOT 'integer' OR json_extract(context,'$.schema') IS NOT 1
              OR json_extract(context,'$.project_id') IS NOT NULL
              OR json_type(context,'$.binding_rev') IS NOT NULL
            ELSE 1 END LIMIT 1""",
            (conversation_id,),
        ).fetchone()
    ):
        fail()


# The Worker alone sets this from its existing per-author local receipt DB.
# Never accept row numbers from HTTP, the conversation, or a model.
_EXPECTED = ContextVar("workspace_original_rows", default=frozenset())


@contextmanager
def receipt_scope(ids):
    pin = _EXPECTED.set(frozenset(ids))
    try:
        yield
    finally:
        _EXPECTED.reset(pin)


def receipt_display(db, tip, lineage, display):
    """Select the actual stored row from an equivalent display generation.
    No new rows, aliases, grants or patched row numbers. If proof is missing,
    the Worker still rejects the page using its normal expected_refs check.
    """
    required = {
        int(s[11:])
        for s in _EXPECTED.get()
        if isinstance(s, str)
        and s.startswith("hermes-row:")
        and s[11:].isascii()
        and s[11:].isdigit()
        and len(s) <= 31
    }
    visible = {m.get("_row_id") for m in display}
    missing = required - visible
    if not missing:
        return display
    if not lineage or lineage[-1] != tip or len(lineage) > 100:
        return display
    raw = db._fetch_conversation_rows(
        list(lineage), " AND (active = 1 OR compacted = 1)", with_session_id=True
    )
    by_id = {r["id"]: r for r in raw if not db._is_model_only_row(r)}
    live = db._dedupe_display_generations(raw)
    if {r["id"] for r in live} != visible or not missing.issubset(by_id):
        return display

    def key(r):
        return (
            db._display_dedupe_key(r),
            r["platform_message_id"],
            r["content"],
            r["role"],
            r["timestamp"],
            r["display_kind"],
            r["display_metadata"],
        )

    wanted = {key(by_id[i]): by_id[i] for i in missing}
    if len(wanted) != len(missing):
        return display
    chosen = []
    for current in live:
        previous = wanted.get(key(current))
        if previous is not None:
            if (
                current["id"] in required
                or current["role"] not in ("user", "assistant")
                or current["display_kind"] == "hidden"
            ):
                return display
            chosen.append(previous)
        else:
            chosen.append(current)
    if not required.issubset({r["id"] for r in chosen}):
        return display
    original = db._rows_to_conversation(
        chosen, session_id=tip, include_ancestors=True, repair_alternation=False, include_row_ids=True
    )

    def projection(rows):
        return [
            [
                r.get(k)
                for k in (
                    "role",
                    "message_id",
                    "platform_message_id",
                    "content",
                    "timestamp",
                    "display_metadata",
                    "display_kind",
                    "_compressed_summary",
                )
            ]
            for r in rows
        ]

    if projection(original) != projection(display):
        return display
    return original
