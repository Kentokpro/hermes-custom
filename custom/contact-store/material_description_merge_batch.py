"""Bounded reduction of committed descriptions with exact saved-attempt replay.

The 24,000-character budget retains its historical definition: the sum of
canonical JSON lengths of the selected nodes, including locators/uncertainties.
The saved next_cursor is authoritative for an existing part in every state.
This module neither changes the ledger nor decides whether a retry is permitted.
"""
from hashlib import sha256

from material_description_contract import (
    ContractError, MAX_MERGE_CHARS, Source, canonical, merge_evidence,
    request_identity,
)

MAX_BATCH_PARTS = 64
SAVED_FIELDS = (
    "input_sha256", "request_id", "next_cursor", "coverage",
    "source_done", "source_complete", "allow_metadata_only",
)


def read_window(job, count, saved=None):
    """Return the exact saved span or the bounded window for a new portion."""
    start = job["reduce_cursor"]
    if (type(start) is not int or type(count) is not int or
            type(job["stage"]) is not int or job["stage"] < 1 or
            not 0 <= start < count):
        raise ContractError("invalid_merge_cursor")
    if saved is None:
        return min(MAX_BATCH_PARTS, count - start)
    end = saved.get("next_cursor")
    if (type(end) is not int or not start < end <= count or
            end - start > MAX_BATCH_PARTS):
        raise ContractError("invalid_saved_merge_span")
    return end - start


def identity(row, job, page):
    source = Source(row["owner"], row["peer"], row["message_id"],
                    row["version"], row["source_sha256"], row["kind"])
    cursor = dict(stage=job["stage"], cursor=job["cursor"],
                  reduce_cursor=job["reduce_cursor"])
    return request_identity(source, job["next_part"], cursor,
                            page["input_sha256"], "reduce")


def build_page(row, job, count, raw, saved=None):
    """Recreate a saved page exactly, or use the same budget for up to 64 nodes."""
    window = read_window(job, count, saved)
    if len(raw) != window:
        raise ContractError("incomplete_merge_level")
    nodes = []
    for offset, (index, result, state) in enumerate(raw):
        if (index != job["reduce_cursor"] + offset or state != "done" or
                not isinstance(result, dict) or result.get("complete") is not True or
                "description" not in result):
            raise ContractError("incomplete_merge_level")
        nodes.append(dict(
            locator=f"description:level:{job['stage'] - 1}:part:{index}",
            text=result["description"],
            uncertainties=result.get("uncertainties", []),
        ))
    page = merge_evidence(nodes, 0, max_parts=MAX_BATCH_PARTS)
    # A first oversized node must not bypass the historical character budget.
    if sum(len(canonical(node)) for node in page["parts"]) > MAX_MERGE_CHARS:
        raise ContractError("merge_evidence_too_large")
    if saved is not None and len(page["parts"]) != window:
        raise ContractError("saved_merge_evidence_changed")
    page["next_cursor"] += job["reduce_cursor"]
    page["done"] = page["next_cursor"] == count
    page["input_sha256"] = sha256(canonical(page).encode("utf-8")).hexdigest()
    if saved is not None:
        expected = dict(
            input_sha256=page["input_sha256"],
            request_id=identity(row, job, page),
            next_cursor=page["next_cursor"],
            coverage=page["coverage"],
            source_done=page["done"],
            source_complete=page["source_complete"],
            allow_metadata_only=page["allow_metadata_only"],
        )
        if (set(saved) != set(SAVED_FIELDS) or
                canonical(saved) != canonical(expected)):
            raise ContractError("saved_merge_evidence_changed")
    return page
