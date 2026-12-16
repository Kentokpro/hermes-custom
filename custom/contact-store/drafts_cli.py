#!/usr/bin/env python3
"""Restricted application-role broker. No Telegram, model or credential access."""
import argparse
import json
import sys
import psycopg
from psycopg.rows import dict_row
from queue_api import next_candidate, finish
from nscontact import reply_queue


def complete_model_result(db, candidate_id, candidate_lease, job_id, job_lease, payload):
    """Two commits: the model receipt survives a failing draft transition."""
    if db.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError("result_recording_requires_idle_connection")
    args = (db, candidate_id, candidate_lease, job_id, job_lease)
    with db.transaction():
        result = reply_queue.record_result(*args, payload, defer_publication=True)
    if result.get("status") == "result_recorded":
        with db.transaction():
            result = reply_queue.finalize_recorded_result(*args)
    return result


def json_input():
    value = sys.stdin.read(16 * 1024 * 1024 + 1)
    if len(value) > 16 * 1024 * 1024:
        raise ValueError("model_result_envelope_too_large")
    result = json.loads(value)
    if not isinstance(result, dict):
        raise ValueError("invalid_model_result_envelope")
    return result


def main():
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["next", "save", "fail", "sent", "model-dispatch",
        "model-result", "heartbeat", "fresh-context", "demand-secondary"])
    p.add_argument("--id", type=int)
    p.add_argument("--lease")
    p.add_argument("--job-id")
    p.add_argument("--job-lease")
    p.add_argument("--preview-id", type=int)
    a = p.parse_args()
    if a.action != "next" and (not a.id or not a.lease):
        p.error("id and lease required")
    independent = a.action in ("model-dispatch", "model-result", "heartbeat", "fresh-context", "demand-secondary")
    if independent and (not a.job_id or not a.job_lease):
        p.error("job-id and job-lease required")
    if a.action == "sent":
        p.error("Delivery status is owned by the Telegram bridge")
    # Commit precedes the dispatch receipt printed to the worker.
    with psycopg.connect("dbname=hermes_ext user=hermes_ext_app host=/var/run/postgresql", row_factory=dict_row) as db:
        if a.action == "next":
            result = {"candidate": next_candidate(db)}
        elif not independent:
            body = sys.stdin.read(3001) if a.action == "save" else None
            result = {"status": finish(db, a.id, a.lease, body), "id": a.id}
        else:
            args = (db, a.id, a.lease, a.job_id, a.job_lease)
            if a.action == "model-dispatch":
                result = reply_queue.dispatch(*args, json_input())
            elif a.action == "model-result":
                result = complete_model_result(*args, json_input())
            elif a.action == "fresh-context":
                result = reply_queue.fresh_context(*args)
            elif a.action == "demand-secondary":
                result = reply_queue.demand_secondary(*args, json_input())
            else:
                result = reply_queue.heartbeat(*args)
    print(json.dumps(result, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
