#!/usr/bin/env python3
"""Read-only plan/status or explicit pinned diagnostic queue insertion.

Queue insertion starts real downloads through the existing background diagnostic
loop after installation. This command never calls Telegram or a model itself.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os
import sys

import psycopg

from legacy_noaudio_recovery import RecoveryError, PINS_SHA256, enqueue, load_pins, plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "status", "queue"))
    parser.add_argument("--dsn", default="dbname=hermes_ext host=/var/run/postgresql")
    parser.add_argument("--pins-sha256")
    selected = parser.add_mutually_exclusive_group()
    selected.add_argument("--message-id", type=int, action="append")
    selected.add_argument("--all-pinned", action="store_true")
    parser.add_argument("--details", action="store_true")
    args = parser.parse_args()
    if os.geteuid() == 0:
        parser.error("Run as ordinary hermes for read-only checks, or ordinary nsbridge for explicit queue insertion.")
    if args.action == "queue" and (args.pins_sha256 != PINS_SHA256 or not (args.message_id or args.all_pinned)):
        parser.error("Queue requires the exact --pins-sha256 and an explicit source selection.")
    if args.action != "queue" and (args.message_id or args.all_pinned or args.pins_sha256):
        parser.error("Read-only commands inspect the fixed manifest; selection flags belong to queue.")
    pins = load_pins()
    options = "-c statement_timeout=15000 -c lock_timeout=5000"
    if args.action != "queue":
        options += " -c default_transaction_read_only=on"
    try:
        with psycopg.connect(args.dsn, options=options) as db:
            if args.action == "queue":
                result = enqueue(db, pins, sorted(pins) if args.all_pinned else args.message_id)
            else:
                db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                rows = plan(db, pins)
                result = {"status": "read_only", "pins_sha256": PINS_SHA256, "sources": len(rows),
                          "queueable": sum(row["queueable"] for row in rows),
                          "source_states": dict(Counter(row["source_status"] for row in rows)),
                          "diagnostic_states": dict(Counter(row["diagnostic"]["state"] if row["diagnostic"] else "absent" for row in rows)),
                          "model_calls": 0, "telegram_calls": 0, "production_changes": False}
                if args.details:
                    result["rows"] = rows
        print(json.dumps(result, ensure_ascii=False, default=str))
        return 0
    except (RecoveryError, psycopg.Error) as error:
        code = str(error) if isinstance(error, RecoveryError) else type(error).__name__
        print(json.dumps({"status": "blocked", "code": code, "model_calls": 0, "telegram_calls_by_cli": 0}))
        return 2


if __name__ == "__main__":
    sys.exit(main())
