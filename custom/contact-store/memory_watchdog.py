#!/usr/bin/env python3
"""Memory watchdog for the installed legacy or independent contact route.

The scheduled default mode retains the existing system_alerts channel. --check
is read-only: no alert inserts, model calls, queue changes or systemctl actions.
No application, model or Hermes agent module is imported.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import json
import logging
import os
from pathlib import Path
import stat
import subprocess
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Asia/Bangkok")
CONFIG = Path("/etc/hermes_ext-contact-handler.json")
LINK = Path("/opt/hermes_ext/contact-store/nscontact")
SERVICE = "hermes_ext-contact-memory.service"
DSN = "dbname=hermes_ext user=hermes host=/var/run/postgresql"
LOG = logging.getLogger("hermes_ext-memory-watchdog")

V2_SCHEMA_SQL = """SELECT to_regclass('public.nscontact_jobs') IS NOT NULL
 AND to_regclass('public.nscontact_attempts') IS NOT NULL
 AND to_regclass('public.nscontact_generations') IS NOT NULL
 AND to_regclass('public.nscontact_executors') IS NOT NULL
 AND to_regclass('public.nscontact_primary_resolutions') IS NOT NULL
 AND EXISTS(SELECT 1 FROM pg_catalog.pg_attribute
   WHERE attrelid=to_regclass('public.nscontact_jobs')
     AND attname='superseded_by_job_id' AND NOT attisdropped)"""

# Counts and IDs of no person are selected. Old/retired generations are history,
# not active failure counters. Pending work may legitimately wait for readiness
# or permission, so age or absence of blocks is never labelled a missing run.
V2_HEALTH_SQL = """WITH scope_jobs AS (
 SELECT j.* FROM public.nscontact_jobs j
 JOIN public.nscontact_generations g ON g.id=j.generation_id
 WHERE j.kind IN ('primary','secondary') AND g.state IN ('building','ready','active')
), current_jobs AS (
 SELECT * FROM scope_jobs WHERE superseded_by_job_id IS NULL
), current_attempts AS (
 SELECT a.* FROM public.nscontact_attempts a
 JOIN current_jobs j ON j.id=a.job_id AND j.attempt_id=a.id
)
SELECT json_build_object(
 'active_generations',(SELECT count(*) FROM public.nscontact_generations WHERE state='active'),
 'building_generations',(SELECT count(*) FROM public.nscontact_generations WHERE state='building'),
 'ready_generations',(SELECT count(*) FROM public.nscontact_generations WHERE state='ready'),
 'executors',(SELECT count(*) FROM public.nscontact_executors),
 'pending_jobs',(SELECT count(*) FROM current_jobs WHERE state='pending'),
 'in_flight_jobs',(SELECT count(*) FROM current_jobs WHERE state IN ('leased','dispatched')),
 'unknown_jobs',(SELECT count(*) FROM current_jobs WHERE state='unknown_outcome'),
 'superseded_unknown_jobs',(SELECT count(*) FROM scope_jobs
      WHERE state='unknown_outcome' AND superseded_by_job_id IS NOT NULL),
 'unknown_current_attempts',(SELECT count(*) FROM current_attempts WHERE state='unknown_outcome'),
 'expired_active_leases',(SELECT count(*) FROM current_jobs WHERE state IN ('leased','dispatched')
      AND (lease_until IS NULL OR lease_until < CURRENT_TIMESTAMP)),
 'unresolved_failed_jobs',(SELECT count(*) FROM current_jobs j WHERE state IN ('failed','rejected')
      AND NOT EXISTS(SELECT 1 FROM current_jobs newer WHERE newer.owner_tg_user_id=j.owner_tg_user_id
          AND newer.peer_tg_user_id=j.peer_tg_user_id AND newer.generation_id=j.generation_id
          AND newer.kind=j.kind AND (newer.created_at,newer.id) > (j.created_at,j.id))),
 'completed_waiting_publication',(SELECT count(*) FROM current_jobs WHERE state='completed')
)"""


class WatchdogError(RuntimeError):
    pass


def safe_json(path, limit):
    path = Path(path)
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_uid != 0 or before.st_mode & 0o022:
        raise WatchdogError("unsafe_configuration")
    if before.st_size > limit:
        raise WatchdogError("oversized_configuration")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
        opened = os.fstat(handle.fileno())
        raw = handle.read(limit + 1)
        after = os.fstat(handle.fileno())
    signature = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns)
    if signature(before) != signature(opened) or signature(opened) != signature(after) or len(raw) > limit:
        raise WatchdogError("configuration_changed_during_read")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise WatchdogError("invalid_configuration")
    return value


def service_state():
    result = subprocess.run(["systemctl", "show", SERVICE,
        "--property=LoadState,ActiveState,SubState,MainPID,Result"],
        check=True, text=True, capture_output=True, timeout=10,
        env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8"})
    return dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)


def deployment():
    unit = service_state()
    installed = LINK.exists() or LINK.is_symlink() or unit.get("LoadState") == "loaded"
    try:
        config = safe_json(CONFIG, 16384)
    except FileNotFoundError:
        if installed:
            raise WatchdogError("installed_v2_configuration_missing") from None
        return {"route": "legacy", "unit": unit}
    enabled = config.get("enabled")
    compression = config.get("compression_enabled")
    if type(enabled) is not bool or type(compression) is not bool:
        raise WatchdogError("invalid_configuration_boolean")
    if not installed and not enabled:
        return {"route": "legacy", "unit": unit}
    paused = not enabled or not compression
    gate = config.get("external_gate_path")
    if gate is not None:
        if not isinstance(gate, str) or not Path(gate).is_absolute():
            raise WatchdogError("invalid_external_gate")
        try:
            gate_value = safe_json(gate, 4096)
        except (OSError, ValueError, WatchdogError):
            raise WatchdogError("external_gate_unavailable") from None
        paused = paused or gate_value.get("enabled") is not True
    return {"route": "contact_v2", "unit": unit, "paused": paused}


def monday_at(now):
    local = now.astimezone(ZONE)
    return (local.date() - timedelta(days=local.weekday())).isoformat()


def inspect(db, state, now):
    local = now.astimezone(ZONE)
    result = {"route": state["route"], "checked_at": local.isoformat(), "issues": [],
              "observations": {}, "model_calls": 0, "queue_rows_changed": 0,
              "services_changed": False, "legacy_history_retained": True}
    if state["route"] == "legacy":
        if local.date() < date(2026, 11, 2) or (local.weekday() == 0 and local.hour < 10):
            result["status"] = "before_weekly_deadline"
            return result
        count = db.execute("""SELECT count(*) FROM memory_weekly_runs
            WHERE (started_at AT TIME ZONE 'Asia/Bangkok')::date >= %s""",
            (monday_at(now),)).fetchone()[0]
        result["observations"]["weekly_runs"] = count
        if not count:
            result["issues"].append("legacy_weekly_run_missing")
    else:
        unit = state["unit"]
        result["observations"].update(service=unit, compression_paused=state["paused"])
        healthy_service = (unit.get("LoadState") == "loaded" and unit.get("ActiveState") == "active"
                           and unit.get("SubState") == "running" and int(unit.get("MainPID") or "0") > 0)
        if not state["paused"] and not healthy_service:
            result["issues"].append("contact_worker_unavailable")
        if not db.execute(V2_SCHEMA_SQL).fetchone()[0]:
            result["issues"].append("contact_schema_missing")
        else:
            counters = db.execute(V2_HEALTH_SQL).fetchone()[0]
            result["observations"]["compression"] = counters
            if counters["unknown_jobs"] or counters["unknown_current_attempts"]:
                result["issues"].append("compression_outcome_requires_review")
            if counters["expired_active_leases"]:
                result["issues"].append("compression_lease_requires_review")
            if counters["unresolved_failed_jobs"]:
                result["issues"].append("compression_failure_requires_review")
        result["limits"] = ["Service state and lease freshness are observations, not semantic acceptance.",
                            "An owner-approved successor changes planning authority; the old provider outcome remains unknown.",
                            "No idle-loop heartbeat exists in this release; no new heartbeat schema is invented.",
                            "Readiness waits, explicit rebuild approval and absence of new blocks are not missing weekly runs."]
    result["status"] = "requires_review" if result["issues"] else "paused" if state.get("paused") else "healthy"
    return result


MESSAGES = {
    "contact_worker_unavailable": "Контактный Memory v2 включён, но hermes_ext-contact-memory.service не работает. Проверьте службу; текущие запросы и очереди не сбрасывались.",
    "contact_schema_missing": "Memory v2: обязательная схема недоступна. Проверьте nscontact; watchdog не запускает миграции.",
    "compression_outcome_requires_review": "Memory v2: обнаружен неизвестный исход сжатия. Требуется сверка сохранённых попыток; автоматический повтор не выполнялся.",
    "compression_lease_requires_review": "Memory v2: у выполняющейся задачи сжатия истёк lease. Проверьте состояние запроса; watchdog не прерывает и не повторяет его.",
    "compression_failure_requires_review": "Memory v2: обнаружена неразрешённая ошибка текущего задания сжатия. Проверьте nscontact status; сохранённые данные не изменялись.",
    "watchdog_check_failed": "Memory watchdog не смог проверить фактическое состояние. Проверьте журнал hermes_ext-memory-watchdog.service; очереди не изменялись.",
}


def publish_alerts(db, report, now):
    """Same existing alert sink, once per issue/week; never delivery or cleanup."""
    week = monday_at(now)
    for issue in report["issues"]:
        if issue == "legacy_weekly_run_missing":
            key = "memory-missing-" + week
            text = "Memory Worker не запускался в запланированную неделю с " + week + ". Проверьте hermes_ext-memory.service"
        else:
            key = "contact-memory-watchdog-" + issue + "-" + week
            text = MESSAGES.get(issue, MESSAGES["watchdog_check_failed"])
        db.execute("INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s) ON CONFLICT DO NOTHING", (key, text))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Read-only status; never create alerts")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    now = datetime.now(ZONE)
    try:
        import psycopg
        state = deployment()
        with psycopg.connect(DSN, options="-c statement_timeout=10000 -c lock_timeout=3000 -c application_name=hermes_ext-memory-watchdog") as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            report = inspect(db, state, now)
            db.rollback()
            if not args.check:
                publish_alerts(db, report, now)
                db.commit()
        report["alerts_written_by_check"] = False
        report["read_only"] = args.check
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
        return 1 if report["issues"] else 0
    except Exception as exc:
        # Identifier only: do not print database credentials or source contents.
        code = str(exc) if isinstance(exc, WatchdogError) else type(exc).__name__
        LOG.error("Watchdog check failed: %s", code)
        print(json.dumps({"status": "check_failed", "code": code, "read_only": args.check,
                          "model_calls": 0, "queue_rows_changed": 0, "services_changed": False}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
