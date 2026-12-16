#!/usr/bin/env python3
"""Record alert if oneshot fails before it can record a run."""
import psycopg
from datetime import datetime,timezone
with psycopg.connect("dbname=hermes_ext user=hermes host=/var/run/postgresql") as db:
 key="memory-unit-failed-"+datetime.now(timezone.utc).strftime("%Y-%m-%dT%H")
 db.execute("""INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s)
 ON CONFLICT DO NOTHING""",(key,"HermesExt Memory Worker завершился с ошибкой systemd; проверьте journalctl -u hermes_ext-memory.service"))
