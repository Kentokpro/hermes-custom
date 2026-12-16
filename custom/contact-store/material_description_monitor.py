"""Independent progress monitor. Alerts use the existing bot-only outbox.

Never sends messages itself, retries inference, starts workers or releases slots.
"""
import json
import subprocess
from datetime import datetime, timezone
import material_description_resilience as resilience
from material_description_store import maintenance_open, queue_progress

NO_PROGRESS_SECONDS = 900
UNKNOWN_NOTICE_SECONDS = 900
CRITICAL = {'worker_unavailable','broker_unavailable','stalled_unknown_capacity',
            'probe_reconciliation_required','no_progress','provider_auth_blocked','provider_extended_pause','recovery_installation_held'}


def condition(progress, circuit, blocked, worker, broker, pending, age, attempts=None):
    attempts=attempts or {};control=attempts.get('control',{})
    if control.get('dispatch_hold'):return 'recovery_installation_held'
    if worker == 'disabled' or blocked == 'awaiting_visual_quality_acceptance':return 'manually_paused'
    if worker != 'active':return 'worker_unavailable'
    if broker != 'active':return 'broker_unavailable'
    if blocked:return 'provider_auth_blocked'
    if circuit['mode'] == 'reconciliation_required':return 'probe_reconciliation_required'
    if progress['queue_state'] == 'stalled_unknown_capacity':return 'stalled_unknown_capacity'
    if circuit['mode'] == 'open':
        return 'provider_extended_pause' if circuit['failures'] >= resilience.QUICK_FAILURES else 'provider_wait'
    if pending and age >= NO_PROGRESS_SECONDS:return 'no_progress'
    if progress['unknown_slots']:return 'unknown_degraded'
    if control.get('mode')=='paused':return 'reviewed_recovery_paused'
    if attempts.get('quarantined_jobs',0):return 'unknown_retry_quarantined'
    if attempts.get('retry_pending',0) or control.get('mode')=='canary':return 'controlled_recovery'
    return 'normal'


def monitor(db, *, worker='active', broker='active', limit=20):
    if not maintenance_open(db):return {'status':'maintenance_paused','alert_queued':False}
    old,episode,last_alert,reported,last_progress = db.execute('''SELECT condition,episode,
      last_alert_at,reported_unknown,last_progress_at FROM public.hermes_ext_description_recovery_monitor
      WHERE singleton FOR UPDATE''').fetchone()
    now = db.execute('SELECT now()').fetchone()[0]
    progress = queue_progress(db, limit);circuit = resilience.status(db)
    import material_description_attempts as attempt_store
    attempts=attempt_store.status(db)
    blocked = db.execute('SELECT provider_blocked_reason FROM hermes_ext_material_description_scheduler WHERE singleton').fetchone()[0]
    # Pending jobs include partial documents; lack of publications alone is not
    # a stall while new parts are being saved. Unknown work is separately shown.
    pending = db.execute('''SELECT EXISTS(SELECT FROM hermes_ext_contact_materials a
      JOIN conversation_messages m ON m.id=a.message_id
      JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
      LEFT JOIN hermes_ext_material_description_jobs j ON j.message_id=a.message_id AND j.source_version=a.version
      WHERE c.history_enabled AND c.policy='draft_only' AND a.kind=m.media_type
        AND a.original_path IS NOT NULL AND a.source_sha256 IS NOT NULL
        AND a.method IS DISTINCT FROM 'ai:attachment-description'
        AND (a.method='original:retained' OR EXISTS(SELECT FROM hermes_ext_material_description_backfill_scopes b
          WHERE b.owner_tg_user_id=m.owner_tg_user_id AND b.peer_tg_user_id=m.peer_tg_user_id))
        AND (j.message_id IS NULL OR j.state='pending')
        AND NOT EXISTS(SELECT FROM hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version))''').fetchone()[0]
    value = progress['last_part_saved_at'] or progress['last_description_published_at']
    current = datetime.fromisoformat(value) if value else None
    baseline = current or last_progress or now
    age = max(0, (now-baseline).total_seconds())
    state = condition(progress,circuit,blocked,worker,broker,pending,age,attempts)
    unknown = progress['unknown_slots']
    outstanding=unknown+attempts['quarantined_jobs']
    recovered = old in CRITICAL and state not in CRITICAL and current is not None and (last_progress is None or current > last_progress)
    notify = ((state in CRITICAL and state != old) or recovered or
              (state in ('unknown_degraded','unknown_retry_quarantined','reviewed_recovery_paused') and (state!=old or
               (outstanding > reported and (last_alert is None or (now-last_alert).total_seconds() >= UNKNOWN_NOTICE_SECONDS)))))
    # Do not claim recovery simply because a process started or a cooldown ended.
    stored = state if old not in CRITICAL or state in CRITICAL or recovered or state == 'manually_paused' else old
    if notify:
        episode += 1
        titles = {
          'worker_unavailable':'Обработчик описаний не работает.',
          'broker_unavailable':'Брокер описаний не работает.',
          'stalled_unknown_capacity':'Очередь описаний остановлена: все слоты заняты неопределёнными попытками.',
          'probe_reconciliation_required':'Пробный запрос имеет неопределённый исход. Автоповтор приостановлен.',
          'no_progress':'В очереди описаний нет сохранённых частей не менее 15 минут при наличии заданий.',
          'provider_auth_blocked':'Доступ к провайдеру описаний заблокирован. Требуется проверка причины доступа.',
          'provider_extended_pause':'Повторные отказы провайдера: включена длительная пауза и последующая пробная обработка.',
          'unknown_degraded':'Для части неопределённых попыток ещё не подтверждено завершение локального обработчика.',
          'unknown_retry_quarantined':'Ограниченный повтор не дал результата; отдельные задания требуют разбора, остальные могут обрабатываться.',
          'reviewed_recovery_paused':'Контрольное восстановление прежних попыток приостановлено; требуется разбор контрольного результата.',
          'recovery_installation_held':'Восстановление очереди удерживается после ошибки установки; обработчик описаний должен оставаться остановленным.'}
        text = ('Сохранение результатов описаний возобновилось.' if recovered else titles[state])
        text += f" Неопределённых попыток: {unknown}; выполняется: {progress['inflight_slots']}; свободно: {progress['free_slots']}."
        text += f" Ожидают ограниченного повтора: {attempts['retry_pending']}; требуют разбора после повтора: {attempts['quarantined_jobs']}."
        text += (' Готовность всего корпуса ещё не подтверждена.' if recovered else
                 ' Следующий шаг: сверка журнала и завершения локальных попыток; повторы выполняются только по ограниченной политике.' if unknown else
                 ' Следующий шаг: диагностика выделенных заданий; автоматический лимит повторов не повышается.' if state in ('unknown_retry_quarantined','reviewed_recovery_paused') else
                 ' Следующий шаг: проверить установочный receipt и восстановить совместимые службы штатной процедурой.' if state=='recovery_installation_held' else
                 ' Следующий шаг: проверка служб/ошибок; подтверждённые временные отказы восстанавливаются автоматически.')
        db.execute('INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s) ON CONFLICT(alert_key) DO NOTHING',
                   ('description-recovery-'+str(episode),text))
    db.execute('''UPDATE public.hermes_ext_description_recovery_monitor SET condition=%s,episode=%s,
      last_alert_at=CASE WHEN %s THEN now() ELSE last_alert_at END,
      reported_unknown=CASE WHEN %s THEN %s ELSE reported_unknown END,
      last_progress_at=%s,updated_at=now() WHERE singleton''',
      (stored,episode,notify,notify,outstanding,current or baseline))
    return dict(status=state,alert_queued=notify,recovered=recovered,progress=progress,resilience=circuit,attempts=attempts)


def service(name):
    result = subprocess.run(['systemctl','show',name,'--property=ActiveState,UnitFileState'],
                            capture_output=True,text=True,check=True,timeout=10)
    fields = dict(line.split('=',1) for line in result.stdout.splitlines() if '=' in line)
    if fields.get('UnitFileState') == 'disabled' and fields.get('ActiveState') != 'active':return 'disabled'
    return fields.get('ActiveState','unknown')


def main():
    import psycopg
    with psycopg.connect('dbname=hermes_ext host=/var/run/postgresql',options='-c statement_timeout=15000') as db:
        print(json.dumps(monitor(db,worker=service('hermes_ext-descriptions.service'),
            broker=service('hermes_ext-description-broker.service')),default=str))


if __name__ == '__main__':main()
