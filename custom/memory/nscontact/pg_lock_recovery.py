"""Durable, bounded local attempts independent of the model-attempt budget."""
from __future__ import annotations

from datetime import datetime, timedelta
import uuid

from .store import Store, StoreError, _json

DELAYS = (30, 30, 60, 120, 240, 300)
MAX_ATTEMPTS = len(DELAYS) + 1
WINDOW = timedelta(minutes=20)
LOCK_LIMIT_MS = 60000


class LocalFenceLost(StoreError):
    def __init__(self):
        super().__init__('local_pg_attempt_no_longer_current')


def _safe_diagnostics(data):
    data = data or {}
    allowed = {}
    for key in ('wait_ms','waited_ms','relation_oid','blocker_pid','backend_pid','duration_ms'):
        if type(data.get(key)) is int and 0 <= data[key] <= 2**31-1:
            allowed[key] = data[key]
    if isinstance(data.get('blocker_pids'), (list, tuple)):
        allowed['blocker_pids'] = [p for p in data['blocker_pids'] if type(p) is int and 0 < p <= 2**31-1][:4]
    for key in ('lock_type','wait_event','lock_mode'):
        value = data.get(key)
        if isinstance(value,str) and value.isascii() and value.replace('_','').isalnum() and len(value)<=60:
            allowed[key]=value
    return allowed


def _stage(value):
    if not isinstance(value,str) or not 1 <= len(value) <= 80 or not value.isascii() or not value.replace('_','').isalnum():
        raise ValueError('invalid_local_recovery_stage')
    return value


class LocalRecovery:
    """Each attempt is committed before blocking work. No wait holds a DB transaction.

    A PostgreSQL session identity protects live preflights and allows immediate
    recognition of a dead worker after restart. The token also fences a late
    callback. Phase rows are independent of the family/source rows they protect.
    """
    def __init__(self, conn, *, clock=None):
        self.conn = conn
        self.store = Store(conn)
        self.clock = clock

    def _now(self):
        return self.clock() if self.clock else datetime.fromisoformat(self.store._one('SELECT clock_timestamp() AS now')['now'])

    def _checkpoint(self, query, args):
        row = self.store._one(query,args)
        if row:
            for key in ('started_at','deadline','next_due_at','attempt_at'):
                if row.get(key):
                    row[key]=datetime.fromisoformat(row[key])
        return row

    def _row(self, family_id, phase, lock=''):
        if phase not in ('dispatch','publish') or lock not in ('',' FOR UPDATE',' FOR UPDATE SKIP LOCKED'):
            raise ValueError('invalid_local_recovery_phase')
        return self._checkpoint(
            'SELECT * FROM public.nscontact_pg_recovery WHERE family_id=%s AND phase=%s'+lock, (family_id,phase))

    def remaining_ms(self, run):
        return max(0, int((run['deadline'] - self._now()).total_seconds()*1000))

    @staticmethod
    def _result(row, status):
        return {**row, 'status':status}

    def _event(self,row,now,stage,outcome,details):
        self.store._rows('''INSERT INTO public.nscontact_pg_recovery_events
            (token,family_id,phase,work_id,attempt,attempt_at,finished_at,stage,outcome,diagnostics)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
            (row['token'],row['family_id'],row['phase'],row['work_id'],row['attempt'],row['attempt_at'],
             now,stage,outcome,_json(details)))

    def _stop_or_defer(self,row,now,stage,details):
        expired = now >= row['deadline']
        stopped = expired or row['attempt'] >= MAX_ATTEMPTS
        state = 'stopped' if stopped else 'waiting'
        due = None if stopped else min(row['deadline'], now + timedelta(seconds=DELAYS[row['attempt']-1]))
        if row['token']:
            self._event(row,now,stage,state,details)
        fresh=self._checkpoint('''UPDATE public.nscontact_pg_recovery SET state=%s, token=NULL,
            next_due_at=%s, last_stage=%s, last_diagnostics=%s WHERE family_id=%s AND phase=%s RETURNING *''',
            (state,due,stage,_json(details),row['family_id'],row['phase']))
        return self._result(fresh,state)

    def begin(self,family_id,phase,work_id):
        work_id=str(uuid.UUID(str(work_id)))
        with self.conn.transaction():
            row=self._row(family_id,phase,' FOR UPDATE SKIP LOCKED')
            if not row:
                if self._row(family_id,phase) is None:
                    raise StoreError('local_pg_checkpoint_missing')
                return {'status':'busy','phase':phase,'family_id':str(family_id)}
            now=self._now()
            if row['state'] in ('waiting','running'):
                if row['work_id']!=work_id:
                    return self._result(row,'busy')
                if now>=row['deadline']:
                    return self._stop_or_defer(row,now,row['last_stage'] or phase,
                        dict(row['last_diagnostics'] or {},deadline_expired=True))
                if row['state']=='running':
                    alive=self.store._one('SELECT 1 AS ok FROM pg_catalog.pg_stat_activity WHERE pid=%s AND backend_start=%s',
                        (row['owner_pid'],row['owner_start']))
                    if alive:
                        return self._result(row,'busy')
                    return self._stop_or_defer(row,now,'worker_restart',{'previous_session_ended':True})
                if now<row['next_due_at']:
                    return self._result(row,'waiting')
            elif row['state']=='stopped':
                return self._result(row,'stopped')
            elif row['state']=='done' and row['work_id']==work_id:
                return self._result(row,'done')
            if phase=='dispatch' and not self.store._one("""SELECT 1 FROM public.nscontact_recovery_slots
                    WHERE id=%s AND family_id=%s AND state='pending'""",(work_id,family_id)):
                return self._result(row,'busy')
            continued=row['state']=='waiting'
            start=row['started_at'] if continued else now
            attempt=row['attempt']+1 if continued else 1
            token=str(uuid.uuid4())
            run=self._checkpoint('''UPDATE public.nscontact_pg_recovery SET work_id=%s,state='running',
                started_at=%s,deadline=%s,attempt=%s,token=%s,next_due_at=NULL,
                attempt_at=%s,owner_pid=pg_backend_pid(),owner_start=(SELECT backend_start FROM pg_catalog.pg_stat_activity WHERE pid=pg_backend_pid()),
                last_stage=CASE WHEN %s THEN last_stage END, last_diagnostics=CASE WHEN %s THEN last_diagnostics END
                WHERE family_id=%s AND phase=%s RETURNING *''',
                (work_id,start,start+WINDOW,attempt,token,now,continued,continued,family_id,phase))
            return dict(run,status='run',remaining_ms=max(0,int(((start+WINDOW)-now).total_seconds()*1000)))

    def _owned(self,run):
        row=self._row(run['family_id'],run['phase'],' FOR UPDATE')
        if not row or row['state']!='running' or row['token']!=run['token'] or row['work_id']!=run['work_id']:
            raise LocalFenceLost()
        return row

    def check(self,run):
        row=self._owned(run)
        if self._now()>=row['deadline']:
            raise LocalFenceLost()
        return row

    def success(self,run):
        with self.conn.transaction():
            row=self.check(run)
            if row['attempt']>1:
                self._event(row,self._now(),row['phase'],'recovered',{})
            self.store._rows("""UPDATE public.nscontact_pg_recovery SET state='done',token=NULL
                WHERE family_id=%s AND phase=%s""",(row['family_id'],row['phase']))

    def finish_critical(self,run,stage,sqlstate=None):
        # The family records the permanent contract stop in the same outer
        # transaction. This closes only the local retry cycle.
        if sqlstate is not None and (not isinstance(sqlstate,str) or len(sqlstate)!=5
                or not sqlstate.isascii() or not sqlstate.isalnum()):
            raise ValueError('invalid_sqlstate')
        with self.conn.transaction():
            row=self._owned(run)
            self._event(row,self._now(),_stage(stage),'critical_failure',
                        {'sqlstate':sqlstate} if sqlstate else {})
            self.store._rows("""UPDATE public.nscontact_pg_recovery SET state='done',token=NULL
                WHERE family_id=%s AND phase=%s""",(row['family_id'],row['phase']))

    def release(self,run,*,resolved=False):
        with self.conn.transaction():
            row=self._owned(run)
            if row['attempt']>1 and not resolved:
                # The caller did not reach the operation that resolves its
                # previous wait (e.g. it paused for readiness or shutdown).
                # An unrelated pause cannot renew a lock-recovery budget.
                return self._stop_or_defer(row,self._now(),row['last_stage'] or row['phase'],
                    dict(row['last_diagnostics'] or {},incomplete_preflight=True))
            if row['attempt']>1:
                self._event(row,self._now(),row['phase'],'released',{})
            self.store._rows("""UPDATE public.nscontact_pg_recovery SET state='idle',token=NULL
                WHERE family_id=%s AND phase=%s""",(row['family_id'],row['phase']))

    def failure(self,run,stage,sqlstate='55P03',diagnostics=None):
        # A cancelled statement (57014), unknown guard exception or policy error
        # cannot grant a new local attempt.
        if sqlstate not in ('55P03','40P01','40001'):
            raise ValueError('not_a_local_contention_failure')
        details=dict(_safe_diagnostics(diagnostics),sqlstate=sqlstate)
        with self.conn.transaction():
            row=self._owned(run)
            return self._stop_or_defer(row,self._now(),_stage(stage),details)

    def expire(self,run,stage):
        with self.conn.transaction():
            row=self._owned(run)
            now=self._now()
            if now<row['deadline']:
                raise StoreError('local_recovery_deadline_not_reached')
            return self._stop_or_defer(row,now,_stage(stage),{'deadline_expired':True})

    def reconcile_alerts(self,owner,peer,limit):
        from .adaptive_alerts import ALERT_PREFIX, NOTIFICATION_OWNER
        if owner not in (None,NOTIFICATION_OWNER):
            return {'inspected':0,'created':0}
        created=0
        with self.conn.transaction():
            rows=self.store._rows('''SELECT l.family_id,l.phase,l.work_id,l.attempt,l.last_stage,
                l.deadline,l.last_diagnostics,f.peer_tg_user_id
                FROM public.nscontact_pg_recovery l JOIN public.nscontact_recovery_families f ON f.id=l.family_id
                WHERE l.state='stopped' AND NOT l.alert_queued AND f.owner_tg_user_id=%s AND f.state<>'published'
                AND (%s::bigint IS NULL OR f.peer_tg_user_id=%s)
                ORDER BY l.deadline,l.family_id LIMIT %s FOR UPDATE OF l SKIP LOCKED''',(NOTIFICATION_OWNER,peer,peer,limit))
            for row in rows:
                uid=uuid.uuid5(uuid.NAMESPACE_URL,'urn:hermes_ext:pg-stop:'+str(row['family_id'])+
                               ':'+str(row['phase'])+':'+str(row['work_id']))
                reason='публикация сохранённого результата' if row['phase']=='publish' else 'подготовка запроса'
                text=(f"HermesExt · длительная блокировка PostgreSQL\n"
                      f"Контакт Telegram ID {row['peer_tg_user_id']}, операция — {reason}.\n"
                      f"Локальных попыток {row['attempt']} из 7. Стадия {row['last_stage']}.\n"
                      f"Очередь восстановления {row['family_id']}. Требуется проверка задания.")
                diag=row['last_diagnostics'] or {}
                if diag.get('sqlstate'):
                    text+=f"\nКод PostgreSQL {diag['sqlstate']}."
                if diag.get('lock_type'):
                    text+=f" Тип блокировки {diag['lock_type']}."
                if diag.get('blocker_pids'):
                    text+=' Блокирующие процессы '+', '.join(map(str,diag['blocker_pids']))+'.'
                wait=diag.get('wait_ms',diag.get('waited_ms'))
                if wait is not None:
                    text+=f" Наблюдавшееся ожидание {wait} мс."
                result=self.store._one('''INSERT INTO public.system_alerts(alert_key,text) VALUES(%s,%s)
                    ON CONFLICT(alert_key) DO NOTHING RETURNING id''',(ALERT_PREFIX+str(uid),text))
                self.store._rows('''UPDATE public.nscontact_pg_recovery SET alert_queued=true
                    WHERE family_id=%s AND phase=%s AND work_id=%s AND state='stopped' ''',
                    (row['family_id'],row['phase'],row['work_id']))
                created+=int(bool(result))
        return {'inspected':len(rows),'created':created}
