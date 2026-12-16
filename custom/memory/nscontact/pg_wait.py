"""Content-free lock observation during one locally fenced database operation."""
from __future__ import annotations

import threading
import time

import psycopg
from psycopg.pq import TransactionStatus


class DatabaseWindow:
    """Apply local limits on an idle dedicated worker connection; restore on exit.

    PostgreSQL lock_timeout applies to each lock separately. A monotonic deadline
    also interrupts a series of statements. The durable fence checks the same
    budget at the eventual publication/dispatch commit.
    """
    def __init__(self, db, factory, remaining_ms, *, max_lock_ms=60000):
        self.db=db
        self.factory=factory
        self.remaining_ms=remaining_ms
        self.max_lock_ms=max_lock_ms
        self.stop=threading.Event()
        self.expired=False
        self.diagnostics={}

    def __enter__(self):
        if not self.db.autocommit or self.db.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError('database_window_requires_idle_worker_connection')
        self.backend_pid=self.db.info.backend_pid
        self.end=time.monotonic()+self.remaining_ms/1000
        row=self.db.execute("SELECT current_setting('lock_timeout') AS l, "
                            "current_setting('statement_timeout') AS s").fetchone()
        self.previous=(row['l'],row['s'])
        lock_ms=max(1,min(self.max_lock_ms,self.remaining_ms-1))
        stmt_ms=max(1,min(65000,self.remaining_ms))
        self._settings(str(lock_ms)+'ms',str(stmt_ms)+'ms')
        self.thread=threading.Thread(target=self._watch,name='contact-pg-wait',daemon=True)
        self.thread.start()
        return self

    def _settings(self,lock,statement):
        self.db.execute("SELECT set_config('lock_timeout',%s,false), "
                        "set_config('statement_timeout',%s,false)",(lock,statement))

    def _watch(self):
        observer=None
        try:
            while True:
                elapsed=self.end-time.monotonic()
                if self.stop.wait(min(2,max(0,elapsed))):return
                if time.monotonic()>=self.end:
                    self.expired=True
                    # Nonblocking CPU work or broker verification may be in
                    # progress. The persistent fence still runs before commit.
                    if not self.stop.is_set() and self.db.info.transaction_status==TransactionStatus.ACTIVE:
                        self.db.cancel_safe(timeout=1.0)
                    return
                try:
                    if observer is None:
                        observer=self.factory()
                        observer.execute("SET statement_timeout='500ms'")
                    row=observer.execute("""SELECT l.locktype,l.mode,l.relation AS relation_oid,
                        pg_blocking_pids(l.pid) AS pids,
                        floor(1000*extract(epoch FROM clock_timestamp()-l.waitstart))::bigint AS wait_ms
                        FROM pg_catalog.pg_locks l
                        WHERE l.pid=%s AND NOT l.granted ORDER BY l.waitstart LIMIT 1""",
                        (self.backend_pid,)).fetchone()
                    if row is not None:
                        self.diagnostics={'lock_type':row['locktype'],'lock_mode':row['mode'],
                            'blocker_pids':list(row['pids'] or [])[:8], 'wait_ms':row['wait_ms'],
                            'backend_pid':self.backend_pid}
                        if row['relation_oid'] is not None:
                            self.diagnostics['relation_oid']=row['relation_oid']
                except psycopg.Error:
                    # Diagnostic access is optional and grants no authority.
                    if observer is not None:observer.close()
                    observer=None
        except psycopg.Error:
            pass
        finally:
            if observer is not None:observer.close()

    def __exit__(self,exc_type,exc,tb):
        self.stop.set()
        self.thread.join()
        # Never mask an ambiguous transaction/connection failure with a
        # secondary reset failure or attempt provider recovery on that basis.
        if not self.db.closed and not self.db.broken:
            try:
                self._settings(*self.previous)
            except psycopg.Error:
                self.db.close()
                if exc_type is None:
                    raise


def lock_sqlstate(exc):
    """Exact SQLSTATE only; no inference from an exception message or duration."""
    state=getattr(exc,'sqlstate',None)
    return state if state in ('55P03','40P01','40001') else None


class LocalDatabaseConflict(RuntimeError):
    def __init__(self,stage,sqlstate,diagnostics):
        super().__init__(stage)
        self.stage=stage
        self.sqlstate=sqlstate
        self.diagnostics=diagnostics
