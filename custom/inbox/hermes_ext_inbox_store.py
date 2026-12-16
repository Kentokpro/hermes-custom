"""Durable ingress jobs. This database is a transport queue, not project memory.

Only claim tokens from the current cancellation epoch may publish progress. A
dead process leaves a resumable obligation; recovery never replays its original
request without reconciling the native session checkpoint first.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
import uuid

TERMINAL = frozenset({'completed','failed','cancelled'})
STATES = TERMINAL | {'queued','running','waiting_material','resume_pending','delivery_pending','delivery_uncertain','reconciliation_required','paused'}


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def private_path(path):
    path=Path(path)
    if not path.is_absolute() or '..' in path.parts:raise ValueError('Absolute queue path required')
    for parent in (path,*path.parents):
        if parent.is_symlink():raise ValueError('Queue symlink refused')
    return path


class InboxStore:
    def __init__(self,directory,*,clock=time.time):
        self.directory=private_path(directory);self.clock=clock
        self.directory.mkdir(parents=True,exist_ok=True,mode=0o700)
        if self.directory.stat().st_uid!=os.geteuid():raise PermissionError('Queue owner mismatch')
        os.chmod(self.directory,0o700)
        self.path=private_path(self.directory/'inbox.sqlite3')
        with self.connection() as db:
            version=db.execute('PRAGMA user_version').fetchone()[0]
            if version not in (0,1):raise RuntimeError('Unsupported inbox schema')
            db.executescript('''
              CREATE TABLE IF NOT EXISTS lanes(
                scope TEXT NOT NULL,session_key TEXT NOT NULL,
                epoch INTEGER NOT NULL DEFAULT 0,paused INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(scope,session_key));
              CREATE TABLE IF NOT EXISTS jobs(
                seq INTEGER PRIMARY KEY AUTOINCREMENT,job_id TEXT NOT NULL UNIQUE,
                scope TEXT NOT NULL,session_key TEXT NOT NULL,source_id TEXT NOT NULL,
                revision TEXT NOT NULL,payload TEXT NOT NULL,state TEXT NOT NULL,
                epoch INTEGER NOT NULL,claim_token TEXT,owner TEXT,
                checkpoint TEXT NOT NULL DEFAULT '{}',related_job_id TEXT,
                created_at REAL NOT NULL,updated_at REAL NOT NULL,started_at REAL,
                error_type TEXT,attempts INTEGER NOT NULL DEFAULT 0,
                UNIQUE(scope,session_key,source_id,revision),
                FOREIGN KEY(scope,session_key) REFERENCES lanes(scope,session_key),
                FOREIGN KEY(related_job_id) REFERENCES jobs(job_id));
              CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(scope,state,seq);
              CREATE UNIQUE INDEX IF NOT EXISTS jobs_one_running
                ON jobs(scope,session_key) WHERE state='running';
              PRAGMA user_version=1;
            ''')
        os.chmod(self.path,0o600)

    @contextmanager
    def connection(self):
        db=sqlite3.connect(self.path,timeout=5,isolation_level=None)
        db.row_factory=sqlite3.Row
        try:
            db.execute('PRAGMA foreign_keys=ON');db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA synchronous=FULL');db.execute('BEGIN IMMEDIATE')
            yield db
            if db.in_transaction:db.commit()
        except BaseException:
            if db.in_transaction:db.rollback()
            raise
        finally:db.close()

    @staticmethod
    def decode(row,*,payload=True):
        if row is None:return None
        result=dict(row);result['checkpoint']=json.loads(result['checkpoint'])
        if payload:result['payload']=json.loads(result['payload'])
        else:result.pop('payload',None)
        return result

    def enqueue(self,scope,session_key,source_id,payload,*,related_source_id=None,immutable_source=False):
        if not all(isinstance(x,str) and x for x in (scope,session_key,source_id)):
            raise ValueError('Trusted source identity required')
        text=canonical(payload);revision=hashlib.sha256(text.encode()).hexdigest();now=self.clock()
        with self.connection() as db:
            query='SELECT * FROM jobs WHERE scope=? AND session_key=? AND source_id=?'
            args=(scope,session_key,source_id)
            if not immutable_source:query+=' AND revision=?';args=(*args,revision)
            existing=db.execute(query+' ORDER BY seq DESC LIMIT 1',args).fetchone()
            if existing is not None:return self.decode(existing),False
            db.execute('INSERT OR IGNORE INTO lanes(scope,session_key) VALUES(?,?)',(scope,session_key))
            lane=db.execute('SELECT epoch FROM lanes WHERE scope=? AND session_key=?',(scope,session_key)).fetchone()
            # A new human request may run; older explicitly paused/cancelled jobs
            # retain their own state and are never revived by its arrival.
            db.execute('UPDATE lanes SET paused=0 WHERE scope=? AND session_key=?',(scope,session_key))
            related=None
            if related_source_id:
                row=db.execute('SELECT job_id FROM jobs WHERE scope=? AND session_key=? AND source_id=? ORDER BY seq DESC LIMIT 1',
                               (scope,session_key,str(related_source_id))).fetchone()
                related=row[0] if row else None
            job_id=str(uuid.uuid4())
            db.execute('''INSERT INTO jobs(job_id,scope,session_key,source_id,revision,payload,state,epoch,
                       related_job_id,created_at,updated_at) VALUES(?,?,?,?,?,?,'queued',?,?,?,?)''',
                       (job_id,scope,session_key,source_id,revision,text,lane[0],related,now,now))
            return self.decode(db.execute('SELECT * FROM jobs WHERE job_id=?',(job_id,)).fetchone()),True

    def get(self,job_id,*,scope=None,payload=True):
        with self.connection() as db:
            row=db.execute('SELECT * FROM jobs WHERE job_id=?'+(' AND scope=?' if scope else ''),
                           (job_id,scope) if scope else (job_id,)).fetchone()
            return self.decode(row,payload=payload)

    def list(self,scope,*,session_key=None,states=None,limit=100,payload=False,newest=False):
        if not 1<=limit<=1000:raise ValueError('Invalid list bound')
        where='scope=?';args=[scope]
        if session_key:where+=' AND session_key=?';args.append(session_key)
        if states:
            if not set(states)<=STATES:raise ValueError('Invalid states')
            where+=' AND state IN ('+','.join('?' for _ in states)+')';args.extend(states)
        with self.connection() as db:
            return [self.decode(row,payload=payload) for row in db.execute(
                'SELECT * FROM jobs WHERE '+where+' ORDER BY seq '+('DESC' if newest else 'ASC')+' LIMIT ?',(*args,limit)).fetchall()]

    def claim(self,job_id,owner):
        token=uuid.uuid4().hex;now=self.clock()
        with self.connection() as db:
            row=db.execute('''SELECT j.*,l.epoch AS lane_epoch,l.paused FROM jobs j JOIN lanes l
              USING(scope,session_key) WHERE job_id=?''',(job_id,)).fetchone()
            if row is None or row['state']!='queued' or row['paused'] or row['epoch']!=row['lane_epoch']:return None
            if db.execute("SELECT 1 FROM jobs WHERE scope=? AND session_key=? AND state='running'",
                          (row['scope'],row['session_key'])).fetchone():return None
            db.execute("UPDATE jobs SET state='running',owner=?,claim_token=?,started_at=?,updated_at=?,attempts=attempts+1 WHERE job_id=?",
                       (owner,token,now,now,job_id))
            return self.decode(db.execute('SELECT * FROM jobs WHERE job_id=?',(job_id,)).fetchone())

    def transition(self,job_id,token,state,*,checkpoint=None,error_type=None):
        if state not in STATES or state in ('queued','running'):raise ValueError('Invalid claimed transition')
        with self.connection() as db:
            row=db.execute('''SELECT j.*,l.epoch AS lane_epoch,l.paused FROM jobs j JOIN lanes l
              USING(scope,session_key) WHERE job_id=?''',(job_id,)).fetchone()
            if (row is None or row['state']!='running' or row['claim_token']!=token
                    or row['epoch']!=row['lane_epoch'] or row['paused']):return False
            data=checkpoint if checkpoint is not None else json.loads(row['checkpoint'])
            db.execute('''UPDATE jobs SET state=?,checkpoint=?,error_type=?,updated_at=?,claim_token=NULL,owner=NULL
                          WHERE job_id=?''',(state,canonical(data),error_type,self.clock(),job_id))
            return True

    def checkpoint(self,job_id,token,value):
        with self.connection() as db:
            result=db.execute('''UPDATE jobs SET checkpoint=?,updated_at=? WHERE job_id=? AND state='running'
              AND claim_token=? AND EXISTS(SELECT 1 FROM lanes l WHERE l.scope=jobs.scope AND l.session_key=jobs.session_key
              AND l.epoch=jobs.epoch AND l.paused=0)''',(canonical(value),self.clock(),job_id,token))
            return result.rowcount==1

    def cancel_lane(self,scope,session_key):
        with self.connection() as db:
            db.execute('INSERT OR IGNORE INTO lanes(scope,session_key) VALUES(?,?)',(scope,session_key))
            db.execute('UPDATE lanes SET paused=1,epoch=epoch+1 WHERE scope=? AND session_key=?',(scope,session_key))
            result=db.execute('''UPDATE jobs SET state='cancelled',claim_token=NULL,owner=NULL,
                updated_at=?,error_type='user_stop' WHERE scope=? AND session_key=?
                AND state='running' ''',(self.clock(),scope,session_key))
            paused=0
            for row in db.execute("SELECT job_id,state,checkpoint FROM jobs WHERE scope=? AND session_key=? AND state NOT IN ('completed','failed','cancelled','paused')",(scope,session_key)).fetchall():
                checkpoint=json.loads(row['checkpoint']);checkpoint['paused_state']=row['state']
                db.execute("UPDATE jobs SET state='paused',checkpoint=?,updated_at=?,claim_token=NULL,owner=NULL WHERE job_id=?",
                           (canonical(checkpoint),self.clock(),row['job_id']));paused+=1
            return {'cancelled':result.rowcount,'paused':paused}

    def resume_lane(self,scope,session_key):
        with self.connection() as db:
            lane=db.execute('SELECT epoch FROM lanes WHERE scope=? AND session_key=?',(scope,session_key)).fetchone()
            if lane is None:return 0
            count=0
            for row in db.execute("SELECT job_id,checkpoint FROM jobs WHERE scope=? AND session_key=? AND state='paused'",(scope,session_key)).fetchall():
                checkpoint=json.loads(row['checkpoint']);previous=checkpoint.pop('paused_state','queued')
                if previous not in ('queued','waiting_material','resume_pending','delivery_pending','delivery_uncertain','reconciliation_required'):previous='resume_pending'
                db.execute('UPDATE jobs SET state=?,checkpoint=?,epoch=?,updated_at=? WHERE job_id=?',
                           (previous,canonical(checkpoint),lane[0],self.clock(),row['job_id']));count+=1
            db.execute('UPDATE lanes SET paused=0 WHERE scope=? AND session_key=?',(scope,session_key))
            return count

    def cancel_job(self,scope,job_id):
        with self.connection() as db:
            return db.execute("UPDATE jobs SET state='cancelled',claim_token=NULL,owner=NULL,updated_at=?,error_type='user_cancel' WHERE scope=? AND job_id=? AND state NOT IN ('completed','failed','cancelled')",(self.clock(),scope,job_id)).rowcount==1

    def recover_owner(self,scope,owner):
        """Call only after this gateway exclusively owns the transport token lock."""
        with self.connection() as db:
            result=db.execute('''UPDATE jobs SET state='resume_pending',claim_token=NULL,owner=NULL,
              updated_at=?,error_type='gateway_restarted' WHERE scope=? AND state='running' AND owner!=?''',
              (self.clock(),scope,owner))
            return result.rowcount

    def reconcile(self,job_id,*,scope,state,checkpoint=None):
        """Native recovery/material worker supplies observed evidence before a job runs again."""
        if state not in ('queued','completed','failed','waiting_material','resume_pending','delivery_pending','delivery_uncertain','reconciliation_required'):raise ValueError('Invalid reconciliation')
        with self.connection() as db:
            row=db.execute('''SELECT j.*,l.epoch AS lane_epoch,l.paused FROM jobs j JOIN lanes l
              USING(scope,session_key) WHERE j.job_id=? AND j.scope=?''',(job_id,scope)).fetchone()
            if row is None or row['state'] not in ('resume_pending','waiting_material','delivery_pending','delivery_uncertain','reconciliation_required'):return False
            if row['paused'] or row['epoch']!=row['lane_epoch']:return False
            data=checkpoint if checkpoint is not None else json.loads(row['checkpoint'])
            db.execute('UPDATE jobs SET state=?,checkpoint=?,updated_at=?,error_type=NULL WHERE job_id=?',
                       (state,canonical(data),self.clock(),job_id))
            return True

    def scopes(self):
        with self.connection() as db:return [row[0] for row in db.execute('SELECT DISTINCT scope FROM jobs')]

    def by_delivery(self,obligation_id):
        with self.connection() as db:
            return self.decode(db.execute("SELECT * FROM jobs WHERE json_extract(checkpoint,'$.delivery_obligation_id')=? ORDER BY seq DESC LIMIT 1",(obligation_id,)).fetchone())

    def mark_delivery_uncertain(self,job_id):
        with self.connection() as db:
            return db.execute("UPDATE jobs SET state='delivery_uncertain',claim_token=NULL,owner=NULL,error_type='delivery_outcome_unknown',updated_at=? WHERE job_id=? AND state NOT IN ('completed','failed','cancelled','paused')",(self.clock(),job_id)).rowcount==1

    def native_job_for_delivery(self,session_key,created_at):
        with self.connection() as db:
            return self.decode(db.execute("SELECT * FROM jobs WHERE session_key=? AND started_at<=? AND state NOT IN ('completed','failed') AND json_extract(checkpoint,'$.phase') IN ('native_running','native_result') ORDER BY started_at DESC LIMIT 1",(session_key,created_at)).fetchone())

    def link_delivery(self,job_id,obligation_id):
        with self.connection() as db:
            row=db.execute('SELECT checkpoint FROM jobs WHERE job_id=?',(job_id,)).fetchone()
            if row is None:return False
            checkpoint=json.loads(row[0])
            if checkpoint.get('delivery_obligation_id') not in (None,obligation_id):return False
            checkpoint['delivery_obligation_id']=obligation_id
            db.execute('UPDATE jobs SET checkpoint=?,updated_at=? WHERE job_id=?',(canonical(checkpoint),self.clock(),job_id))
            return True

    def intake_checkpoint(self,job_id,scope,revision,values):
        """Preserve a late local-ingest receipt even when STOP changed the job state."""
        with self.connection() as db:
            row=db.execute('SELECT checkpoint FROM jobs WHERE job_id=? AND scope=? AND revision=?',
                           (job_id,scope,revision)).fetchone()
            if row is None:return False
            checkpoint={**json.loads(row[0]),**values}
            db.execute('UPDATE jobs SET checkpoint=?,updated_at=? WHERE job_id=?',
                       (canonical(checkpoint),self.clock(),job_id))
            return True

    def related(self,job_id,scope,session_key):
        with self.connection() as db:
            return [self.decode(row) for row in db.execute(
                'SELECT * FROM jobs WHERE related_job_id=? AND scope=? AND session_key=? ORDER BY seq',
                (job_id,scope,session_key)).fetchall()]

    def fail_unstarted(self,job_id,scope,*,error_type,checkpoint=None):
        with self.connection() as db:
            row=db.execute("SELECT checkpoint FROM jobs WHERE job_id=? AND scope=? AND state='queued'",
                           (job_id,scope)).fetchone()
            if row is None:return False
            data={**json.loads(row[0]),**(checkpoint or {})}
            return db.execute("UPDATE jobs SET state='failed',checkpoint=?,error_type=?,updated_at=? WHERE job_id=? AND state='queued'",
                (canonical(data),error_type,self.clock(),job_id)).rowcount==1

    def counts(self,scope,session_key):
        with self.connection() as db:
            return dict(db.execute('SELECT state,count(*) FROM jobs WHERE scope=? AND session_key=? GROUP BY state',
                                   (scope,session_key)).fetchall())

    def find_source(self,scope,session_key,message_id):
        with self.connection() as db:
            row=db.execute("SELECT source_id FROM jobs WHERE scope=? AND session_key=? AND (source_id=? OR substr(source_id,1,length(?)+2)=?||':u') ORDER BY seq DESC LIMIT 1",
                (scope,session_key,message_id,message_id,message_id)).fetchone()
            return row[0] if row else None

    def pending_controls(self,scope,limit=50):
        with self.connection() as db:
            return [self.decode(row) for row in db.execute("""SELECT * FROM jobs
                WHERE scope=? AND state IN ('paused','cancelled')
                  AND json_array_length(checkpoint,'$.material_ingest_sources')>0
                  AND COALESCE(json_extract(checkpoint,'$.materials_stop_confirmed'),0)=0
                ORDER BY seq DESC LIMIT ?""",(scope,limit)).fetchall()]
