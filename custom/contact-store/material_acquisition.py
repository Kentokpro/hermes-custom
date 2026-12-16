"""Continuous original acquisition on one existing Telegram client.

Each in-flight item owns a global download slot, a maintenance read lock and a
source-specific session lock. The durable token and source fingerprint fence
the PostgreSQL result; lease expiry alone never permits two downloads.
"""
import asyncio
from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import stat
import time
import uuid

CONFIG=Path('/etc/hermes_ext-material-throughput.json')
MAINTENANCE_LOCK=730303015
SLOT_LOCK_BASE=730303100
LEASE_SECONDS=180
HEARTBEAT_SECONDS=30
IDLE_SECONDS=1
LOG=logging.getLogger('hermes_ext-material-acquisition')
FINGERPRINT="""encode(sha256(convert_to(jsonb_build_array(m.tg_message_id,
 m.media_type,m.body,m.direction,extract(epoch from m.sent_at))::text,'UTF8')),'hex')"""


def load_config(path=CONFIG):
    path=Path(path)
    info=path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=0 or info.st_mode&0o022:
        raise ValueError('throughput_config_permissions')
    if any(p.is_symlink() for p in (path,*path.parents)):
        raise ValueError('throughput_config_symlink')
    value=json.loads(path.read_text())
    expected={'version':1,'download_concurrency':6,'parser_concurrency':4,'model_concurrency':20}
    if set(value)!=set(expected) or type(value['version']) is not int or value['version']!=1:
        raise ValueError('throughput_config_version')
    for name,maximum in expected.items():
        if name=='version':continue
        if type(value[name]) is not int or not 1<=value[name]<=maximum:
            raise ValueError('throughput_config_'+name)
    return value


def defer_telegram(tg,seconds):
    # All acquisition, sync and STT tasks share this same client-wide deadline.
    deadline=time.monotonic()+max(0,seconds)+5
    tg._ns_flood_until=max(getattr(tg,'_ns_flood_until',0),deadline)


async def wait_telegram(tg):
    while True:
        delay=getattr(tg,'_ns_flood_until',0)-time.monotonic()
        if delay<=0:return
        await asyncio.sleep(min(delay,1))


@dataclass(frozen=True)
class Claim:
    message_id:int
    version:int
    source_id:str
    peer:int
    telegram_id:int
    kind:str
    attempts:int
    fingerprint:str
    token:str
    source_lock:int
    slot:int
    abandoned_token:str|None=None


def _unlock_gates(db,slot,source_lock=None):
    # Explicit lock names preserve locks held by the surrounding sync runtime.
    if source_lock is not None:db.execute('SELECT pg_advisory_unlock(%s)',(source_lock,))
    db.execute('SELECT pg_advisory_unlock(%s)',(SLOT_LOCK_BASE+slot,))
    db.execute('SELECT pg_advisory_unlock_shared(%s)',(MAINTENANCE_LOCK,))
    db.commit()


def claim(db,owner,slot):
    if type(slot) is not int or not 0<=slot<6:raise ValueError('download_slot')
    maintenance=db.execute('SELECT pg_try_advisory_lock_shared(%s)',(MAINTENANCE_LOCK,)).fetchone()[0]
    if not maintenance:db.commit();return None
    slot_locked=db.execute('SELECT pg_try_advisory_lock(%s)',(SLOT_LOCK_BASE+slot,)).fetchone()[0]
    if not slot_locked:
        db.execute('SELECT pg_advisory_unlock_shared(%s)',(MAINTENANCE_LOCK,));db.commit();return None
    source_lock=None
    try:
        db.execute("""INSERT INTO hermes_ext_material_acquisition_scheduler(owner_tg_user_id)
          VALUES(%s) ON CONFLICT DO NOTHING""",(owner,))
        turn=db.execute('SELECT turn FROM hermes_ext_material_acquisition_scheduler '
            'WHERE owner_tg_user_id=%s FOR UPDATE',(owner,)).fetchone()
        if not turn:
            db.rollback();_unlock_gates(db,slot);return None
        # A short, repeated FloodWait may make the same oldest sources eligible
        # together after every client-wide pause. Give untried sources, then
        # the least recently claimed source, their turn inside the existing
        # live/archive priority. Keep source chronology as the tie-breaker.
        # This changes only eligibility ordering, never the Telegram deadline.
        fair_order='j.claimed_at ASC NULLS FIRST,m.sent_at,m.tg_message_id,m.id'
        priority=("CASE WHEN m.sent_at>=now()-interval '48 hours' THEN 1 ELSE 0 END,"
            if turn[0]%4==3 else
            "CASE WHEN m.sent_at>=now()-interval '48 hours' THEN 0 ELSE 1 END,")
        order=priority+fair_order
        excluded=[]
        # A bounded candidate scan limits one claim's transaction, not sources.
        # Six global slot locks bound ordinary active acquisitions to six.
        for _ in range(64):
            row=db.execute("""SELECT a.message_id,a.version,a.source_id,m.peer_tg_user_id,
                m.tg_message_id,a.kind,a.attempts,"""+FINGERPRINT+"""
              FROM hermes_ext_contact_materials a JOIN conversation_messages m ON m.id=a.message_id
              JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
              LEFT JOIN hermes_ext_material_acquisition_jobs j
                ON j.message_id=a.message_id AND j.version=a.version
              WHERE m.owner_tg_user_id=%s AND c.history_enabled AND c.policy='draft_only'
                AND a.kind=m.media_type AND a.status='pending' AND a.original_path IS NULL
                AND (a.retry_after IS NULL OR a.retry_after<=now())
                AND NOT(a.message_id=ANY(%s::bigint[]))
                AND NOT EXISTS(SELECT FROM hermes_ext_contact_materials n
                  WHERE n.message_id=a.message_id AND n.version>a.version)
              ORDER BY """+order+" LIMIT 1 FOR UPDATE OF a SKIP LOCKED",(owner,excluded)).fetchone()
            if row is None:
                db.commit();_unlock_gates(db,slot);return None
            key=db.execute("SELECT hashtextextended('hermes_ext:material-acquisition:'||%s::text||':'||%s::text,0)",
                (row[0],row[1])).fetchone()[0]
            if not db.execute('SELECT pg_try_advisory_lock(%s)',(key,)).fetchone()[0]:
                excluded.append(row[0]);continue
            source_lock=key;token=str(uuid.uuid4())
            previous=db.execute('SELECT lease_token FROM hermes_ext_material_acquisition_jobs '
                'WHERE message_id=%s AND version=%s FOR UPDATE',(row[0],row[1])).fetchone()
            abandoned_token=str(previous[0]) if previous else None
            db.execute("""INSERT INTO hermes_ext_material_acquisition_jobs(message_id,version,
                source_fingerprint,lease_token,state,slot,attempts,lease_until)
              VALUES(%s,%s,%s,%s,'running',%s,1,now()+(%s*interval '1 second'))
              ON CONFLICT(message_id,version) DO UPDATE SET source_fingerprint=excluded.source_fingerprint,
                lease_token=excluded.lease_token,state='running',slot=excluded.slot,
                attempts=hermes_ext_material_acquisition_jobs.attempts+1,
                claimed_at=now(),updated_at=now(),lease_until=excluded.lease_until,
                finished_at=NULL,error_type=NULL""",(row[0],row[1],row[7],token,slot,LEASE_SECONDS))
            db.execute('UPDATE hermes_ext_material_acquisition_scheduler SET turn=turn+1,updated_at=now() '
                'WHERE owner_tg_user_id=%s',(owner,))
            db.commit()
            return Claim(*row,token,source_lock,slot,abandoned_token)
        db.commit();_unlock_gates(db,slot);return None
    except BaseException:
        db.rollback();_unlock_gates(db,slot,source_lock);raise


def current(db,item):
    # Lock the canonical source and material before committing any stage. SQL
    # rechecks policy in addition to RLS, including caption edits on same media.
    return db.execute("""SELECT a.source_id FROM hermes_ext_contact_materials a
      JOIN conversation_messages m ON m.id=a.message_id
      JOIN contacts c USING(owner_tg_user_id,peer_tg_user_id)
      JOIN hermes_ext_material_acquisition_jobs j USING(message_id,version)
      WHERE a.message_id=%s AND a.version=%s AND a.status='pending' AND a.original_path IS NULL
        AND a.kind=m.media_type AND c.history_enabled AND c.policy='draft_only'
        AND j.lease_token=%s AND j.state='running' AND j.source_fingerprint=%s
        AND """+FINGERPRINT+"""=%s
        AND NOT EXISTS(SELECT FROM hermes_ext_contact_materials n
          WHERE n.message_id=a.message_id AND n.version>a.version)
      FOR UPDATE OF m,a,j""",(item.message_id,item.version,item.token,item.fingerprint,item.fingerprint)).fetchone()


def finish(db,item,state,error=None):
    if state not in ('done','released','stale','failed'):raise ValueError('acquisition_outcome')
    db.execute("""UPDATE hermes_ext_material_acquisition_jobs SET state=%s,error_type=%s,
      lease_until=NULL,finished_at=now(),updated_at=now()
      WHERE message_id=%s AND version=%s AND lease_token=%s AND state='running'""",
      (state,error,item.message_id,item.version,item.token))


def release(db,item):
    try:
        db.rollback();finish(db,item,'released','interrupted');db.commit()
    finally:
        db.rollback();_unlock_gates(db,item.slot,item.source_lock)


async def heartbeat(connect,item):
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        with connect() as db:
            changed=db.execute("""UPDATE hermes_ext_material_acquisition_jobs
              SET lease_until=now()+(%s*interval '1 second'),updated_at=now()
              WHERE message_id=%s AND version=%s AND lease_token=%s AND state='running'
              RETURNING message_id""",(LEASE_SECONDS,item.message_id,item.version,item.token)).fetchone()
            if not changed:return


async def run(tg,connect,owner,*,concurrency=6,process=None,stopping=None):
    """Slots refill individually; no batch barrier and no delay after success."""
    if type(concurrency) is not int or not 1<=concurrency<=6:raise ValueError('download_concurrency')
    if process is None:
        from contact_materials import process as ordinary_process
        from photo_recovery import process as recovery_process
        from photo_source_inspection import process as source_inspection_process
        async def process(tg,db,owner,*,slot,connect):
            if await source_inspection_process(tg,db,owner,slot=slot,connect=connect):
                return True
            if await recovery_process(tg,db,owner,slot=slot,connect=connect):
                return True
            return await ordinary_process(tg,db,owner,slot=slot,connect=connect)
    stopping=stopping or asyncio.Event()
    async def worker(slot):
        while not stopping.is_set():
            try:
                await wait_telegram(tg)
                with connect() as db:
                    result=await process(tg,db,owner,slot=slot,connect=connect)
                if not result:
                    try:await asyncio.wait_for(stopping.wait(),IDLE_SECONDS)
                    except asyncio.TimeoutError:pass
                else:await asyncio.sleep(0)
            except asyncio.CancelledError:raise
            except Exception as exc:
                LOG.error('Acquisition worker failed slot=%s type=%s',slot,type(exc).__name__)
                try:await asyncio.wait_for(stopping.wait(),IDLE_SECONDS)
                except asyncio.TimeoutError:pass
    workers=[asyncio.create_task(worker(slot)) for slot in range(concurrency)]
    try:await asyncio.gather(*workers)
    finally:
        for task in workers:task.cancel()
        await asyncio.gather(*workers,return_exceptions=True)
