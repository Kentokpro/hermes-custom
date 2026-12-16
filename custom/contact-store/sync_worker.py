#!/usr/bin/env python3
"""HermesExt Telegram historical + incremental sync, one dialog at a time."""
import asyncio,json,os,logging,time
from pathlib import Path
import psycopg
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from cloud_drafts import process as process_cloud_drafts
from draft_delivery_state import finalize_obsolete
from stt_worker import process as process_stt
from stt_diagnostics import process as process_stt_diagnostic
from contact_materials import register_message, schedule_archive
from material_acquisition import run as run_material_acquisition, load_config, defer_telegram
from telegram_material_policy import nonarchival_kind
from notification_sync import verify_previews

OWNER=__HC_ACCOUNT_A__
SESSION="/var/lib/hermes_ext/telegram-bridge/client___HC_ACCOUNT_A__.session"
DB="dbname=hermes_ext user=nsbridge host=/var/run/postgresql"
LOG=logging.getLogger("hermes_ext-sync")
INTERVAL=45
PAGE=100
# Repair existing history only for the explicitly authorised contacts.
# New imports and live rows use the common atomic registration path.
ARCHIVE_REPAIR_PEERS=frozenset((__HC_PEER_B__,__HC_PEER_A__,__HC_PEER_C__))

def contacts(db):
 return db.execute("SELECT id,peer_tg_user_id FROM contacts WHERE owner_tg_user_id=%s AND policy='draft_only' AND history_enabled",(OWNER,)).fetchall()

def current_cursor(db,peer):
 v=db.execute("SELECT max(tg_message_id) FROM conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s",(OWNER,peer)).fetchone()[0]
 return int(v or 0)

def message_kind(m):
 ignored=nonarchival_kind(m)
 if ignored:return ignored
 for kind in ('voice','video_note','audio','video'):
  if getattr(m,kind,None):return kind
 document=getattr(m,'document',None)
 if document:
  mime=(getattr(document,'mime_type',None) or getattr(getattr(m,'file',None),'mime_type',None) or '').split(';',1)[0].strip().lower()
  if mime.startswith('video/'):return 'video'
  if mime.startswith('audio/'):return 'audio'
 if document:return 'document'
 if getattr(m,'photo',None):return 'photo'
 return None

def save(db,peer,m):
 kind=message_kind(m)
 db.execute("""INSERT INTO conversation_messages(owner_tg_user_id,peer_tg_user_id,tg_message_id,sent_at,sender_tg_user_id,direction,body,media_type)
 VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
 ON CONFLICT(owner_tg_user_id,peer_tg_user_id,tg_message_id) DO UPDATE
 SET body=EXCLUDED.body,media_type=EXCLUDED.media_type""",
 (OWNER,peer,m.id,m.date,m.sender_id,"outgoing" if m.out else "incoming",m.message or "",kind))
 if kind in ("voice","video_note","audio","video"):
  db.execute("""INSERT INTO stt_jobs(message_id)
    SELECT id FROM conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND tg_message_id=%s
    ON CONFLICT DO NOTHING""",(OWNER,peer,m.id))

async def sync_one(tg,db,contact_id,peer):
 entity=await tg.get_input_entity(peer)
 # Backfill is persistent through unique message keys. Do not mark job done until exhausted.
 row=db.execute("""SELECT ij.id,ip.last_tg_message_id FROM import_jobs ij
 JOIN import_job_contacts jc ON jc.job_id=ij.id LEFT JOIN import_progress ip ON ip.job_id=ij.id AND ip.contact_id=jc.contact_id
 WHERE jc.contact_id=%s AND ij.state IN ('pending','running') ORDER BY ij.id LIMIT 1""",(contact_id,)).fetchone()
 if row:
  jid,offset=row
  if not offset:
   db.execute("""INSERT INTO import_progress(job_id,contact_id,state) VALUES(%s,%s,'running') ON CONFLICT(job_id,contact_id) DO UPDATE SET state='running'""",(jid,contact_id))
  db.execute("UPDATE import_jobs SET state='running' WHERE id=%s",(jid,))
  db.commit()
  batch=[]
  async for m in tg.iter_messages(entity,offset_id=int(offset or 0),limit=PAGE):
   batch.append(m)
  for m in batch:
   save(db,peer,m)
   register_message(db,OWNER,peer,m)
  if batch:
   db.execute("""UPDATE import_progress SET last_tg_message_id=%s,imported_count=imported_count+%s,updated_at=now() WHERE job_id=%s AND contact_id=%s""",(batch[-1].id,len(batch),jid,contact_id))
  if len(batch)<PAGE:
   db.execute("UPDATE import_progress SET state='done',updated_at=now() WHERE job_id=%s AND contact_id=%s",(jid,contact_id))
   db.execute("""UPDATE import_jobs SET state='done',finished_at=now() WHERE id=%s AND NOT EXISTS
     (SELECT 1 FROM import_job_contacts jc LEFT JOIN import_progress ip ON ip.job_id=jc.job_id AND ip.contact_id=jc.contact_id
      WHERE jc.job_id=%s AND COALESCE(ip.state,'pending')!='done')""",(jid,jid))
  db.commit()
  LOG.info("Backfill peer=%s saved=%s complete=%s",peer,len(batch),len(batch)<PAGE)
 # Bounded idempotent repair also runs after historical import has finished.
 # Rows and their registration are committed together; no new reply candidates.
 if peer in ARCHIVE_REPAIR_PEERS:
  scheduled=schedule_archive(db,OWNER,peer,PAGE)
  db.commit()
  if scheduled:LOG.info("Archive material registrations peer=%s scheduled=%s",peer,scheduled)
 # Live catch-up: only message IDs not already saved; initial backfill in progress safely coexists with this.
 last=current_cursor(db,peer)
 batch=[]
 async for m in tg.iter_messages(entity,min_id=last,reverse=True,limit=PAGE):
  batch.append(m)
 for m in batch:
  save(db,peer,m)
  register_message(db,OWNER,peer,m)
  if not m.out and (m.message or (m.media and not nonarchival_kind(m))) and m.date.timestamp()>=time.time()-300:
   db.execute("""INSERT INTO reply_candidates(owner_tg_user_id,peer_tg_user_id,trigger_tg_message_id)
      VALUES(%s,%s,%s) ON CONFLICT DO NOTHING""",(OWNER,peer,m.id))
 db.commit()
 if batch:LOG.info("Incremental peer=%s inserted=%s",peer,len(batch))

async def stt_loop(tg):
 # Separate DB connection, same existing MTProto client; never opens a second session.
 next_diagnostic_at=0.0
 while True:
  try:
   delay=getattr(tg,'_ns_flood_until',0)-time.monotonic()
   if delay>0:
    await asyncio.sleep(min(delay,60));continue
   with psycopg.connect(DB) as stt_db:
    if stt_db.execute('SELECT pg_try_advisory_lock(730303014)').fetchone()[0]:
     stt_db.commit()
     # Holding the session lock proves no previous STT worker is still active.
     stt_db.execute("UPDATE stt_jobs SET state='retry',retry_after=now(),last_error_type='interrupted',updated_at=now() WHERE state='running'")
     from material_nested_stt_worker import reconcile_interrupted
     reconcile_interrupted(stt_db)
     stt_db.commit()
     await process_stt(tg,stt_db)
     if time.monotonic()>=max(next_diagnostic_at,getattr(tg,'_ns_flood_until',0)):
      # At most one metadata-only inspection, same client and STT session lock.
      next_diagnostic_at=time.monotonic()+60
      await process_stt_diagnostic(tg,stt_db,OWNER)
  except asyncio.CancelledError:raise
  except Exception as exc:
   LOG.error('STT background cycle failed type=%s',type(exc).__name__)
  await asyncio.sleep(2)

async def run():
 throughput=load_config()
 async with TelegramClient(SESSION,int(os.environ["TG_API_ID"]),os.environ["TG_API_HASH"],flood_sleep_threshold=0) as tg:
  me=await tg.get_me()
  if int(me.id)!=OWNER:raise RuntimeError("Telegram account mismatch")
  stt_task=asyncio.create_task(stt_loop(tg))
  material_task=asyncio.create_task(run_material_acquisition(
    tg,lambda:psycopg.connect(DB),OWNER,concurrency=throughput["download_concurrency"]))
  try:
   while True:
    try:
     delay=getattr(tg,'_ns_flood_until',0)-time.monotonic()
     if delay>0:
      await asyncio.sleep(min(delay,60));continue
     with psycopg.connect(DB) as db:
      for cid,peer in contacts(db):
       try:await sync_one(tg,db,cid,peer)
       except FloodWaitError as ex:
        db.rollback()
        defer_telegram(tg,ex.seconds)
        LOG.warning('FloodWait %s seconds',ex.seconds)
        break
       except Exception:
        db.rollback()
        LOG.exception('Contact peer=%s failed',peer)
      if getattr(tg,'_ns_flood_until',0)>time.monotonic():continue
      finalized=finalize_obsolete(db,OWNER)
      db.commit()
      if finalized:LOG.info("Obsolete draft channels finalized count=%s",len(finalized))
      await process_cloud_drafts(tg,db)
      await verify_previews(tg,db)
     await asyncio.sleep(INTERVAL)
    except asyncio.CancelledError:raise
    except Exception:
     LOG.exception('Sync cycle failed')
     await asyncio.sleep(INTERVAL)
  finally:
   stt_task.cancel();material_task.cancel()
   await asyncio.gather(stt_task,material_task,return_exceptions=True)

if __name__=="__main__":
 logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
 asyncio.run(run())


