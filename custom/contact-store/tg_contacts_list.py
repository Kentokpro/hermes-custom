#!/usr/bin/env python3
"""Read-only selected account contact listing. Output no phone numbers."""
import argparse,asyncio,hashlib,json,os,re
from telethon import TelegramClient
from telethon.tl.functions.contacts import GetContactsRequest
from telethon.errors import FloodWaitError
OWNER=__HC_ACCOUNT_A__
SESSION="/var/lib/hermes_ext/telegram-bridge/client___HC_ACCOUNT_A__.session"
async def main(limit,offset=0,snapshot=None,include_bots=False):
 if not 1<=limit<=50:raise ValueError('limit must be 1..50')
 if offset<0:raise ValueError('offset must be non-negative')
 if snapshot is not None and not re.fullmatch(r'[0-9a-f]{64}',snapshot):raise ValueError('invalid snapshot')
 async with TelegramClient(SESSION,int(os.environ["TG_API_ID"]),os.environ["TG_API_HASH"],flood_sleep_threshold=0) as client:
  me=await client.get_me()
  if int(me.id)!=OWNER: raise RuntimeError("wrong_telegram_account")
  result=await client(GetContactsRequest(hash=0))
  users={u.id:u for u in result.users}
  # API response contacts order is not guaranteed. 'First' = deterministic alphabetical order.
  rows=[];missing=0;excluded_bots=0;included_bots=0
  for record in result.contacts:
   u=users.get(record.user_id)
   if u is None:missing+=1;continue
   is_bot=bool(getattr(u,'bot',False))
   if is_bot and not include_bots:excluded_bots+=1;continue
   if is_bot:included_bots+=1
   rows.append({"id":u.id,"username":getattr(u,"username",None),"name":" ".join(filter(None,[getattr(u,"first_name",None),getattr(u,"last_name",None)]))})
  rows.sort(key=lambda x:((x["name"] or "").casefold(),x["id"]))
  metadata={'owner_id':OWNER,'include_bots':include_bots,'source_contact_count':len(result.contacts),
   'missing_user_count':missing,'excluded_bot_count':excluded_bots,'included_bot_count':included_bots}
  if missing:
   print(json.dumps({'status':'source_incomplete',**metadata},ensure_ascii=False));return
  fingerprint=hashlib.sha256(json.dumps({'owner_id':OWNER,'include_bots':include_bots,'contacts':rows},ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
  if snapshot is not None and snapshot!=fingerprint:
   print(json.dumps({'status':'snapshot_changed','owner_id':OWNER,'snapshot':fingerprint,'count':len(rows)},ensure_ascii=False));return
  page=rows[offset:offset+limit];end=offset+len(page);has_more=end<len(rows)
  print(json.dumps({'status':'ok',**metadata,'meaning_of_first':'alphabetical by displayed name','count':len(rows),
   'page_count':len(page),'offset':offset,'next_offset':end if has_more else None,'has_more':has_more,'snapshot':fingerprint,'contacts':page},ensure_ascii=False))
if __name__=="__main__":
 p=argparse.ArgumentParser()
 p.add_argument("--limit",type=int,default=10)
 p.add_argument('--offset',type=int,default=0)
 p.add_argument('--snapshot',help='Expected snapshot SHA-256; refuse mixed snapshots')
 p.add_argument('--include-bots',action='store_true',help='Include every address-book contact, including bots')
 a=p.parse_args()
 if not 1<=a.limit<=50:p.error("limit must be 1..50")
 if a.offset<0:p.error('offset must be non-negative')
 if a.snapshot is not None and not re.fullmatch(r'[0-9a-f]{64}',a.snapshot):p.error('invalid snapshot')
 try:asyncio.run(main(a.limit,a.offset,a.snapshot,a.include_bots))
 except FloodWaitError as e:print(json.dumps({"status":"flood_wait","retry_after_seconds":e.seconds}))
 except Exception as e:print(json.dumps({"status":"error","error_type":type(e).__name__}))
