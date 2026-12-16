#!/usr/bin/env python3
"""Emit private Telegram dialog messages as JSONL to stdout. Never sends messages."""
import argparse,asyncio,json,os,sys
from telethon import TelegramClient
from telethon.errors import FloodWaitError
OWNER=__HC_ACCOUNT_A__
SESSION="/var/lib/hermes_ext/telegram-bridge/client___HC_ACCOUNT_A__.session"
async def export(peer,limit):
 async with TelegramClient(SESSION,int(os.environ["TG_API_ID"]),os.environ["TG_API_HASH"],flood_sleep_threshold=0) as c:
  me=await c.get_me()
  if int(me.id)!=OWNER:raise RuntimeError("account_mismatch")
  try: target=await c.get_input_entity(peer)
  except ValueError:raise RuntimeError("peer_not_cached_use_resolver_first")
  # most recent first; DB ingester uses stable unique IDs.
  async for m in c.iter_messages(target,limit=limit):
   kind="voice" if m.voice else "video_note" if m.video_note else "audio" if m.audio else "video" if m.video else "photo" if m.photo else "document" if m.document else None
   row={"owner":OWNER,"peer":peer,"id":m.id,"sent_at":m.date.isoformat(),"sender":m.sender_id,"direction":"outgoing" if m.out else "incoming","body":m.message or "","media_type":kind}
   print(json.dumps(row,ensure_ascii=False),flush=True)
def main():
 p=argparse.ArgumentParser()
 p.add_argument("--peer",type=int,required=True)
 p.add_argument("--limit",type=int,default=100)
 a=p.parse_args()
 if a.peer<=0 or not 1<=a.limit<=1000:p.error("invalid input")
 try:asyncio.run(export(a.peer,a.limit))
 except FloodWaitError as ex:
  print("FLOOD_WAIT_SECONDS="+str(ex.seconds),file=sys.stderr);sys.exit(75)
 except Exception as ex:
  print(type(ex).__name__,str(ex)[:130],file=sys.stderr);sys.exit(1)
if __name__=="__main__":main()
