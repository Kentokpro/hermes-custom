#!/usr/bin/env python3
"""Import JSONL from verified local Telegram exporter, transactional, selected contacts only."""
import argparse,json,sys
import psycopg
OWNER=__HC_ACCOUNT_A__
def main():
 p=argparse.ArgumentParser()
 p.add_argument("--peer",required=True,type=int)
 a=p.parse_args()
 count=0
 with psycopg.connect("dbname=hermes_ext user=hermes_ext_app host=/var/run/postgresql") as db:
  with db.transaction():
   cur=db.execute("SELECT id,history_enabled,policy FROM contacts WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR SHARE",(OWNER,a.peer))
   contact=cur.fetchone()
   if not contact or not contact[1] or contact[2]!="draft_only":
    raise RuntimeError("contact_not_registered_or_history_disabled")
   for line in sys.stdin:
    m=json.loads(line)
    if m["owner"]!=OWNER or m["peer"]!=a.peer:raise RuntimeError("wrong_peer")
    db.execute("""INSERT INTO conversation_messages(owner_tg_user_id,peer_tg_user_id,tg_message_id,sent_at,sender_tg_user_id,direction,body,media_type)
      VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
      ON CONFLICT(owner_tg_user_id,peer_tg_user_id,tg_message_id)
      DO UPDATE SET body=excluded.body,media_type=excluded.media_type""",
      (OWNER,a.peer,m["id"],m["sent_at"],m["sender"],m["direction"],m["body"],m["media_type"]))
    count+=1
 print(json.dumps({"status":"imported","peer":a.peer,"processed":count}))
if __name__=="__main__":main()
