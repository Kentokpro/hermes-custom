"""Safe contact registry CLI for Hermes skill; no external messaging."""
from stt_empty_policy import NOTE_SQL as STT_EXCLUSION_SQL
import argparse,json,os,sys
import psycopg
from psycopg.rows import dict_row
PARSER=argparse.ArgumentParser()
PARSER.add_argument("command",choices=["add","list","queue-import","remove","disable","enable","history","auto-send"])
PARSER.add_argument("--owner",type=int,default=__HC_ACCOUNT_A__)
PARSER.add_argument("--peer",type=int)
PARSER.add_argument("--limit",type=int,default=10)
PARSER.add_argument("--name",default="")
PARSER.add_argument("--category",default="")
PARSER.add_argument("--details",default="")
PARSER.add_argument("--policy",choices=["disabled","draft_only"],default="draft_only")
PARSER.add_argument("--history",action=argparse.BooleanOptionalAction,default=None)
PARSER.add_argument("--peers",nargs="*",type=int)
PARSER.add_argument("--confirm-delete",action="store_true")
PARSER.add_argument("--auto-send",action=argparse.BooleanOptionalAction,default=None)
args=PARSER.parse_args()
if args.owner != __HC_ACCOUNT_A__: PARSER.error("Only the authorized Telegram owner is supported in MVP")
if args.command=="add" and (not args.peer or args.peer<=0): PARSER.error("--peer required and positive")
if args.command=="queue-import" and not args.peers: PARSER.error("--peers required")
if args.command in ("remove","disable","enable","history","auto-send") and (not args.peer or args.peer<=0): PARSER.error("--peer required")
if args.command=="history" and not 1<=args.limit<=500: PARSER.error("--limit must be 1..500")
with psycopg.connect(os.getenv("HERMES_EXT_DSN","dbname=hermes_ext user=hermes_ext_app host=/var/run/postgresql"),row_factory=dict_row) as db:
 with db.transaction():
  db.execute("INSERT INTO tg_accounts(tg_user_id) VALUES(%s) ON CONFLICT DO NOTHING",(args.owner,))
  if args.command=="add":
   row=db.execute("""
      INSERT INTO contacts(owner_tg_user_id,peer_tg_user_id,display_name,category,details,policy,history_enabled)
      VALUES(%s,%s,%s,%s,%s,%s,%s)
      ON CONFLICT(owner_tg_user_id,peer_tg_user_id) DO UPDATE SET
        display_name=EXCLUDED.display_name, category=EXCLUDED.category,
        details=EXCLUDED.details,policy=EXCLUDED.policy,
        history_enabled=COALESCE(%s,contacts.history_enabled),updated_at=now()
      RETURNING id,owner_tg_user_id,peer_tg_user_id,display_name,category,policy,history_enabled""",
       (args.owner,args.peer,args.name,args.category,args.details,args.policy,True if args.history is None else args.history,args.history)).fetchone()
   queued=False
   if row["history_enabled"] and row["policy"]=="draft_only":
    existing=db.execute("""
      SELECT 1 FROM import_job_contacts ijc
      JOIN import_jobs ij ON ij.id=ijc.job_id
      WHERE ijc.contact_id=%s AND ij.state IN ('pending','running')
      LIMIT 1""",(row["id"],)).fetchone()
    if not existing:
     jid=db.execute("INSERT INTO import_jobs(owner_tg_user_id) VALUES(%s) RETURNING id",(args.owner,)).fetchone()["id"]
     db.execute("INSERT INTO import_job_contacts(job_id,contact_id) VALUES(%s,%s)",(jid,row["id"]))
     queued=True
   print(json.dumps({"saved":row,"import_queued":queued,"import_running":False},ensure_ascii=False,default=str))
  elif args.command=="list":
   rows=db.execute("SELECT id,peer_tg_user_id,display_name,category,details,policy,history_enabled,auto_send_enabled FROM contacts WHERE owner_tg_user_id=%s ORDER BY id",(args.owner,)).fetchall()
   print(json.dumps({"contacts":rows},ensure_ascii=False,default=str))
  elif args.command=="history":
   contact=db.execute("SELECT id FROM contacts WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND history_enabled=TRUE AND policy='draft_only'",(args.owner,args.peer)).fetchone()
   if contact is None:
    print(json.dumps({"status":"not_registered_or_history_disabled","peer":args.peer}))
   else:
    rows=db.execute(f"""
      SELECT m.tg_message_id,m.sent_at,m.sender_tg_user_id,m.direction,m.body,m.media_type,
             t.transcript,CASE WHEN m.media_type IN ('voice','audio','video','video_note')
               THEN {STT_EXCLUSION_SQL} END AS stt_exclusion
      FROM conversation_messages m
      LEFT JOIN message_transcripts t ON t.message_id=m.id
      WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
      ORDER BY m.sent_at DESC,m.tg_message_id DESC LIMIT %s
    """,(args.owner,args.peer,args.limit)).fetchall()
    print(json.dumps({"status":"ok","peer":args.peer,"count":len(rows),"messages":rows},ensure_ascii=False,default=str))
  elif args.command=="auto-send":
   if args.auto_send is None:PARSER.error("Specify --auto-send or --no-auto-send")
   row=db.execute("UPDATE contacts SET auto_send_enabled=%s,updated_at=now() WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s RETURNING peer_tg_user_id,auto_send_enabled",(args.auto_send,args.owner,args.peer)).fetchone()
   print(json.dumps({"status":"updated" if row else "not_found","contact":row,"note":"Delivery engine is not enabled yet; this flag alone does not send messages"},default=str))
  elif args.command in ("remove","disable","enable"):
   row=db.execute("SELECT id,display_name,peer_tg_user_id,policy FROM contacts WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE",(args.owner,args.peer)).fetchone()
   if row is None:
    print(json.dumps({"status":"not_found","peer":args.peer}))
   elif args.command in ("disable","enable"):
    policy="disabled" if args.command=="disable" else "draft_only"
    db.execute("UPDATE contacts SET policy=%s,updated_at=now() WHERE id=%s",(policy,row["id"]))
    print(json.dumps({"status":"updated","peer":args.peer,"policy":policy}))
   else:
    counts={}
    for table,field in (("conversation_messages","peer_tg_user_id"),("import_job_contacts","contact_id"),("import_progress","contact_id")):
     counts[table]=db.execute("SELECT count(*) AS n FROM "+table+" WHERE "+("owner_tg_user_id=%s AND peer_tg_user_id=%s" if table=="conversation_messages" else "contact_id=%s"),(args.owner,args.peer) if table=="conversation_messages" else (row["id"],)).fetchone()["n"]
    if not args.confirm_delete:
     print(json.dumps({"status":"confirmation_required","peer":args.peer,"display_name":row["display_name"],"will_delete":counts},default=str))
    else:
     # Stop future queue processing and remove dependent records transactionally.
     db.execute("DELETE FROM import_progress WHERE contact_id=%s",(row["id"],))
     db.execute("DELETE FROM import_job_contacts WHERE contact_id=%s",(row["id"],))
     db.execute("DELETE FROM conversation_messages WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s",(args.owner,args.peer))
     db.execute("DELETE FROM contacts WHERE id=%s",(row["id"],))
     print(json.dumps({"status":"removed","peer":args.peer,"deleted":counts},default=str))
  else:
   peers=sorted(set(args.peers))
   rows=db.execute("SELECT id,peer_tg_user_id FROM contacts WHERE owner_tg_user_id=%s AND peer_tg_user_id=ANY(%s)",(args.owner,peers)).fetchall()
   if len(rows)!=len(peers):
    print(json.dumps({"error":"register all contacts before queue-import","known_peers":[r["peer_tg_user_id"] for r in rows]}))
    sys.exit(2)
   job=db.execute("INSERT INTO import_jobs(owner_tg_user_id) VALUES(%s) RETURNING id",(args.owner,)).fetchone()["id"]
   for row in rows: db.execute("INSERT INTO import_job_contacts(job_id,contact_id) VALUES(%s,%s)",(job,row["id"]))
   print(json.dumps({"queued_job":job,"contacts":len(rows),"note":"Only queued; actual history sync worker not installed."}))
