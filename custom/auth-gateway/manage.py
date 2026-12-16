"""Offline invitation manager. Execute as the nsauth service user. Never paste invite codes into logs/chat."""
import argparse, secrets, time
from auth import db,hash_token
p=argparse.ArgumentParser()
p.add_argument("command",choices=["invite","invites","users","unban","bans"])
p.add_argument("--label",default="new user")
p.add_argument("--hours",type=int,default=0)
p.add_argument("--ip",default=None)
a=p.parse_args()
if a.command=="invite":
    assert 0<=a.hours<=168
    if not __import__('sys').stdout.isatty():
        raise SystemExit('Interactive terminal required for secret creation')
    secret=secrets.token_urlsafe(32)
    with db() as c:
        c.execute("INSERT INTO invites(code_hash,expires,label) VALUES(?,?,?)",(hash_token(secret),0 if a.hours == 0 else int(time.time())+a.hours*3600,a.label))
    print("INVITE_CODE:",secret)
elif a.command=="invites":
    with db() as c:
        for label,exp,used in c.execute("SELECT label,expires,used_by IS NOT NULL FROM invites ORDER BY expires"):
            print(label,"used" if used else ("expired" if exp!=0 and exp<=time.time() else "active"))
elif a.command=="users":
    with db() as c:
        for (name,) in c.execute("SELECT username FROM users ORDER BY id"):
            print(name)
elif a.command=="bans":
    with db() as c:
        for ip,failures,when in c.execute("SELECT ip,failures,banned_at FROM ip_attempts WHERE banned_at IS NOT NULL ORDER BY banned_at"):
            print(ip,"failures",failures,"banned_at",when)
elif a.command=="unban":
    import ipaddress
    if not a.ip:
        raise SystemExit("Specify --ip")
    ip=str(ipaddress.ip_address(a.ip))
    with db() as c:
        c.execute("DELETE FROM ip_attempts WHERE ip=?",(ip,))
    print("UNBANNED",ip)
