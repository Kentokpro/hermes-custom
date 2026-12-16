"""HermesExt auth gate: invite-only account creation, session access validation.

Run only behind Caddy; listens on 127.0.0.1. Do not expose this app publicly.
"""
import os, sqlite3, secrets, hashlib, time, re, html
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote
from fastapi import FastAPI, Request, Form
from fastapi.responses import HTMLResponse, RedirectResponse, PlainTextResponse
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError, VerificationError

DB = Path(os.environ.get("NSAUTH_DB", "/var/lib/hermes_ext/auth/auth.db"))
COOKIE = "hermes_ext_session"
EXPIRE = 12 * 3600
ph = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=2)
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
BAN_THRESHOLD = 20
failures = {}

@contextmanager
def db():
    DB.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB), timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()

def init_db():
    with db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, username TEXT UNIQUE NOT NULL, password_hash TEXT NOT NULL, created INTEGER NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS invites (code_hash TEXT PRIMARY KEY, used_by INTEGER, used_at INTEGER, expires INTEGER NOT NULL, label TEXT NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS sessions (token_hash TEXT PRIMARY KEY, user_id INTEGER NOT NULL, expires INTEGER NOT NULL, csrf_hash TEXT NOT NULL)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_sessions_expires ON sessions(expires)")
        c.execute("CREATE TABLE IF NOT EXISTS ip_attempts (ip TEXT PRIMARY KEY, failures INTEGER NOT NULL DEFAULT 0, banned_at INTEGER)")

init_db()

def hash_token(t):
    return hashlib.sha256(t.encode()).hexdigest()

def logged_user(req):
    token = req.cookies.get(COOKIE, "")
    if len(token) < 32:
        return None
    with db() as c:
        row = c.execute("SELECT u.username,s.csrf_hash FROM sessions s JOIN users u ON u.id=s.user_id WHERE s.token_hash=? AND s.expires>?", (hash_token(token), int(time.time()))).fetchone()
    return row

def render(title, inner, status=200):
    page = """<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>HermesExt · %s</title><style>body{font:16px system-ui;max-width:440px;margin:8vh auto;padding:20px;color:#142235}main{border:1px solid #d8dde7;border-radius:12px;padding:24px}input,button{display:block;box-sizing:border-box;width:100%%;padding:12px;margin:12px 0;font:inherit;border-radius:7px}button{background:#174f93;color:white;border:0;cursor:pointer}small{color:#667}a{color:#174f93}</style><main><h2>%s</h2>%s</main></html>""" % (html.escape(title),html.escape(title),inner)
    return HTMLResponse(page,status_code=status,headers={"Cache-Control":"no-store","X-Content-Type-Options":"nosniff","Content-Security-Policy":"default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'","Referrer-Policy":"no-referrer"})

def client_ip(req):
    # This app must be bound to localhost, reached only via trusted Caddy.
    import ipaddress
    header = req.headers.get("x-forwarded-for", "")
    value = header.split(",")[0].strip() if header else (req.client.host if req.client else "")
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        return None

def is_banned(ip):
    if not ip:
        return True
    with db() as c:
        row = c.execute("SELECT banned_at FROM ip_attempts WHERE ip=?", (ip,)).fetchone()
        return bool(row and row[0] is not None)

def record_bad_login(ip):
    if not ip:
        return
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        c.execute("INSERT INTO ip_attempts(ip,failures,banned_at) VALUES(?,1,NULL) ON CONFLICT(ip) DO UPDATE SET failures=failures+1",(ip,))
        row=c.execute("SELECT failures,banned_at FROM ip_attempts WHERE ip=?",(ip,)).fetchone()
        if row[0]>=BAN_THRESHOLD and row[1] is None:
            c.execute("UPDATE ip_attempts SET banned_at=? WHERE ip=?",(int(time.time()),ip))

def reset_bad_login(ip):
    if not ip:
        return
    with db() as c:
        c.execute("DELETE FROM ip_attempts WHERE ip=? AND banned_at IS NULL",(ip,))

@app.middleware("http")
async def block_ip_globally(req:Request,call_next):
    if is_banned(client_ip(req)):
        return PlainTextResponse("Forbidden",status_code=403,headers={"Cache-Control":"no-store"})
    return await call_next(req)

def limited(req, username=""):
    key=(req.client.host if req.client else "unknown", username.lower())
    now=time.monotonic()
    entries=[v for v in failures.get(key,[]) if now-v<900]
    failures[key]=entries
    return len(entries)>=8

def mark_failed(req,username=""):
    key=(req.client.host if req.client else "unknown",username.lower())
    failures.setdefault(key,[]).append(time.monotonic())

@app.get("/_auth/login")
def login_page(req: Request):
    if logged_user(req):
        return RedirectResponse("/",status_code=303)
    return render("Вход в HermesExt",'<form method="post" action="/_auth/login"><label>Логин<input name="username" autocomplete="username" required></label><label>Пароль<input type="password" name="password" autocomplete="current-password" required></label><button>Войти</button></form>')

@app.post("/_auth/login")
def login(req:Request,username:str=Form(...),password:str=Form(...)):
    if len(username)>80 or len(password)>1024 :
        return render("Вход ограничен","Повтори попытку позднее.",429)
    with db() as c:
        row=c.execute("SELECT id,password_hash FROM users WHERE username=?",(username.strip().lower(),)).fetchone()
        valid=False
        if row:
            try:
                valid=ph.verify(row[1],password)
            except (VerifyMismatchError,VerificationError):
                pass
        if not valid:
            record_bad_login(client_ip(req))
            return render("Ошибка входа","Неверный логин или пароль.",401)
        reset_bad_login(client_ip(req))
        token=secrets.token_urlsafe(40)
        csrf=secrets.token_urlsafe(32)
        c.execute("DELETE FROM sessions WHERE user_id=?",(row[0],))
        c.execute("INSERT INTO sessions(token_hash,user_id,expires,csrf_hash) VALUES(?,?,?,?)",(hash_token(token),row[0],int(time.time())+EXPIRE,hash_token(csrf)))
    response=RedirectResponse("/",status_code=303)
    response.set_cookie(COOKIE,token,secure=True,httponly=True,samesite="lax",max_age=EXPIRE,path="/")
    return response

@app.get("/_auth/register")
def register_page():
    return render("Регистрация по приглашению",'<form method="post" action="/_auth/register"><label>Одноразовый код<input name="invite" required autocomplete="off"></label><label>Логин<input name="username" required></label><label>Пароль (не менее 14 символов)<input type="password" name="password" minlength="14" required autocomplete="new-password"></label><button>Создать аккаунт</button></form>')

@app.post("/_auth/register")
def register(req:Request,invite:str=Form(...),username:str=Form(...),password:str=Form(...)):
    username=username.strip().lower()
    if not re.fullmatch(r"[a-z0-9_.-]{3,40}",username) or not 14<=len(password)<=256 or len(invite)>200:
        record_bad_login(client_ip(req))
        return render("Регистрация отклонена","Проверь имя, пароль и повтори позднее.",400)
    with db() as c:
        c.execute("BEGIN IMMEDIATE")
        row=c.execute("SELECT used_by,expires FROM invites WHERE code_hash=?",(hash_token(invite),)).fetchone()
        if not row or row[0] is not None or (row[1]!=0 and row[1]<=int(time.time())):
            c.rollback()
            record_bad_login(client_ip(req))
            return render("Регистрация отклонена","Код недействителен или уже использован.",403)
        if c.execute("SELECT id FROM users WHERE username=?",(username,)).fetchone():
            c.rollback()
            record_bad_login(client_ip(req))
            return render("Регистрация отклонена","Этот логин занят.",409)
        c.execute("INSERT INTO users(username,password_hash,created) VALUES(?,?,?)",(username,ph.hash(password),int(time.time())))
        user_id=c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("UPDATE invites SET used_by=?,used_at=? WHERE code_hash=? AND used_by IS NULL",(user_id,int(time.time()),hash_token(invite)))
    reset_bad_login(client_ip(req))
    return render("Аккаунт создан",'<p>Регистрация завершена.</p><a href="/_auth/login">Перейти ко входу</a>')

@app.get("/_auth/check")
def check(req:Request):
    if logged_user(req):
        return PlainTextResponse("OK",headers={"Cache-Control":"no-store"})
    return RedirectResponse("/_auth/login",status_code=303,headers={"Cache-Control":"no-store"})

@app.get("/_auth/logout")
def logout_form(req:Request):
    user=logged_user(req)
    if not user:
        return RedirectResponse("/_auth/login",status_code=303)
    # JS is disabled by CSP; require an explicit POST with one-time CSRF per session.
    token=req.cookies.get(COOKIE,"")
    nonce=secrets.token_urlsafe(24)
    with db() as c:
        c.execute("UPDATE sessions SET csrf_hash=? WHERE token_hash=?",(hash_token(nonce),hash_token(token)))
    return render("Выход",'<form method="post" action="/_auth/logout"><input type="hidden" name="csrf" value="'+html.escape(nonce)+'"><button>Выйти</button></form>')

@app.post("/_auth/logout")
def logout(req:Request,csrf:str=Form(...)):
    tok=req.cookies.get(COOKIE,"")
    with db() as c:
        row=c.execute("SELECT csrf_hash FROM sessions WHERE token_hash=?",(hash_token(tok),)).fetchone()
        if not row or not secrets.compare_digest(row[0],hash_token(csrf)):
            return PlainTextResponse("Forbidden",status_code=403)
        c.execute("DELETE FROM sessions WHERE token_hash=?",(hash_token(tok),))
    res=RedirectResponse("/_auth/login",status_code=303)
    res.delete_cookie(COOKIE,path="/")
    return res
