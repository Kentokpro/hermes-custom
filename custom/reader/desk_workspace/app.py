"""Minimal protected Russian workspace and a browser-bound one-time SSO bridge."""

from __future__ import annotations

import asyncio
import html
import ipaddress
import os
import re
import secrets
import time
from dataclasses import dataclass
from typing import Callable
from urllib.parse import parse_qsl, urlencode

from fastapi import FastAPI, Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse

from .config import ConfigurationError, Settings
from .source import Denied, NoSession, SourceAuth, Unavailable, digest
from .state import FLOW_SECONDS, State, csrf_for

SOURCE_COOKIE = "hermes_ext_session"
FLOW_COOKIE = "__Host-desk_flow"
RESUME_COOKIE = "__Host-desk_resume"
DESK_COOKIE = "__Host-desk_session"
TOKEN = re.compile(r"[A-Za-z0-9_-]{32,128}\Z")
HEARTBEAT_SECONDS = 0.5

SAFE_HEADERS = {
    "Cache-Control": "no-store, max-age=0",
    "Pragma": "no-cache",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
    "X-Robots-Tag": "noindex, nofollow",
}
DEFAULT_CSP = "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"


def failure(status: int) -> JSONResponse:
    # Never reflect request values, credentials, exception text, paths, or database content.
    label = "authorization_unavailable" if status == 503 else "access_denied"
    return JSONResponse({"error": label}, status_code=status)


def unique_header(request: Request, name: str) -> str:
    values = request.headers.getlist(name)
    if len(values) > 1:
        raise Denied("Access denied")
    return values[0] if values else ""


def cookie(request: Request, name: str) -> str:
    # Duplicate cookies are ambiguous even if a framework would select one of them.
    found = []
    for header in request.headers.getlist("cookie"):
        for item in header.split(";"):
            key, separator, value = item.strip().partition("=")
            if separator and key == name:
                found.append(value)
    if len(found) != 1 or TOKEN.fullmatch(found[0]) is None:
        return ""
    return found[0]


def put_cookie(response, name: str, value: str, seconds: int) -> None:
    response.set_cookie(
        name, value, max_age=seconds, path="/", secure=True, httponly=True, samesite="lax"
    )


def clear_cookie(response, name: str) -> None:
    response.delete_cookie(name, path="/", secure=True, httponly=True, samesite="lax")


def query(request: Request, allowed: set[str]) -> dict[str, str]:
    if len(request.scope.get("query_string", b"")) > 1024:
        raise Denied("Access denied")
    result = {}
    for key, value in request.query_params.multi_items():
        if key not in allowed or key in result:
            raise Denied("Access denied")
        result[key] = value
    return result


async def form(request: Request, required: set[str]) -> dict[str, str]:
    if request.scope.get("query_string", b""):
        raise Denied("Access denied")
    content_type = unique_header(request, "content-type").split(";", 1)[0].strip().lower()
    if content_type != "application/x-www-form-urlencoded":
        raise Denied("Access denied")
    raw = bytearray()
    async for part in request.stream():
        if len(raw) + len(part) > 4096:
            raise Denied("Access denied")
        raw.extend(part)
    try:
        pairs = parse_qsl(raw.decode("ascii"), keep_blank_values=True, strict_parsing=True)
    except (ValueError, UnicodeError) as exc:
        raise Denied("Access denied") from exc
    result = {}
    for key, value in pairs:
        if key not in required or key in result or TOKEN.fullmatch(value) is None:
            raise Denied("Access denied")
        result[key] = value
    if set(result) != required:
        raise Denied("Access denied")
    return result


@dataclass
class Runtime:
    clock: Callable[[], float] = time.time

    def now(self) -> int:
        return int(self.clock())


class Guard:
    """Default-deny boundary covers unknown routes, files, streams, and WebSockets."""

    def __init__(self, app, settings: Settings, source: SourceAuth, state: State, runtime: Runtime):
        self.app, self.settings, self.source, self.state, self.runtime = (
            app, settings, source, state, runtime
        )

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            return await self.app(scope, receive, send)
        if scope["type"] == "websocket":
            # There is no live chat in Task01. No upgrade can bypass authentication.
            await send({"type": "websocket.close", "code": 1008})
            return
        if scope["type"] != "http":
            return

        started = False

        async def safe_send(message):
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                headers = list(message.get("headers", []))
                present = {key.lower() for key, _ in headers}
                for key, value in SAFE_HEADERS.items():
                    key_bytes = key.lower().encode("ascii")
                    if key_bytes not in present:
                        headers.append((key_bytes, value.encode("ascii")))
                if b"content-security-policy" not in present:
                    headers.append((b"content-security-policy", DEFAULT_CSP.encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        request = Request(scope, receive)
        try:
            # With uvicorn --no-proxy-headers a Unix socket has no remote INET peer.
            # A caller-controlled forwarded header can never replace this check.
            if not self.settings.test_mode and scope.get("client") is not None:
                raise Denied("Access denied")
            host = unique_header(request, "host")
            origin = self.settings.origins_by_host.get(host)
            if origin is None:
                raise Denied("Access denied")
            proto = unique_header(request, "x-desk-forwarded-proto")
            ip = unique_header(request, "x-desk-client-ip")
            if self.settings.test_mode:
                proto = proto or scope.get("scheme", "")
                ip = ip or (scope.get("client") or ("", 0))[0]
            if proto != "https":
                raise Denied("Access denied")
            try:
                ip = str(ipaddress.ip_address(ip))
            except ValueError as exc:
                raise Denied("Access denied") from exc
            self.source.check_ip(ip)
            scope.setdefault("state", {}).update(origin=origin, ip=ip)
            path, method = scope.get("path", ""), scope.get("method", "")
            if origin != self.settings.desk_origin:
                if (path, method) not in {("/_desk/authorize", "GET"), ("/_desk/resume", "GET")}:
                    raise Denied("Access denied")
            elif (path, method) not in {
                ("/auth/start", "GET"), ("/auth/callback", "POST"), ("/auth/logged-out", "GET")
            }:
                desk_token = cookie(request, DESK_COOKIE)
                try:
                    if not desk_token:
                        raise Denied("Access denied")
                    identity = self.state.session(desk_token, self.source, ip, self.runtime.now())
                except Denied:
                    response = RedirectResponse("/auth/start", status_code=303) if (
                        path == "/" and method in {"GET", "HEAD"}
                    ) else failure(401)
                    clear_cookie(response, DESK_COOKIE)
                    return await response(scope, receive, safe_send)
                scope["state"].update(identity=identity, desk_token=desk_token)
            await self.app(scope, receive, safe_send)
        except Denied:
            if not started:
                await failure(403)(scope, receive, safe_send)
        except Unavailable:
            if not started:
                await failure(503)(scope, receive, safe_send)


CSS = """
:root{color-scheme:light;font:16px/1.5 system-ui,sans-serif;color:#202034;background:#f4f3fa}
*{box-sizing:border-box}body{margin:0}header,main{max-width:920px;margin:auto;padding:24px}
header{display:flex;gap:16px;justify-content:space-between;align-items:center;flex-wrap:wrap}
a{color:#4b348d;text-underline-offset:3px}a:focus-visible,button:focus-visible{outline:3px solid #6b50af;outline-offset:4px}
main{padding-top:16px}article{background:white;border:1px solid #ddd7eb;border-radius:20px;padding:32px}
h1{font-size:clamp(1.7rem,5vw,2.4rem);line-height:1.2;margin:0 0 16px}h2{font-size:1.2rem;margin-top:28px}
p{max-width:66ch}.muted{color:#5d5a6c}.identity{font-size:.9rem;overflow-wrap:anywhere}
.actions{display:flex;gap:16px;align-items:center;flex-wrap:wrap;margin-top:28px}
button{font:inherit;background:#5b3e99;color:white;border:0;border-radius:10px;padding:11px 18px;cursor:pointer}
.notice{border-left:4px solid #8a71bd;padding:12px 16px;background:#f7f5fb;border-radius:0 8px 8px 0}
footer{font-size:.875rem;margin-top:24px;color:#625b72}
@media(max-width:540px){header,main{padding:16px}article{padding:22px}header{align-items:flex-start}}
"""


def page(title: str, body: str, *, action: str = "'self'", script: str = "", post_form: bool = False) -> HTMLResponse:
    nonce = secrets.token_urlsafe(24)
    script_markup = f'<script nonce="{nonce}">{script}</script>' if script else ""
    response = HTMLResponse(
        '<!doctype html><html lang="ru"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        f'<title>{html.escape(title)}</title><style nonce="{nonce}">{CSS}</style></head>'
        f'<body>{body}{script_markup}</body></html>'
    )
    response.headers["Content-Security-Policy"] = (
        f"default-src 'none'; style-src 'nonce-{nonce}'; script-src 'nonce-{nonce}'; "
        f"form-action {action}; base-uri 'none'; frame-ancestors 'none'; connect-src 'self'"
    )
    if post_form:
        # Fetch's navigation POST rules turn Origin into null under no-referrer.
        # Send only the public HTTPS origin: never a path, flow ID, or ticket.
        response.headers["Referrer-Policy"] = "strict-origin"
    return response


def create_app(settings: Settings) -> FastAPI:
    source = SourceAuth(settings)
    source.validate_mappings()
    state, runtime = State(settings), Runtime()
    application = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, redirect_slashes=False)
    application.state.settings = settings
    application.state.source = source
    application.state.store = state
    application.state.runtime = runtime
    application.add_middleware(Guard, settings=settings, source=source, state=state, runtime=runtime)

    @application.exception_handler(Denied)
    async def denied_handler(_request, _error):
        return failure(403)

    @application.exception_handler(Unavailable)
    async def unavailable_handler(_request, _error):
        return failure(503)

    def source_identity(request: Request):
        token = cookie(request, SOURCE_COOKIE)
        if not token:
            raise NoSession("Access denied")
        return source.identity(digest(token), request.state.ip, runtime.now(), request.state.origin)

    def ticket_page(ticket: str):
        action = settings.desk_origin + "/auth/callback"
        result = page(
            "Переход в рабочее пространство",
            '<main><article><h1>Переходим в рабочее пространство</h1>'
            '<p>Вход в HermesExt подтверждён.</p>'
            f'<form id="transition" method="post" action="{html.escape(action, quote=True)}">'
            f'<input type="hidden" name="ticket" value="{ticket}">'
            '<button type="submit">Продолжить</button></form></article></main>',
            action=settings.desk_origin,
            script='document.getElementById("transition").submit();',
            post_form=True,
        )
        clear_cookie(result, RESUME_COOKIE)
        return result

    @application.get("/auth/start")
    async def start(request: Request):
        values = query(request, {"source"})
        origin = values.get("source", settings.source_origin)
        if origin not in settings.source_origins:
            raise Denied("Access denied")
        flow_id, browser_token = state.new_flow(
            origin, request.state.ip, runtime.now(), cookie(request, FLOW_COOKIE)
        )
        response = RedirectResponse(
            origin + "/_desk/authorize?" + urlencode({"flow": flow_id}), status_code=303
        )
        put_cookie(response, FLOW_COOKIE, browser_token, FLOW_SECONDS)
        return response

    @application.get("/_desk/authorize")
    async def authorize(request: Request):
        values = query(request, {"flow"})
        flow_id = values.get("flow", "")
        if TOKEN.fullmatch(flow_id) is None:
            raise Denied("Access denied")
        try:
            identity = source_identity(request)
        except NoSession:
            resume = state.set_resume(flow_id, request.state.origin, runtime.now())
            response = RedirectResponse("/_auth/login", status_code=303)
            put_cookie(response, RESUME_COOKIE, resume, FLOW_SECONDS)
            return response
        return ticket_page(state.issue(flow_id, identity, runtime.now()))

    @application.get("/_desk/resume")
    async def resume(request: Request):
        query(request, set())
        token = cookie(request, RESUME_COOKIE)
        try:
            if not token:
                raise Denied("Access denied")
            flow_id = state.resume_flow(token, request.state.origin, runtime.now())
            identity = source_identity(request)
            return ticket_page(state.issue(flow_id, identity, runtime.now()))
        except Denied:
            response = RedirectResponse("/", status_code=303)
            clear_cookie(response, RESUME_COOKIE)
            return response

    @application.post("/auth/callback")
    async def callback(request: Request):
        origin = unique_header(request, "origin")
        if origin not in settings.source_origins:
            raise Denied("Access denied")
        browser_token = cookie(request, FLOW_COOKIE)
        if not browser_token:
            raise Denied("Access denied")
        values = await form(request, {"ticket"})
        token, expires, _identity = state.consume(
            values["ticket"], browser_token, origin, request.state.ip, runtime.now(), source
        )
        response = RedirectResponse("/", status_code=303)
        put_cookie(response, DESK_COOKIE, token, expires - runtime.now())
        return response

    @application.get("/")
    async def home(request: Request):
        identity = request.state.identity
        csrf = csrf_for(request.state.desk_token)
        return page(
            "Рабочее пространство Пользователь",
            f'<header><a href="{html.escape(identity.source_origin, quote=True)}/">← Общая панель HermesExt</a>'
            f'<span class="identity">{html.escape(identity.username)} · управляющий</span></header>'
            '<main><article><h1>Рабочее пространство Пользователь</h1>'
            '<p>Отдельное место для повседневной работы с Hermes.</p>'
            '<section class="notice"><strong>Функции пока не подключены</strong>'
            '<p>Чат, файлы, голос, проекты и канбан появятся на следующих согласованных этапах. '
            'Рабочие данные и поручения здесь пока не принимаются.</p></section>'
            '<div class="actions"><form action="/auth/logout" method="post">'
            f'<input type="hidden" name="csrf" value="{csrf}">'
            '<button type="submit">Выйти из рабочего пространства</button></form></div>'
            '<footer>Выход здесь завершает доступ к рабочему пространству во всех вкладках, '
            'связанных с этим входом. В общей панели вход сохранится.</footer></article></main>',
            post_form=True,
        )

    @application.get("/api/me")
    async def me(request: Request):
        identity = request.state.identity
        return {
            "account_id": identity.account_id,
            "actor_id": identity.actor_id,
            "username": identity.username,
            "role": identity.role,
            "channel": "desk_workspace",
            "csrf_token": csrf_for(request.state.desk_token),
        }

    @application.post("/auth/logout")
    async def logout(request: Request):
        if unique_header(request, "origin") != settings.desk_origin:
            raise Denied("Access denied")
        values = await form(request, {"csrf"})
        origin = state.logout(
            request.state.desk_token, values["csrf"], cookie(request, FLOW_COOKIE), runtime.now()
        )
        response = RedirectResponse(
            "/auth/logged-out?" + urlencode({"source": origin}), status_code=303
        )
        clear_cookie(response, DESK_COOKIE)
        clear_cookie(response, FLOW_COOKIE)
        return response

    @application.get("/auth/logged-out")
    async def logged_out(request: Request):
        origin = query(request, {"source"}).get("source", settings.source_origin)
        if origin not in settings.source_origins:
            raise Denied("Access denied")
        escaped = html.escape(origin, quote=True)
        return page(
            "Вы вышли из рабочего пространства",
            '<main><article><h1>Вы вышли из рабочего пространства</h1>'
            '<p>Вход в общую панель HermesExt сохранён. Автоматический повторный вход отключён '
            'на этой странице.</p><div class="actions">'
            f'<a href="/auth/start?{html.escape(urlencode({"source": origin}), quote=True)}">Войти снова</a>'
            f'<a href="{escaped}/">Общая панель</a>'
            f'<a href="{escaped}/_auth/logout">Выйти также из общей панели</a>'
            '</div></article></main>',
        )

    @application.get("/events")
    async def events(request: Request):
        async def heartbeat():
            while True:
                try:
                    # Check both local logout and live source expiry/revocation on every beat.
                    state.session(request.state.desk_token, source, request.state.ip, runtime.now())
                except (Denied, Unavailable):
                    break
                yield b": workspace heartbeat\n\n"
                await asyncio.sleep(HEARTBEAT_SECONDS)

        return StreamingResponse(
            heartbeat(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"}
        )

    @application.get("/files/{path:path}")
    async def no_files(request: Request):
        return JSONResponse({"error": "not_connected"}, status_code=404)

    return application


class ConfiguredApplication:
    """Uvicorn entry point; missing config is fatal before serving any request."""

    def __init__(self):
        self.application = None

    async def __call__(self, scope, receive, send):
        if self.application is None:
            location = os.environ.get("DESK_CONFIG")
            if not location:
                raise ConfigurationError("DESK_CONFIG is required")
            self.application = create_app(Settings.from_json(location))
        await self.application(scope, receive, send)


app = ConfiguredApplication()
