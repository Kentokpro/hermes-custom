"""Transactional route state with a capability check outside the write lock."""
from __future__ import annotations

from dataclasses import dataclass
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from typing import Callable, Mapping
import uuid

from .models import Decision, ModelCapabilities, Route, TrustedIdentity
from .parser import Command, HEADER_SCAN, parse_command

_UNCHANGED = object()
_MODEL_ID = re.compile(r"(?<![\w/])([a-z0-9][a-z0-9._-]*/[a-z0-9][a-z0-9._:+-]*)(?![\w/])", re.I)
_EFFORT = re.compile(r"(?<![\w/.-])(xhigh|max|high|medium|low|minimal|none)(?![\w/.-])", re.I)
_EFFORT_RU = (
    (r"\bсредн\w*\b", "medium"), (r"\bвысок\w*\b", "high"),
    (r"\bнизк\w*\b", "low"), (r"\bминимальн\w*\b", "minimal"),
    (r"\bмаксимальн\w*\b", "max"), (r"\bбез\s+рассуждений\b", "none"),
)
_NO_EFFORT_PARAMETER = re.compile(r"^(?:без\s+выбора(?:\s+усилия)?|доступный\s+режим|без\s+параметра)\s*[.!]?$", re.I)
_CANCEL = re.compile(r"^(?:отмена|отмени(?:\s+переключение)?|забудь\s+(?:это|переключение))\s*[.!]?$", re.I)


@dataclass
class _Snapshot:
    revision: int = 0
    route: dict | None = None
    last_openrouter: dict | None = None
    pending: dict | None = None


@dataclass
class _Plan:
    decision: Decision
    route: object = _UNCHANGED
    last_openrouter: object = _UNCHANGED
    pending: object = _UNCHANGED

    @property
    def mutates(self):
        return any(x is not _UNCHANGED for x in (self.route, self.last_openrouter, self.pending))


class Router:
    """Shared routing backend.

    capability_lookup(provider, model) -> ModelCapabilities or equivalent mapping.
    A callback error fails closed for the requested change, preserving old state.
    ``efforts=None`` explicitly means no adjustable reasoning parameter; an empty
    tuple is invalid/incomplete metadata, never permission to guess a value.
    """

    def __init__(self, config: Mapping, state_path: str | Path,
                 capability_lookup: Callable[[str, str], ModelCapabilities | Mapping]):
        self.config = json.loads(json.dumps(config))
        self.capability_lookup = capability_lookup
        self.path = Path(state_path)
        self._validate_config()
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.path.is_symlink():
            raise ValueError("route database must not be a symlink")
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            if not self.path.is_file():
                raise ValueError("route database must be a regular file") from None
        else:
            os.close(fd)
        with self._db() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise RuntimeError("unsupported model routing schema version")
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS route_state (
                    scope TEXT PRIMARY KEY, revision INTEGER NOT NULL,
                    route TEXT, last_openrouter TEXT, pending TEXT,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS route_events (
                    scope TEXT NOT NULL, event_id TEXT NOT NULL,
                    input_sha256 TEXT NOT NULL, decision_kind TEXT NOT NULL,
                    created_at TEXT NOT NULL, PRIMARY KEY(scope,event_id)
                );
                PRAGMA user_version=1;
                COMMIT;
            """)
        os.chmod(self.path, 0o600)

    def _validate_config(self):
        cfg = self.config
        if cfg.get("schema_version") != 1:
            raise ValueError("invalid configuration version")
        self.profiles = cfg["profiles"]
        self.base_name = cfg.get("base_profile", "base")
        if self.base_name not in self.profiles:
            raise ValueError("base profile missing")
        self.aliases = {}
        for name, profile in self.profiles.items():
            if not isinstance(name, str) or not name:
                raise ValueError("invalid profile name")
            if profile.get("provider") not in ("openrouter", "openai-codex"):
                raise ValueError("unsupported configured provider")
            if not isinstance(profile.get("model"), str) or not profile["model"]:
                raise ValueError("model ID missing")
            if not isinstance(profile.get("effort"), str) or not profile["effort"]:
                raise ValueError("configured profile effort missing")
            for alias in [name, profile["model"], *profile.get("aliases", [])]:
                key = alias.casefold()
                previous = self.aliases.get(key)
                if previous and previous != name:
                    raise ValueError("ambiguous configured alias")
                self.aliases[key] = name
        base = self.profiles[self.base_name]
        if (base["provider"], base["model"], base["effort"]) != ("openai-codex", "gpt-6.1-sol", "medium"):
            raise ValueError("baseline must be openai-codex/gpt-6.1-sol/medium")
        self.managers = frozenset(str(x) for x in cfg["managers"])
        if not self.managers or str(cfg["rdc_owner"]) not in self.managers:
            raise ValueError("invalid managers")
        self.topic_profiles = {}
        for topic in cfg.get("topic_profiles", []):
            key = (str(topic["chat_id"]), str(topic["thread_id"]))
            if (key in self.topic_profiles or topic["profile"] not in self.profiles
                    or key[0] != str(cfg["control_chat"]) or not key[1].isdecimal() or int(key[1]) <= 0):
                raise ValueError("invalid topic profile")
            self.topic_profiles[key] = topic["profile"]

    @contextmanager
    def _db(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=10000")
        try:
            yield db
        finally:
            db.close()

    def _scope(self, identity: TrustedIdentity) -> str:
        if not isinstance(identity, TrustedIdentity):
            raise TypeError("trusted transport identity required")
        actor = str(identity.actor_id)
        if type(identity.actor_id) is bool or actor not in self.managers:
            raise PermissionError("model routing is restricted to managing actors")
        if identity.event_id is not None and (not isinstance(identity.event_id, str)
                or not identity.event_id or len(identity.event_id) > 256):
            raise ValueError("invalid transport event ID")
        if identity.transport == "telegram":
            chat = str(identity.chat_id)
            if chat not in (actor, str(self.config["control_chat"])) or identity.conversation_id is not None:
                raise PermissionError("not a permitted Telegram control destination")
            thread = None if identity.thread_id is None else str(identity.thread_id)
            if thread is not None and (not thread.isdecimal() or int(thread) <= 0):
                raise ValueError("invalid topic ID")
            if chat == actor and thread is not None:
                raise ValueError("a private control conversation cannot use a forum thread")
            values = ["telegram", actor, chat, thread]
        elif identity.transport == "chatgpt_rdc":
            if actor != str(self.config["rdc_owner"]) or identity.chat_id is not None or identity.thread_id is not None:
                raise PermissionError("not the authorised ChatGPT/RDC owner")
            try:
                conversation = str(uuid.UUID(identity.conversation_id))
            except (ValueError, TypeError, AttributeError):
                raise ValueError("server-issued conversation UUID required") from None
            values = ["chatgpt_rdc", actor, conversation]
        else:
            raise PermissionError("unknown control transport")
        return json.dumps(values, separators=(",", ":"), ensure_ascii=True)

    def _snapshot(self, db, scope):
        row = db.execute("SELECT revision,route,last_openrouter,pending FROM route_state WHERE scope=?", (scope,)).fetchone()
        if not row:
            return _Snapshot()
        return _Snapshot(row["revision"], *(json.loads(row[k]) if row[k] is not None else None
                                           for k in ("route", "last_openrouter", "pending")))

    def _default(self, identity):
        name = self.topic_profiles.get((str(identity.chat_id), str(identity.thread_id)), self.base_name)
        item = self.profiles[name]
        return Route(item["provider"], item["model"], item["effort"], item["provider"] == "openrouter")

    def _current(self, identity, snapshot):
        return Route(**snapshot.route) if snapshot.route else self._default(identity)

    def current(self, identity: TrustedIdentity) -> Route:
        scope = self._scope(identity)
        with self._db() as db:
            return self._current(identity, self._snapshot(db, scope))

    def has_pending(self, identity: TrustedIdentity) -> bool:
        """Read pending control state without parsing input or calling the catalogue."""
        scope = self._scope(identity)
        with self._db() as db:
            return self._snapshot(db, scope).pending is not None

    @staticmethod
    def _describe(route):
        effort = route.effort if route.effort is not None else "параметр усилия не поддерживается"
        return f"{route.provider} / {route.model} / {effort}"

    def status(self, identity: TrustedIdentity) -> Decision:
        scope = self._scope(identity)
        with self._db() as db:
            snapshot = self._snapshot(db, scope)
        route = self._current(identity, snapshot)
        text = "Текущий маршрут: " + self._describe(route) + "."
        if snapshot.pending:
            text += " Ожидается уточнение выбора; прежний маршрут пока сохраняется."
        return Decision("reply", route, text, reason="status")

    def process(self, identity: TrustedIdentity, text: str, *, context_suffix: str = "") -> Decision:
        if not isinstance(text, str):
            raise TypeError("message text must be a string")
        if not isinstance(context_suffix, str):
            raise TypeError("trusted context suffix must be a string")
        scope = self._scope(identity)
        canonical_input = json.dumps([text, context_suffix], ensure_ascii=False, separators=(",", ":"))
        digest = hashlib.sha256(canonical_input.encode("utf-8")).hexdigest()
        for _ in range(4):
            with self._db() as db:
                snapshot = self._snapshot(db, scope)
                duplicate = self._duplicate(db, scope, identity.event_id, digest)
            route = self._current(identity, snapshot)
            if duplicate:
                return Decision("reply", route, duplicate, reason="duplicate_event")
            plan = self._evaluate(identity, text, snapshot, context_suffix)
            if (snapshot.pending and plan.decision.reason in ("capabilities_unavailable", "tools_unavailable")
                    and parse_command(text) is not None):
                # A new failed intent must not leave the old payload armed.
                plan.pending = None
            if not plan.mutates:
                return plan.decision
            if self._commit(scope, identity.event_id, digest, snapshot, plan):
                return plan.decision
        return Decision("reply", self.current(identity),
                        "Маршрут одновременно изменялся другим запросом. Проверь /nsmodel status и повтори выбор.",
                        reason="concurrent_change")

    @staticmethod
    def _duplicate(db, scope, event_id, digest):
        if event_id is None:
            return None
        previous = db.execute("SELECT input_sha256 FROM route_events WHERE scope=? AND event_id=?", (scope,event_id)).fetchone()
        if previous is None:
            return None
        if previous[0] != digest:
            return "Повторный ID обращения содержит другой текст. Изменение маршрута отклонено."
        return ("Эта управляющая команда уже была принята. Повторное выполнение запроса не запущено; "
                "проверь результат исходного обращения.")

    def _commit(self, scope, event_id, digest, snapshot, plan):
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            actual = self._snapshot(db, scope)
            if actual.revision != snapshot.revision or self._duplicate(db, scope, event_id, digest):
                db.rollback()
                return False
            fields = []
            for field in ("route", "last_openrouter", "pending"):
                proposed = getattr(plan, field)
                value = getattr(snapshot, field) if proposed is _UNCHANGED else proposed
                fields.append(None if value is None else json.dumps(value, ensure_ascii=False, separators=(",", ":")))
            now = datetime.now(timezone.utc).isoformat()
            db.execute("""INSERT INTO route_state(scope,revision,route,last_openrouter,pending,updated_at)
                VALUES(?,?,?,?,?,?) ON CONFLICT(scope) DO UPDATE SET
                revision=excluded.revision,route=excluded.route,last_openrouter=excluded.last_openrouter,
                pending=excluded.pending,updated_at=excluded.updated_at""",
                (scope, snapshot.revision+1, *fields, now))
            if event_id is not None:
                db.execute("INSERT INTO route_events VALUES(?,?,?,?,?)",
                           (scope,event_id,digest,plan.decision.action,now))
            db.commit()
            return True

    def _evaluate(self, identity, text, snapshot, context_suffix):
        current = self._current(identity, snapshot)
        command = parse_command(text)
        if snapshot.pending and _CANCEL.fullmatch(text.strip()):
            command = Command("cancel")
        if command is None:
            if snapshot.pending:
                return self._continue(identity, text, snapshot, current, context_suffix)
            return _Plan(Decision("pass", current, text + context_suffix))
        if command.kind == "status":
            return _Plan(Decision("reply", current, "Текущий маршрут: " + self._describe(current) + "."
                                  + (" Ожидается уточнение выбора." if snapshot.pending else ""), reason="status"))
        if command.kind == "cancel":
            return _Plan(Decision("reply", current, "Ожидающее переключение отменено; маршрут сохранён.",
                                  reason="cancelled"), pending=None)
        if command.kind == "list":
            profiles = "; ".join(f"{name}: {p['provider']}/{p['model']}" for name,p in self.profiles.items())
            return _Plan(Decision("reply", current, profiles + ". Можно указать точный ID другой модели OpenRouter; "
                                  "её доступность и усилия проверяются перед выбором.", reason="list"))
        if command.kind == "once_rejected":
            return _Plan(Decision("reply", current, "Выбор модели здесь постоянный до явного возврата. "
                                  "Разовый режим не включён; укажи постоянный выбор и усилие.", reason="once_not_supported"))
        if command.kind == "help":
            return _Plan(Decision("reply", current, "Команды: /nsmodel status; /nsmodel list; "
                                  "/nsmodel set Kimi high; /nsmodel base medium; /nsmodel cancel. "
                                  "После двоеточия можно добавить запрос. Выбор сохраняется до явного возврата.",
                                  reason=command.error or "help"))
        target, ambiguity = self._target(command.target_text, identity, snapshot)
        effort, effort_error = self._effort(command.target_text)
        pending = {"target": target, "effort": effort, "payload": command.payload,
                   "context_suffix": context_suffix}
        if ambiguity or target is None:
            return self._ask_model(current, pending, ambiguity)
        return self._prepare(current, pending, effort_error=effort_error)

    def _target(self, text, identity, snapshot):
        header = text[:HEADER_SCAN].casefold()
        exact = list(dict.fromkeys(_MODEL_ID.findall(header)))
        if len(exact) > 1:
            return None, "В команде несколько ID моделей. Укажи один целевой ID."
        if exact:
            model = exact[0].rstrip(".,;!?")
            if model.startswith("openai-codex/"):
                return {"provider": "openai-codex", "model": model.split("/",1)[1]}, None
            return {"provider": "openrouter", "model": model}, None
        found = set()
        for alias, name in self.aliases.items():
            if re.search(r"(?<!\w)" + re.escape(alias) + r"(?!\w)", header):
                found.add(name)
        if len(found) > 1:
            return None, "Указано несколько моделей. Какую одну модель выбрать?"
        if found:
            item = self.profiles[found.pop()]
            if item["provider"] == "openai-codex" and re.search(r"\bopenrouter\b", header):
                return None, "Указаны разные провайдеры. Для OpenRouter укажи точный ID модели из его каталога."
            return {"provider": item["provider"], "model": item["model"]}, None
        if re.search(r"\bopenrouter\b", header):
            if snapshot.last_openrouter:
                prior = snapshot.last_openrouter
                return {"provider": prior["provider"], "model": prior["model"]}, None
            default = self._default(identity)
            if default.provider == "openrouter":
                return {"provider": default.provider, "model": default.model}, None
        return None, None

    @staticmethod
    def _effort(text):
        values = {m[0].casefold() for m in _EFFORT.finditer(text)}
        for pattern, effort in _EFFORT_RU:
            if re.search(pattern, text, re.I):
                values.add(effort)
        explicit = re.search(r"\b(?:effort|reasoning_effort)\s*[:=]\s*([\w-]+)", text, re.I)
        if explicit:
            values.add(explicit[1].casefold())
        if len(values) > 1:
            return None, "В команде несколько уровней усилия; выбери один."
        return (next(iter(values)) if values else None), None

    def _ask_model(self, current, pending, explanation=None):
        text = (explanation + " " if explanation else "") + (
            "Какую модель OpenRouter выбрать: Kimi, DeepSeek, Qwen, MiniMax или точный ID из каталога? "
            "Можно сразу указать усилие. Маршрут и приложенный запрос пока не изменены.")
        return _Plan(Decision("reply", current, text, reason="model_required"), pending=pending)

    def _continue(self, identity, text, snapshot, current, context_suffix):
        pending = dict(snapshot.pending)
        if context_suffix:
            pending["context_suffix"] = pending.get("context_suffix", "") + context_suffix
        plan = self._continue_choice(identity, text, snapshot, current, pending)
        if plan.pending is _UNCHANGED and pending != snapshot.pending:
            # Preserve new source links even if the clarification still needs
            # another answer or the capability check is temporarily unavailable.
            plan.pending = pending
        return plan

    def _continue_choice(self, identity, text, snapshot, current, pending):
        # Confirmation is a short answer to this conversation's pending choice;
        # a long unrelated prompt cannot be mined for a buried 'high'.
        if (len(text) > 512 or text.lstrip().startswith((">", "```", "«", '"'))
                or not self._is_choice_answer(text)):
            return _Plan(Decision("reply", current, "Ожидается выбор модели или усилия. "
                                  "Для отмены используй /nsmodel cancel.", reason="clarification_required"))
        effort, error = self._effort(text)
        new_target, ambiguity = self._target(text, identity, snapshot)
        if ambiguity:
            pending["target"] = None
            return self._ask_model(current, pending, ambiguity)
        if new_target is not None:
            pending["target"] = new_target
        if pending["target"] is None:
            return self._ask_model(current, pending)
        if new_target is not None and effort is None and pending["effort"] is not None:
            return self._prepare(current, pending, effort_error=error)
        if effort is None and not _NO_EFFORT_PARAMETER.fullmatch(text.strip()):
            return self._prepare(current, pending, effort_error="Укажи конкретное доступное усилие или отмени выбор.")
        pending["effort"] = effort
        return self._prepare(current, pending, effort_error=error,
                             accept_unadjustable=bool(_NO_EFFORT_PARAMETER.fullmatch(text.strip())))

    def _is_choice_answer(self, text):
        if _NO_EFFORT_PARAMETER.fullmatch(text.strip()):
            return True
        rest = _MODEL_ID.sub(" ", text.casefold())
        for alias in sorted(self.aliases, key=len, reverse=True):
            rest = re.sub(r"(?<!\w)" + re.escape(alias) + r"(?!\w)", " ", rest)
        rest = _EFFORT.sub(" ", rest)
        for pattern, _ in _EFFORT_RU:
            rest = re.sub(pattern, " ", rest, flags=re.I)
        rest = re.sub(r"\b(?:выбираю|выбери|установи|поставь|используй|уровень|усилие|рассуждений|"
                      r"пожалуйста|модель|на|для|с|да|effort|reasoning_effort|select|choose|use)\b", " ", rest)
        return not re.search(r"\w", rest)

    def _prepare(self, current, pending, effort_error=None, accept_unadjustable=False):
        target = pending["target"]
        try:
            caps = ModelCapabilities.from_value(self.capability_lookup(target["provider"], target["model"]))
            if (caps.provider, caps.model) != (target["provider"], target["model"]):
                raise ValueError("capability model mismatch")
        except Exception:
            return _Plan(Decision("reply", current, "Не удалось подтвердить доступность и параметры "
                                  f"{target['provider']} / {target['model']}. Маршрут сохранён; запрос не выполнен.",
                                  reason="capabilities_unavailable"))
        if not caps.tools:
            return _Plan(Decision("reply", current, f"У {caps.model} не подтверждена поддержка инструментов Hermes. "
                                  "Выбери другую модель; маршрут сохранён.", reason="tools_unavailable"))
        effort = pending["effort"]
        if caps.efforts is None:
            if not accept_unadjustable:
                return _Plan(Decision("reply", current, f"У {caps.model} нет выбора усилия рассуждений. "
                                      "Если это подходит, ответь «без выбора»; иначе укажи другую модель.",
                                      reason="unadjustable_confirmation_required"), pending=pending)
            effort = None
        elif effort_error or effort not in caps.efforts:
            options = ", ".join(caps.efforts)
            cause = effort_error or (f"Значение {effort} не поддерживается. " if effort else "")
            question = f"{cause} Для {caps.model} доступны: {options}. Какое усилие установить?"
            question += " Маршрут пока сохранён, приложенный запрос не выполнен."
            return _Plan(Decision("reply", current, question.strip(), reason="effort_required"), pending=pending)
        selected = Route(caps.provider, caps.model, effort, True)
        notice = "Установлен маршрут этой беседы: " + self._describe(selected) + ". Он сохраняется до явного изменения."
        payload = pending.get("payload")
        has_payload = payload is not None and bool(payload.strip())
        decision = Decision("execute" if has_payload else "reply", selected,
                            payload + pending.get("context_suffix", "") if has_payload else notice,
                            notice, current != selected, "route_selected")
        last = selected.as_dict() if selected.provider == "openrouter" else _UNCHANGED
        return _Plan(decision, selected.as_dict(), last, None)
