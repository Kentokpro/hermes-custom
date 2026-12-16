"""Per-command, per-attempt approval at verified channel boundaries. No authority in text or model args."""

import json
import math
import secrets
import time
from dataclasses import dataclass
from datetime import datetime
from threading import RLock

from .base import Principal, Rejected, digest, fields, require, string
from .service import WRITES

PREFIX = "Подтвердите действие · "
NAMES = {
    "task.capture": "Создать задачу",
    "task.revise": "Изменить задачу",
    "task.repeat": "Повторить за другой период",
    "result.submit": "Передать результат",
    "result.accept": "Принять результат",
    "result.return": "Вернуть на доработку",
    "task.personal": "Подтвердить личное действие",
    "project.create": "Создать проект",
    "evidence.link": "Связать материал",
    "task.link": "Изменить связь задачи с проектом",
}


def snapshot(args):
    """Detach all nested values before rendering or using a tool request."""
    require(isinstance(args, dict), "invalid_fields")
    try:
        body = json.dumps(args, ensure_ascii=False, sort_keys=True, allow_nan=False)
        if len(body.encode()) <= 65536:
            return json.loads(body)
    except (ValueError, TypeError, RecursionError):
        pass
    raise Rejected("invalid_payload")


def describe(op, args):
    require(op in WRITES and op != "conversation.bind", "use_authorized_workspace")
    fields(args, "key basis data", "target id revision")
    string(args["key"], 128)
    string(args["basis"], 800)
    require(isinstance(args["data"], dict))
    body = json.dumps(args, ensure_ascii=False, sort_keys=True, allow_nan=False, indent=2)
    controls = "\u061c\u200e\u200f\u2028\u2029\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069"
    require(not any(c in body for c in controls), "invalid_input")
    prompt = (
        PREFIX
        + NAMES.get(op, "Изменить запись")
        + " ("
        + op
        + ")\nСверьте все поля. Это данные одного действия.\n"
        + body
    )
    require(len(prompt.encode()) <= 7200, "use_authorized_workspace")
    return prompt


@dataclass(frozen=True)
class VerifiedReply:
    """Only transport callbacks may construct a reply. Never accept this object from model arguments."""

    channel: str
    account: str
    actor: str
    chat: str
    event: str
    attempt: str
    challenge: str
    allowed: bool


class Confirmation:
    def __init__(self, principal: Principal, attempt, alive, ask, *, clock=time.monotonic, ttl=180):
        require(
            isinstance(principal, Principal) and principal.via_hermes and not principal.confirmed,
            "invalid_turn",
        )
        require(isinstance(principal.sent, datetime) and principal.sent.tzinfo is not None)
        require(type(ttl) in (float, int) and math.isfinite(ttl) and ttl > 0)
        self.principal = principal
        self.who = (principal.channel, principal.account, principal.actor, principal.chat, principal.event)
        self.attempt = string(attempt, 160)
        self.alive = alive
        self.ask = ask
        self.clock = clock
        self.ttl = ttl
        self.lock = RLock()
        self.resolved = {}
        self.closed = False

    def close(self):
        with self.lock:
            self.closed = True
            self.resolved.clear()

    def valid(self, p, mark):
        """Check the exact existing permission without asking any new question."""
        with self.lock:
            ok, until = self.resolved.get(mark, (False, 0))
            return (
                not self.closed
                and p == self.principal
                and ok
                and self.alive() is True
                and self.clock() < until
            )

    def approve(self, p, op, args):
        require(p == self.principal, "invalid_turn")
        original = snapshot(args)
        prompt = describe(op, original)
        mark = digest([op, original])
        with self.lock:
            require(not self.closed and self.alive() is True, "permission_unavailable")
            require(digest([op, snapshot(args)]) == mark, "invalid_confirmation")
            if mark in self.resolved:
                return self.valid(p, mark)
            nonce = secrets.token_urlsafe(16)
            challenge = digest([self.who, self.attempt, mark, nonce])
            until = self.clock() + self.ttl
            self.resolved[mark] = (False, until)
            answer = self.ask(prompt, challenge)
            require(
                not self.closed and self.alive() is True and self.clock() < until, "permission_unavailable"
            )
            require(
                isinstance(answer, VerifiedReply)
                and (answer.channel, answer.account, answer.actor, answer.chat, answer.event) == self.who
                and answer.attempt == self.attempt
                and type(answer.challenge) is str
                and answer.challenge.isascii()
                and secrets.compare_digest(answer.challenge, challenge)
                and digest([op, snapshot(args)]) == mark,
                "invalid_confirmation",
            )
            self.resolved[mark] = (answer.allowed is True, until)
            return answer.allowed is True


def workspace_confirmation(p, job, sink, alive):
    def ask(prompt, challenge):
        answer = sink.question("permission", prompt, ("once", "deny"))
        return VerifiedReply(
            p.channel,
            p.account,
            p.actor,
            p.chat,
            p.event,
            job.attempt_token,
            challenge,
            answer == {"choice": "once"},
        )

    return Confirmation(p, job.attempt_token, alive, ask)
