"""Versioned internal execution boundary. No provider/tool payload is public."""

from __future__ import annotations

from dataclasses import dataclass
from threading import Event
from typing import Protocol


@dataclass(frozen=True)
class Actor:
    account_id: int
    actor_id: str


@dataclass(frozen=True)
class Job:
    request_id: str
    conversation_id: str
    native_session_id: str
    actor: Actor
    text: str
    context: dict
    attempt_token: str


@dataclass(frozen=True)
class HistoryMessage:
    id: str
    request_id: str
    author: str
    text: str
    kind: str = "message"


@dataclass(frozen=True)
class FinalOutcome:
    """References to native history, never a second complete conversation log."""

    status: str  # result, error, cancelled, checking
    native_session_id: str
    message_ids: tuple[str, ...] = ()
    safe_error_code: str | None = None
    external_effects_possible: bool = True
    reserve_provider: str | None = None


class Sink(Protocol):
    def delta(self, text: str) -> None: ...

    def question(self, kind: str, text: str, options: tuple[str, ...] = ()) -> dict: ...


class Executor(Protocol):
    def run(self, job: Job, sink: Sink, cancelled: Event) -> FinalOutcome: ...

    def history(self, native_session_id: str, request_ids: tuple[str, ...]) -> list[HistoryMessage]: ...

    def reconcile(self, job: Job) -> FinalOutcome | None: ...

