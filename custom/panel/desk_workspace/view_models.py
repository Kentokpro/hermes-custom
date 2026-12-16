"""Presentation contracts only; these are not an existing Hermes API.

The default factory returns disconnected sources. A trusted application can
enable the web transport explicitly; its authenticated snapshot supplies the
conversation. Synthetic values belong in tests, never here. Renderers perform
no I/O and cannot execute operations.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from urllib.parse import urlsplit


class DataState(str, Enum):
    DISCONNECTED = "disconnected"
    EMPTY = "empty"
    LOADING = "loading"
    AVAILABLE = "available"
    ERROR = "error"
    STALE = "stale"


class RequestState(str, Enum):
    DISCONNECTED = "disconnected"
    SENDING = "sending"
    ACCEPTED = "accepted"
    QUEUED = "queued"
    RUNNING = "running"
    CLARIFICATION = "clarification"
    DECISION = "decision"
    RESULT = "result"
    ERROR = "error"
    CHECKING = "checking"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"


PAGE_PATHS = {
    "home": "/",
    "chat": "/chat",
    "kanban": "/kanban",
    "projects": "/projects",
    "results": "/results",
    "tools": "/tools",
    "system": "/system",
    "settings": "/settings",
}
BLOCK_KEYS = ("next", "running", "waiting", "decision", "results")


def checked_timestamp(value: str | None) -> str | None:
    if value is not None:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError("An explicit time zone is required")
    return value


def checked_detail_path(value: str) -> str:
    """Only already implemented section paths; no external or arbitrary links."""
    parsed = urlsplit(value)
    if (
        not value.startswith("/") or value.startswith("//")
        or parsed.scheme or parsed.netloc or parsed.query
        or parsed.path not in PAGE_PATHS.values()
        or any(ord(char) < 32 for char in value)
        or "\\" in value
    ):
        raise ValueError("Detail links must name a known local section")
    return value


@dataclass(frozen=True)
class WorkItem:
    title: str
    summary: str = ""
    state_label: str = ""
    detail_path: str = "/kanban"

    def __post_init__(self):
        if not self.title.strip():
            raise ValueError("A card title is required")
        checked_detail_path(self.detail_path)


@dataclass(frozen=True)
class Collection:
    state: DataState = DataState.DISCONNECTED
    items: tuple[WorkItem, ...] = ()
    count: int | None = None
    checked_at: str | None = None
    message: str = ""

    def __post_init__(self):
        if not isinstance(self.state, DataState):
            raise ValueError("Unknown presentation state")
        if not isinstance(self.items, tuple) or not all(
            isinstance(item, WorkItem) for item in self.items
        ):
            raise ValueError("Immutable work items are required")
        checked_timestamp(self.checked_at)
        if self.count is not None and (type(self.count) is not int or self.count < 0):
            raise ValueError("Count must be a non-negative integer or unknown")
        if self.state in {DataState.DISCONNECTED, DataState.LOADING, DataState.ERROR}:
            if self.items or self.count is not None or self.checked_at is not None:
                raise ValueError("Unverified states cannot claim records, counts, or freshness")
        elif self.state == DataState.EMPTY:
            if self.items or self.count != 0 or self.checked_at is None:
                raise ValueError("Empty requires a verified zero and a source check time")
        elif self.state in {DataState.AVAILABLE, DataState.STALE}:
            if (
                self.count is None or self.count < len(self.items)
                or self.checked_at is None
                or (not self.items and (self.state != DataState.STALE or self.count != 0))
            ):
                raise ValueError("Available or stale data requires verified records and time")


@dataclass(frozen=True)
class Attachment:
    name: str
    size_label: str = ""

    def __post_init__(self):
        if not self.name.strip():
            raise ValueError("An attachment name is required")


@dataclass(frozen=True)
class ChatMessage:
    author: str
    text: str
    kind: str = "message"
    attachments: tuple[Attachment, ...] = ()

    def __post_init__(self):
        if self.author not in {"user", "hermes", "system"}:
            raise ValueError("Unknown message author")
        if self.kind not in {"message", "clarification", "decision", "error", "result"}:
            raise ValueError("Unknown message kind")
        if not isinstance(self.attachments, tuple) or not all(
            isinstance(item, Attachment) for item in self.attachments
        ):
            raise ValueError("Immutable attachments are required")


@dataclass(frozen=True)
class Chat:
    state: RequestState = RequestState.DISCONNECTED
    messages: tuple[ChatMessage, ...] = ()
    attachments: tuple[Attachment, ...] = ()
    receipt: str | None = None
    step: str = ""
    connected: bool = False

    def __post_init__(self):
        if not isinstance(self.state, RequestState):
            raise ValueError("Unknown request state")
        if type(self.connected) is not bool:
            raise ValueError("Transport availability must be explicit")
        if not isinstance(self.messages, tuple) or not all(
            isinstance(message, ChatMessage) for message in self.messages
        ):
            raise ValueError("Immutable messages are required")
        if not isinstance(self.attachments, tuple) or not all(
            isinstance(item, Attachment) for item in self.attachments
        ):
            raise ValueError("Immutable attachments are required")
        if self.state == RequestState.DISCONNECTED:
            if self.messages or self.attachments or self.receipt or self.step:
                raise ValueError("Disconnected chat cannot present a real conversation")
        if self.state in {
            RequestState.ACCEPTED, RequestState.QUEUED, RequestState.RUNNING,
            RequestState.CLARIFICATION, RequestState.DECISION, RequestState.RESULT,
            RequestState.CANCELLING, RequestState.CANCELLED,
        } and not self.receipt:
            raise ValueError("Accepted work requires an explicit receipt")
        if self.state == RequestState.RUNNING and not self.step:
            raise ValueError("Running work requires an explicit current step")


@dataclass(frozen=True)
class Workspace:
    next: Collection = field(default_factory=Collection)
    running: Collection = field(default_factory=Collection)
    waiting: Collection = field(default_factory=Collection)
    decision: Collection = field(default_factory=Collection)
    results: Collection = field(default_factory=Collection)
    chat: Chat = field(default_factory=Chat)

    def __post_init__(self):
        if not all(isinstance(getattr(self, name), Collection) for name in BLOCK_KEYS):
            raise ValueError("All five source collections are required")
        if not isinstance(self.chat, Chat):
            raise ValueError("A chat presentation model is required")


def disconnected_workspace() -> Workspace:
    """Safe default before the application explicitly connects the web channel."""
    return Workspace()
