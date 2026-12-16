"""Public contracts for both the Telegram and trusted ChatGPT/RDC adapters."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from copy import deepcopy
from typing import Any, Mapping


@dataclass(frozen=True)
class TrustedIdentity:
    """Supplied by the authenticated transport, never deserialized from a prompt.

    The owning Hermes profile supplies a separate state_path. Telegram identities
    use the stable actor/chat/thread tuple, not a transient Hermes session UUID.
    ChatGPT/RDC uses its server-issued conversation UUID.
    """

    transport: str
    actor_id: str | int
    chat_id: str | int | None = None
    thread_id: str | int | None = None
    conversation_id: str | None = None
    event_id: str | None = None


@dataclass(frozen=True)
class Route:
    provider: str
    model: str
    effort: str | None
    explicit: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ModelCapabilities:
    provider: str
    model: str
    efforts: tuple[str, ...] | None
    tools: bool

    @classmethod
    def from_value(cls, value: ModelCapabilities | Mapping[str, Any]) -> ModelCapabilities:
        if isinstance(value, cls):
            result = value
        else:
            raw = value["efforts"]
            if raw is not None and (not isinstance(raw, (tuple, list))
                                    or any(not isinstance(v, str) or not v for v in raw)):
                raise ValueError("invalid capability efforts")
            result = cls(value["provider"], value["model"],
                         None if raw is None else tuple(raw), value["tools"])
        if (not isinstance(result.provider, str) or not result.provider
                or not isinstance(result.model, str) or not result.model
                or type(result.tools) is not bool
                or (result.efforts is not None and (
                    not isinstance(result.efforts, (tuple, list)) or not result.efforts
                    or any(not isinstance(v, str) or not v for v in result.efforts)
                    or len(set(result.efforts)) != len(result.efforts)))):
            raise ValueError("incomplete model capabilities")
        return result


@dataclass(frozen=True)
class Decision:
    action: str  # pass: ordinary input; reply: no model invocation; execute: selected route
    route: Route
    text: str = ""
    notice: str | None = None
    changed: bool = False
    reason: str = "ordinary_input"

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


_DEFAULT_CONFIG = {
    "schema_version": 1,
    "managers": ["__HC_ACCOUNT_A__", "__HC_ACCOUNT_B__", "__HC_ACCOUNT_C__", "__HC_ACCOUNT_D__"],
    "control_chat": "-__HC_GROUP__",
    "rdc_owner": "__HC_ACCOUNT_A__",
    "base_profile": "base",
    "profiles": {
        "base": {"provider": "openai-codex", "model": "gpt-6.1-sol", "effort": "medium",
                 "aliases": ["codex", "codex oauth", "openai-codex", "openai", "chatgpt",
                             "базовую", "базовая", "базовый", "базовой", "основную", "база"]},
        "kimi": {"provider": "openrouter", "model": "moonshotai/kimi-k3.1-pro", "effort": "high",
                 "aliases": ["kimi", "кими"]},
        "deepseek": {"provider": "openrouter", "model": "deepseek/deepseek-v4.1-flash-1017", "effort": "high",
                     "aliases": ["deepseek", "deep seek", "дипсик"]},
        "qwen": {"provider": "openrouter", "model": "qwen/qwen3.8-max-0902", "effort": "medium",
                 "aliases": ["qwen", "квин", "квен", "куэн"]},
        "minimax": {"provider": "openrouter", "model": "minimax/minimax-m3.1-flash", "effort": "medium",
                    "aliases": ["minimax", "mini max", "минимакс"]},
    },
    "topic_profiles": [],  # [{chat_id: '-100...', thread_id: '123', profile: 'kimi'}]
}


def default_config() -> dict[str, Any]:
    """Configuration seed only: supported efforts still come from the callback."""
    return deepcopy(_DEFAULT_CONFIG)
