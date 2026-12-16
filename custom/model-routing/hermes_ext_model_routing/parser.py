"""A bounded command-header parser; never scans an attached source or payload.

The deterministic /nsmodel surface is deliberately available without a working
LLM. Natural-language recognition accepts direct imperative prefixes. Mentions,
quotations and instructions found later in a message do not become commands.
"""
from __future__ import annotations

from dataclasses import dataclass
import re

HEADER_SCAN = 8192  # recognition bound, NOT a payload or ordinary-message quota
_PREFIX = re.compile(r"^(?:(?:гермес|hermes)\s*[,!:—-]?\s*)?(?:пожалуйста[,\s]+)?", re.I)
_VERB = re.compile(
    r"^(?:переключ(?:ись|и|иться|имся)|перейди|переходи|верни(?:сь)?|вернуться|"
    r"используй|отвечай|работай|смени|включи|дальше\s+отвечай|"
    r"давай\s+переключимся|switch|use|return\s+to)\b", re.I)
_STATUS = re.compile(r"^(?:какая\s+(?:сейчас|текущая)\s+модель|какую\s+модель\s+ты\s+"
                     r"(?:сейчас\s+)?используешь|какой\s+сейчас\s+(?:провайдер|маршрут))\s*[?!.]*$", re.I)
_ONCE = re.compile(r"\b(?:разово|однократно|один\s+раз|одного\s+запроса|once|one[- ]off)\b", re.I)
_PAYLOAD = re.compile(
    r"\s+(?:и|затем)\s+(?=(?:выполни|отправь|ответь|расскажи|напиши|объясни|проверь|"
    r"реши|составь|сделай|покажи|проанализируй|спроси|find|write|answer)\b)", re.I)
_EXPLICIT_PAYLOAD = re.compile(
    r"^(?:выполни(?:\s+отправку)?(?:\s+(?:сообщения|запроса))?|"
    r"отправь(?:\s+(?:сообщение|запрос))?|ответь(?:\s+на\s+(?:сообщение|запрос))?|"
    r"(?:сообщение|запрос|текст))\s*:\s*", re.I)
_ROUTING_HINT = re.compile(
    r"\b(?:модел\w*|провайдер\w*|openrouter|openai(?:-codex)?|codex|oauth|chatgpt|"
    r"kimi|кими|deepseek|deep\s+seek|дипсик|qwen|квин|квен|куэн|minimax|mini\s+max|"
    r"минимакс|gpt-[0-9][\w.-]*)\b|[a-z0-9._-]+/[a-z0-9._:+-]+", re.I)


def _has_route_target(header: str) -> bool:
    verb = _VERB.match(header)
    if verb is None:
        return False
    target = header[verb.end():].strip()
    moved = re.match(r"^с\s+.+?\s+на\s+(.+)$", target, re.I)
    if moved:
        target = moved[1]
    target = re.sub(r"^(?:на|через|к|в|to|via|through)\s+", "", target, count=1, flags=re.I)
    if _ROUTING_HINT.match(target):
        return True
    return bool(re.match(r"^(?:базов\w*|основн\w*)(?:\s+(?:профил\w*|модел\w*))?"
                         r"(?=\s*(?:[,.:!?]|$|medium\b|high\b|low\b|effort\b|усили\w*))", target, re.I))


@dataclass(frozen=True)
class Command:
    kind: str
    target_text: str = ""
    payload: str | None = None
    error: str | None = None


def _strip_address(text: str) -> str:
    return _PREFIX.sub("", text, count=1)


def _split_payload(text: str) -> tuple[str, str | None]:
    prefix = text[:HEADER_SCAN]
    join = _PAYLOAD.search(prefix)
    if join:
        payload = text[join.end():]
        return text[:join.start()], _EXPLICIT_PAYLOAD.sub("", payload, count=1)
    for colon in re.finditer(r":(?=\s|$)", prefix):
        if re.search(r"\b(?:effort|reasoning_effort|усилие|уровень|модель)\s*$", prefix[:colon.start()], re.I):
            continue
        return text[:colon.start()], text[colon.end():].lstrip()
    # A following sentence is payload, except decimal model-version dots.
    sentence = re.search(r"[.!?]\s+(?=\S)", prefix)
    if sentence:
        return text[:sentence.start()], text[sentence.end():]
    return text, None


def looks_like_control(text: str) -> bool:
    """Safe to use on an initial chunk when the actual input is file-backed."""
    if not isinstance(text, str):
        return False
    prefix = text[:HEADER_SCAN].lstrip()
    if prefix.startswith((">", "```", '"', "'", "«", "“")):
        return False
    prefix = _strip_address(prefix)
    if re.match(r"^/nsmodel(?:@[A-Za-z0-9_]+)?(?:\s|$)", prefix, re.I):
        return True
    if _STATUS.fullmatch(prefix.strip()):
        return True
    header, _ = _split_payload(prefix)
    if _ONCE.match(header):
        once_target = header[_ONCE.match(header).end():].lstrip()
        once_target = re.sub(r"^(?:спроси|используй|переключись|через|ask|use)\s+", "", once_target, flags=re.I)
        once_target = re.sub(r"^(?:на|через|to|via)\s+", "", once_target, flags=re.I)
        return bool(_ROUTING_HINT.match(once_target))
    return _has_route_target(header)


def parse_command(text: str) -> Command | None:
    if not looks_like_control(text):
        return None
    value = _strip_address(text.lstrip())
    if _STATUS.fullmatch(value.strip()):
        return Command("status")
    slash = re.match(r"^/nsmodel(?:@[A-Za-z0-9_]+)?(?:\s+|$)", value, re.I)
    if slash:
        body = value[slash.end():]
        parts = body.split(None, 1)
        name = parts[0].casefold() if parts else "status"
        tail = parts[1] if len(parts) > 1 else ""
        if name in ("status", "list", "cancel", "help"):
            return Command(name) if not tail.strip() else Command("help", error="unexpected_arguments")
        if name in ("base", "set"):
            header, payload = _split_payload(tail)
            if len(header) > HEADER_SCAN:
                return Command("help", error="control_header_too_long")
            if _ONCE.search(header):
                return Command("once_rejected")
            return Command("set", ("base " if name == "base" else "") + header, payload)
        return Command("help", error="unknown_command")
    header, payload = _split_payload(value)
    if len(header) > HEADER_SCAN:
        return Command("help", error="control_header_too_long")
    if _ONCE.search(header):
        return Command("once_rejected")
    verb = _VERB.match(header)
    if verb is None:
        return Command("once_rejected") if _ONCE.match(header) else None
    target = header[verb.end():].strip()
    # In 'переключись с Kimi на DeepSeek' only the destination is a candidate.
    moved = re.match(r"^с\s+.+?\s+на\s+(.+)$", target, re.I)
    if moved:
        target = moved[1]
    return Command("set", target, payload)
