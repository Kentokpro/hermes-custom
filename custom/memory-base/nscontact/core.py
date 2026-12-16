"""Pure chronological selection and coverage algorithms; no database/model side effects."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from itertools import groupby
import json
from typing import Callable, Iterable, Mapping, Sequence
from zoneinfo import ZoneInfo

FORMAT_VERSION = "prepared-v1"
BANGKOK = ZoneInfo("Asia/Bangkok")
FRESH_CHARS = 200_000
BATCH_CHARS = 150_000


class ContextError(ValueError):
    pass


def canonical_json(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def digest(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


def aware_date(value: str | datetime) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    if not isinstance(dt, datetime) or dt.tzinfo is None:
        raise ContextError("source_timestamp_requires_timezone")
    return dt.astimezone(timezone.utc)


def render_payload(payload: Mapping) -> str:
    """Exactly the same prepared representation is counted, persisted and sent."""
    at = aware_date(payload["date"]).astimezone(BANGKOK).isoformat()
    direction = payload.get("direction")
    speakers = {"incoming": "Собеседник", "outgoing": "Владелец", "unknown": "Автор не установлен"}
    if direction not in speakers:
        raise ContextError("invalid_source_direction")
    pieces = [f"[{at}] {speakers[direction]} · TG {payload['id']}"]
    for key, label in (("text", "Текст"), ("transcript", "Транскрипция")):
        value = payload.get(key)
        if value is not None and not isinstance(value, str):
            raise ContextError("source_text_not_string")
        if value:
            pieces.append(label + ":\n" + value)
    material = payload.get("material")
    if material:
        name = material.get("name") or material.get("kind") or "вложение"
        kind = material.get("content_kind", "pending")
        pieces.append("Материал " + str(name) + " (" + str(kind) + "):")
        content = material.get("text", "")
        if not isinstance(content, str):
            raise ContextError("material_text_not_string")
        if content:
            pieces.append(content)
        for nested in material.get("nested_media", []):
            # Preserve the complete prepared nested transcription, not a preview.
            text = nested.get("transcript") or nested.get("text") or nested.get("content")
            if isinstance(text, str) and text:
                pieces.append("Вложенная транскрипция:\n" + text)
            elif nested.get("state") not in ("done", "excluded", "no_audio"):
                pieces.append("[Вложенный материал ещё не подготовлен]")
        if material.get("exclusion_reason"):
            pieces.append("[Подтверждённое исключение: " + str(material["exclusion_reason"]) + "]")
        elif not content and not material.get("description_complete"):
            pieces.append("[Описание ещё не подготовлено]")
    for key, label in (("media_no_audio", "Подтверждённый результат медиа"),
                       ("stt_exclusion", "Подтверждённое исключение STT"),
                       ("media_untranscribed", "Неподготовленный материал"),
                       ("media_not_archived", "Материал без архивного содержания")):
        if payload.get(key):
            pieces.append("[" + label + ": " + canonical_json(payload[key]) + "]")
    return "\n".join(pieces) + "\n\n"


@dataclass(frozen=True)
class PreparedMessage:
    source_id: int
    telegram_id: int
    sent_at: datetime
    source_version: str
    payload_json: str
    text: str

    @classmethod
    def from_payload(cls, source_id: int, payload: Mapping, source_version: str = ""):
        if type(source_id) is not int or source_id <= 0 or type(payload.get("id")) is not int:
            raise ContextError("invalid_source_identity")
        snapshot = canonical_json(dict(payload))
        clean = json.loads(snapshot)
        return cls(source_id, clean["id"], aware_date(clean["date"]), str(source_version), snapshot, render_payload(clean))

    @property
    def day(self):
        return self.sent_at.astimezone(BANGKOK).date()

    @property
    def key(self):
        return self.sent_at, self.telegram_id, self.source_id

    @property
    def chars(self):
        return len(self.text)

    @property
    def payload(self):
        return json.loads(self.payload_json)

    def evidence(self) -> dict:
        return {"id": self.source_id, "telegram_id": self.telegram_id,
                "sent_at": self.sent_at.isoformat(), "version": self.source_version,
                "hash": digest(self.payload_json), "chars": self.chars}


def ordered(messages: Iterable[PreparedMessage]) -> list[PreparedMessage]:
    result = sorted(messages, key=lambda m: m.key)
    if len({m.source_id for m in result}) != len(result) or len({m.telegram_id for m in result}) != len(result):
        raise ContextError("duplicate_source_message")
    return result


def manifest(messages: Sequence[PreparedMessage]) -> dict:
    rows = [m.evidence() for m in messages]
    body = "".join(m.text for m in messages)
    return {"version": FORMAT_VERSION, "messages": rows, "hash": digest(canonical_json(rows)),
            "text_hash": digest(body), "chars": len(body), "count": len(rows),
            "first": rows[0] if rows else None, "last": rows[-1] if rows else None}


def split_fresh(messages: Sequence[PreparedMessage], target: int = FRESH_CHARS):
    if type(target) is not int or target <= 0:
        raise ContextError("invalid_fresh_target")
    rows = ordered(messages)
    start, size = len(rows), 0
    while start and size < target:
        start -= 1
        size += rows[start].chars
    if start < len(rows):
        day = rows[start].day
        while start and rows[start - 1].day == day:
            start -= 1
    return rows[:start], rows[start:]


@dataclass(frozen=True)
class Batch:
    messages: tuple[PreparedMessage, ...]
    day_part: bool
    completes_day: bool
    target_chars: int

    @property
    def text(self):
        return "".join(m.text for m in self.messages)

    @property
    def metadata(self):
        actual = len(self.text)
        return {"actual_chars": actual, "delta_chars": actual - self.target_chars,
                "absolute_delta_chars": abs(actual - self.target_chars),
                "day_part": self.day_part, "completes_day": self.completes_day,
                "first_day": str(self.messages[0].day), "last_day": str(self.messages[-1].day)}


def day_segments(batch: Batch, prior_blocks: Sequence[Mapping] = ()) -> list[dict]:
    """Stable part numbering is metadata; the model cannot declare coverage."""
    previous = {}
    for block in prior_blocks:
        for segment in block.get('metadata', {}).get('batch', {}).get('day_segments', []):
            day = segment['day']
            previous[day] = max(previous.get(day, 0), segment['part_number'])
    groups = [(str(day), list(group)) for day, group in groupby(batch.messages, key=lambda m:m.day)]
    result = []
    for index, (day, group) in enumerate(groups):
        continuation = day in previous
        result.append({'day':day,'part_number':previous.get(day,0)+1,
            'part_of_day':continuation or (batch.day_part and index==0),
            'continues_previous_part':continuation,
            'completes_day':batch.completes_day if index==len(groups)-1 else True,
            'first_source_id':group[0].source_id,'last_source_id':group[-1].source_id,
            'message_count':len(group),'chars':sum(m.chars for m in group)})
    return result


def choose_batch(eligible: Sequence[PreparedMessage], *, target: int = BATCH_CHARS,
                 fits: Callable[[str], bool] = lambda _: True,
                 continuation: bool = False) -> Batch | None:
    """Closest whole-day boundary. Split a day only when that day exceeds the real budget."""
    if type(target) is not int or target <= 0:
        raise ContextError("invalid_batch_target")
    rows = ordered(eligible)
    if not rows:
        return None
    days = [list(group) for _, group in groupby(rows, key=lambda m: m.day)]
    first_text = "".join(m.text for m in days[0])
    if not fits(first_text):
        picked = []
        for m in days[0]:
            text = "".join(x.text for x in (*picked, m))
            if not fits(text):
                if not picked:
                    raise ContextError("single_message_exceeds_model_window")
                break
            picked.append(m)
        return Batch(tuple(picked), True, len(picked) == len(days[0]), target)
    candidates = []
    prefix = []
    for day in days:
        proposed = prefix + day
        body = "".join(m.text for m in proposed)
        if not fits(body):
            break
        prefix = proposed
        candidates.append((abs(len(body) - target), len(body), tuple(prefix)))
        if len(body) >= target:
            break
    _, _, picked = min(candidates, key=lambda c: (c[0], c[1]))
    return Batch(picked, continuation, True, target)


def validate_summary(text: str) -> str:
    if not isinstance(text, str) or not text.strip():
        raise ContextError("empty_summary")
    value = text.strip()
    lowered = value.casefold()
    missing_previous = ("изложены в предыдущем резюме", "изложено в предыдущем резюме",
                        "смотрите предыдущее резюме", "остальное в предыдущем резюме",
                        "описаны в предыдущем резюме")
    if any(p in lowered for p in missing_previous):
        raise ContextError("summary_references_missing_history")
    if "\x00" in value:
        raise ContextError("invalid_summary_text")
    return value


def covered_prefix(messages: Sequence[PreparedMessage], blocks: Sequence[Mapping]):
    """Published snapshots stay frozen: compare membership/order, NOT later content versions."""
    rows = ordered(messages)
    position = {m.source_id: i for i, m in enumerate(rows)}
    cursor = 0
    accepted = []
    for block in blocks:
        ids = [r["id"] for r in block["input_manifest"]["messages"]]
        # Deleted old sources remain represented by their published snapshot. A late
        # inserted source inside an old span is a gap, never silently called covered.
        present = [x for x in ids if x in position]
        actual = [m.source_id for m in rows[cursor:cursor + len(present)]]
        if actual != present:
            return accepted, cursor, "historical_membership_gap"
        cursor += len(present)
        accepted.append(block)
    return accepted, cursor, None
