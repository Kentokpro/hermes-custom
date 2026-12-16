"""Read-only intake assistant. Intent is a suggestion, never a proof of authority."""

import re

from .base import digest, fields, ident, require, string

DIRECT = (
    r"^(?:пожалуйста,? )?(?:сравни|проверь|подготовь|создай задачу|составь|поставь задачу|"
    r"найди|сделай|уточни|рассчитай|собери|запиши задачу|организуй)\b"
)


def propose(message):
    value = " ".join(message.strip().casefold().split())
    if re.match(r"^(?:новость|к сведению|информация|для информации|просто сообщаю)\b", value):
        return "news"
    if re.match(
        r"^(?:чужая просьба|меня попросили|передали просьбу|(?:\w+ ){1,3}(?:просит|попросил[аи]?))\b",
        value,
    ):
        return "external_request"
    if re.match(r"^(?:договорились|принимаю обязательство)\s*[:—-]\s*\S", value):
        return "agreement"
    if re.match(r"^(?:\w+ )?(?:обещал[аи]?|обещает|обещаю|обещание)\b", value):
        return "promise"
    if re.match(r"^(?:идея\b|может(?: быть)?[, ]|предлагаю\b|а что если\b)", value):
        return "idea"
    if re.match(r"^(?:хотелось бы|хорошо бы|неплохо бы|я хочу)\b", value):
        return "wish"
    if re.match(r"^(?:учти|уточнение|добавь условие|измени|перенеси|исправь|дополни)\b", value):
        return "clarification"
    if re.match(r"^(?:повтори|ещ[её] раз|за следующий период)\b", value):
        return "repeat"
    if re.match(r"^(?:отдельно|отдельная задача|отдельный результат)\b", value):
        return "separate"
    if re.match(DIRECT, value):
        return "direct"
    if value.endswith("?") or re.match(r"^(?:привет|добрый день|спасибо|как дела)\b", value):
        return "conversation"
    return "ambiguous"


def draft(result, message, project, *, related=None):
    """Non-authoritative draft. Only the authenticated host can authorize a write."""
    data = {
        "title": message[:300],
        "original": message,
        "intent": "candidate" if result["action"] == "propose_candidate" else "direct",
        "projects": [project] if project else [],
    }
    if related:
        data["related"] = str(related)
    result["suggestion"] = {"operation": "task.capture", "data": data}


def resolve(db, data):
    fields(data, "message", "intent project task subject period outcome")
    message = string(data["message"])
    intent = data.get("intent") or propose(message)
    require(
        intent
        in (
            "direct",
            "candidate",
            "external_request",
            "clarification",
            "idea",
            "wish",
            "conversation",
            "agreement",
            "promise",
            "news",
            "ambiguous",
            "repeat",
            "separate",
        )
    )
    result = {"intent": intent, "action": "none", "persisted": False, "candidates": []}
    # Do not let an imperative on the first line swallow an independent short item.
    # Fragments are selected by the trusted transport, never by the message author.
    lines = [s.strip() for s in message.splitlines() if s.strip()]
    if len(lines) > 1 and "intent" not in data:
        segments = [dict(index=i, text=s, intent=propose(s)) for i, s in enumerate(lines)]
        work = [s for s in segments if s["intent"] not in ("news", "conversation")]
        if not work:
            return dict(result, segments=segments)
        if len(work) == 1 and work[0]["intent"] != "ambiguous":
            # One clear directive plus news or greetings needs no clarification.
            item = work[0]
            action = resolve(db, dict(data, message=item["text"], intent=item["intent"]))
            return dict(action, segments=segments, segment=item["index"])
        result.update(
            action="ask",
            segments=segments,
            question="Какие из этих пунктов относятся к одному поручению?",
        )
        return result
    if intent in ("news", "conversation", "idea", "wish"):
        result["action"] = {"idea": "offer_note", "wish": "clarify_goal"}.get(intent, "none")
        return result
    project = ident(data["project"]) if data.get("project") else None
    if project:
        db.get("project", project)
    if intent in ("external_request", "candidate"):
        result["action"] = "propose_candidate"
        draft(result, message, project)
        return result
    if intent == "promise":
        result["action"] = "suggest_wait"
        return result
    source_key = digest(["task.capture", db.source["origin"], db.source["fragment"]])
    receipt = db.one("SELECT answer->>'id' AS id FROM e5.receipt WHERE source_key=%s", source_key)
    query = {}
    if project:
        query["project"] = project
    references = set(re.findall(r"№\s*(\d+)\b", message))
    if len(references) > 1:
        return dict(result, action="ask", question="Какую из указанных задач изменить?")
    if references:
        query["task_number"] = next(iter(references))
    if receipt and intent in ("direct", "agreement", "separate"):
        # Exact channel/event/fragment beats a similarity score, even after a rename or acceptance.
        query = {"task_id": ident(receipt["id"])}
    elif "task" in data:
        query["task_id"] = ident(data["task"])
    elif data.get("subject") and not references:
        query["subject"] = string(data["subject"], 200)
    elif intent in ("direct", "agreement") and not references:
        subject = re.sub(DIRECT, "", message, flags=re.IGNORECASE).strip(" ,.?!:")
        if subject.casefold() in ("", "это", "так", "как раньше", "как обычно"):
            return dict(result, action="ask", question="Какую задачу вы имеете в виду?")
        query["subject"] = subject[:200]
    if not receipt and intent not in ("repeat", "separate"):
        for field, limit in (("period", 120), ("outcome", 4000)):
            if field in data:
                query[field] = string(data[field], limit)
    if intent == "clarification":
        query["open_only"] = True
    # Filtering must precede LIMIT. A match at position 52 must not cause a second capture.
    items = db.task_rows(query, 6, 0) if query.keys() - {"open_only"} else []
    if not items and intent in ("direct", "agreement") and query.keys() & {"outcome", "period"}:
        # A new or previously unspecified condition is not sufficient evidence for another task.
        subject_only = {k: v for k, v in query.items() if k not in ("outcome", "period")}
        items = db.task_rows(subject_only, 6, 0)
    result["candidates"] = [
        {k: t.get(k) for k in ("id", "number", "rev", "title", "state", "period", "outcome")}
        for t in items[:5]
    ]
    if receipt and intent in ("direct", "agreement", "separate"):
        result["action"] = "existing"
    elif len(items) == 1 and intent in ("clarification", "repeat", "separate"):
        result["action"] = {
            "clarification": "task.revise",
            "repeat": "task.repeat",
            "separate": "create_linked",
        }[intent]
        selected = items[0]
        if intent == "separate":
            draft(result, message, project, related=selected["id"])
        elif intent == "clarification":
            criterion = re.fullmatch(r"учти\s+только\s+(.+)", message, flags=re.IGNORECASE)
            if criterion:
                result["suggestion"] = dict(
                    operation="task.revise",
                    id=str(selected["id"]),
                    revision=selected["rev"],
                    data={"criteria": criterion.group(1).strip()},
                )
    elif not items and intent in ("direct", "agreement") and not data.get("task") and not references:
        result["action"] = "task.capture"
        draft(result, message, project)
    else:
        result.update(action="ask", question="Какую задачу продолжить или нужен отдельный результат?")
    return result
