"""Server-rendered visual components for the protected workspace.

No authorization, source access, persistence, uploads, or Hermes calls live here.
Only the existing guarded application may publish this renderer and its assets.
"""

from __future__ import annotations

import hashlib
import html
from datetime import datetime
from urllib.parse import urlsplit

from .view_models import (
    PAGE_PATHS,
    Attachment,
    Chat,
    Collection,
    DataState,
    RequestState,
    Workspace,
    disconnected_workspace,
)

TITLE = "Рабочее пространство Пользователь"
PAGES = {
    "home": ("Главная", "home"),
    "chat": ("Чат", "chat"),
    "kanban": ("Канбан", "board"),
    "projects": ("Проекты", "folder"),
    "results": ("Результаты", "file"),
    "tools": ("Инструменты", "grid"),
    "system": ("Система", "system"),
    "settings": ("Настройки", "settings"),
}
BLOCKS = {
    "next": ("Мой следующий ход", "arrow", "Ваш следующий шаг появится здесь",
             "Источник поручений пока не подключён.", "/kanban#next"),
    "running": ("Hermes выполняет", "play", "Ход выполнения пока недоступен",
                "Источник выполнения не подключён.", "/kanban#running"),
    "waiting": ("Ждём", "clock", "Ожидания появятся здесь",
                "Источник ожиданий пока не подключён.", "/kanban#waiting"),
    "decision": ("Нужно решение", "decision", "Здесь будут вопросы к вам",
                 "Источник запросов решения не подключён.", "/kanban#decision"),
    "results": ("Результаты", "check", "Итоги работы появятся здесь",
                "Источник результатов пока не подключён.", "/results"),
}
DATA_LABELS = {
    DataState.DISCONNECTED: "Не подключено",
    DataState.EMPTY: "Источник проверен",
    DataState.LOADING: "Загрузка",
    DataState.AVAILABLE: "Данные доступны",
    DataState.ERROR: "Ошибка получения",
    DataState.STALE: "Данные устарели",
}
REQUEST_LABELS = {
    RequestState.DISCONNECTED: "Пока не подключён",
    RequestState.SENDING: "Отправляется",
    RequestState.ACCEPTED: "Принято · квитанция сохранена",
    RequestState.QUEUED: "Ожидает выполнения",
    RequestState.RUNNING: "Выполняется",
    RequestState.CLARIFICATION: "Нужно уточнение",
    RequestState.DECISION: "Нужно ваше решение",
    RequestState.RESULT: "Ответ сохранён",
    RequestState.ERROR: "Ошибка обращения",
    RequestState.CHECKING: "Исход ещё не подтверждён",
    RequestState.CANCELLING: "Останавливаем",
    RequestState.CANCELLED: "Отменено",
}

# The small line-icon vocabulary and triangular Hermes mark follow the supplied
# reference. Paths are static source code; no data can select arbitrary markup.
ICONS = {
    "home": '<path d="m3 10 9-7 9 7v10a1 1 0 0 1-1 1h-5v-7H9v7H4a1 1 0 0 1-1-1z"/>',
    "chat": '<path d="M21 11a8 8 0 0 1-8 8H7l-4 3V9a7 7 0 0 1 7-7h3a8 8 0 0 1 8 9Z"/><path d="M7 9h10M7 13h6"/>',
    "board": '<rect x="3" y="3" width="18" height="18" rx="3"/><path d="M9 3v18M15 3v18M5 7h2M11 7h2M17 7h2M5 11h2M11 11h2"/>',
    "folder": '<path d="M3 7V5a2 2 0 0 1 2-2h5l3 3h6a2 2 0 0 1 2 2v11a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V7Z"/><path d="M3 9h18"/>',
    "file": '<path d="M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9Z"/><path d="M14 3v6h6M8 13h8M8 17h6"/>',
    "grid": '<rect x="3" y="3" width="7" height="7" rx="2"/><rect x="14" y="3" width="7" height="7" rx="2"/><rect x="3" y="14" width="7" height="7" rx="2"/><rect x="14" y="14" width="7" height="7" rx="2"/>',
    "system": '<rect x="3" y="3" width="18" height="7" rx="2"/><rect x="3" y="14" width="18" height="7" rx="2"/><path d="M7 6.5h.01M7 17.5h.01M11 6.5h6M11 17.5h6"/>',
    "settings": '<path d="m9 3-1 3-3 1-2 3 2 3-1 3 3 2h3l2 3 3-2 3-1 1-3 2-2-1-3-2-2-1-3-4 1-2-1z"/><circle cx="12" cy="12" r="3"/>',
    "arrow": '<path d="M4 12h15m-6-6 6 6-6 6"/>',
    "back": '<path d="M20 12H4m6-6-6 6 6 6"/>',
    "chevron": '<path d="m9 5 7 7-7 7"/>',
    "play": '<path d="m8 4 13 8-13 8z"/>',
    "clock": '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
    "check": '<path d="m5 12 4 4L19 6"/>',
    "decision": '<path d="m12 3 10 18H2Z"/><path d="M12 9v5M12 17h.01"/>',
    "layers": '<path d="m12 2 10 5-10 5L2 7zm-10 10 10 5 10-5m-20 5 10 5 10-5"/>',
    "shield": '<path d="M12 2 3 6v6c0 5 9 10 9 10s9-5 9-10V6z"/><path d="m8 12 3 3 5-6"/>',
    "expand": '<path d="M8 3H3v5M16 3h5v5M21 16v5h-5M8 21H3v-5"/>',
    "paperclip": '<path d="m8 13 7-7a3 3 0 0 1 4 4L9 20a5 5 0 0 1-7-7L13 2a2 2 0 0 1 3 3L6 15a1 1 0 0 0 2 2l9-9"/>',
    "mic": '<rect x="9" y="2" width="6" height="13" rx="3"/><path d="M5 10v2a7 7 0 0 0 14 0v-2M12 19v3M8 22h8"/>',
    "voice": '<path d="M4 10v4M8 6v12M12 3v18M16 7v10M20 10v4"/>',
    "volume": '<path d="m11 4-5 4H2v8h4l5 4zM15 8a6 6 0 0 1 0 8M18 5a10 10 0 0 1 0 14"/>',
    "stop": '<rect x="5" y="5" width="14" height="14" rx="3"/>',
    "logout": '<path d="M9 3H4v18h5M8 12h13m-5-5 5 5-5 5"/>',
    "more": '<circle cx="5" cy="12" r="1"/><circle cx="12" cy="12" r="1"/><circle cx="19" cy="12" r="1"/>',
    "panel-left": '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M9 4v16M13 9h4M13 13h4"/>',
    "hermes": '<path d="m12 3 10 18H2Z"/><path d="m12 9 5 9H7Z"/>',
    "palette": '<circle cx="12" cy="12" r="9"/><path d="M8 8h.01M13 6h.01M17 10h.01M8 14h.01M12 21c-3-4 5-4 5-7"/>',
    "link": '<path d="m9 15 6-6M7 15l-2 2a4 4 0 0 0 6 6l4-4M9 9l4-4a4 4 0 0 1 6 6l-2 2" transform="translate(0 -2)"/>',
}


def esc(value: object) -> str:
    return html.escape(str(value), quote=True)


def icon(name: str, extra: str = "") -> str:
    return (
        f'<svg class="icon {extra}" viewBox="0 0 24 24" aria-hidden="true" '
        f'focusable="false">{ICONS[name]}</svg>'
    )


def logo() -> str:
    return (
        '<svg class="brand-mark" viewBox="0 0 64 64" aria-hidden="true" focusable="false">'
        '<defs><linearGradient id="brand-fill" x1="0" y1="0" x2="1" y2="1">'
        '<stop class="logo-stop-start"/><stop offset=".5" class="logo-stop-middle"/>'
        '<stop offset="1" class="logo-stop-end"/></linearGradient></defs>'
        '<path d="M32 4 60 54q2 4-3 4H7q-5 0-3-4L29 5q2-4 3-1Z" fill="url(#brand-fill)"/>'
        '<path class="logo-cutout" d="m32 21 15 26H18Z"/>'
        '<path class="logo-facet" d="m32 4 4 19 24 31-15-4Z"/></svg>'
    )


def nav_link(key: str, selected: str, *, mobile: bool = False) -> str:
    label, symbol = PAGES[key]
    current = ' aria-current="page"' if key == selected else ""
    kind = "mobile-link" if mobile else "nav-link"
    return (
        f'<a class="{kind}" href="{PAGE_PATHS[key]}"{current}>'
        f'{icon(symbol)}<span>{label}</span></a>'
    )


def chat_navigation(page: str, *, mobile: bool = False) -> str:
    location = "mobile" if mobile else "sidebar"
    expanded = page == "chat"
    group_id = f"chat-navigation-{location}"
    label = ' aria-current="page"' if expanded else ""
    return (
        f'<section class="conversation-nav conversation-nav-{location}" '
        f'data-conversation-nav data-open="{str(expanded).lower()}">'
        '<div class="conversation-bar">'
        f'<a class="nav-link" href="/chat" data-chat-list-toggle{label} '
        f'aria-expanded="{str(expanded).lower()}" aria-controls="{group_id}">'
        + icon("chat") + '<span>Чат</span>' + icon("chevron", "conversation-chevron") + '</a>'
        '<button type="button" class="conversation-new" data-new-chat '
        'aria-label="Создать новый чат">New чат</button></div>'
        f'<div class="conversation-reveal" id="{group_id}"><div class="conversation-inner">'
        f'<div class="conversation-scroll" aria-label="Общие чаты" role="region" '
        f'tabindex="0" data-chat-scroll><ul data-chat-list></ul>'
        '<button type="button" data-more-chats hidden>Ещё чаты</button></div>'
        '<p role="status" class="conversation-feedback" data-list-feedback></p>'
        '</div></div></section>'
    )


def return_form(csrf: str) -> str:
    return (
        '<form class="return-form" action="/auth/return" method="post">'
        f'<input type="hidden" name="csrf" value="{esc(csrf)}">'
        f'<button class="button button-quiet" type="submit">{icon("back")}'
        '<span>Вернутся к HermesExt</span></button></form>'
    )


def timestamp(value: str | None) -> str:
    if value is None:
        return '<span>Источник ещё не проверялся</span>'
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    human = stamp.strftime("%d.%m.%Y · %H:%M %z")
    return f'<span>Проверено <time datetime="{esc(value)}">{human}</time></span>'


def render_collection(key: str, value: Collection) -> str:
    title, symbol, heading, explanation, path = BLOCKS[key]
    count = "—" if value.count is None else str(value.count)
    count_label = "Количество неизвестно" if value.count is None else f"Элементов: {count}"
    if value.state == DataState.DISCONNECTED:
        body = f'<h3>{heading}</h3><p>{explanation}</p>'
    elif value.state == DataState.EMPTY:
        body = '<h3>В проверенном источнике пока нет записей</h3><p>Данные получены и проверены.</p>'
    elif value.state == DataState.LOADING:
        body = '<h3>Получаем данные источника</h3><p>Результат проверки ещё не получен.</p>'
    elif value.state == DataState.ERROR:
        body = (
            '<h3>Не удалось получить данные</h3>'
            '<p>Неизвестно, есть ли новые записи. Отсутствие ответа не означает пустой список.</p>'
        )
    else:
        body = '<ul class="work-items">' + "".join(
            '<li><a class="work-item" href="' + esc(item.detail_path) + '">'
            '<span class="work-item-copy"><strong>' + esc(item.title) + '</strong>'
            + ('<span>' + esc(item.summary) + '</span>' if item.summary else "")
            + ('<small class="item-state">' + esc(item.state_label) + '</small>'
               if item.state_label else "")
            + '</span>' + icon("chevron") + '</a></li>'
            for item in value.items
        ) + '</ul>'
        if value.state == DataState.STALE:
            body = '<p class="stale-notice">Показаны прежние данные. Актуальность не подтверждена.</p>' + body
            if not value.items:
                body += '<p>При последней проверке источник не содержал записей.</p>'
    if value.message:
        body += '<p class="source-message">' + esc(value.message) + '</p>'
    return (
        f'<section class="panel source-card source-{key}" id="source-{key}" '
        f'data-w2-block="{key}" data-source-state="{value.state.value}" '
        f'aria-labelledby="heading-{key}">'
        '<header class="source-heading"><span class="section-symbol">'
        f'{icon(symbol)}</span><h2 id="heading-{key}">{title}</h2>'
        f'<span class="source-count" aria-label="{count_label}">{count}</span></header>'
        f'<div class="source-content">{body}</div>'
        '<div class="source-state"><span class="status-pill" '
        f'data-state="{value.state.value}"><span class="status-dot"></span>'
        f'{DATA_LABELS[value.state]}</span></div>'
        f'<footer class="source-footer"><span class="freshness">{icon("clock")}'
        f'{timestamp(value.checked_at)}</span><a class="detail-link" href="{path}" '
        f'aria-label="Подробнее: {title}">{icon("arrow")}</a></footer></section>'
    )


def render_attachments(items: tuple[Attachment, ...], *, pending: bool = False) -> str:
    label = "Подготовленные вложения" if pending else "Вложения сообщения"
    hidden = " hidden" if not items else ""
    return (
        f'<ul class="attachments" aria-label="{label}" data-chat-attachments{hidden}>'
        + "".join(
            f'<li class="attachment">{icon("paperclip")}<span><strong>{esc(item.name)}</strong>'
            + (f'<small>{esc(item.size_label)}</small>' if item.size_label else "")
            + '</span></li>' for item in items
        ) + '</ul>'
    )


def render_chat(mode: str = "compact", model: Chat | None = None, *, csrf: str = "") -> str:
    if mode not in {"compact", "full"}:
        raise ValueError("Unknown chat variant")
    model = model or Chat()
    switch_path, switch_label, switch_symbol = (
        ("/chat", "Открыть полноразмерный чат", "expand")
        if mode == "compact" else ("/", "Вернуться к компактному чату на главной", "back")
    )
    if model.messages:
        authors = {"user": "Вы", "hermes": "Hermes", "system": "Состояние обращения"}
        kinds = {
            "message": "", "clarification": "Уточнение", "decision": "Запрос решения",
            "error": "Ошибка", "result": "Результат",
        }
        history = "".join(
            f'<article class="chat-message from-{message.author} message-{message.kind}">'
            f'<header><strong>{authors[message.author]}</strong>'
            + (f'<span class="message-kind">{kinds[message.kind]}</span>'
               if kinds[message.kind] else "")
            + f'</header><p>{esc(message.text)}</p>{render_attachments(message.attachments)}</article>'
            for message in model.messages
        )
    else:
        history = (
            '<div class="chat-empty"><span class="chat-empty-symbol">' + icon("chat") + '</span>'
            '<h3>Здесь начнётся разговор</h3>'
            '<p>История и ответы появятся после подключения чата.</p></div>'
            if model.state == RequestState.DISCONNECTED and not model.connected else
            '<div class="chat-empty"><h3>История обращения пока не получена</h3>'
            '<p>Пустая область не подтверждает отсутствие сообщений.</p></div>'
        )
    tools = (
        ("attach", "paperclip", "Прикрепить файлы"),
        ("voice-once", "mic", "Записать голосовое сообщение"),
    )
    tool_buttons = "".join(
        (f'<button type="button" class="icon-button" data-chat-operation="{operation}" '
         f'aria-label="{label}" title="{label}">{icon(symbol)}</button>')
        if operation == "attach" and model.connected else
        (f'<button type="button" class="icon-button" disabled data-chat-operation="{operation}" '
         f'aria-label="{label} — пока не подключено" title="{label} — пока не подключено">'
         f'{icon(symbol)}</button>')
        for operation, symbol, label in tools
    )
    voice_panel = ""
    if model.connected:
        tool_buttons = tool_buttons.replace("Записать голосовое сообщение — пока не подключено", "Удерживайте, чтобы записать и отправить голосовое")
        tool_buttons += (
            '<button type="button" class="icon-button" data-live-toggle disabled aria-pressed="false" '
            'aria-label="Начать голосовой разговор" title="Начать голосовой разговор">' + icon("voice") + '</button>'
            '<button type="button" class="icon-button" data-live-stop-audio disabled '
            'aria-label="Остановить озвучку" title="Остановить озвучку">' + icon("stop") + '</button>'
        )
        voice_panel = (
            '<section hidden data-voice-panel aria-label="Разовое голосовое сообщение">'
            '<details data-voice-review><summary>Голосовой черновик</summary>'
            '<p role="status" aria-live="polite" data-voice-status></p>'
            '<audio hidden controls preload="none" data-voice-preview aria-label="Прослушать запись"></audio>'
            '<a class="button button-soft" hidden data-voice-download download>Скачать фрагмент</a> '
            '<button type="button" class="button button-soft" hidden data-voice-discard>Отменить запись</button> '
            '<button type="button" class="button button-soft" hidden data-voice-save>Сохранить запись</button> '
            '<button type="button" class="button button-soft" hidden data-voice-transcribe>Расшифровать через OpenRouter</button> '
            '<button type="button" class="button button-soft" hidden data-voice-use>Вставить расшифровку в сообщение</button>'
            '</details></section>'
            '<section data-voice-live aria-label="Голосовой разговор">'
            '<button hidden type="button" class="button button-soft" data-live-resume>Продолжить сохранённые реплики</button> '
            '<button hidden type="button" class="button button-soft" data-live-retry>Повторить распознавание через OpenRouter</button> '
            '<button hidden type="button" class="button button-soft" data-live-discard>Отменить эту голосовую реплику</button> '
            '<label hidden data-live-sound><input type="checkbox" checked data-live-speak> Озвучивать ответы</label>'
            '<p role="status" aria-live="polite" data-live-status></p>'
            '</section>'
        )
    request_step = f'<p class="request-step">{esc(model.step)}</p>' if model.step else ""
    connected = "true" if model.connected else "false"
    label = "Проверяем соединение" if model.connected else REQUEST_LABELS[model.state]
    help_text = (
        "Для голосового удерживайте микрофон."
        if model.connected else "Чат пока не подключён"
    )
    request_note = (
        "Получаем историю и проверяем доступность отправки."
        if model.connected else "Отправка, файлы и голос пока недоступны."
    )
    send_label = "Отправить сообщение Hermes" if model.connected else "Отправить сообщение — пока не подключено"
    cancel_label = "Отменить последнее обращение" if model.connected else "Отменить поручение"
    cancel_hint = (
        "Отменить последнее обращение — состояние ещё не получено"
        if model.connected else "Отменить поручение — пока не подключено"
    )
    live_controls = (
        f'<input type="hidden" data-chat-csrf value="{esc(csrf)}">'
        '<div class="chat-requests" data-chat-requests role="region" '
        'aria-label="Статус обращения"><label class="request-selector" hidden data-request-picker>'
        '<span>Обращение</span><select aria-label="Выбрать обращение" data-request-select></select></label>'
        '<div data-request-slot></div></div>'
        '<div class="chat-recovery">'
        '<div class="chat-feedback" role="alert" aria-live="assertive" data-chat-feedback></div>'
        '<button type="button" class="button button-soft" data-chat-retry hidden disabled>'
        'Повторить тот же запрос</button></div>'
        '<noscript><p class="chat-feedback">Для текстового чата нужен JavaScript. '
        'Навигация и выход доступны без него.</p></noscript>'
        if model.connected else ""
    )
    history_pager = (
        '<div class="history-paging"><button type="button" class="button button-soft" '
        'data-chat-older hidden disabled>Показать предыдущие сообщения</button>'
        '<p class="history-notice" role="status" aria-live="polite" data-chat-older-note hidden></p></div>'
        if model.connected else ""
    )
    model_controls = (
        '<div class="chat-model-choice" data-model-controls role="group" aria-label="Параметры следующего сообщения">'
        '<label>Модель<select data-model-profile disabled><option>Загружаем…</option></select></label>'
        '<label>Уровень рассуждений<select data-model-effort disabled><option>Загружаем…</option></select></label>'
        '<p class="model-choice-status" role="status" data-model-status></p></div>'
        if model.connected else ""
    )
    return (
        f'<section class="panel chat-component {mode}" data-chat-component="shared-v1" '
        f'data-chat-variant="{mode}" data-chat-connected="{connected}" '
        f'aria-labelledby="chat-heading-{mode}">'
        '<header class="chat-heading"><span class="chat-avatar">' + icon("hermes") + '</span>'
        f'<div><h2 id="chat-heading-{mode}">Чат «<span data-chat-title>Новый чат</span>»</h2>'
        '<p class="chat-state" data-chat-state="' + model.state.value + '">'
        '<span class="status-dot"></span><span data-chat-status-label>' + label + '</span></p></div>'
        f'<a class="icon-button chat-switch" href="{switch_path}" aria-label="{switch_label}" '
        f'title="{switch_label}">{icon(switch_symbol)}</a></header>'
        + history_pager +
        f'<div class="chat-history" role="log" aria-label="История чата" '
        f'aria-live="polite" tabindex="0" data-chat-history>{history}</div>'
        f'<div class="chat-request" role="status" data-chat-request>{request_step}'
        '<p>' + request_note + '</p></div>' + live_controls +
        '<div class="chat-compose" data-chat-compose>' + model_controls +
        f'<label class="visually-hidden" for="chat-input-{mode}">Сообщение Hermes</label>'
        f'<textarea id="chat-input-{mode}" rows="3" enterkeyhint="send" disabled '
        f'aria-describedby="chat-help-{mode}" placeholder="Сообщение Hermes…" '
        'data-chat-input></textarea>'
        + render_attachments(model.attachments, pending=True)
        + '<input class="visually-hidden" type="file" multiple data-chat-file-input '
          'accept="*/*" aria-label="Выбрать файлы для загрузки">'
        + '<section class="chat-file-area" aria-label="Файлы этой беседы">'
          '<ul class="attachments" data-chat-file-list></ul>'
          '<p class="history-notice" role="status" aria-live="polite" data-chat-file-status hidden></p>'
          '</section>'
        + '<template data-attachment-template><li class="attachment">'
        + icon("paperclip") + '<span><strong data-attachment-name></strong>'
        '<small data-attachment-size></small></span></li></template>'
        f'<div class="compose-actions"><div class="chat-tools" aria-label="Файлы и голос">{tool_buttons}</div>'
        '<button class="button button-primary send-button" type="button" disabled '
        f'data-chat-operation="send" aria-label="{send_label}">'
        f'{icon("arrow")}<span>Отправить</span></button></div>' + voice_panel + '</div>'
        '<footer class="chat-footer">'
        f'<span id="chat-help-{mode}" data-chat-help>{help_text}</span>'
        '<button class="cancel-button" type="button" disabled data-chat-operation="cancel" '
        f'aria-label="{cancel_hint}">'
        f'{icon("stop")}{cancel_label}</button></footer></section>'
    )


def page_heading(title: str, description: str, eyebrow: str = "РАБОЧЕЕ ПРОСТРАНСТВО") -> str:
    return (
        '<header class="page-heading"><p class="eyebrow">' + esc(eyebrow) + '</p>'
        '<h1>' + esc(title) + '</h1><p class="page-description">' + esc(description)
        + '</p></header>'
    )


def home(model: Workspace, *, csrf: str = "") -> str:
    notice = (
        '<strong>Обращения этого веб-чата</strong><p>Здесь показана только работа '
        'в этом пространстве. Другие каналы Hermes и рабочие источники не учитываются.</p>'
        if model.chat.connected else
        '<strong>Функции пока не подключены</strong>'
        '<p>Здесь будут данные из проверенных рабочих источников.</p>'
    )
    return (
        page_heading(TITLE, "Личное место для работы с Hermes.", "ГЛАВНАЯ")
        + '<div class="connection-note">' + icon("link")
        + '<div>' + notice + '</div>'
        '<a href="/system" class="text-link">О подключении ' + icon("arrow") + '</a></div>'
        f'<div data-e5-switch{_mvp_attr()} class="e5-switch" hidden></div>'
        '<div class="home-grid"><div class="home-cards">'
        + "".join(render_collection(key, getattr(model, key)) for key in BLOCKS)
        + '</div><aside class="home-chat" aria-label="Компактный чат">'
        + render_chat("compact", model.chat, csrf=csrf) + '</aside></div>'
    )


def section_notice(symbol: str, title: str, message: str) -> str:
    return (
        '<section class="panel section-notice"><span class="large-symbol">' + icon(symbol)
        + '</span><div><span class="status-pill"><span class="status-dot"></span>Не подключено</span>'
        '<h2>' + esc(title) + '</h2><p>' + esc(message) + '</p></div></section>'
    )


def feature_card(symbol: str, title: str, description: str) -> str:
    return (
        '<section class="panel feature-card"><span class="section-symbol">' + icon(symbol)
        + '</span><h2>' + esc(title) + '</h2><p>' + esc(description)
        + '</p><span class="status-pill"><span class="status-dot"></span>Не подключено</span></section>'
    )


def section_page(page: str, model: Workspace, *, csrf: str = "") -> str:
    if page == "chat":
        return page_heading("Чат", "Место для диалога и работы с Hermes.") + render_chat("full", model.chat, csrf=csrf)
    if page == "kanban":
        board = "".join(
            f'<section class="board-column" id="{key}" aria-labelledby="board-{key}">'
            f'<header>{icon(symbol)}<h2 id="board-{key}">{title}</h2>'
            '<span aria-label="Количество неизвестно">—</span></header>'
            '<div class="board-empty">' + icon("layers")
            + '<p>Источник не подключён</p></div></section>'
            for key, (title, symbol, _heading, _description, _path) in BLOCKS.items()
        )
        return (
            page_heading("Канбан", "Наглядное место для движения поручений.")
            + section_notice("board", "Доска готова к подключению", "Рабочие карточки появятся после подключения источника канбана.")
            + '<div class="board" aria-label="Области будущей доски">' + board + '</div>'
        )
    if page in {"projects", "results"}:
        title = "Проекты" if page == "projects" else "Результаты"
        description = "Проекты и самостоятельные задачи" if page == "projects" else "Здесь собраны результаты, которые уже прошли проверку и приёмку."
        return (page_heading(title, description) +
                f'<section data-e5-root{_mvp_attr()} class="panel e5" aria-label="{title}">'
                '<p role="status">Загружаем данные…</p></section>')
    if page == "tools":
        return (
            page_heading("Инструменты", "Возможности для работы с Hermes.")
            + '<div class="feature-grid">'
            + feature_card("paperclip", "Файлы и материалы", "Файлы беседы хранятся в общем каталоге HermesExt.")
            + feature_card("mic", "Голосовое сообщение", "Удерживайте микрофон, пока говорите. Отпустите, чтобы передать сообщение Hermes. Рядом — кнопка непрерывного разговора." if model.chat.connected else "Запись и распознавание разового голосового пока недоступны.")
            + '</div>'
        )
    if page == "system":
        connection_heading = "Проверка текстового канала" if model.chat.connected else "Рабочие подключения ещё не настроены"
        connection_description = (
            "Доступность отправки и состояния веб-обращений показаны в чате. Другие каналы Hermes здесь не проверяются."
            if model.chat.connected else "Состояние рабочего Hermes на этой странице пока не проверяется."
        )
        return (
            page_heading("Система", "Подключения и доступность функций пространства.")
            + section_notice("system", connection_heading, connection_description)
            + '<section class="panel connection-list" aria-label="Подключения">'
            + "".join(
                '<div class="connection-row"><span class="section-symbol">' + icon(symbol)
                + '</span><div><h2>' + title + '</h2><p>' + text + '</p></div>'
                + ('<a class="text-link" href="/chat">Проверить в чате</a>'
                   if symbol == "chat" and model.chat.connected else
                   '<span class="status-pill"><span class="status-dot"></span>Не подключено</span>')
                + '</div>'
                for symbol, title, text in (
                    ("chat", "Чат Hermes", "Отправка и история обращений"),
                    ("board", "Поручения и проекты", "Источники рабочих карточек"),
                    ("file", "Результаты", "Подтверждённые итоги работы"),
                )
            ) + '</section><p class="page-footnote">' + icon("shield")
            + 'Вход в пространство использует действующую авторизацию HermesExt.</p>'
        )
    if page == "settings":
        themes = (("system", "Системная"), ("light", "Светлая"), ("dark", "Тёмная"),
                  ("purple", "Фиолетовая"), ("ocean", "Морская"), ("forest", "Лесная"))
        choices = "".join(
            f'<label class="theme-choice"><input type="radio" name="workspace-theme" value="{key}"'
            + (' checked' if key == "system" else '')
            + f'><span class="theme-dot theme-{key}" aria-hidden="true"></span><span>{title}</span></label>'
            for key, title in themes
        )
        return (
            page_heading("Настройки", "Внешний вид и возможности рабочего пространства.")
            + '<section class="panel settings-panel"><div class="settings-row">'
            '<span class="section-symbol">' + icon("palette")
            + '</span><div class="settings-copy"><h2 id="theme-heading">Оформление</h2>'
            '<fieldset class="theme-picker" aria-labelledby="theme-heading">' + choices + '</fieldset></div></div>'
            + '<div class="settings-row" data-speech-settings><span class="section-symbol">' + icon("voice")
            + '</span><div class="settings-copy"><h2 id="speech-heading">Озвучивание ответов</h2>'
            '<p id="speech-language">Только русский · озвучивание через OpenRouter. '
            'Выбор модели применяется автоматически сразу после выбора и сохраняется на сервере для вашей беседы. '
            'Он не меняет модель текстового чата.</p>'
            f'<input type="hidden" data-speech-csrf value="{esc(csrf)}">'
            '<label class="speech-model-label" for="speech-model">Модель и цена</label>'
            '<select id="speech-model" disabled data-speech-model aria-describedby="speech-language speech-status">'
            '<option value="">Загружаем настройки…</option></select>'
            '<p class="muted">Тарифы OpenRouter на 8 декабря 2026 года указаны за '
            'символы, байты UTF-8 или текстовые и аудиотокены. Цена не включает распознавание речи и модель чата.</p>'
            '<div class="speech-settings-actions">'
            '<button type="button" class="button button-quiet" data-speech-reload>Проверить настройки</button></div>'
            '<p id="speech-status" role="status" aria-live="polite" data-speech-status>Загружаем настройки…</p>'
            '<noscript><p>Для выбора озвучивания нужен JavaScript.</p></noscript></div></div>'
            + '<div class="settings-row"><span class="section-symbol">' + icon("shield")
            + '</span><div class="settings-copy"><h2>Вход в пространство</h2>'
            '<p>При возврате в HermesExt сессия личного пульта завершается. Вход в общую панель сохраняется.</p>'
            '</div></div></section>'
        )
    raise ValueError("Unknown workspace page")


def render_page(
    page: str,
    csrf: str,
    source_origin: str,
    nonce: str,
    *,
    variant: str = "focus",
    model: Workspace | None = None,
) -> str:
    """Return safe markup. Only trusted application code chooses preview models."""
    if page not in PAGES or variant not in {"focus", "overview"}:
        raise ValueError("Unknown page or composition")
    source = urlsplit(source_origin)
    if (
        source.scheme != "https" or not source.netloc or source.username or source.password
        or source.path not in {"", "/"} or source.query or source.fragment
    ):
        raise ValueError("A validated HTTPS source origin is required")
    model = model or disconnected_workspace()
    if not isinstance(model, Workspace):
        raise ValueError("A workspace presentation model is required")
    label = PAGES[page][0]
    main = home(model, csrf=csrf) if page == "home" else section_page(page, model, csrf=csrf)
    menu = "".join(
        chat_navigation(page) if key == "chat" and model.chat.connected else nav_link(key, page)
        for key in PAGES
    )
    if page in {"home", "chat"} and model.chat.connected:
        main = chat_navigation(page, mobile=True) + main
    session_scope = hashlib.sha256(csrf.encode()).hexdigest()[:32] if csrf else ""
    primary_mobile = "".join(nav_link(key, page, mobile=True) for key in ("home", "chat", "kanban", "projects"))
    secondary = "".join(nav_link(key, page) for key in ("results", "tools", "system", "settings"))
    more_class = " is-current" if page in {"results", "tools", "system", "settings"} else ""
    document_title = TITLE if page == "home" else f"{label} · {TITLE}"
    sidebar_note = (
        'Веб-обращения<br><small>Другие источники не подключены</small>'
        if model.chat.connected else 'Пространство готовится<br><small>Источники пока не подключены</small>'
    )
    return (
        '<!doctype html><html lang="ru" data-theme="system"><head>'
        '<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">'
        '<meta name="color-scheme" content="light dark"><title>' + document_title + '</title>'
        f'<script src="/static/theme.js" nonce="{esc(nonce)}"></script>'
        f'<link rel="stylesheet" href="/static/workspace.css" nonce="{esc(nonce)}">'
        f'<script src="/static/workspace.js" nonce="{esc(nonce)}" defer></script>'
        f'</head><body class="page-{page} variant-{variant}" data-workspace-session="{session_scope}"{_mvp_attr()}>'
        '<a href="#main-content" class="skip-link">Перейти к содержимому</a>'
        '<header class="topbar"><div class="topbar-brand">'
        '<a class="brand" href="/" aria-label="Рабочее пространство Пользователь — главная">'
        + logo() + '<span><strong>Пользователь</strong><small>Рабочее пространство</small></span></a>'
        + '<button type="button" class="sidebar-toggle" data-sidebar-toggle aria-label="Скрыть боковую панель" title="Скрыть боковую панель">'
        + icon("panel-left") + '</button></div>'
        '<div class="topbar-location"><span class="location-divider"></span>' + icon(PAGES[page][1])
        + '<span>' + label + '</span></div><div class="topbar-actions">'
        + return_form(csrf) + '</div></header>'
        '<div class="workspace-shell"><aside class="sidebar" data-sidebar><nav aria-label="Основные разделы">'
        + menu + '</nav><div class="sidebar-bottom"><span class="status-dot"></span>'
        '<p>' + sidebar_note + '</p></div></aside>'
        '<div class="sidebar-resizer" data-sidebar-resizer role="separator" aria-orientation="vertical" '
        'aria-label="Изменить ширину боковой панели" aria-valuemin="176" aria-valuemax="360" '
        'aria-valuenow="226" tabindex="0"></div>'
        '<main id="main-content" class="main-content" tabindex="-1">' + main + '</main></div>'
        '<nav class="mobile-nav" aria-label="Мобильная навигация">' + primary_mobile
        + f'<details class="mobile-more{more_class}" data-mobile-menu><summary>'
        + icon("more") + '<span>Ещё</span></summary><div class="mobile-menu">'
        '<p class="eyebrow">ЕЩЁ В ПРОСТРАНСТВЕ</p>' + secondary + '</div></details></nav>'
        '</body></html>'
    )


def _mvp_attr():
    import os
    return ' data-e5-mvp="1"' if os.environ.get("HERMES_EXT_E5_MVP") == "1" else ""
