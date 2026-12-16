"""Text-only API inside the existing authenticated FastAPI boundary."""
from __future__ import annotations

import asyncio
import base64
import grp
import html
import secrets
from pathlib import Path

from fastapi import Request
from starlette.responses import JSONResponse, StreamingResponse

from workspace_gateway.admission import trusted_json
from workspace_gateway.errors import GatewayError
from workspace_gateway.schema import attachment_selection, canonical, fields, identifier, integer, json_load, text
from workspace_gateway.wire import RPCClient
from workspace_gateway.voice import FORMATS, MAX_AUDIO

from .source import Denied, Unavailable
from .state import csrf_for

PUBLIC_ERRORS = {
    "mvp_unavailable": "Для работы с задачами откройте раздел «Проекты».",
    "binding_unverified": "Не удалось подтвердить связь беседы с проектом. Текст остался в поле. Проверьте проект и повторите отправку после восстановления связи.",
    "chat_version_conflict": "Название уже изменили. Обновите список бесед.",
    "chat_title_conflict": "Это название уже используется. Выберите другое.",
    "invalid_chat_title": "Введите допустимое название беседы.",
    'speech_answer_language': 'Ответ сохранён в чате. Озвучивание остановлено, поскольку язык ответа не подтверждён.',
    'speech_disabled': 'Серверная озвучка сейчас не разрешена. Настройки и обычные голосовые не изменены.',
    'speech_invalid': 'Параметры озвучки не прошли проверку.',
    'speech_not_live': 'Озвучиваются только ответы текущего живого разговора, не обычные голосовые и PTT.',
    'speech_result_unavailable': 'Ответ уже изменился или недоступен для озвучивания.',
    'speech_provider_unavailable': 'Провайдер озвучки недоступен. Другой платный маршрут автоматически не включается.',
    'speech_provider_uncertain': 'Исход синтеза не подтверждён. Автоматического платного повтора нет.',
    'speech_model_unavailable': 'Выбранная модель озвучки сейчас недоступна.',
    'speech_credit_unavailable': 'OpenRouter не разрешил оплату озвучивания.',
    'speech_rate_limited': 'OpenRouter временно ограничил частоту озвучивания.',
    'speech_provider_failed': 'Провайдер не завершил озвучивание. Автоматического повтора нет.',
    'speech_audio_invalid': 'Провайдер вернул неподдерживаемое или повреждённое аудио.',
    'speech_text_too_large': 'Ответ слишком велик для одного голосового обращения (предел 32 КиБ UTF-8). Текст не обрезан.',
    'speech_storage_unavailable': 'Защищённое хранилище озвучивания недоступно.',
    'speech_storage_full': 'Хранилище попыток озвучивания заполнено. Нужна проверка оператором.',
    'speech_busy': 'Предыдущий синтез ещё завершается. Параллельная оплата не запускается.',
    'speech_conflict': 'Этот ответ уже связан с другой попыткой озвучивания. Автоматического повтора нет.',
    'speech_cursor_invalid': 'Позиция аудио не подтверждена сервером.',
    "invalid_attachment_selection": "Проверьте выбранные файлы. К одному сообщению можно приложить до 100 файлов.",
    "attachment_not_found": "Один из выбранных файлов недоступен в этой беседе. Обновите список вложений.",
    "file_upload_invalid": "Параметры загрузки файла не прошли проверку.",
    "file_service_unavailable": "Хранилище файлов временно недоступно. Файлы не считаются загруженными.",
    "file_service_invalid_reply": "Не удалось подтвердить результат загрузки. Проверьте состояние файла перед повтором.",
    "file_catalog_unavailable": "Каталог файлов временно недоступен.",
    "upload_not_found": "Загрузка не найдена. Обновите страницу и проверьте список файлов.",
    "upload_id_conflict": "Идентификатор загрузки уже используется для другого файла.",
    "chunk_conflict": "Полученная часть файла отличается от ранее сохранённой.",
    "upload_offset_conflict": "Порядок частей загрузки изменился. Продолжение приостановлено.",
    "upload_incomplete": "Файл передан не полностью. Загрузка сохранена для продолжения.",
    "upload_sha256_mismatch": "Контрольная сумма файла не совпала. Оригинал не зарегистрирован.",
    "storage_reserve": "Недостаточно свободного места с учётом системного резерва.",
    "voice_invalid": "Браузер прислал повреждённую запись или неподдерживаемый формат.",
    "voice_conflict": "Есть другая сохранённая запись. Обновите её состояние.",
    "voice_storage_full": "Хранилище ожидающих записей заполнено. Сначала завершите расшифровку предыдущих записей.",
    "voice_storage_unavailable": "Хранилище записей сейчас недоступно.",
    "voice_permission_unavailable": "Отправка этой записи в OpenRouter сейчас недоступна. Запись сохранена.",
    "voice_repeat_required": "Повторное распознавание требует отдельного нажатия.",
    "model_catalog_unavailable": "Не удалось получить список моделей Hermes. Обновите список перед выбором.",
    "model_choice_changed": "Настройки модели изменились. Проверьте текущий выбор и отправьте сообщение снова.",
    "model_choice_unavailable": "Эта модель или этот уровень рассуждений сейчас недоступны. Обновите список моделей.",
    "invalid_model_choice": "Выберите модель и уровень рассуждений из списка.",
    "admission_denied": "Исполнение сейчас не разрешено. Текст не принят; его можно отправить после восстановления допуска.",
    "gateway_unavailable": "Сервис чата недоступен. Текст не принят; попробуйте после восстановления связи.",
    "acceptance_unknown": "Ответ сервера не получен. Проверяем, было ли сообщение принято. Автоматического повтора нет.",
    "idempotency_conflict": "Этот идентификатор уже связан с другим сообщением. Обновите состояние чата.",
    "text_too_large": "Текст превышает технический предел одного сообщения (128 КиБ UTF-8).",
    "question_expired": "Запрос уточнения или разрешения уже завершён. Обновите состояние чата.",
    "not_found": "Обращение недоступно в этой беседе.",
    "not_connected": "Серверный канал чата пока не подключён.",
}


def configured_client(path: str):
    config = trusted_json(Path(path))
    fields(config, {"schema", "socket", "socket_group"})
    if config["schema"] != 1 or config["socket"] != "/run/hermes_ext-workspace-gateway.sock" or config["socket_group"] != "nsauth":
        raise GatewayError("unsafe_configuration", 503)
    return RPCClient(Path(config["socket"]), grp.getgrnam(config["socket_group"]).gr_gid)


def register(application, settings, source, state, runtime, client):
    # Imports here avoid changing or duplicating the established auth boundary.
    from .app import page, query, unique_header

    def live(request):
        identity = state.session(request.state.desk_token, source, request.state.ip, runtime.now())
        if identity.account_id != request.state.identity.account_id or identity.actor_id != request.state.identity.actor_id:
            raise Denied("Access denied")
        return {"account_id": identity.account_id, "actor_id": identity.actor_id}

    async def call(request, op, body):
        if client is None:
            raise GatewayError("not_connected", 503)
        actor = live(request)
        result = await asyncio.to_thread(client.call, op, actor, body)
        live(request)
        return result

    def error_response(error, *, submit=False):
        code = error.code if error.code in PUBLIC_ERRORS else "request_rejected"
        accepted = None if error.code in {"acceptance_unknown", "invalid_gateway_reply", "internal_error"} else False
        return JSONResponse({"accepted": accepted if submit else False, "error": {
            "code": code, "safe_message": PUBLIC_ERRORS.get(code, "Запрос не выполнен. Обновите состояние чата.")
        }}, status_code=error.http_status)

    async def mutation(request, expected, optional=frozenset()):
        query(request, set())
        if unique_header(request, "origin") != settings.desk_origin:
            raise Denied("Access denied")
        if unique_header(request, "content-type").split(";", 1)[0].strip().lower() != "application/json":
            raise GatewayError("invalid_request", 400)
        raw = bytearray()
        async for part in request.stream():
            if len(raw) + len(part) > 262144:
                raise GatewayError("text_too_large", 413)
            raw.extend(part)
        body = fields(json_load(bytes(raw)), expected | {"csrf"}, optional)
        supplied = body.pop("csrf")
        if not isinstance(supplied, str) or not secrets.compare_digest(supplied, csrf_for(request.state.desk_token)):
            raise Denied("Access denied")
        return body

    @application.post("/api/workspace/registry")
    async def e5_operation(request: Request):
        try:
            body = await mutation(request, {"op", "args"})
            return await call(request, "registry", body)
        except GatewayError as error:
            return error_response(error, submit=True)

    def conversation_view(row):
        return {"conversation_id": row["conversation_id"], "title": row["title"],
                "version": row["title_version"], "last_activity_at": row["last_activity_at"]}

    def selected(request):
        values = query(request, {"conversation_id"})
        return {key: identifier(value) for key, value in values.items()}

    @application.get("/api/workspace/conversations")
    async def conversations(request: Request):
        values = query(request, {"cursor"})
        try:
            page = await call(request, "conversations", values)
            return {"items": [conversation_view(row) for row in page["conversations"]],
                    "next_cursor": page["next_cursor"]}
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/conversations")
    async def create_conversation(request: Request):
        try:
            body = await mutation(request, {"request_id"})
            row = await call(request, "create_conversation",
                             {"client_request_id": identifier(body["request_id"])})
            return {"conversation": conversation_view(row)}
        except GatewayError as error:
            return error_response(error)

    @application.patch("/api/workspace/conversations/{conversation_id}")
    async def rename_conversation(request: Request, conversation_id: str):
        try:
            body = await mutation(request, {"request_id", "title", "version"}, {"expected_title"})
            args = {"conversation_id": identifier(conversation_id),
                    "client_request_id": identifier(body["request_id"]),
                    "title": body["title"], "expected_version": integer(body["version"])}
            if "expected_title" in body:
                args["expected_title"] = text(body["expected_title"], max_bytes=4096)
            row = await call(request, "rename_conversation", args)
            return {"conversation": conversation_view(row)}
        except GatewayError as error:
            return error_response(error)

    @application.delete("/api/workspace/conversations/{conversation_id}")
    async def hide_conversation(request: Request, conversation_id: str):
        try:
            body = await mutation(request, {"request_id"})
            result = await call(request, "hide_conversation", {
                "conversation_id": identifier(conversation_id),
                "client_request_id": identifier(body["request_id"]),
            })
            return result
        except GatewayError as error:
            return error_response(error)

    @application.get("/api/workspace/files")
    async def file_catalog(request: Request):
        values = query(request, {"conversation_id"})
        try:
            return await call(request, "file_catalog", {"conversation_id": identifier(values.get("conversation_id"))})
        except GatewayError as error:
            return error_response(error)

    @application.get("/api/workspace/files/{occurrence_id}")
    async def file_card(request: Request, occurrence_id: str):
        values = query(request, {"conversation_id"})
        try:
            cid = identifier(values.get("conversation_id"))
            result = await call(request, "file_catalog", {"conversation_id": cid,
                                "occurrence_id": identifier(occurrence_id)})
        except GatewayError as error:
            reason = PUBLIC_ERRORS.get(error.code, "Карточка файла недоступна.")
            response = page("Вложение", f"<main><article><h1>{html.escape(reason)}</h1></article></main>")
            response.status_code = error.http_status
            return response
        file = result["file"]
        statuses = {"uploaded": "Загружен", "stt_pending": "Ожидает расшифровки",
                    "stt_no_audio": "Звуковая дорожка отсутствует",
                    "transcribed_original_removed": "Расшифровка сохранена, временный оригинал удалён"}
        attributes = [("ID вложения", file["occurrence_id"]), ("Загрузил", file["actor_id"]),
                      ("Тип", file["mime_type"]), ("Размер, байт", file["size_bytes"]),
                      ("SHA-256", file["sha256"]), ("Зарегистрирован", file["created_at"]),
                      ("Состояние", statuses.get(file["source_status"], file["source_status"]))]
        details = "".join(f"<dt>{label}</dt><dd>{html.escape(str(value))}</dd>"
                          for label, value in attributes if value is not None)
        name = file["filename"]
        return page(name, f'<main><article><h1>{html.escape(name)}</h1><dl class="identity">{details}</dl>'
                          f'<p><a href="/chat?conversation_id={cid}">К беседе</a></p></article></main>')

    @application.post("/api/workspace/files")
    async def file_upload(request: Request):
        try:
            body = await mutation(request, {"action", "conversation_id", "upload_id"},
                                  {"filename", "mime_type", "size_bytes", "last_modified_ms", "sha256", "offset", "data"})
            return await call(request, "file_upload", body)
        except GatewayError as error:
            return error_response(error)

    @application.get("/api/workspace/chat")
    async def snapshot(request: Request):
        values = query(request, {"before", "conversation_id"})
        try:
            body = {key: identifier(value) for key, value in values.items()}
            snapshot = await call(request, "snapshot", body)
            return {**snapshot, "current_actor_id": request.state.identity.actor_id}
        except GatewayError as error:
            return error_response(error)

    @application.get('/api/workspace/requests/{request_id}/voice-notice')
    async def voice_notice(request: Request, request_id: str):
        values = query(request, {'conversation_id'})
        try:
            return await call(request, 'voice_notice', {'conversation_id': identifier(values.get('conversation_id')),
                                                       'request_id': identifier(request_id)})
        except GatewayError as error:
            return error_response(error)

    @application.get('/api/workspace/speech/settings')
    async def speech_settings(request: Request):
        try:
            return await call(request, 'speech', {'action': 'catalog', **selected(request)})
        except GatewayError as error:
            return error_response(error)

    @application.post('/api/workspace/speech/settings')
    async def speech_settings_save(request: Request):
        try:
            body = await mutation(request, {'conversation_id', 'model_id'})
            identifier(body['conversation_id'])
            return await call(request, 'speech', {'action': 'settings', **body})
        except GatewayError as error:
            return error_response(error)

    @application.post('/api/workspace/requests/{request_id}/speech')
    async def speech_start(request: Request, request_id: str):
        try:
            body = await mutation(request, {'conversation_id', 'speech_id'})
            return await call(request, 'speech', {'action': 'start', 'request_id': identifier(request_id), **body})
        except GatewayError as error:
            return error_response(error)

    @application.get('/api/workspace/requests/{request_id}/speech')
    async def speech_poll(request: Request, request_id: str):
        values = query(request, {'conversation_id', 'speech_id', 'after', 'audio_after'})
        try:
            after = values.get('after', '0')
            if not after.isascii() or not after.isdecimal() or len(after) > 3:
                raise GatewayError('speech_cursor_invalid', 400)
            progress = {}
            if 'audio_after' in values:
                value = values['audio_after']
                if not value.isascii() or not value.isdecimal() or len(value) > 2:
                    raise GatewayError('speech_cursor_invalid', 400)
                progress['audio_after'] = integer(int(value), maximum=64)
            return await call(request, 'speech', {'action': 'poll', **progress, 'request_id': identifier(request_id),
                'conversation_id': identifier(values.get('conversation_id')),
                'speech_id': identifier(values.get('speech_id')), 'after': integer(int(after), maximum=256)})
        except GatewayError as error:
            return error_response(error)

    @application.post('/api/workspace/requests/{request_id}/speech/cancel')
    async def speech_cancel(request: Request, request_id: str):
        try:
            body = await mutation(request, {'conversation_id', 'speech_id'})
            return await call(request, 'speech', {'action': 'cancel', 'request_id': identifier(request_id), **body})
        except GatewayError as error:
            return error_response(error)

    @application.get("/api/workspace/voice")
    async def voice_latest(request: Request):
        values = query(request, {"conversation_id", "recording_id", "permission_only"})
        try:
            cid = identifier(values.get("conversation_id"))
            body = {"action": "latest", "conversation_id": cid}
            if "permission_only" in values:
                if values["permission_only"] != "1" or "recording_id" in values:
                    raise GatewayError("voice_invalid")
                body["action"] = "permission"
            if "recording_id" in values:
                body["recording_id"] = identifier(values["recording_id"])
            return await call(request, "voice", body)
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/voice")
    async def voice_save(request: Request):
        query(request, set())
        csrf = unique_header(request, "x-workspace-csrf")
        if unique_header(request, "origin") != settings.desk_origin or not csrf.isascii() or not secrets.compare_digest(
                csrf, csrf_for(request.state.desk_token)):
            raise Denied("Access denied")
        try:
            cid = identifier(unique_header(request, "x-workspace-conversation"))
            rid = identifier(unique_header(request, "x-workspace-recording"))
            mime = unique_header(request, "content-type").split(";", 1)[0].lower()
            mode = (unique_header(request, "x-workspace-voice-mode")
                    if "x-workspace-voice-mode" in request.headers else "one_off")
            if mode not in ("one_off", "conversation", "push_to_talk") or mime not in FORMATS:
                raise GatewayError("voice_invalid", 400)
            raw = bytearray()
            async for part in request.stream():
                if len(raw) + len(part) > MAX_AUDIO:
                    raise GatewayError("voice_invalid", 413)
                raw.extend(part)
            return await call(request, "voice", {"action": "save", "conversation_id": cid, "recording_id": rid,
                              "mime": mime, "mode": mode, "audio": base64.b64encode(raw).decode("ascii")})
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/voice/discard")
    async def voice_discard(request: Request):
        try:
            body = await mutation(request, {"conversation_id", "recording_id", "expected_attempt"})
            return await call(request, "voice", {"action": "discard", **body})
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/voice/transcribe")
    async def voice_transcribe(request: Request):
        try:
            body = await mutation(request, {"conversation_id", "recording_id", "expected_attempt", "repeat_uncertain"})
            return await call(request, "voice", {"action": "transcribe", **body})
        except GatewayError as error:
            return error_response(error)

    @application.get("/api/workspace/model-catalog")
    async def model_catalog(request: Request):
        try:
            return await call(request, "model_catalog", selected(request))
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/model-choice")
    async def set_model_choice(request: Request):
        try:
            body = await mutation(request, {"conversation_id", "model_choice"}, {"expected_model_id"})
            identifier(body["conversation_id"])
            return await call(request, "set_model_choice", body)
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/requests")
    async def submit(request: Request):
        try:
            body = await mutation(request, {"conversation_id", "client_request_id", "text"},
                                  {"expected_model_choice", "expected_model_id", "spoken_reply", "attachment_ids"})
            identifier(body["conversation_id"])
            identifier(body["client_request_id"])
            ids = attachment_selection(body.get("attachment_ids", []))
            text(body["text"], empty=bool(ids))
            return JSONResponse(await call(request, "submit", body), status_code=202)
        except GatewayError as error:
            return error_response(error, submit=True)

    @application.post("/api/workspace/requests/{request_id}/cancel")
    async def cancel(request: Request, request_id: str):
        try:
            body = await mutation(request, set(), {"conversation_id"})
            return await call(request, "cancel", {"request_id": identifier(request_id), **body})
        except GatewayError as error:
            return error_response(error)

    @application.post("/api/workspace/requests/{request_id}/respond")
    async def respond(request: Request, request_id: str):
        try:
            body = await mutation(request, {"question_id", "choice", "text"}, {"conversation_id"})
            identifier(body["question_id"])
            return await call(request, "respond", {"request_id": identifier(request_id), **body})
        except GatewayError as error:
            return error_response(error)

    @application.get("/api/workspace/events")
    async def events(request: Request):
        values = query(request, {"after", "conversation_id"})
        try:
            raw_after = values.get("after", "0")
            if not raw_after.isascii() or not raw_after.isdecimal() or len(raw_after) > 16:
                raise GatewayError("invalid_cursor")
            cursor = integer(int(raw_after))
            conversation = ({"conversation_id": identifier(values["conversation_id"])}
                            if "conversation_id" in values else {})
            snapshot = await call(request, "snapshot", conversation)
            cid = identifier(snapshot["conversation_id"])
            if cursor > integer(snapshot["last_event_id"]):
                raise GatewayError("invalid_cursor")
        except GatewayError as error:
            return error_response(error)

        async def stream():
            nonlocal cursor
            while True:
                try:
                    if await request.is_disconnected():
                        break
                    result = await call(request, "events", {"conversation_id": cid, "after": cursor})
                    for event in result["events"]:
                        # Revalidation also occurs after the potentially blocking private RPC.
                        live(request)
                        event_id = integer(event["event_id"], minimum=cursor + 1)
                        # A batch can outlive its publication decision in a
                        # network buffer. Public SSE only invalidates the page;
                        # content is read through a fresh guarded snapshot.
                        notice = {"event_id": event_id, "type": "snapshot_changed",
                                  "request_id": identifier(event["request_id"])}
                        yield f"id: {event_id}\ndata: {canonical(notice)}\n\n".encode()
                        cursor = event_id
                    live(request)
                    yield b": workspace heartbeat\n\n"
                except (GatewayError, Denied, Unavailable, KeyError, TypeError):
                    break
                await asyncio.sleep(0.5)

        return StreamingResponse(stream(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})
