"""Authenticated internal operations; no direct HTTP or caller-chosen capabilities."""

from __future__ import annotations

import uuid
import hashlib
from dataclasses import asdict

from .chat_catalog import chat_title
from .contracts import Actor, Job
from .errors import GatewayError
from .diagnostics import diagnostic_step
from .model_choice import validate_available, validate_base_profile, validate_catalog, validate_choice
from .readiness import gateway_reply, matching_observations, nonce
from .schema import attachment_selection, canonical, fields, frozen_context, identifier, integer, principal, text

SAFE_MESSAGES = {
    "model_choice_unavailable": "Выбранная модель или уровень рассуждений больше недоступны. Выберите их снова.",
    "model_route_changed": "Hermes не подтвердил выбранные параметры модели. Проверьте выбор перед новым обращением.",
    "admission_denied": "Исполнение сейчас не разрешено. Текст не принят; его можно отправить после восстановления допуска.",
    "provider_failed": "Провайдер не завершил обращение. Сохранённый текст доступен в истории.",
    "execution_uncertain": "Исход обращения проверяется. Автоматический повтор не выполняется.",
    "worker_restarted": "После перезапуска проверяем сохранённый результат. Повторного исполнения нет.",
}


class Gateway:
    def __init__(self, store, executor, actors: tuple[Actor, ...], admission, engine=None, *, diagnostics=None, base_profile=None):
        self.store, self.executor, self.admission, self.engine = store, executor, admission, engine
        self.diagnostics = diagnostics
        self.base_profile = base_profile
        self.actors = frozenset(actors)
        if not self.actors or len({a.account_id for a in actors}) != len(actors):
            raise GatewayError("invalid_server_identity_map", 503)

    def _chat_visible(self, actor, cid):
        resolve = getattr(self.executor, "chat_visible", None) or self.executor.chat_names
        self.store.describe_chat(actor, cid, resolve)

    def _model_catalog(self):
        try:
            return validate_catalog(self.executor.model_catalog())
        except Exception as exc:
            raise GatewayError("model_catalog_unavailable", 503) from exc

    def _available_choice(self, value):
        try:
            choice = validate_choice(value)
        except (TypeError, ValueError) as exc:
            raise GatewayError("invalid_model_choice") from exc
        catalog = self._model_catalog()
        try:
            choice = validate_available(choice, catalog)
        except (TypeError, ValueError) as exc:
            raise GatewayError("model_choice_unavailable", 409) from exc
        model = next(row["model"] for row in catalog if row["profile"] == choice["profile"])
        return choice, model

    def handle(self, request: dict) -> dict:
        # Server validates the unchanged UID+cgroup peer before dispatching any
        # frame. This health operation carries no actor or business capability.
        if isinstance(request, dict) and request.get("op") == "health":
            with diagnostic_step(self.diagnostics, "gateway_request_validate"):
                fields(request, {"version", "op", "body"})
                if type(request["version"]) is not int or request["version"] != 1:
                    raise GatewayError("unsupported_protocol")
                body = fields(request["body"], {"nonce"})
            try:
                with diagnostic_step(self.diagnostics, "gateway_request_validate"):
                    challenge = nonce(body["nonce"])
                # CombinedAdmission intentionally short-circuits closed mode;
                # the independent call proves the actual worker RPC responds.
                with diagnostic_step(self.diagnostics, "gateway_local_admission"):
                    local = self.admission(None)
                with diagnostic_step(self.diagnostics, "gateway_worker_admission"):
                    worker = self.executor.admission(None)
                # A root policy transition during the RPC invalidates this
                # observation, even when the service generation stays the same.
                with diagnostic_step(self.diagnostics, "gateway_closed_pair"):
                    matching_observations(local, worker)
                with diagnostic_step(self.diagnostics, "gateway_policy_recheck"):
                    matching_observations(self.admission(None), worker)
                return gateway_reply(challenge, local, worker)
            except Exception as exc:
                raise GatewayError("workspace_not_ready", 503) from exc
        fields(request, {"version", "op", "actor", "body"})
        if type(request["version"]) is not int or request["version"] != 1:
            raise GatewayError("unsupported_protocol")
        actor = principal(request["actor"])
        if actor not in self.actors:
            raise GatewayError("unapproved_identity", 403)
        op, body = request["op"], request["body"]
        if not isinstance(body, dict):
            raise GatewayError("invalid_request")
        if op == "registry":
            if not getattr(self, "e5_enabled", False):
                raise GatewayError("workspace_not_ready", 503)
            fields(body, {"op","args"})
            if not isinstance(body["args"], dict) or not isinstance(body["op"], str):
                raise GatewayError("invalid_request")
            from ns_e5.mvp import permitted
            if self.admission(None).get("allowed") is not True:
                raise GatewayError("admission_denied", 423)
            if not permitted(body["op"], body["args"]):
                return {"ok": False, "error": "mvp_unavailable", "details": {}}
            if body["op"] in ("conversation.bind", "conversation.get"):
                args = body["args"]
                if body["op"] == "conversation.bind" and not isinstance(args.get("data"),dict):
                    raise GatewayError("invalid_request")
                target = args.get("id") if body["op"] == "conversation.get" else args["data"].get("conversation")
                self._chat_visible(actor, identifier(target))
            if body["op"]=="conversation.bind":
                from ns_e5.chat_route import mutate
                result = mutate(self.store,self.executor,actor,body)
            else:
                result = self.executor.registry(actor, body)
            if self.admission(None).get("allowed") is not True:
                raise GatewayError("admission_denied", 423)
            return result
        if op == "conversations":
            fields(body, set(), {"cursor"})
            self.store.conversation(actor)
            return self.store.list_chats(actor, body.get("cursor"), self.executor.chat_names)
        if op == "create_conversation":
            fields(body, {"client_request_id"})
            cid = self.store.create_conversation(actor, identifier(body["client_request_id"]))
            return self.store.describe_chat(actor, cid, self.executor.chat_names)
        if op == "hide_conversation":
            fields(body, {"conversation_id", "client_request_id"})
            return self.store.hide_conversation(actor, identifier(body["conversation_id"]),
                                                identifier(body["client_request_id"]))
        if op == "rename_conversation":
            fields(body, {"conversation_id", "client_request_id", "title", "expected_version"}, {"expected_title"})
            return self.store.rename_conversation(actor, identifier(body["conversation_id"]),
                       identifier(body["client_request_id"]), chat_title(body["title"]),
                       integer(body["expected_version"]), self.executor.chat_names, self.executor.rename_chat,
                       expected_title=text(body["expected_title"], max_bytes=4096) if "expected_title" in body else None)
        if op == "snapshot":
            fields(body, set(), {"before", "conversation_id"})
            before = identifier(body["before"]) if "before" in body else None
            cid = identifier(body["conversation_id"]) if "conversation_id" in body else None
            return self.snapshot(actor, before=before, conversation_id=cid)
        if op in ("cancel", "respond"):
            cid = self.store.request_conversation(actor, identifier(body.get("request_id")))
            if "conversation_id" in body and identifier(body["conversation_id"]) != cid:
                raise GatewayError("not_found", 404)
            self._chat_visible(actor, cid)
        elif "conversation_id" in body:
            self._chat_visible(actor, identifier(body["conversation_id"]))
        if op == "file_upload":
            fields(body, {"action", "conversation_id", "upload_id"},
                   {"filename", "mime_type", "size_bytes", "last_modified_ms", "sha256", "offset", "data"})
            identifier(body["conversation_id"])
            if not self.admission(None)["allowed"]:
                raise GatewayError("admission_denied", 423)
            return self.executor.file_upload(actor, body)
        if op == "file_catalog":
            fields(body, {"conversation_id"}, {"occurrence_id"})
            cid = identifier(body["conversation_id"])
            if "occurrence_id" in body:
                occurrence = identifier(body["occurrence_id"])
                result = self.executor.file_catalog(actor, cid, occurrence_ids=[occurrence])
                items = result["items"]
                if len(items) != 1 or items[0].get("occurrence_id") != occurrence:
                    raise GatewayError("attachment_not_found", 404)
                return {"file": {key: items[0].get(key) for key in
                                  ("occurrence_id", "filename", "actor_id", "mime_type", "size_bytes",
                                   "sha256", "source_status", "created_at")}}
            return self.executor.file_catalog(actor, cid)
        if op == "model_catalog":
            fields(body, set(), {"conversation_id"})
            return {"model_catalog": self._model_catalog()}
        if op == "voice":
            cid = identifier(body.get("conversation_id"))
            self.store.model_choice(actor, cid)  # Verify conversation ownership before every voice RPC.
            return self.executor.voice(actor, body)
        if op == "speech":
            return self.speech(actor, body)
        if op == "voice_notice":
            fields(body, {"conversation_id", "request_id"})
            return {"notice": self.store.voice_notice(actor, identifier(body["conversation_id"]),
                                                      identifier(body["request_id"]))}
        if op == "set_model_choice":
            fields(body, {"conversation_id", "model_choice"}, {"expected_model_id"})
            cid = identifier(body["conversation_id"])
            # Verify ownership before consulting the Worker's public catalog.
            self.store.model_choice(actor, cid)
            choice, model_id = body["model_choice"], None
            if choice is not None:
                choice, model_id = self._available_choice(choice)
            if "expected_model_id" in body and body["expected_model_id"] != model_id:
                raise GatewayError("model_choice_changed", 409)
            return self.store.set_model_choice(actor, cid, choice, model_id)
        if op == "admission":
            fields(body, set())
            return dict(self.admission(None))
        if op == "submit":
            fields(body, {"conversation_id", "client_request_id", "text"},
                   {"expected_model_choice", "expected_model_id", "spoken_reply", "attachment_ids"})
            identifier(body["conversation_id"])
            identifier(body["client_request_id"])
            selected = attachment_selection(body.get("attachment_ids", []))
            message = text(body["text"], empty=bool(selected))
            if not message.strip():
                # Keep an explicit, stable reference in native SessionDB for a file-only turn.
                message = "Вложения HermesExt:\n" + "\n".join(selected)
            wants_audio = body.get("spoken_reply", False)
            if type(wants_audio) is not bool:
                raise GatewayError("speech_invalid")
            existing = self.store.lookup_receipt(actor, body["conversation_id"], body["client_request_id"],
                                                 message, attachment_ids=selected)
            if existing:
                return {"accepted": True, **existing}
            admission = self.admission(None)
            if not admission["allowed"]:
                raise GatewayError("admission_denied", 423)
            choice, model_id = self.store.model_choice(actor, body["conversation_id"])
            if (("expected_model_choice" in body and body["expected_model_choice"] != choice)
                    or ("expected_model_id" in body and body["expected_model_id"] != model_id)):
                raise GatewayError("model_choice_changed", 409)
            spoken = False
            if wants_audio:
                grant = self.executor.speech(actor, {"action": "spoken_turn", "conversation_id": body["conversation_id"],
                    "client_request_id": body["client_request_id"], "text_sha256": hashlib.sha256(message.encode()).hexdigest()})
                if not isinstance(grant, dict) or type(grant.get("enabled")) is not bool:
                    raise GatewayError("speech_provider_unavailable", 503)
                spoken = grant["enabled"]
            proposal_id = str(uuid.uuid4())
            context = {**frozen_context(actor, proposal_id, body["conversation_id"]),
                       "admission_generation": admission["generation"],
                       "client_request_id": body["client_request_id"]}
            from ns_e5.mvp import active as mvp_active
            project_snapshot, e5_route = {}, None
            if mvp_active() and str(body.get("text", "")).casefold().split(maxsplit=1)[:1] == ["/e5"]:
                raise GatewayError("mvp_unavailable", 409)
            if getattr(self, "e5_enabled", False) and not mvp_active():
                from ns_e5.chat_route import resolve
                project_snapshot,e5_route = resolve(self.store,self.executor,actor,body["conversation_id"],admission["generation"])
                context.update(project_snapshot)
            attachments_state = "ready"
            attachments = []
            if selected:
                catalog = self.executor.file_catalog(actor, body["conversation_id"], occurrence_ids=selected)
                rows = {item["occurrence_id"]: item for item in catalog["items"]}
                if set(rows) != set(selected):
                    raise GatewayError("attachment_not_found", 404)
                attachments = [{key: rows[oid][key] for key in
                                ("occurrence_id", "filename", "mime_type", "size_bytes", "sha256", "source_status", "actor_id")}
                               for oid in selected]
            context["workspace_attachments"] = attachments
            context["workspace_attachments_state"] = attachments_state
            if spoken:
                context["spoken_reply"] = True
            if choice is not None:
                if self._available_choice(choice) != (choice, model_id):
                    raise GatewayError("model_choice_unavailable", 409)
                context.update(model_choice=choice, model_id=model_id)
            elif self.base_profile is not None:
                try:
                    context["base_profile"] = validate_base_profile(self.base_profile(actor))
                except Exception:
                    raise GatewayError("model_choice_unavailable", 503) from None
            proposal = Job(proposal_id, body["conversation_id"], "workspace_web:" + body["conversation_id"],
                           actor, message, context, "0" * 64)
            final_admission = self.admission(proposal)
            if final_admission.get("allowed") is not True or (getattr(self,"e5_enabled",False) and final_admission.get("generation")!=admission["generation"]):
                raise GatewayError("admission_denied", 423)
            result = self.store.submit(actor, body["conversation_id"], body["client_request_id"], message,
                                       admission_generation=admission["generation"],
                                       expected_model_choice=(choice, model_id), spoken_reply=spoken,
                                       base_profile=context.get("base_profile"),
                                       workspace_attachments=attachments,
                                       workspace_attachments_state=attachments_state, project_snapshot=project_snapshot, e5_clock=getattr(self,"e5_enabled",False),e5_route=e5_route)
            if selected:
                # A dropped ACK or a failed PG write is recovered by the dispatch loop.
                linked = self.store.publish_file_links(self.executor, request_id=result["request_id"])
                result["attachment_links_state"] = "linked" if linked else "pending"
            # A committed newer request fences the previous audio even if its tab vanished.
            interrupt = getattr(self.executor, 'speech_interrupt', None)
            if callable(interrupt):
                try:
                    interrupt(actor, body['conversation_id'])
                except Exception:
                    pass  # Never turn a committed inference ACK into an apparent rejection.
            if self.engine:
                self.engine.notify()
            return {"accepted": True, **result}
        if op == "cancel":
            fields(body, {"request_id"}, {"conversation_id"})
            result = self.store.cancel(actor, body["request_id"])
            if self.engine:
                self.engine.request_cancel(body["request_id"])
            return result
        if op == "respond":
            fields(body, {"request_id", "question_id", "choice", "text"}, {"conversation_id"})
            result = self.store.respond(actor, body["request_id"], body["question_id"], body["choice"], body["text"],
                                        publication=self.admission)
            if self.engine:
                self.engine.notify()
            return result
        if op == "events":
            fields(body, {"conversation_id", "after"})
            return {"events": self.store.events(actor, identifier(body["conversation_id"]), integer(body["after"]),
                                                limit=32, publication=self.admission)}
        raise GatewayError("unknown_operation", 404)

    def speech(self, actor, body):
        if not isinstance(body, dict):
            raise GatewayError('speech_invalid')
        action = body.get('action')
        if action == 'catalog':
            fields(body, {'action'}, {'conversation_id'})
            cid = body.get('conversation_id') or self.store.conversation(actor)['id']
            return self.executor.speech(actor, {'action': action, 'conversation_id': cid})
        if action == 'settings':
            fields(body, {'action', 'conversation_id', 'model_id'})
            self.store.model_choice(actor, identifier(body['conversation_id']))
            return self.executor.speech(actor, body)
        if action not in ('start', 'poll', 'cancel'):
            raise GatewayError('speech_invalid')
        fields(body, {'action', 'conversation_id', 'request_id', 'speech_id'} | ({'after'} if action == 'poll' else set()),
               {'audio_after'} if action == 'poll' else set())
        cid, rid = identifier(body['conversation_id']), identifier(body['request_id'])
        identifier(body['speech_id'])
        if action == 'poll':
            integer(body['after'], maximum=256)
            integer(body.get('audio_after', 0), maximum=64)
        job, refs = self.store.speech_scope(actor, cid, rid, final=action != 'cancel')
        if action == 'cancel':
            return self.executor.speech(actor, body)

        def recheck():
            fresh, current_refs = self.store.speech_scope(actor, cid, rid)
            allowed, _ = self.store._publication_decision(self.admission, fresh)
            if fresh != job or current_refs != refs or not allowed:
                raise GatewayError('speech_disabled', 423)

        def stop():
            try:
                self.executor.speech(actor, {**body, 'action': 'cancel'} if action == 'start' else
                    {k: v for k, v in {**body, 'action': 'cancel'}.items() if k not in ('after', 'audio_after')})
            except Exception:
                pass

        try:
            recheck()
            if action == 'start':
                if not refs:
                    raise GatewayError('speech_result_unavailable', 409)
                grant = dict(body, native_session_id=job.native_session_id,
                             client_request_id=job.context['client_request_id'],
                             admission_generation=job.context['admission_generation'],
                             published_refs_sha256=hashlib.sha256(canonical(refs).encode()).hexdigest())
                result = self.executor.start_published_speech(actor, grant, recheck)
            else:
                result = self.executor.speech(actor, body)
            recheck()  # A changed grant never releases audio returned by an earlier RPC.
            return result
        except Exception:
            stop()
            raise

    def snapshot(self, actor: Actor, *, before=None, conversation_id=None) -> dict:
        conversation = self.store.conversation(actor, conversation_id)
        self._chat_visible(actor, conversation["id"])
        snapshot = self.store.snapshot(actor, conversation["id"], limit=8, before=before)
        # A known request/worker receipt is not permission to publish native
        # rows. Fetch exact grants, then validate the page after the RPC. If
        # final refs changed, retry once rather than returning an advanced SSE
        # cursor for an answer that was not actually fetched.
        for _ in range(2):
            grants = {rid: frozenset(refs) for rid, refs in snapshot["published_refs"].items() if refs}
            request_ids = tuple(grants)
            native_session_id = snapshot["native_session_id"]
            history_available = True
            try:
                native = self.executor.history(native_session_id, request_ids) if request_ids else []
            except Exception:
                native, history_available = [], False
            try:
                admission = dict(self.admission(None))
            except Exception:
                admission = {"allowed": False, "reason": "admission_unavailable", "generation": None}
            # The final transaction re-observes pending jobs under their
            # original scope and atomically selects transients/revision. The
            # initial unguarded page is private and never returned to a caller.
            snapshot = self.store.snapshot(actor, conversation["id"], limit=8, before=before,
                                           publication=self.admission)
            fresh = {rid: frozenset(refs) for rid, refs in snapshot["published_refs"].items() if refs}
            if grants == fresh and native_session_id == snapshot["native_session_id"]:
                break
        else:
            raise GatewayError("native_history_unavailable", 503)
        requests = snapshot["requests"]
        messages = []
        seen_users = set()
        for item in native:
            if item.request_id not in request_ids or item.author not in {"user", "hermes", "system"}:
                raise GatewayError("invalid_native_projection", 503)
            if item.id not in grants[item.request_id]:
                # A trusted Worker can legitimately hold additional, later
                # rows. Those rows were never authorized for this snapshot.
                continue
            text(item.text, max_bytes=1048576, empty=True)
            if item.kind not in {"message", "clarification", "decision", "error", "result"}:
                raise GatewayError("invalid_native_projection", 503)
            messages.append(asdict(item))
            if item.author == "user":
                seen_users.add(item.request_id)
        # Accepted but not yet handed-off text remains visible from the durable receipt.
        by_request = {}
        for message in messages:
            by_request.setdefault(message["request_id"], []).append(message)
        ordered = []
        for row in requests:
            rid = row["request_id"]
            selected = row.pop("message_attachments", [])
            if rid not in seen_users:
                by_request.setdefault(rid, []).insert(0, {"id": "receipt:" + rid, "request_id": rid,
                                                       "author": "user", "text": row["text"], "kind": "message"})
            linked = False
            for message in by_request[rid]:
                if selected and not linked and message["author"] == "user":
                    message["attachments"] = selected
                    linked = True
                ordered.append(message)
            row["safe_message"] = SAFE_MESSAGES.get(row["safe_error_code"], "")
            row.pop("text", None)
        chat_descriptor = self.store.describe_chat(actor, conversation["id"], self.executor.chat_names)
        attachments_state = "ready"
        attachments = []
        try:
            catalog = self.executor.file_catalog(actor, conversation["id"])
            attachments = [{k:item.get(k) for k in (
                "occurrence_id", "filename", "mime_type", "size_bytes", "sha256", "source_status", "actor_id")}
                for item in catalog.get("items", []) if isinstance(item, dict)]
            sent = self.store.sent_occurrences(actor, conversation["id"],
                                               {item["occurrence_id"] for item in attachments})
            attachments = [item for item in attachments if item["occurrence_id"] not in sent]
            if catalog.get("truncated"):
                attachments_state = "truncated"
        except Exception:
            attachments_state = "unavailable"
        result = {
            "conversation_id": conversation["id"], "conversation_title": chat_descriptor["title"],
            "conversation_title_version": chat_descriptor["title_version"], "source": "workspace_web",
            "model_choice": snapshot["model_choice"], "selected_model_id": snapshot["selected_model_id"],
            "messages": ordered, "requests": requests, "attachments": attachments,
            "pending_uploads": catalog.get("pending_uploads", []) if attachments_state != "unavailable" else [],
            "attachments_state": attachments_state, "last_event_id": snapshot["last_event_id"],
            "has_older": snapshot["has_older"], "admission": admission,
            "projection_revision": snapshot["projection_revision"],
            "history_available": history_available,
            "capabilities": {"text": True, "attachments": callable(getattr(self.executor, "file_upload", None)),
                             "voice": callable(getattr(self.executor, "voice", None))},
        }
        # Bound the entire encoded reply, not just its number of requests. The
        # omitted older page remains available through its actor-bound cursor.
        while len(canonical(result).encode()) > 6 * 1048576 and len(result["requests"]) > 1:
            removed = result["requests"].pop(0)["request_id"]
            result["messages"] = [m for m in result["messages"] if m["request_id"] != removed]
            result["has_older"] = True
        if len(canonical(result).encode()) > 6 * 1048576:
            raise GatewayError("history_page_too_large", 503)
        result["older_cursor"] = result["requests"][0]["request_id"] if result["has_older"] and result["requests"] else None
        return result

