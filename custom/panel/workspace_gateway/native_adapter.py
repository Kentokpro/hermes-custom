"""Pinned native Hermes adapter; transport and admission stay outside Hermes.

No native code is imported at module load. Production Workspace selects the
primary Hermes capability profile; the legacy zero-tool seam remains available
only to historical diagnostic/contract tests. Admission is independently closed.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import sys
import uuid
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Any

from .attachment_history import attachment_agent_class, attachment_turn
from .errors import GatewayError
from .model_choice import validate_base_profile
from .contracts import Actor, FinalOutcome, HistoryMessage, Job, Sink
from .model_choice import HermesModelRoutes, _EFFORTS, validate_choice, validate_model_id
from .native_history import NativeHistoryRefusal, primary_history_preflight

_PREFIX = "workspace_web:"
_META = "hermes_ext_workspace"
_SAFE_ID = re.compile(r"[A-Za-z0-9_:.\-]{1,160}\Z")
_HIDDEN_NAMES = ("think", "thinking", "reasoning", "analysis", "memory_context")
_HIDDEN_TAG = re.compile(
    r"<\s*(/?)\s*(think|thinking|reasoning|analysis|memory_context)\b[^>]*>",
    re.IGNORECASE,
)
_TOKEN = re.compile(
    r"(?i)(?:\bBearer\s+[A-Za-z0-9._~+/=\-]+|\b(?:sk|ghp|gho|xoxb|xoxp)[_-][A-Za-z0-9_\-]{12,})"
)
_CREDENTIAL_LINE = re.compile(
    r"(?im)\b(?:api[_ -]?key|access[_ -]?token|password|client[_ -]?secret)\s*[:=]\s*[^\r\n]+"
)


def _record_completed_route(request_id, agent, result, reserve):
    """Report executor observations without changing any receipt or the result."""
    if result.get("provider") not in ("openai-codex", "openrouter"):
        return
    if (result["provider"], result.get("model")) != (getattr(agent, "provider", None), getattr(agent, "model", None)):
        return
    try:
        model = validate_model_id(result["model"])
        if str(uuid.UUID(request_id)) != request_id or _TOKEN.search(model):
            return
        reasoning = getattr(agent, "reasoning_config", None)
        effort = None
        if isinstance(reasoning, Mapping):
            level = "none" if reasoning.get("enabled") is False else reasoning.get("effort")
            if isinstance(level, str) and level in _EFFORTS:
                effort = level
        # Only report equality for optional upstream deployment/header metadata:
        # its unconstrained raw contents do not belong in the service journal.
        served = result.get("served_model")
        wire = getattr(agent, "_hermes_ext_wire_metadata", None)
        verified = (isinstance(wire, dict) and wire.get("wire_verified") is True and
                    wire.get("provider") == result["provider"] == "openrouter" and wire.get("model") == model and
                    "wire_effort" in wire and (wire["wire_effort"] is None or
                    isinstance(wire["wire_effort"], str) and wire["wire_effort"] in _EFFORTS))
        record = {"event": "workspace_turn_route", "request_id": request_id,
                  "runtime_provider": result["provider"], "runtime_model": model, "runtime_effort": effort,
                  "wire_verified": True if verified else None, "wire_effort": wire["wire_effort"] if verified else None,
                  "used_reserve": reserve == "openrouter",
                  "served_model_matches_runtime": (served == model if isinstance(served, str) and served else None)}
        print(json.dumps(record, sort_keys=True), file=sys.stderr, flush=True)
    except (OSError, ValueError, TypeError):
        # A journal pipe closure, for example, cannot invalidate a completed turn.
        return


class NativeRefusal(RuntimeError):
    """Fixed safe code only; never attach a provider exception or secret payload."""


class _NativeCleanupError(RuntimeError):
    def __init__(self, outcome: FinalOutcome):
        super().__init__("native_cleanup_failed")
        self.outcome = outcome


class ToolExecutionForbidden(RuntimeError):
    """The bounded acceptance probe may not dispatch any native tool."""


def _deny_workspace_tool(self: Any, *args: Any, **kwargs: Any) -> Any:
    self._workspace_tool_blocked = True
    raise ToolExecutionForbidden("workspace_native_probe_tools_forbidden")


def assert_zero_tool_agent(agent: Any) -> None:
    """Verify the actual instance, not only the factory's internal assertion."""
    if getattr(agent, "tools", None) != []:
        raise NativeRefusal("native_zero_tool_policy_failed")
    names = ("_workspace_deny_tool", "_execute_tool_calls", "_execute_tool_calls_sequential",
             "_execute_tool_calls_concurrent", "_invoke_tool", "_dispatch_delegate_task")
    if any(getattr(getattr(agent, name, None), "__func__", None) is not _deny_workspace_tool
           for name in names):
        raise NativeRefusal("native_zero_tool_dispatch_not_verified")


def bounded_agent_class(base: type) -> type:
    """Version-pinned subclass, not a global patch to the installed Hermes.

    The audited generic tool round calls _execute_tool_calls before starting
    native sequential/concurrent executors. The extra aliases are defensive.
    External-agent runtimes are rejected separately; they own their own tools.
    """
    class BoundedAgent(base):
        _workspace_deny_tool = _deny_workspace_tool
        _execute_tool_calls = _workspace_deny_tool
        _execute_tool_calls_sequential = _workspace_deny_tool
        _execute_tool_calls_concurrent = _workspace_deny_tool
        _invoke_tool = _workspace_deny_tool
        _dispatch_delegate_task = _workspace_deny_tool

    return BoundedAgent


@dataclass(frozen=True)
class NativeSettings:
    code_root: Path
    hermes_home: Path
    python_executable: Path
    native_db_path: Path
    dependency_site_packages: Path
    runtime_facts: Path
    facts_sha256: str
    source_sha256: tuple[tuple[str, str], ...]
    revision: str = "d923a5eb487a17c0a68801bba9ef0f56c81040a8"
    execution_enabled: bool = False
    tool_mode: str = "deny_all"

    @property
    def state_db(self) -> Path:
        return self.native_db_path


@dataclass(frozen=True)
class NativeBindings:
    """Audited native seams; injection is used only by isolated contract tests."""

    agent_factory: Callable[..., Any]
    db_factory: Callable[..., Any]
    load_config: Callable[[], Mapping[str, Any]]
    resolve_provider: Callable[..., dict[str, Any]]
    resolve_reasoning: Callable[..., dict[str, Any] | None]
    resolve_system_prompt: Callable[..., str]
    register_shell_hooks: Callable[..., Any]
    set_session_vars: Callable[..., Any]
    clear_session_vars: Callable[..., Any]
    register_notify: Callable[..., Any]
    unregister_notify: Callable[..., Any]
    resolve_approval: Callable[..., int]
    yolo_active: Callable[[], bool]
    approval_mode: Callable[[], str]
    sanitize_text: Callable[[str], str]
    enforces_zero_tools: bool = False
    primary_profile: Callable[..., Any] | None = None


def native_preflight(settings: NativeSettings) -> dict[str, Any]:
    """Pure stdlib, read-only; run before any side-effectful native bootstrap."""
    root = settings.code_root.resolve(strict=True)
    if settings.native_db_path != settings.hermes_home / "state.db":
        raise NativeRefusal("native_history_must_use_primary")
    if Path(sys.executable).resolve() != settings.python_executable.resolve(strict=True):
        raise NativeRefusal("native_python_mismatch")
    if not settings.dependency_site_packages.is_dir():
        raise NativeRefusal("native_dependency_environment_missing")
    facts = settings.runtime_facts
    if hashlib.sha256(facts.read_bytes()).hexdigest() != settings.facts_sha256:
        raise NativeRefusal("native_dependency_facts_changed")
    data = json.loads(facts.read_text(encoding="utf-8"))
    selected = Path(data["packages"]["venv"]["environment"]).resolve(strict=True)
    expected_site = selected / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    if expected_site.resolve() != settings.dependency_site_packages.resolve():
        raise NativeRefusal("native_dependency_selection_changed")
    if not (selected / "pyvenv.cfg").is_file():
        raise NativeRefusal("native_dependency_environment_missing")
    markers = (
        root / ".hermes-update-zip-swap",
        root / ".git" / "hermes-update-pull",
        root / ".update-incomplete",
        root / ".lazy-refresh-incomplete",
        facts.parent / ".repair-incomplete",
        facts.parent / "publication.json",
        facts.parent / "source-completion-pending",
    )
    if any(path.exists() or path.is_symlink() for path in markers):
        raise NativeRefusal("native_update_or_recovery_pending")
    required = {
        "run_agent.py", "hermes_bootstrap.py", "hermes_state.py",
        "agent/turn_facade.py", "agent/turn_finalizer.py", "agent/session_persistence.py",
        "agent/interrupt_control.py", "hermes_cli/runtime_provider.py",
        "hermes_cli/_early_recovery.py", "pm/environments.py", "pm/install.py",
        "agent/turn_tool_round.py", "agent/tool_executor.py",
        "tools/approval.py", "tools/approval_context.py", "tools/clarify_tool.py",
        "gateway/session_context.py", "agent/redact.py",
        "hermes_cli/config_defaults.py", "hermes_cli/managed_scope.py",
        "gateway/hosted_room_execution_policy.py",
        "agent/process_bootstrap.py", "agent/codex_headers.py",
        "hermes_state_common.py", "hermes_state_schema.py",
        "hermes_state_repair.py", "hermes_state_dbfile.py", "hermes_state_wal.py",
        "hermes_state_lockguard.py", "hermes_state_holders.py", "hermes_state_guard.py",
        "hermes_state_messages.py", "hermes_state_sessions.py", "hermes_state_compression.py",
    }
    if settings.tool_mode == "native":
        required.update({"gateway/run.py", "gateway/run_config_loaders.py",
            "hermes_cli/tools_config.py", "toolsets.py", "agent/skill_utils.py",
            "hermes_cli/fallback_config.py", "hermes_cli/config_effective.py",
            "agent/turn_api_call.py", "agent/turn_response_check.py", "agent/turn_response_intake.py"})
    pins = dict(settings.source_sha256)
    if not required.issubset(pins):
        raise NativeRefusal("native_source_pins_incomplete")
    for relative, expected in pins.items():
        path = (root / relative).resolve(strict=True)
        if not path.is_relative_to(root) or not re.fullmatch(r"[0-9a-f]{64}", expected):
            raise NativeRefusal("native_source_pin_invalid")
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise NativeRefusal("native_source_changed")
    git_dir = root / ".git"
    head = (git_dir / "HEAD").read_text(encoding="utf-8").strip()
    if head.startswith("ref: "):
        reference = head[5:]
        ref_file = (git_dir / reference).resolve()
        if not ref_file.is_relative_to(git_dir.resolve()):
            raise NativeRefusal("native_revision_invalid")
        if ref_file.is_file():
            head = ref_file.read_text(encoding="utf-8").strip()
        else:
            packed = (git_dir / "packed-refs").read_text(encoding="utf-8").splitlines()
            head = next((line.split(" ", 1)[0] for line in packed if line.endswith(" " + reference)), "")
    if head != settings.revision:
        raise NativeRefusal("native_revision_changed")
    return {"status": "passed", "source_files": len(pins), "mutated_target": False}


def load_native_bindings(settings: NativeSettings) -> NativeBindings:
    """Use native bootstrap after validating the installed generation and history.

    The historical bounded probe has its own test-only restrictions. The native
    Worker uses the primary user profile; no additional read-only home mount.
    """
    native_preflight(settings)
    try:
        primary_history_preflight(settings.state_db, hermes_home=settings.hermes_home,
                                  code_root=settings.code_root)
    except NativeHistoryRefusal as exc:
        raise NativeRefusal(str(exc)) from exc
    already_loaded = sys.modules.get("run_agent")
    if already_loaded is not None and Path(getattr(already_loaded, "__file__", "")).resolve() != (
        settings.code_root / "run_agent.py"
    ).resolve():
        raise NativeRefusal("native_foreign_runtime_already_loaded")
    configured_home = os.environ.get("HERMES_HOME")
    if configured_home and Path(configured_home).resolve() != settings.hermes_home.resolve():
        raise NativeRefusal("native_home_mismatch")
    os.environ["HERMES_HOME"] = str(settings.hermes_home)
    if settings.tool_mode == "deny_all":
        os.environ["HERMES_DISABLE_LAZY_INSTALLS"] = "1"
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(settings.code_root))
    agent = importlib.import_module("run_agent")
    config = importlib.import_module("hermes_cli.config")
    provider = importlib.import_module("hermes_cli.runtime_provider")
    constants = importlib.import_module("hermes_constants")
    state = importlib.import_module("hermes_state")
    context = importlib.import_module("gateway.session_context")
    approvals = importlib.import_module("tools.approval")
    approval_context = importlib.import_module("tools.approval_context")
    hooks = importlib.import_module("agent.shell_hooks")
    memory = importlib.import_module("agent.memory_manager")
    helpers = importlib.import_module("agent.agent_runtime_helpers")
    redact = importlib.import_module("agent.redact")

    def checked_db_factory(*, db_path: Path, read_only: bool) -> Any:
        if db_path != settings.hermes_home / "state.db":
            raise NativeRefusal("native_history_must_use_primary")
        if not read_only:
            # A cached binding must not skip the live metadata gate on a later
            # request. Use the genuine native writer only after this fresh check.
            try:
                primary_history_preflight(db_path, hermes_home=settings.hermes_home,
                                          code_root=settings.code_root)
            except NativeHistoryRefusal as exc:
                raise NativeRefusal(str(exc)) from exc
        return state.SessionDB(db_path=db_path, read_only=read_only)

    full_native = settings.tool_mode == "native"
    from .primary_profile import resolve_primary_profile
    effective_config = importlib.import_module("hermes_cli.config_effective")
    def load_primary_config():
        return effective_config.load_user_config_effective(
            settings.hermes_home / "config.yaml", fail_closed=True)
    return NativeBindings(
        agent_factory=attachment_agent_class(agent.AIAgent) if full_native else bounded_agent_class(agent.AIAgent),
        db_factory=checked_db_factory,
        load_config=load_primary_config if full_native else config.load_config_readonly,
        resolve_provider=provider.resolve_runtime_provider,
        resolve_reasoning=constants.resolve_reasoning_config,
        resolve_system_prompt=config.resolve_ephemeral_system_prompt_from_config,
        register_shell_hooks=hooks.register_from_config,
        set_session_vars=context.set_session_vars,
        clear_session_vars=context.clear_session_vars,
        register_notify=approvals.register_gateway_notify,
        unregister_notify=approvals.unregister_gateway_notify,
        resolve_approval=approvals.resolve_gateway_approval,
        yolo_active=approvals._yolo_active,
        approval_mode=approval_context._get_approval_mode,
        sanitize_text=lambda value: redact.redact_sensitive_text(
            memory.sanitize_context(helpers.strip_think_blocks(None, value)),
            force=True, redact_url_credentials=True,
        ),
        enforces_zero_tools=not full_native,
        primary_profile=resolve_primary_profile if full_native else None,
    )


class _HiddenFilter:
    """Keep hidden-block state across callback chunks and nested tagged blocks.

    Sanitizing each flushed line independently can expose a continuation whose
    opening tag was in an earlier chunk. Incomplete possible hidden tags are
    retained until complete, and an unclosed hidden block remains hidden.
    """

    def __init__(self):
        self.pending = ""
        self.stack: list[str] = []

    def feed(self, text: str) -> str:
        value, self.pending = self.pending + text, ""
        output, index = [], 0
        while index < len(value):
            start = value.find("<", index)
            if start < 0:
                if not self.stack:
                    output.append(value[index:])
                break
            if not self.stack:
                output.append(value[index:start])
            end = value.find(">", start + 1)
            if end < 0:
                self.pending = value[start:]
                break
            token = value[start:end + 1]
            match = _HIDDEN_TAG.fullmatch(token)
            if match:
                closing, name = match.group(1), match.group(2).lower()
                if closing:
                    # A malformed or out-of-order close must not reopen output.
                    if self.stack and self.stack[-1] == name and re.fullmatch(r"</\s*" + name + r"\s*>", token, re.I):
                        self.stack.pop()
                elif not token.rstrip().endswith("/>"):
                    self.stack.append(name)
            elif not self.stack:
                output.append(token)
            index = end + 1
        return "".join(output)

    def finish(self) -> str:
        value, self.pending = self.pending, ""
        if self.stack or not value:
            return ""
        partial = value[1:].lstrip().removeprefix("/").lstrip().lower()
        word = re.match(r"[a-z_]*", partial).group(0)
        if not word or any(name.startswith(word) for name in _HIDDEN_NAMES):
            return ""
        return value


def _public_text(value: Any, secrets: tuple[str, ...] = ()) -> str:
    if not isinstance(value, str):
        return ""
    hidden = _HiddenFilter()
    text = hidden.feed(value) + hidden.finish()
    for secret in secrets:
        if secret and len(secret) >= 8:
            text = text.replace(secret, "[скрыто]")
    text = _TOKEN.sub("[скрыто]", text)
    text = _CREDENTIAL_LINE.sub("[скрытые учётные данные]", text)
    return text.encode("utf-8", errors="replace").decode("utf-8")


class _Stream:
    """Public native deltas only; retain a tail so credentials split at chunks cannot leak."""

    def __init__(self, sink: Sink, cancelled: Event, clean: Callable[[str], str], hold: int,
                 secrets: tuple[str, ...] = ()):
        self.sink, self.cancelled, self.clean = sink, cancelled, clean
        self.hold = max(512, hold)
        self.secrets = tuple(secret for secret in secrets if secret)
        self.pending = ""
        self.hidden = _HiddenFilter()

    def feed(self, text: str) -> None:
        if not isinstance(text, str) or self.cancelled.is_set():
            return
        self.pending += self.hidden.feed(text)
        if len(self.pending) <= self.hold:
            return
        # A newline is a deliberate safe boundary for key/value credentials.
        boundary = self.pending.rfind("\n", 0, len(self.pending) - self.hold)
        if boundary >= 0:
            cut = boundary + 1
            while True:
                previous = cut
                for secret in self.secrets:
                    start = self.pending.find(secret, max(0, cut - len(secret) + 1))
                    if start >= 0 and start < cut < start + len(secret):
                        cut = start
                if cut == previous:
                    break
            head, self.pending = self.pending[:cut], self.pending[cut:]
            public = self.clean(head)
            if public:
                self.sink.delta(public)

    def finish(self) -> None:
        public, self.pending = self.clean(self.pending + self.hidden.finish()), ""
        if public and not self.cancelled.is_set():
            self.sink.delta(public)


class NativeExecutor:
    """Single native turn per instance, with canonical history and no automatic retry."""

    def __init__(
        self, settings: NativeSettings,
        *, bindings_loader: Callable[[NativeSettings], NativeBindings] = load_native_bindings,
        model_routes: HermesModelRoutes | None = None,
    ):
        self.settings = settings
        self._loader = bindings_loader
        self._bindings: NativeBindings | None = None
        self._run_lock = Lock()
        self._title_lock = Lock()
        self._routes_lock = Lock()
        self._model_routes = model_routes
        self._secrets: tuple[str, ...] = ()

    def base_profile(self, cfg=None):
        # The same effective loader and per-model reasoning resolver used by _run.
        # Neither resolves credentials, contacts a provider nor starts a turn.
        native = self._native()
        if cfg is None:
            cfg = native.load_config()
        primary = cfg.get("model") or {}
        model = primary.get("default") or primary.get("model")
        reasoning = native.resolve_reasoning(cfg, model)
        effort = None if reasoning is None else (
            "none" if reasoning.get("enabled") is False else reasoning.get("effort"))
        return validate_base_profile({"provider": primary.get("provider"), "model": model, "effort": effort})

    def _routes(self):
        with self._routes_lock:
            if self._model_routes is None:
                self._model_routes = HermesModelRoutes.installed(self.settings)
            return self._model_routes

    def model_catalog(self):
        return self._routes().catalog()

    @staticmethod
    def _verify_selected(route, agent, shared_route, reasoning, chain=()):
        primary = (agent.provider, agent.model) == (route.provider, route.model)
        allowed_reserve = any((agent.provider, agent.model) == (entry["provider"], entry["model"])
                              for entry in chain)
        if (not (primary or allowed_reserve) or agent.reasoning_config != reasoning
                or list(getattr(agent, "_fallback_chain", None) or []) != list(chain)):
            raise NativeRefusal("model_route_changed")
        shared_route.verify_agent({"_hermes_ext_route": route}, agent)

    def _native(self) -> NativeBindings:
        if self._bindings is None:
            self._bindings = self._loader(self.settings)
        return self._bindings

    def _clean(self, text: Any) -> str:
        if not isinstance(text, str):
            return ""
        # Remove tagged hidden blocks before invoking native convenience
        # scrubbers, so a stateless native scrubber cannot discard only an
        # opening tag and expose a nested/multiline continuation.
        visible = _public_text(text, self._secrets)
        return _public_text(self._native().sanitize_text(visible), self._secrets)

    @staticmethod
    def _validate_job(job: Job) -> None:
        for value in (job.request_id, job.conversation_id, job.native_session_id, job.attempt_token):
            if not isinstance(value, str) or not _SAFE_ID.fullmatch(value):
                raise NativeRefusal("native_job_identifier_invalid")
        if not isinstance(job.text, str) or not job.text.strip():
            raise NativeRefusal("native_job_text_invalid")
        if type(job.actor.account_id) is not int or job.actor.account_id <= 0 or not isinstance(job.actor.actor_id, str) or not job.actor.actor_id:
            raise NativeRefusal("native_actor_invalid")
        if not isinstance(job.context, dict):
            raise NativeRefusal("native_context_invalid")
        generation = job.context.get("admission_generation")
        client_request_id = job.context.get("client_request_id")
        try:
            for value in (generation, client_request_id):
                if not isinstance(value, str) or str(uuid.UUID(value)) != value:
                    raise ValueError()
        except ValueError as exc:
            raise NativeRefusal("native_context_invalid") from exc
        expected = {
            "schema": 1, "source": "workspace_web", "execution_scope": "text_chat", "type": "text",
            "request_id": job.request_id, "conversation_id": job.conversation_id,
            "verified_actor_id": job.actor.actor_id, "verified_account_id": job.actor.account_id,
            "project_id": None, "materials": [], "operations": [], "confirmed_states": [],
            "admission_generation": generation,
            "client_request_id": client_request_id,
        }
        if job.context.get("schema") == 2:
            from ns_e5.mvp import active as mvp_active
            if mvp_active():
                raise NativeRefusal("native_context_invalid")
            from ns_e5.transport import frozen
            try:
                _, pid, rev = frozen(job.context)
            except ValueError as exc:
                raise NativeRefusal("native_context_invalid") from exc
            expected.update(schema=2, project_id=pid, binding_rev=rev)
        if "e5_received" in job.context:
            if type(job.context["e5_received"]) is not int or not 1 <= job.context["e5_received"] <= 253402300799:
                raise NativeRefusal("native_context_invalid")
            expected["e5_received"] = job.context["e5_received"]
        if job.context.get("spoken_reply") is True:
            expected["spoken_reply"] = True
        if "model_choice" in job.context or "model_id" in job.context:
            try:
                expected["model_choice"] = validate_choice(job.context.get("model_choice"))
                expected["model_id"] = validate_model_id(job.context.get("model_id"))
            except ValueError:
                raise NativeRefusal("native_context_invalid") from None
        if "base_profile" in job.context:
            try:
                if "model_choice" in expected:
                    raise ValueError()
                expected["base_profile"] = validate_base_profile(job.context["base_profile"])
            except (TypeError, ValueError):
                raise NativeRefusal("native_context_invalid") from None
        if "workspace_attachments" in job.context or "workspace_attachments_state" in job.context:
            items = job.context.get("workspace_attachments")
            state = job.context.get("workspace_attachments_state")
            if not isinstance(items, list) or len(items) > 100 or state not in {"ready", "truncated", "unavailable"}:
                raise NativeRefusal("native_context_invalid")
            required = {"occurrence_id", "filename", "mime_type", "size_bytes", "sha256", "source_status", "actor_id"}
            for item in items:
                if not isinstance(item, dict) or set(item) != required:
                    raise NativeRefusal("native_context_invalid")
                try:
                    if str(uuid.UUID(item["occurrence_id"])) != item["occurrence_id"]:
                        raise ValueError()
                except (ValueError, TypeError, AttributeError):
                    raise NativeRefusal("native_context_invalid") from None
                if (not isinstance(item["filename"], str) or len(item["filename"]) > 255
                    or not isinstance(item["mime_type"], str) or len(item["mime_type"]) > 255
                    or type(item["size_bytes"]) is not int or item["size_bytes"] < 0
                    or item["sha256"] is not None and (not isinstance(item["sha256"], str) or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]))
                    or not isinstance(item["source_status"], str) or not isinstance(item["actor_id"], (str, type(None)))):
                    raise NativeRefusal("native_context_invalid")
            expected["workspace_attachments"] = items
            expected["workspace_attachments_state"] = state
        if json.dumps(job.context, sort_keys=True, allow_nan=False) != json.dumps(expected, sort_keys=True):
            raise NativeRefusal("native_context_invalid")

    @staticmethod
    def _tip(db: Any, session_id: str) -> str:
        resolved = db.resolve_resume_session_id(session_id)
        return str(resolved or session_id)

    @staticmethod
    def _metadata(row: dict) -> dict:
        metadata = row.get("display_metadata")
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except ValueError:
                return {}
        value = metadata.get(_META) if isinstance(metadata, dict) else None
        return value if isinstance(value, dict) else {}

    @staticmethod
    def _history_scope(actor: Actor, conversation_id: str) -> None:
        if (not isinstance(actor, Actor) or type(actor.account_id) is not int or actor.account_id <= 0
                or not isinstance(actor.actor_id, str) or not actor.actor_id
                or not isinstance(conversation_id, str) or not _SAFE_ID.fullmatch(conversation_id)):
            raise NativeRefusal("native_history_scope_invalid")

    @classmethod
    def _check_owner(cls, db: Any, session_id: str, job: Job | None = None, *,
                     actor: Actor | None = None, conversation_id: str | None = None) -> None:
        if job is not None:
            actor, conversation_id = job.actor, job.conversation_id
        cls._history_scope(actor, conversation_id)
        row = db.get_session(session_id)
        if row is None:
            if job is not None and session_id == _PREFIX + job.conversation_id:
                return
            raise NativeRefusal("native_session_missing")
        if row.get("source") != "workspace_web" or row.get("hidden") or row.get("archived"):
            raise NativeRefusal("native_session_scope_invalid")
        if row.get("chat_id") != conversation_id or row.get("session_key") not in (None, _PREFIX + conversation_id):
            raise NativeRefusal("native_session_owner_mismatch")

    def _owned_tip(self, db: Any, native_id: str, *, actor: Actor, conversation_id: str,
                   allow_new: bool = False) -> tuple[str, tuple[str, ...]]:
        """Authorize the exact pinned native display lineage, not just its tip."""
        self._history_scope(actor, conversation_id)
        if db.get_session(native_id) is None:
            if allow_new and native_id == _PREFIX + conversation_id and self._tip(db, native_id) == native_id:
                return native_id, ()
            raise NativeRefusal("native_session_missing")
        self._check_owner(db, native_id, actor=actor, conversation_id=conversation_id)
        tip = self._tip(db, native_id)
        self._check_owner(db, tip, actor=actor, conversation_id=conversation_id)
        # This private native seam is pinned in hermes_state_messages.py. It is
        # also the list actually materialized by get_resume_conversations().
        lineage = db._resume_lineage_ids(tip)
        if (not isinstance(lineage, list) or not 1 <= len(lineage) <= 100
                or any(not isinstance(sid, str) or not _SAFE_ID.fullmatch(sid) for sid in lineage)
                or len(set(lineage)) != len(lineage) or lineage[-1] != tip or native_id not in lineage):
            raise NativeRefusal("native_history_lineage_invalid")
        if lineage[0] != _PREFIX + conversation_id or db.get_session(lineage[0]).get("parent_session_id"):
            raise NativeRefusal("native_session_scope_invalid")
        for sid in lineage:
            self._check_owner(db, sid, actor=actor, conversation_id=conversation_id)
        return tip, tuple(lineage)

    @staticmethod
    def _lineage_title(db, lineage):
        # The native compression publisher can leave the child untitled. Preserve the most
        # recent manual name across the exact verified lineage, without copying history.
        fallback = None
        for sid in reversed(lineage):
            value = db.get_session_title(sid)
            if value:
                if db.get_session_title_source(sid) in (None, "user"):
                    return value
                if fallback is None:
                    fallback = value
        return fallback

    def chat_names(self, actor, scopes, *, titles=True):
        """Use only the Gateway's registered conversation IDs, never a global session list."""
        db = self._native().db_factory(db_path=self.settings.state_db, read_only=True)
        try:
            result = {}
            for cid, native_id, bound, missing_ok in scopes:
                self._history_scope(actor, cid)
                # Compact, indexed lookup for ordinary root chats. Fall back to the full pinned
                # native resume rules when a descendant exists. Never load a prompt just to poll.
                title_column = "s.title" if titles else "NULL AS title"
                row = db._read_one(f"""SELECT s.source,s.chat_id,s.session_key,s.archived,s.hidden,
                                    s.parent_session_id,{title_column}, EXISTS(SELECT 1 FROM sessions child
                                    WHERE child.parent_session_id=s.id) AS has_child FROM sessions s WHERE s.id=?""",
                                   (native_id,))
                if row is None:
                    if missing_ok and native_id == _PREFIX + cid:
                        result[cid] = None
                    continue
                if not bound:
                    continue
                if (native_id == _PREFIX + cid and not row["has_child"] and not row["parent_session_id"]
                        and row["source"] == "workspace_web" and row["chat_id"] == cid
                        and row["session_key"] in (None,_PREFIX+cid) and not row["archived"] and not row["hidden"]):
                    value = row["title"] if titles else None
                else:
                    try:
                        _, lineage = self._owned_tip(db, native_id, actor=actor, conversation_id=cid)
                    except NativeRefusal:
                        continue
                    value = self._lineage_title(db, lineage) if titles else None
                # Empty string denotes a verified, existing untitled native row. None
                # is reserved for an admissible first turn without a native row.
                result[cid] = self._clean(value) if value else ""
            return result
        finally:
            db.close()

    def rename_chat(self, actor, cid, native_id, prior, title, register):
        self._history_scope(actor, cid)
        with self._title_lock:
            db = self._native().db_factory(db_path=self.settings.state_db, read_only=False)
            try:
                existing = db.get_session(native_id)
                # Refuse adoption of unregistered native sessions. A crash after registering
                # an empty root can safely resume the same deterministic binding.
                if not register(allow_new=existing is None and native_id == _PREFIX + cid):
                    raise GatewayError("not_found", 404)
                if existing is None:
                    if native_id != _PREFIX + cid:
                        raise GatewayError("not_found", 404)
                    db.create_session(native_id, "workspace_web", user_id=actor.actor_id,
                                      session_key=_PREFIX + cid, chat_id=cid, chat_type="dm")
                try:
                    tip, lineage = self._owned_tip(db, native_id, actor=actor, conversation_id=cid)
                except NativeRefusal:
                    raise GatewayError("not_found", 404) from None
                try:
                    valid_title = db.sanitize_title(title)
                except ValueError:
                    raise GatewayError("invalid_chat_title") from None
                if self._clean(title) != title or valid_title != title:
                    raise GatewayError("invalid_chat_title")
                current = db.get_session_title(tip)
                if current != title:
                    visible = self._lineage_title(db, lineage)
                    if (self._clean(visible) if visible else None) != (prior or None):
                        raise GatewayError("chat_version_conflict", 409)
                    try:
                        if not db.set_session_title(tip, title):
                            raise GatewayError("chat_version_conflict", 409)
                    except ValueError:
                        raise GatewayError("chat_title_conflict", 409) from None
                if self._tip(db, native_id) != tip:
                    raise GatewayError("chat_catalog_unavailable", 503)
                return {"saved": True}
            finally:
                db.close()

    def _owned_resume(self, db: Any, native_id: str, *, actor: Actor, conversation_id: str,
                      allow_new: bool = False) -> tuple[str, list[dict], list[dict]]:
        before = self._owned_tip(db, native_id, actor=actor, conversation_id=conversation_id,
                                 allow_new=allow_new)
        tip, lineage = before
        if not lineage:
            return tip, [], []
        model, display = db.get_resume_conversations(tip)
        if before != self._owned_tip(db, native_id, actor=actor, conversation_id=conversation_id):
            raise NativeRefusal("native_history_lineage_changed")
        return tip, model, display

    def _project(self, rows: list[dict], request_ids: tuple[str, ...], *,
                 actor: Actor, conversation_id: str) -> list[HistoryMessage]:
        self._history_scope(actor, conversation_id)
        allowed = set(request_ids)
        result: list[HistoryMessage] = []
        current: str | None = None
        seen: set[str] = set()
        for row in rows:
            role = row.get("role")
            if role == "user":
                meta = self._metadata(row)
                request_id = row.get("platform_message_id") or row.get("message_id")
                if request_id in allowed:
                    if (meta.get("request_id") != request_id
                            or meta.get("actor_id") != actor.actor_id
                            or type(meta.get("account_id")) is not int or meta["account_id"] != actor.account_id
                            or meta.get("conversation_id") != conversation_id):
                        raise NativeRefusal("native_message_owner_mismatch")
                current = (
                    request_id if request_id in allowed and meta.get("request_id") == request_id else None
                )
            if current is None or role not in {"user", "assistant"}:
                continue
            if row.get("display_kind") == "hidden" or row.get("_compressed_summary"):
                continue
            text = self._clean(row.get("content"))
            row_id = row.get("_row_id")
            if not text or not isinstance(row_id, int) or isinstance(row_id, bool):
                continue
            identity = "hermes-row:" + str(row_id)
            if identity in seen:
                continue
            seen.add(identity)
            result.append(HistoryMessage(identity, current, "hermes" if role == "assistant" else "user", text))
        return result

    def history(self, native_session_id: str, request_ids: tuple[str, ...]) -> list[HistoryMessage]:
        # The generic Gateway transport has its own receipt scope. A direct
        # native read additionally requires that scope to be passed explicitly.
        raise NativeRefusal("native_history_scope_required")

    def history_owned(self, actor: Actor, conversation_id: str, native_session_id: str,
                      request_ids: tuple[str, ...]) -> list[HistoryMessage]:
        self._history_scope(actor, conversation_id)
        if (not isinstance(native_session_id, str) or not _SAFE_ID.fullmatch(native_session_id)
                or not isinstance(request_ids, tuple)
                or any(not isinstance(x, str) or not _SAFE_ID.fullmatch(x) for x in request_ids)):
            raise NativeRefusal("native_history_identifier_invalid")
        if not request_ids:
            return []
        if not self.settings.state_db.exists():
            return []  # No native row yet; worker checks any durable final references separately.
        native = self._native()
        db = native.db_factory(db_path=self.settings.state_db, read_only=True)
        try:
            if db.get_session(native_session_id) is None:
                return []
            _tip, _model, display = self._owned_resume(
                db, native_session_id, actor=actor, conversation_id=conversation_id)
            from ns_e5.mvp import receipt_display
            bound = self._owned_tip(db, native_session_id, actor=actor, conversation_id=conversation_id)
            if bound[0] != _tip:
                raise NativeRefusal("native_history_lineage_changed")
            display = receipt_display(db, _tip, bound[1], display)
            if bound != self._owned_tip(db, native_session_id, actor=actor, conversation_id=conversation_id):
                raise NativeRefusal("native_history_lineage_changed")
            return self._project(display, request_ids, actor=actor, conversation_id=conversation_id)
        finally:
            db.close()

    def reconcile(self, job: Job) -> FinalOutcome | None:
        """No model call. Commentary alone never proves a completed native turn."""
        self._validate_job(job)
        if not self.settings.state_db.exists():
            return None
        native = self._native()
        db = native.db_factory(db_path=self.settings.state_db, read_only=True)
        try:
            if db.get_session(job.native_session_id) is None:
                return None
            tip, _model, display = self._owned_resume(
                db, job.native_session_id, actor=job.actor, conversation_id=job.conversation_id)
            linked = self._project(display, (job.request_id,), actor=job.actor,
                                   conversation_id=job.conversation_id)
            if not linked:
                return None
            return FinalOutcome("checking", tip, tuple(row.id for row in linked),
                                "native_terminal_proof_unavailable")
        finally:
            db.close()

    def run(self, job: Job, sink: Sink, cancelled: Event) -> FinalOutcome:
        self._validate_job(job)
        if not self.settings.execution_enabled:
            raise NativeRefusal("native_execution_not_authorized")
        if self.settings.tool_mode not in {"native", "deny_all"}:
            raise NativeRefusal("native_full_tool_policy_not_approved")
        if cancelled.is_set():
            return FinalOutcome("cancelled", job.native_session_id, external_effects_possible=False)
        if not self._run_lock.acquire(blocking=False):
            raise NativeRefusal("native_executor_busy")
        try:
            try:
                return self._run(job, sink, cancelled)
            except _NativeCleanupError as exc:
                return exc.outcome
        finally:
            self._run_lock.release()

    def _run(self, job: Job, sink: Sink, cancelled: Event) -> FinalOutcome:
        publication = None
        from ns_e5.mvp import active as mvp_active
        if getattr(self, "e5_factory", None) and not mvp_active():
            from ns_e5.turns import DeliveryGuard, Publication
            publication = Publication()
            sink = DeliveryGuard(sink, self, job, cancelled, publication)
        def fresh_project():
            from ns_e5.transport import restore_for_job
            factory = getattr(self, "e5_factory", None)
            if not callable(factory) or cancelled.is_set():
                raise NativeRefusal("native_context_invalid")
            try:
                return restore_for_job(publication.track(factory(job.actor,job.context["admission_generation"])), job)
            except Exception:
                raise NativeRefusal("native_context_invalid") from None
        if job.context["schema"] == 2:
            fresh_project()
        native = self._native()
        full_native = self.settings.tool_mode == "native"
        session_key = "workspace_web:" + job.conversation_id
        tokens = native.set_session_vars(
            platform="workspace_web", source="workspace_web", chat_id=job.conversation_id,
            chat_type="dm", user_id=job.actor.actor_id, session_key=session_key,
            session_id=job.native_session_id, message_id=job.request_id,
            async_delivery=False, cwd=str(self.settings.hermes_home.parent if full_native else self.settings.hermes_home),
        )
        db = agent = watcher = None
        stop = Event()
        entered = False
        failure = Event()
        route = None
        try:
            # Keep Hermes approval checks. The old bounded proof additionally
            # requires a factory which cannot dispatch tools.
            if (not full_native and native.enforces_zero_tools is not True
                    or native.yolo_active() or native.approval_mode() not in {"manual", "smart"}):
                raise NativeRefusal("native_approval_policy_unsafe")
            cfg = native.load_config()
            if "base_profile" in job.context and self.base_profile(cfg) != job.context["base_profile"]:
                return FinalOutcome("error", job.native_session_id, safe_error_code="model_route_changed",
                                    external_effects_possible=False)
            profile = {}
            if full_native:
                if native.primary_profile is None or native.enforces_zero_tools:
                    raise NativeRefusal("native_primary_profile_unavailable")
                if "model_choice" in job.context:
                    try:
                        route = self._routes().resolve(job.context["model_choice"], job.context["model_id"])
                    except Exception:
                        return FinalOutcome("error", job.native_session_id, safe_error_code="model_choice_unavailable",
                                            external_effects_possible=False)
                    try:
                        model, runtime, profile = native.primary_profile(cfg, route=route)
                    except NativeRefusal as exc:
                        reason = str(exc) if str(exc) in {"model_route_changed", "model_choice_unavailable"} else "native_start_failed"
                        return FinalOutcome("error", job.native_session_id, safe_error_code=reason,
                                            external_effects_possible=False)
                else:
                    model, runtime, profile = native.primary_profile(cfg)
            else:
                if "model_choice" in job.context:
                    return FinalOutcome("error", job.native_session_id, safe_error_code="model_choice_unavailable",
                                        external_effects_possible=False)
                model_cfg = cfg.get("model")
                if not isinstance(model_cfg, Mapping) or not isinstance(model_cfg.get("default"), str):
                    raise NativeRefusal("native_model_config_invalid")
                model = model_cfg["default"]
                runtime = native.resolve_provider(requested=model_cfg.get("provider"), target_model=model)
                if runtime.get("api_mode") != "codex_responses":
                    raise NativeRefusal("native_probe_runtime_not_verified")
            secrets = [runtime.get("api_key")]
            secrets.extend(value for key, value in os.environ.items()
                           if re.search(r"(?i)(api.?key|token|password|secret)", key))
            self._secrets = tuple(x for x in secrets if isinstance(x, str) and len(x) >= 8)
            db = native.db_factory(db_path=self.settings.state_db, read_only=False)
            tip, history, display = self._owned_resume(
                db, job.native_session_id, actor=job.actor, conversation_id=job.conversation_id,
                allow_new=True)
            if self._project(display, (job.request_id,), actor=job.actor,
                             conversation_id=job.conversation_id):
                return FinalOutcome("checking", tip, safe_error_code="native_request_already_present")
            stream = _Stream(sink, cancelled, self._clean,
                             max(map(len, self._secrets), default=0), self._secrets)

            def approval(data: dict) -> None:
                native_request = data.get("request_id") if isinstance(data, dict) else None
                if not isinstance(native_request, str) or not _SAFE_ID.fullmatch(native_request):
                    failure.set()
                    if agent is not None:
                        agent.hard_interrupt(tool_reason="workspace_invalid_approval")
                    return
                # Tool command/pattern internals do not become public approval copy.
                description = self._clean(data.get("description")) or "Hermes запрашивает разрешение на операцию."
                response = {"choice": "deny"}
                if not cancelled.is_set():
                    try:
                        response = sink.question("permission", description, ("once", "deny"))
                    except Exception:
                        response = {"choice": "deny"}
                choice = "once" if isinstance(response, dict) and response.get("choice") == "once" and not cancelled.is_set() else "deny"
                try:
                    count = native.resolve_approval(session_key, choice, resolve_all=False, request_id=native_request)
                except Exception:
                    count = 0
                if count != 1:
                    failure.set()
                    native.unregister_notify(session_key)
                    if agent is not None:
                        agent.hard_interrupt(tool_reason="workspace_approval_resolution_failed")

            def clarify(questions: list[dict]) -> dict:
                answers: dict[str, str | None] = {}
                if not isinstance(questions, list) or not 1 <= len(questions) <= 5:
                    return {"answers": {}, "outcome": "undelivered"}
                for question in questions:
                    if not isinstance(question, dict):
                        return {"answers": {}, "outcome": "undelivered"}
                    if cancelled.is_set():
                        return {"answers": answers, "outcome": "cancelled"}
                    qid, text = question.get("qid"), self._clean(question.get("question"))
                    if not isinstance(qid, str) or not text:
                        return {"answers": {}, "outcome": "undelivered"}
                    choices = question.get("choices_offered") or ()
                    choices = tuple(self._clean(item) for item in choices if isinstance(item, str))
                    try:
                        response = sink.question("clarification", text, choices)
                    except Exception:
                        return {"answers": answers, "outcome": "undelivered"}
                    answer = response.get("text") if isinstance(response, dict) else None
                    if not isinstance(answer, str) or cancelled.is_set():
                        return {"answers": answers, "outcome": "cancelled"}
                    answers[qid] = answer
                return {"answers": answers, "outcome": "submitted"}

            def interim(text: str, *, already_streamed: bool = False) -> None:
                if not already_streamed:
                    stream.feed(text + "\n")

            native.register_notify(session_key, approval)
            native.register_shell_hooks(cfg)
            agent_cfg = cfg.get("agent") or {}
            routing = cfg.get("provider_routing") or {}
            native_toolsets = []
            if full_native:
                platform_toolsets = cfg.get("platform_toolsets") or {}
                configured_toolsets = platform_toolsets.get("cli", ["hermes-cli"])
                if (not isinstance(configured_toolsets, list)
                        or any(not isinstance(item, str) or not item for item in configured_toolsets)):
                    raise NativeRefusal("native_toolset_config_invalid")
                native_toolsets = list(dict.fromkeys([*configured_toolsets, "hermes_ext-files"]))
            agent_options = dict(
                model=model, max_iterations=agent_cfg.get("max_turns", 500),
                provider=runtime.get("provider"), requested_provider=runtime.get("requested_provider"),
                base_url=runtime.get("base_url"), api_key=runtime.get("api_key"),
                api_mode=runtime.get("api_mode"), acp_command=runtime.get("command"),
                acp_args=runtime.get("args"), credential_pool=runtime.get("credential_pool"),
                request_overrides=runtime.get("request_overrides"), quiet_mode=True,
                verbose_logging=False, reasoning_config=native.resolve_reasoning(cfg, model),
                service_tier=agent_cfg.get("service_tier") or None,
                enabled_toolsets=native_toolsets, disabled_toolsets=agent_cfg.get("disabled_toolsets"),
                providers_allowed=routing.get("only"), providers_ignored=routing.get("ignore"),
                providers_order=routing.get("order"), provider_sort=routing.get("sort"),
                provider_require_parameters=routing.get("require_parameters", False),
                provider_data_collection=routing.get("data_collection"),
                platform="workspace_web", user_id=job.actor.actor_id,
                chat_id=job.conversation_id, chat_type="dm", gateway_session_key=session_key,
                session_db=db, session_id=tip, cwd=str(self.settings.hermes_home),
                ephemeral_system_prompt=native.resolve_system_prompt(cfg) or None,
                skip_memory=False, skip_context_files=False, skip_background_review=True,
                stream_delta_callback=stream.feed, interim_assistant_callback=interim,
                clarify_callback=clarify, reasoning_callback=None,
            )
            if full_native:
                agent_options.update(profile)
                # The principal and transport are Workspace's own, never Telegram IDs.
                agent_options["platform"] = "workspace_web"
                agent_options["cwd"] = str(self.settings.hermes_home.parent)
            if route is not None:
                from gateway import hermes_ext_model_route as shared_route
                from hermes_ext_runtime import enforce_agent_route
                try:
                    enforce_agent_route(route, agent_options)
                except Exception:
                    return FinalOutcome("error", job.native_session_id, safe_error_code="model_route_changed",
                                        external_effects_possible=False)
            if job.context.get("spoken_reply") is True:
                from .speech_language import SPOKEN_RUSSIAN
                existing_prompt = agent_options.get("ephemeral_system_prompt") or ""
                agent_options["ephemeral_system_prompt"] = (existing_prompt + "\n\n" + SPOKEN_RUSSIAN).strip()
            agent = native.agent_factory(**agent_options)
            # Closing the worker-owned handle must not end the logical conversation.
            agent._end_session_on_close = False
            if route is not None:
                try:
                    self._verify_selected(route, agent, shared_route, agent_options["reasoning_config"],
                                          agent_options.get("fallback_model") or ())
                except Exception:
                    return FinalOutcome("error", job.native_session_id, safe_error_code="model_route_changed",
                                        external_effects_possible=False)
            if not full_native:
                assert_zero_tool_agent(agent)

            def watch_cancel() -> None:
                while not stop.wait(0.05):
                    if cancelled.is_set():
                        try:
                            agent.hard_interrupt(tool_reason="workspace_user_cancel")
                        except Exception:
                            failure.set()
                        return

            watcher = Thread(target=watch_cancel, name="workspace-native-cancel", daemon=True)
            watcher.start()
            payload = {"workspace_context": job.context, "user_text": job.text}
            if job.context["schema"] == 2:
                payload["project_snapshot"] = fresh_project()
            envelope = json.dumps(payload, ensure_ascii=False)
            entered = True
            scope = (attachment_turn(agent, job.request_id, job.actor.actor_id, job.conversation_id)
                     if full_native else nullcontext())
            registry_scope = nullcontext()
            if full_native and getattr(self, "e5_factory", None) and not mvp_active():
                from ns_e5.turns import workspace_turn
                registry_scope = workspace_turn(self, job, cancelled, sink, publication=publication)
            with scope, registry_scope:
                result = agent.run_conversation(
                    user_message=envelope, conversation_history=history, task_id=job.request_id,
                    persist_user_message=job.text, persist_user_platform_id=job.request_id,
                    persist_user_display_metadata={_META: {
                        "request_id": job.request_id, "conversation_id": job.conversation_id,
                        "actor_id": job.actor.actor_id, "account_id": job.actor.account_id,
                        "attempt_token": job.attempt_token, "accepted_context": job.context,
                    }},
                    turn_author={"id": job.actor.actor_id, "is_bot": False},
                )
            stop.set()
            watcher.join(timeout=2)
            if route is not None:
                try:
                    self._verify_selected(route, agent, shared_route, agent_options["reasoning_config"],
                                          agent_options.get("fallback_model") or ())
                except Exception:
                    return FinalOutcome("error", agent.session_id, safe_error_code="model_route_changed",
                                        external_effects_possible=True)
            if watcher.is_alive() or failure.is_set():
                return FinalOutcome("checking", agent.session_id, safe_error_code="native_cancel_or_decision_unsettled")
            if not full_native and getattr(agent, "_workspace_tool_blocked", False):
                return FinalOutcome("error", agent.session_id, safe_error_code="native_probe_tool_call_denied")
            tip, _model, rows = self._owned_resume(
                db, job.native_session_id, actor=job.actor, conversation_id=job.conversation_id)
            if self._tip(db, str(result.get("session_id") or agent.session_id)) != tip:
                raise NativeRefusal("native_result_session_mismatch")
            linked = self._project(rows, (job.request_id,), actor=job.actor,
                                   conversation_id=job.conversation_id)
            references = tuple(message.id for message in linked)
            if publication is not None:
                sink.check()
            if result.get("interrupted"):
                return FinalOutcome("cancelled", tip, references)
            # Native Hermes owns the failover. Only report the observed provider,
            # never the raw provider notice, exception or credential material.
            started_on_reserve = runtime.get("_workspace_reserve") and runtime.get("provider") == "openrouter"
            switched_to_reserve = (
                getattr(agent, "provider", None) == "openrouter"
                and getattr(agent, "_fallback_activated", False)
                and runtime.get("provider") != "openrouter"
            )
            reserve = "openrouter" if started_on_reserve or switched_to_reserve else None
            if result.get("failed"):
                return FinalOutcome("error", tip, references, "native_turn_failed", reserve_provider=reserve)
            if result.get("completed") is True and any(row.author == "hermes" for row in linked):
                if full_native:
                    _record_completed_route(job.request_id, agent, result, reserve)
                stream.finish()
                if publication is not None:
                    sink.check()
                return FinalOutcome("result", tip, references, reserve_provider=reserve)
            return FinalOutcome("checking", tip, references, "native_terminal_proof_unavailable")
        except NativeRefusal:
            raise
        except Exception:
            return FinalOutcome("checking" if entered else "error", job.native_session_id,
                                safe_error_code="native_execution_outcome_unknown" if entered else "native_start_failed",
                                external_effects_possible=entered)
        finally:
            if publication is not None:
                sink.close()
            stop.set()
            if watcher is not None:
                watcher.join(timeout=2)
            cleanup_failed = False
            for operation in (
                lambda: native.unregister_notify(session_key),
                lambda: agent.close() if agent is not None else None,
                lambda: db.close() if db is not None else None,
                lambda: native.clear_session_vars(tokens),
            ):
                try:
                    operation()
                except Exception:
                    cleanup_failed = True
            if cleanup_failed:
                raise _NativeCleanupError(FinalOutcome(
                    "checking" if entered else "error", job.native_session_id,
                    safe_error_code="native_cleanup_failed", external_effects_possible=entered,
                ))
