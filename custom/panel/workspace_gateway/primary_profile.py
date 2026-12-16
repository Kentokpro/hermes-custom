"""Resolve the primary Hermes configuration, without borrowing Telegram identity.

Only the toolset configuration key is shared with the existing primary service.
No Telegram adapter, Bot API, channel ID, or session override is impersonated.
"""
from __future__ import annotations

from collections.abc import Mapping


def matching_subscription_reserve(config, route, chain):
    """Keep the configured reserve only for the same base model and effort."""
    primary = config.get("model") or {}
    if (route.provider != "openai-codex" or not isinstance(primary, Mapping)
            or primary.get("provider") != route.provider
            or route.effort != (config.get("agent") or {}).get("reasoning_effort")):
        return []
    primary_id = primary.get("default") or primary.get("model")
    if not isinstance(primary_id, str) or primary_id.removeprefix("openai/") != route.model.removeprefix("openai/"):
        return []
    reserve_model = "openai/" + route.model.removeprefix("openai/")
    return [entry for entry in chain if entry.get("provider") == "openrouter"
            and entry.get("model") == reserve_model]


def resolve_primary_profile(cfg, *, route=None):
    from gateway.run import _checkpoint_agent_kwargs, _current_max_iterations
    from gateway.run import _resolve_gateway_model, _resolve_runtime_agent_kwargs
    from gateway.run_config_loaders import GatewayConfigLoadersMixin
    from hermes_cli.fallback_config import get_fallback_chain
    from hermes_cli.tools_config import _get_platform_tools
    from agent.skill_utils import parse_config_string_list
    from hermes_constants import resolve_reasoning_config
    from .native_adapter import NativeRefusal

    if not isinstance(cfg, Mapping):
        raise NativeRefusal("native_model_config_invalid")
    chain = get_fallback_chain(dict(cfg))
    if route is None:
        runtime = dict(_resolve_runtime_agent_kwargs())
        model = runtime.pop("model", None) or _resolve_gateway_model(dict(cfg))
    else:
        from gateway import hermes_ext_model_route as shared
        chain = matching_subscription_reserve(cfg, route, chain)
        # Hermes re-resolves reasoning on each in-turn fallback. Per-model
        # overrides can differ from the global effort even for the same slug.
        selected_reasoning = shared.reasoning_for_route(route, None)
        chain = [entry for entry in chain
                 if resolve_reasoning_config(dict(cfg), entry["model"]) == selected_reasoning]
        if chain:
            from hermes_cli.runtime_provider import resolve_runtime_with_fallback
            from gateway.run import _runtime_agent_kwargs
            # Native credential resolution and error classification. A different
            # model from the global reserve must never answer an explicit choice.
            scoped = {**cfg, "fallback_providers": chain, "fallback_model": []}
            try:
                resolved, entry = resolve_runtime_with_fallback(scoped, requested=route.provider, target_model=route.model)
            except Exception as exc:
                raise NativeRefusal("model_choice_unavailable") from exc
            runtime = {**_runtime_agent_kwargs(resolved), "capabilities": resolved.get("capabilities")}
            model = route.model if entry is None else entry["model"]
            expected_provider = route.provider if entry is None else entry["provider"]
            if runtime.get("provider") != expected_provider or (entry is not None and entry not in chain):
                raise NativeRefusal("model_route_changed")
            runtime["_workspace_reserve"] = entry is not None
        else:
            from gateway.run import _resolve_runtime_agent_kwargs_for_provider
            try:
                runtime = dict(_resolve_runtime_agent_kwargs_for_provider(route.provider, target_model=route.model))
            except Exception as exc:
                raise NativeRefusal("model_choice_unavailable") from exc
            model = runtime.pop("model", None) or route.model
            if runtime.get("provider") != route.provider or model != route.model:
                raise NativeRefusal("model_route_changed")
    if runtime.pop("_fallback_notice", None):
        runtime["_workspace_reserve"] = True
    if not isinstance(model, str) or not model:
        raise NativeRefusal("native_model_config_invalid")
    agent_cfg = cfg.get("agent") or {}
    gateway_platforms = (cfg.get("gateway") or {}).get("platforms") or {}
    platform_cfg = (gateway_platforms.get("telegram") or {}) if isinstance(gateway_platforms, dict) else {}
    enabled = sorted(_get_platform_tools(dict(cfg), "telegram"))
    disabled = parse_config_string_list(agent_cfg.get("disabled_toolsets")) or None
    options = dict(
        max_iterations=_current_max_iterations(),
        enabled_toolsets=enabled, disabled_toolsets=disabled,
        reasoning_config=resolve_reasoning_config(dict(cfg), model),
        service_tier=GatewayConfigLoadersMixin._load_service_tier(),
        prefill_messages=GatewayConfigLoadersMixin._load_prefill_messages() or None,
        ephemeral_system_prompt=GatewayConfigLoadersMixin._load_ephemeral_system_prompt() or None,
        fallback_model=chain if route is not None else chain or None,
        skip_context_files=bool(platform_cfg.get("skip_context_files")),
        load_soul_identity=True, skip_memory=False, skip_background_review=False,
        capabilities=runtime.get("capabilities"), max_tokens=runtime.get("max_tokens"),
        **_checkpoint_agent_kwargs(dict(cfg)),
    )
    if route is not None:
        options["reasoning_config"] = selected_reasoning
        options["ephemeral_system_prompt"] = shared.model_prompt(options["ephemeral_system_prompt"], route)
        if chain:
            # The M1 block describes the persistent conversation selection.
            # Hermes can bind a different provider before or during this turn.
            options["ephemeral_system_prompt"] = "\n\n".join(filter(None, (
                options["ephemeral_system_prompt"],
                f"Профиль беседы настроен на {route.provider}. При создании исполнителя Hermes выбрал "
                f"{runtime['provider']} и модель {model}. Если провайдер сменился в ходе обращения, "
                "фактический маршрут ответа подтверждает исполнитель Hermes.",
            )))
    return model, runtime, options
