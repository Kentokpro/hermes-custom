"""Preserve an explicit OpenRouter route through Hermes request construction.

``prepare_openrouter_reasoning(route, catalogue_rows)`` seeds Hermes' native
reasoning metadata from the same fresh public catalogue used by the router.
Call it synchronously before an agent's first request; an asynchronous warm-up
cannot protect that first call. This uses the installed native cache API and
does not replace Hermes functions or change global routing configuration.

``guard_openrouter_kwargs(route, api_kwargs)`` checks the FINAL SDK kwargs on
every request, after transport/provider overrides. It never repairs or mutates
the request: changed/missing effort or model fallback must fail visibly. Thus
Hermes' generic recovery cannot silently omit a rejected selected effort.

Both functions return metadata only, never messages, headers, keys or payloads.
The adapter still has to disable Hermes' model fallback chain and verify the
actual provider; this wire check supplements those controls.
"""
from __future__ import annotations

from collections.abc import Mapping
import importlib


class ReasoningRouteError(RuntimeError):
    """The requested route cannot be represented by the outgoing request."""


def _route_field(route, name):
    return route[name] if isinstance(route, Mapping) else getattr(route, name)


def _matches_native_caps(route, caps):
    if not isinstance(caps, dict):
        return False
    effort = _route_field(route, "effort")
    if effort is None:
        return caps.get("supports_reasoning") is False
    allowed = caps.get("supported_efforts")
    return (caps.get("supports_reasoning") is True and isinstance(allowed, list)
            and effort in allowed
            and not (effort == "none" and caps.get("mandatory") is True))


def prepare_openrouter_reasoning(route, catalogue_rows, *, native_module=None):
    """Synchronously seed native cache from validated full-catalogue rows.

    ``catalogue_rows`` must come from the adapter's current successful
    capabilities fetch, not from prompt text or an old persisted route. The
    helper performs no network requests; missing/incompatible metadata is an
    error. ``native_module`` is an injection point for contract tests only.
    """
    if _route_field(route, "provider") != "openrouter":
        return None
    model = _route_field(route, "model")
    try:
        rows = list(catalogue_rows)
        matches = [row for row in rows if isinstance(row, dict) and row.get("id") == model]
        if len(matches) != 1:
            raise ReasoningRouteError("Selected model is missing or ambiguous in the current catalogue")
        native = native_module or importlib.import_module("hermes_cli.models_reasoning_caps")
        # Validate before the cache write. In particular, the native parser
        # cannot emit controls for reasoning_effort-only rows. Do not invent
        # a 'reasoning' parameter to work around that incompatibility.
        parsed_target = native.parse_openrouter_reasoning_capabilities(matches[0])
        if not _matches_native_caps(route, parsed_target):
            raise ReasoningRouteError("Native reasoning metadata does not support the selected effort")
        parsed_catalogue = native._seed_reasoning_caps(native._OPENROUTER_CATALOG_URL, rows)
        if (not isinstance(parsed_catalogue, dict)
                or not _matches_native_caps(route, parsed_catalogue.get(model))):
            raise ReasoningRouteError("Native reasoning metadata could not be seeded")
        slots = native._OPENROUTER_CAPS
        slots.set("cache", parsed_catalogue)
        slots.set("failed_at", None)
        slots.set("disk_checked", True)
        observed = native.openrouter_model_reasoning_capabilities(model, allow_fetch=False)
        if not _matches_native_caps(route, observed):
            raise ReasoningRouteError("Native reasoning cache did not retain the selected effort")
    except ReasoningRouteError:
        raise
    except Exception:
        # Native/import/network exception text can contain endpoint credentials.
        raise ReasoningRouteError("Native reasoning metadata preparation failed") from None
    return {"provider": "openrouter", "model": model,
            "effort": _route_field(route, "effort"), "metadata_prepared": True}


def guard_openrouter_kwargs(route, api_kwargs):
    """Validate exact model/effort in final SDK kwargs; return safe metadata.

    Recognises OpenRouter ``reasoning`` and the compatible ``reasoning_effort``
    carrier at the top level or in ``extra_body``. Duplicate carriers are only
    accepted when all agree. ``None`` means no adjustable parameter, while the
    string ``none`` means an explicitly disabled supported reasoning mode.
    """
    if _route_field(route, "provider") != "openrouter":
        return None
    model = _route_field(route, "model")
    expected = _route_field(route, "effort")
    if not isinstance(api_kwargs, dict) or api_kwargs.get("model") != model:
        raise ReasoningRouteError("Outgoing model differs from the selected OpenRouter model")
    extra = api_kwargs.get("extra_body")
    if extra is not None and not isinstance(extra, dict):
        raise ReasoningRouteError("Outgoing OpenRouter extra_body is not a mapping")
    containers = [("request", api_kwargs), ("extra_body", extra or {})]
    controls = []
    for location, container in containers:
        if "model" in container and container["model"] != model:
            raise ReasoningRouteError("An outgoing override changes the selected model")
        if "models" in container and container["models"] not in (None, []):
            raise ReasoningRouteError("Outgoing model fallback is forbidden for a selected OpenRouter model")
        if container.get("route") == "fallback":
            raise ReasoningRouteError("Outgoing fallback routing is forbidden for a selected OpenRouter model")
        if "thinking" in container or "enable_thinking" in container:
            raise ReasoningRouteError("An alternate reasoning control conflicts with the selected route")
        for field in ("reasoning", "reasoning_effort"):
            if field in container:
                controls.append((location + "." + field, field, container[field]))
    if expected is None:
        if controls:
            raise ReasoningRouteError("Outgoing request adds reasoning controls to a model without an adjustable parameter")
        return {"provider": "openrouter", "model": model, "effort": None,
                "wire_effort": None, "wire_verified": True}
    if not controls:
        raise ReasoningRouteError("Selected reasoning effort is absent from the outgoing request")
    explicit_effort_seen = False
    for _location, field, value in controls:
        if field == "reasoning_effort":
            if value != expected:
                raise ReasoningRouteError("Outgoing reasoning effort differs from the selected effort")
            explicit_effort_seen = True
            continue
        if not isinstance(value, dict):
            raise ReasoningRouteError("Outgoing reasoning control is not a mapping")
        if "enabled" in value and type(value["enabled"]) is not bool:
            raise ReasoningRouteError("Outgoing reasoning enabled control is invalid")
        if "max_tokens" in value:
            raise ReasoningRouteError("Outgoing reasoning budget overrides an effort selection")
        if expected == "none":
            if value.get("enabled") is True or ("effort" in value and value["effort"] != "none"):
                raise ReasoningRouteError("Outgoing request enables reasoning despite the selected disabled mode")
            matches_effort = value.get("enabled") is False or value.get("effort") == "none"
        else:
            if value.get("enabled") is False or ("effort" in value and value["effort"] != expected):
                raise ReasoningRouteError("Outgoing reasoning effort differs from the selected effort")
            matches_effort = value.get("effort") == expected
        # A partial extra_body.reasoning may replace a full top-level object
        # in SDK merge paths. Every present carrier must encode the same
        # selection explicitly; do not rely on an undocumented merge order.
        if not matches_effort:
            raise ReasoningRouteError("An outgoing reasoning override omits the selected effort")
        explicit_effort_seen = True
    if not explicit_effort_seen:
        raise ReasoningRouteError("Selected reasoning effort is absent from the outgoing request")
    return {"provider": "openrouter", "model": model, "effort": expected,
            "wire_effort": expected, "wire_verified": True}
