"""Workspace preferences refer to configured Hermes profiles and verified effort levels."""
from __future__ import annotations

import hashlib
import json
import re
import threading
import time
from pathlib import Path

_PROFILE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./:+-]{0,191}\Z")
_EFFORTS = frozenset(("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"))
MAX_CATALOG_PROFILES = 512

def validate_base_profile(value):
    """Only public routing fields can cross the Worker socket."""
    if (not isinstance(value, dict) or set(value) != {"provider", "model", "effort"}
            or value["provider"] not in ("openai-codex", "openrouter")
            or not _effort(value["effort"])):
        raise ValueError("invalid_base_profile")
    return {"provider": value["provider"], "model": validate_model_id(value["model"]), "effort": value["effort"]}


def _effort(value):
    return value is None or isinstance(value, str) and value in _EFFORTS


def validate_choice(value):
    if (not isinstance(value, dict) or set(value) != {"profile", "effort"}
            or not isinstance(value["profile"], str) or not _PROFILE.fullmatch(value["profile"])
            or not _effort(value["effort"])):
        raise ValueError("invalid_model_choice")
    return {"profile": value["profile"], "effort": value["effort"]}


def validate_model_id(value):
    if not isinstance(value, str) or not _MODEL.fullmatch(value):
        raise ValueError("invalid_model_id")
    return value


def validate_catalog(value):
    if not isinstance(value, list) or len(value) > MAX_CATALOG_PROFILES:
        raise ValueError("invalid_model_catalog")
    profiles = set()
    for item in value:
        fields = {"profile", "label", "model", "efforts", "default_effort"}
        if (not isinstance(item, dict) or set(item) not in (fields, fields | {"provider"})
                or "provider" in item and item["provider"] not in ("openai-codex", "openrouter")):
            raise ValueError("invalid_model_catalog")
        validate_choice({"profile": item["profile"], "effort": item["default_effort"]})
        validate_model_id(item["model"])
        label, efforts = item["label"], item["efforts"]
        if (item["profile"] in profiles or not isinstance(label, str) or not 1 <= len(label) <= 192
                or not label.isprintable() or not isinstance(efforts, list) or not 1 <= len(efforts) <= len(_EFFORTS)
                or not all(_effort(e) for e in efforts) or len(set(efforts)) != len(efforts)
                or None in efforts and efforts != [None] or item["default_effort"] not in efforts):
            raise ValueError("invalid_model_catalog")
        profiles.add(item["profile"])
    return value


def validate_available(value, catalog):
    choice = validate_choice(value)
    if any(item["profile"] == choice["profile"] and choice["effort"] in item["efforts"]
           for item in validate_catalog(catalog)):
        return choice
    raise ValueError("model_choice_unavailable")


class HermesModelRoutes:
    """Read the same configured models and capabilities used by the primary router."""

    def __init__(self, *, profiles_path, capabilities, subscription_catalog=None, clock=time.monotonic):
        self.profiles_path = Path(profiles_path)
        self.capabilities = capabilities
        self.subscription_catalog = subscription_catalog
        self.clock = clock
        self._lock = threading.Lock()
        self._retry_after = 0.0

    @classmethod
    def installed(cls, settings):
        from .native_adapter import native_preflight
        import sys
        native_preflight(settings)
        if str(settings.code_root) not in sys.path:
            sys.path.insert(0, str(settings.code_root))
        if str(settings.dependency_site_packages) not in sys.path:
            sys.path.append(str(settings.dependency_site_packages))
        # This installed gateway binding selects the root-owned project routing
        # package; importing it does not initialize its state DB or providers.
        from gateway import hermes_ext_model_route  # noqa: F401
        import hermes_ext_runtime
        from .subscription_catalog import SubscriptionCatalog
        from urllib.request import urlopen
        def fetch_catalog(request, *, timeout):
            # The enclosing private RPC has a 15-second socket timeout. Return
            # the offline Codex choices if the public directory is slow.
            return urlopen(request, timeout=min(timeout, 5))
        return cls(profiles_path=hermes_ext_runtime.CONFIG_PATH,
                   capabilities=hermes_ext_runtime.Capabilities(opener=fetch_catalog),
                   subscription_catalog=SubscriptionCatalog())

    def _profiles(self):
        with self.profiles_path.open(encoding="utf-8") as handle:
            config = json.load(handle)
        profiles = config.get("profiles")
        if config.get("schema_version") != 1 or not isinstance(profiles, dict) or len(profiles) > 64:
            raise ValueError("invalid_model_catalog")
        return profiles

    def _option(self, name, profile):
        from hermes_ext_runtime import CapabilityUnavailable
        provider, model = profile["provider"], profile["model"]
        if provider not in {"openai-codex", "openrouter"}:
            return None
        if provider == "openrouter" and self.clock() < self._retry_after:
            return None
        before = self.capabilities.loaded_at
        try:
            caps = self.capabilities(provider, model)
        except CapabilityUnavailable:
            # A failed refresh should cost one request per UI interval, never
            # one request per profile. A missing single model does not hide the others.
            if provider == "openrouter" and self.capabilities.loaded_at == before and (
                    before is None or self.clock() - before >= self.capabilities.ttl):
                self._retry_after = self.clock() + 60
            return None
        if not caps.tools or caps.model != model or caps.provider != provider:
            return None
        efforts = list(caps.efforts) if caps.efforts is not None else [None]
        if provider == "openrouter":
            # The primary final-wire guard also requires the native parser to
            # accept the controls. A reasoning_effort-only route can't be sent.
            from hermes_cli.models_reasoning_caps import parse_openrouter_reasoning_capabilities
            parsed = parse_openrouter_reasoning_capabilities(self.capabilities.models.get(model))
            if not parsed:
                return None
            if parsed.get("supports_reasoning"):
                available = parsed.get("supported_efforts") or ()
                efforts = [e for e in efforts if e in available and not (e == "none" and parsed.get("mandatory"))]
            elif efforts != [None]:
                return None
        if not efforts:
            return None
        default = profile.get("effort")
        label = "OpenRouter · " + model if provider == "openrouter" and len(model) <= 179 else model
        return {"profile": name, "label": label, "model": model, "provider": provider, "efforts": efforts,
                "default_effort": default if default in efforts else efforts[0]}

    def _subscription_options(self, profiles):
        configured = {profile["model"]: (name, profile.get("effort")) for name, profile in profiles.items()
                      if profile.get("provider") == "openai-codex"}
        items = []
        for model, (levels, recommended) in self.subscription_catalog().items():
            if not _MODEL.fullmatch(model):
                continue
            if model in configured:
                name, default = configured[model]
            else:
                name = "codex-" + hashlib.sha256(model.encode()).hexdigest()[:32]
                if name in profiles:
                    continue
                default = recommended
            efforts = [e for e in levels if _effort(e)]
            if efforts:
                label = "OpenAI · " + model if len(model) <= 183 else model
                items.append({"profile": name, "label": label, "model": model, "provider": "openai-codex", "efforts": efforts,
                              "default_effort": default if default in efforts else efforts[0]})
        return items

    def catalog(self):
        with self._lock:
            profiles = self._profiles()
            items = self._subscription_options(profiles) if self.subscription_catalog else []
            items.extend(self._option(name, profile) for name, profile in profiles.items()
                         if not self.subscription_catalog or profile["provider"] != "openai-codex")
            return validate_catalog([item for item in items if item is not None])

    def resolve(self, choice, model_id):
        from hermes_ext_model_routing import Route
        choice = validate_choice(choice)
        validate_model_id(model_id)
        with self._lock:
            profiles = self._profiles()
            profile = profiles.get(choice["profile"])
            if self.subscription_catalog and (profile is None or profile.get("provider") == "openai-codex"):
                options = [row for row in self._subscription_options(profiles) if row["model"] == model_id]
                validate_available(choice, options)
                return Route("openai-codex", model_id, choice["effort"], explicit=True)
            if not isinstance(profile, dict) or profile.get("model") != model_id:
                raise ValueError("model_choice_unavailable")
            option = self._option(choice["profile"], profile)
            validate_available(choice, [option] if option else [])
            return Route(profile["provider"], model_id, choice["effort"], explicit=True)
