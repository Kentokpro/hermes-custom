"""Visible Codex models for the subscription attached to the current Hermes route."""
from __future__ import annotations

import time
from urllib.parse import urlsplit


def selectable_models(entries, ranked_slugs, native_efforts):
    """Expose only levels that the account advertises and Hermes can send unchanged."""
    rows = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        slug = entry.get("slug")
        if (isinstance(slug, str) and str(entry.get("visibility")).strip().lower() not in {"hide", "hidden"}
                and not entry.get("allow_only_chatgpt_workspace_executor")
                and not entry.get("allow_only_codex_cloud_agent_orchestrator")):
            rows.setdefault(slug.strip(), entry)
    options = {}
    for model in ranked_slugs(entries):
        row = rows.get(model)
        if row is None:
            continue
        supported = native_efforts(model)
        levels = row.get("supported_reasoning_levels")
        if not isinstance(levels, list):
            continue
        if not levels and row.get("default_reasoning_level") is None:
            options[model] = ([None], None)
            continue
        efforts = []
        for level in levels:
            effort = level.get("effort") if isinstance(level, dict) else None
            if isinstance(effort, str) and effort in supported and effort not in efforts:
                efforts.append(effort)
        if not efforts:
            continue
        default = row.get("default_reasoning_level")
        options[model] = (efforts, default if default in efforts else efforts[0])
    return options


class SubscriptionCatalog:
    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self._identity = None
        self._expires = 0
        self._options = {}

    def __call__(self):
        from agent.codex_headers import codex_account_headers
        from agent.model_metadata import (_codex_catalog_probe_allowed, _codex_oauth_token_fingerprint,
                                          fetch_codex_catalog_entries)
        from agent.reasoning_effort import codex_supported_efforts
        from hermes_cli.auth import resolve_codex_runtime_credentials
        from hermes_cli.codex_models import _ranked_slugs
        import httpx

        # The access token and destination come from the same native credential.
        # This picker represents the OpenAI subscription, not a compatible proxy.
        try:
            cred = resolve_codex_runtime_credentials(read_only=True)
            base, token = cred["base_url"], cred["api_key"]
            origin = urlsplit(base)
            if (cred.get("provider") != "openai-codex" or cred.get("auth_mode") != "chatgpt"
                    or origin.scheme != "https" or origin.netloc.lower() != "chatgpt.com"
                    or origin.query or origin.fragment or not _codex_catalog_probe_allowed(token, base)):
                return {}
        except Exception:
            return {}
        identity = _codex_oauth_token_fingerprint(token, base)
        now = self.clock()
        if identity == self._identity and now < self._expires:
            return self._options
        deadline = now + 4

        def get(url):
            remaining = deadline - self.clock()
            if remaining <= 0:
                raise TimeoutError
            return httpx.get(url, headers=headers, timeout=remaining, follow_redirects=False)

        try:
            headers = {"Authorization": "Bearer " + token, **codex_account_headers(token)}
            entries, status = fetch_codex_catalog_entries(get, base_url=base)
            options = selectable_models(entries, _ranked_slugs, codex_supported_efforts) if status == 200 else {}
        except Exception:
            # Never forward exception text or raw provider metadata to the Gateway.
            options = {}
        self._identity = identity
        self._options = options
        self._expires = self.clock() + (300 if options else 15)
        return options
