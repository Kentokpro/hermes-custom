"""Native Hermes binding for the persistent HermesExt route manager.

Configuration contains routes only. Credentials stay in Hermes' provider resolver.
This module is shared by the Telegram gateway adapter and the R2 runner.
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from urllib.request import Request, urlopen

CONFIG_PATH = Path('/opt/hermes_ext/model-routing/profiles.json')
INSTRUCTION_PATH = Path('/opt/hermes_ext/model-routing/model-instruction.md')
CATALOG_URL = 'https://openrouter.ai/api/v1/models'
MAX_CATALOG_BYTES = 32 * 1024 * 1024
_execution_capabilities = None


class CapabilityUnavailable(RuntimeError):
    """No verified set of model capabilities is currently available."""


class Capabilities:
    def __init__(self, *, opener=urlopen, clock=time.monotonic, ttl=300):
        self.opener, self.clock, self.ttl = opener, clock, ttl
        self.models = {}
        self.loaded_at = None

    def _refresh(self):
        request = Request(CATALOG_URL, headers={'Accept': 'application/json',
                                               'User-Agent': 'HermesExt-model-routing/1'})
        try:
            with self.opener(request, timeout=15) as response:
                raw = response.read(MAX_CATALOG_BYTES + 1)
            if len(raw) > MAX_CATALOG_BYTES:
                raise ValueError('catalog response too large')
            body = json.loads(raw)
            rows = body.get('data')
            if not isinstance(rows, list):
                raise ValueError('catalog data is not a list')
            models = {row['id']: row for row in rows
                      if isinstance(row, dict) and isinstance(row.get('id'), str)}
            if not models:
                raise ValueError('catalog contains no model IDs')
        except Exception as exc:
            # Provider bodies/exception strings are not safe user-facing error messages.
            raise CapabilityUnavailable('Не удалось проверить актуальный каталог OpenRouter.') from exc
        self.models = models
        self.loaded_at = self.clock()

    def __call__(self, provider, model):
        from hermes_ext_model_routing import ModelCapabilities
        if provider == 'openai-codex':
            if model != 'gpt-6.1-sol':
                raise CapabilityUnavailable('Базовый профиль Codex имеет другую модель.')
            from agent.reasoning_effort import codex_supported_efforts
            return ModelCapabilities(provider, model, tuple(codex_supported_efforts(model)), True)
        if provider != 'openrouter':
            raise CapabilityUnavailable('Провайдер отсутствует в настройках HermesExt.')
        if self.loaded_at is None or self.clock() - self.loaded_at >= self.ttl:
            self._refresh()
        row = self.models.get(model)
        if row is None:
            raise CapabilityUnavailable('Точного ID модели нет в текущем каталоге OpenRouter.')
        parameters = row.get('supported_parameters')
        if not isinstance(parameters, list):
            raise CapabilityUnavailable('Каталог не подтвердил параметры этой модели.')
        reasoning = row.get('reasoning') or {}
        efforts = reasoning.get('supported_efforts')
        if efforts is None:
            if 'reasoning_effort' in parameters or 'reasoning' in parameters:
                raise CapabilityUnavailable('Каталог не перечисляет допустимые усилия этой модели; выбор требует проверки.')
            return ModelCapabilities(provider, model, None, 'tools' in parameters)
        allowed = {'none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'}
        if not isinstance(efforts, list) or not efforts or any(x not in allowed for x in efforts):
            raise CapabilityUnavailable('Каталог вернул неизвестное описание усилий модели.')
        return ModelCapabilities(provider, model, tuple(efforts), 'tools' in parameters)


def build_router(*, home=None, config_path=CONFIG_PATH, capabilities=None):
    from hermes_ext_model_routing import Router
    if home is None:
        from hermes_constants import get_hermes_home
        home = get_hermes_home()
    config = json.loads(Path(config_path).read_text(encoding='utf-8'))
    state_dir = Path(home) / 'hermes_ext-model-routing'
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    if state_dir.is_symlink():
        raise RuntimeError('routing state must not be a symlink')
    return Router(config, state_dir / 'state.sqlite3', capabilities or Capabilities())


def public_route(route):
    return {'provider': route.provider, 'model': route.model,
            'reasoning_effort': route.effort, 'persistent': True}


def route_instruction(route, *, path=INSTRUCTION_PATH):
    """Trusted static policy plus this turn's server-selected route, never chat history."""
    policy = Path(path).read_text(encoding='utf-8').strip()
    if not policy:
        raise RuntimeError('HermesExt model routing instruction is empty')
    return policy + '\n\nТекущий маршрут выбран сервером для этой беседы: ' + json.dumps(public_route(route), ensure_ascii=False)


def enforce_agent_route(route, kwargs):
    """Refuse silent provider substitution before a native agent can execute."""
    if route.provider == 'openrouter':
        if kwargs.get('provider') != route.provider or kwargs.get('model') != route.model:
            raise RuntimeError('Explicit OpenRouter route was substituted by native fallback')
        kwargs['fallback_model'] = []
    # Empty dict is deliberate: a model without a reasoning parameter must not
    # inherit agent.reasoning_effort=medium from another model's configuration.
    from hermes_constants import parse_reasoning_effort
    kwargs['reasoning_config'] = (parse_reasoning_effort(route.effort)
                                  if route.effort is not None else {})


def observe_agent_route(route, agent):
    observed = {'provider': getattr(agent, 'provider', None),
                'model': getattr(agent, 'model', None),
                'reasoning': getattr(agent, 'reasoning_config', None)}
    if route.provider == 'openrouter':
        if observed['provider'] != route.provider or observed['model'] != route.model:
            raise RuntimeError('Explicit OpenRouter route changed during native execution')
        if getattr(agent, '_fallback_chain', None):
            raise RuntimeError('Explicit OpenRouter route retained a fallback chain')
        if getattr(agent, '_hermes_ext_route', None) != route:
            # Prepare a newly bound agent once. A post-response check must not
            # lose a valid answer because the public catalogue went offline
            # during a long turn. The final wire guard still checks EVERY call.
            global _execution_capabilities
            if _execution_capabilities is None:
                _execution_capabilities = Capabilities()
            capability = _execution_capabilities(route.provider, route.model)
            if not capability.tools or (route.effort is not None and route.effort not in (capability.efforts or ())):
                raise CapabilityUnavailable('Выбранный профиль больше не подтверждён каталогом OpenRouter.')
            from hermes_ext_reasoning import prepare_openrouter_reasoning
            prepare_openrouter_reasoning(route, list(_execution_capabilities.models.values()))
        agent._hermes_ext_route = route
        observed['wire'] = getattr(agent, '_hermes_ext_wire_metadata', None)
    else:
        # A cached agent may have belonged to the explicit OpenRouter route on
        # the preceding turn. Do not guard its legitimate base fallback route.
        agent._hermes_ext_route = None
    return observed
