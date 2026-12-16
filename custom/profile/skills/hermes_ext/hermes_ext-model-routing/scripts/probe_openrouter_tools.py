#!/usr/bin/env python3
"""Probe OpenRouter models for Hermes agent compatibility (tools + reasoning efforts).

Usage:
    python3 scripts/probe_openrouter_tools.py cognitivecomputations/dolphin-mistral-24b-venice-edition openai/gpt-6-astra

Prints, per model: catalog metadata (tools parameter, reasoning efforts) and the
result of a LIVE chat-completions request carrying a function tool. Catalog
metadata alone is not proof: OpenRouter can expose a model's endpoint with
supports_tool_choice while still refusing to route tool-bearing requests.
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

CATALOG_URL = "https://openrouter.ai/api/v1/models"
CHAT_URL = "https://openrouter.ai/api/v1/chat/completions"
ENV_PATH = Path(os.environ.get("HERMES_HOME", Path.home() / ".hermes")) / ".env"

TOOL = {
    "type": "function",
    "function": {
        "name": "get_weather",
        "description": "Get weather for a city",
        "parameters": {
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
        },
    },
}


def api_key() -> str:
    key = os.environ.get("OPENROUTER_API_KEY")
    if key:
        return key.strip()
    for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
        if line.startswith("OPENROUTER_API_KEY="):
            return line.split("=", 1)[1].strip()
    raise SystemExit("OPENROUTER_API_KEY not found in env or .env")


def get_json(url: str, key: str) -> dict:
    request = urllib.request.Request(
        url, headers={"Accept": "application/json", "Authorization": f"Bearer {key}"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def probe_live(model: str, key: str, effort: str | None) -> str:
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": "weather in Paris?"}],
        "tools": [TOOL],
        "tool_choice": "auto",
        "max_tokens": 150,
    }
    if effort:
        payload["reasoning_effort"] = effort
    request = urllib.request.Request(
        CHAT_URL,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"},
    )
    try:
        with urllib.request.urlopen(request, timeout=90) as response:
            data = json.load(response)
    except urllib.error.HTTPError as exc:
        return f"TOOLS FAIL http={exc.code} {exc.read()[:300].decode('utf-8', 'replace')}"
    message = data.get("choices", [{}])[0].get("message", {})
    calls = message.get("tool_calls")
    if calls:
        return f"TOOLS OK model={data.get('model')} call={calls[0]['function']['name']}"
    return f"NO TOOL CALL model={data.get('model')} content={(message.get('content') or '')[:120]!r}"


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 2
    key = api_key()
    catalog = {row["id"]: row for row in get_json(CATALOG_URL, key).get("data", [])}
    for model in argv[1:]:
        print(f"== {model}")
        row = catalog.get(model)
        if row is None:
            print("  not in catalog")
            continue
        params = row.get("supported_parameters") or []
        efforts = (row.get("reasoning") or {}).get("supported_efforts")
        print(f"  catalog tools={'tools' in params} efforts={efforts}")
        print(f"  live: {probe_live(model, key, efforts[0] if efforts else None)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))