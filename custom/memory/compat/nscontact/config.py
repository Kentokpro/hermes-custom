"""Root-owned deployment policy. Missing configuration keeps the legacy route."""
from __future__ import annotations

import json
import os
import stat
from pathlib import Path

CONFIG_PATH = Path("/etc/hermes_ext-contact-handler.json")
MODEL = "gpt-6-luna-900k"
REASONING = "high"
PROVIDER = "openai-codex"
DEFAULTS = {
    "version": 1,
    "enabled": False,
    "compression_enabled": True,
    "replies_enabled": True,
    "model": MODEL,
    "reasoning": REASONING,
    "provider": PROVIDER,
    "fresh_chars": 200_000,
    "batch_chars": 150_000,
    "timezone": "Asia/Bangkok",
    "target_total_chars": 1_000_000,
    "secondary_trigger": 0.9,
    "lease_seconds": 300,
    "model_timeout_seconds": 3600,
    "output_reserve_tokens": 128000,
    "token_safety_margin": 8192,
    "retry_limit": 3,
    "external_gate_path": None,
    "poll_seconds": 30,
}


class ConfigurationError(ValueError):
    pass


def validate_config(value: dict) -> dict:
    if not isinstance(value, dict) or set(value) - set(DEFAULTS):
        raise ConfigurationError("unrecognized_contact_configuration")
    result = dict(DEFAULTS, **value)
    fixed = ("version", "model", "reasoning", "provider", "fresh_chars", "batch_chars",
             "timezone", "target_total_chars", "secondary_trigger")
    for key in fixed:
        if type(result[key]) is not type(DEFAULTS[key]) or result[key] != DEFAULTS[key]:
            raise ConfigurationError("agreed_profile_changed:" + key)
    for key in ("enabled", "compression_enabled", "replies_enabled"):
        if type(result[key]) is not bool:
            raise ConfigurationError("invalid_boolean:" + key)
    for key in ("lease_seconds", "model_timeout_seconds", "retry_limit", "poll_seconds", "output_reserve_tokens", "token_safety_margin"):
        if type(result[key]) is not int or result[key] <= 0:
            raise ConfigurationError("invalid_positive_integer:" + key)
    if result["lease_seconds"] > 3600 or result["retry_limit"] > 5:
        raise ConfigurationError("unbounded_execution_policy")
    gate = result["external_gate_path"]
    if gate is not None and (not isinstance(gate, str) or not Path(gate).is_absolute()):
        raise ConfigurationError("external_gate_requires_absolute_path")
    return result


def load_config(path: str | Path = CONFIG_PATH, *, require_root_owned: bool = True) -> dict:
    path = Path(path)
    try:
        st = path.lstat()
    except FileNotFoundError:
        return dict(DEFAULTS)
    if not stat.S_ISREG(st.st_mode) or st.st_mode & 0o022:
        raise ConfigurationError("unsafe_contact_configuration_permissions")
    if require_root_owned and st.st_uid != 0:
        raise ConfigurationError("contact_configuration_not_root_owned")
    if st.st_size > 16384:
        raise ConfigurationError("oversized_contact_configuration")
    with path.open(encoding="utf-8") as f:
        opened = os.fstat(f.fileno())
        if (opened.st_dev, opened.st_ino, opened.st_mtime_ns) != (st.st_dev, st.st_ino, st.st_mtime_ns):
            raise ConfigurationError("configuration_changed_during_read")
        return validate_config(json.load(f))

