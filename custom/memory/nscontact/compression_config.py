"""Compression-only root policy; the existing reply configuration is unchanged."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat

from .config import ConfigurationError
from .core import ContextError
from .model import ModelProfile

COMPRESSION_CONFIG_PATH = Path(__file__).resolve().parent.parent / 'compression-policy.json'
DEFAULTS = {
    'version': 2,
    'provider': 'openai-codex',
    'profiles': {
        'primary': {'model': 'gpt-6-luna-900k', 'reasoning': 'high'},
        'secondary': {'model': 'gpt-6.1-terra-900k', 'reasoning': 'low'},
    },
    'batch_chars': 90_000,
    'secondary_reduction_min_pct': 25,
    'secondary_reduction_max_pct': 50,
    'secondary_tolerance_pct_points': 3,
}


def validate_compression_config(value):
    if not isinstance(value, dict) or set(value) != set(DEFAULTS):
        raise ConfigurationError('unrecognized_compression_configuration')
    result = dict(value)
    for name, expected in DEFAULTS.items():
        if type(result[name]) is not type(expected) or result[name] != expected:
            raise ConfigurationError('agreed_compression_policy_changed:' + name)
    # Deep-copy the mode map: callers must not mutate shared defaults or another
    # job's policy snapshot by keeping a reference to a nested configuration.
    result['profiles']={mode:dict(profile) for mode,profile in value['profiles'].items()}
    for mode in ('primary','secondary'):
        model_profile(result,mode).validate()
    return result


def load_compression_config(path=COMPRESSION_CONFIG_PATH, *, require_root_owned=True):
    path = Path(path)
    try:
        before = path.lstat()
    except FileNotFoundError:
        raise ConfigurationError('compression_configuration_missing') from None
    if (not stat.S_ISREG(before.st_mode) or before.st_mode & 0o022
            or (require_root_owned and before.st_uid != 0) or before.st_size > 4096):
        raise ConfigurationError('unsafe_compression_configuration')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'r', encoding='utf-8') as f:
        opened = os.fstat(f.fileno())
        value = f.read(4097)
        after = os.fstat(f.fileno())
    key = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns)
    if key(before) != key(opened) or key(opened) != key(after) or len(value) > 4096:
        raise ConfigurationError('compression_configuration_changed_during_read')
    return validate_compression_config(json.loads(value))


def model_profile(policy, mode):
    if mode not in ('primary','secondary'):
        raise ConfigurationError('compression_mode_required')
    selected=policy['profiles'][mode]
    return ModelProfile(selected['model'], selected['reasoning'])


def profile_snapshot(policy, mode):
    profile=model_profile(policy,mode)
    return {'mode':mode,'provider':policy['provider'],'model':profile.model,
            'wire_model':profile.wire_model,'reasoning_effort':profile.reasoning}


def policy_hash(policy):
    value = validate_compression_config(policy)
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def secondary_bounds(input_chars):
    if type(input_chars) is not int or input_chars <= 0:
        raise ContextError('secondary_input_size_invalid')
    # Exact integer arithmetic avoids off-by-one acceptance at either boundary.
    return {
        'input_chars': input_chars,
        'target_output_min_chars': (input_chars * 50 + 99) // 100,
        'target_output_max_chars': input_chars * 75 // 100,
        'aim_output_chars': round(input_chars * 5 / 8),
        'allowed_output_min_chars': (input_chars * 47 + 99) // 100,
        'allowed_output_max_chars': input_chars * 78 // 100,
        'target_reduction_pct': [25, 50],
        'tolerance_pct_points': 3,
    }


def secondary_instructions(base, input_chars):
    bounds = secondary_bounds(input_chars)
    values={'{{SOURCE_CHARS}}':input_chars,
            '{{MIN_CHARS}}':bounds['target_output_min_chars'],
            '{{MAX_CHARS}}':bounds['target_output_max_chars'],
            '{{TARGET_CHARS}}':bounds['aim_output_chars']}
    if set(re.findall(r'\{\{[A-Z_]+\}\}',base)) != set(values):
        raise ConfigurationError('secondary_size_template_invalid')
    for token,value in values.items():
        base=base.replace(token,str(value))
    return base


def validate_secondary_size(input_text, result_text):
    if not isinstance(input_text, str) or not isinstance(result_text, str):
        raise ContextError('secondary_text_invalid')
    bounds = secondary_bounds(len(input_text))
    actual = len(result_text)
    if actual >= len(input_text):
        raise ContextError('secondary_result_did_not_reduce')
    if actual < bounds['allowed_output_min_chars']:
        raise ContextError('secondary_result_outside_reduction_range')
    return dict(bounds, output_chars=actual, retained_ratio=actual / len(input_text),
                reduction_percent=100 * (len(input_text) - actual) / len(input_text),
                acceptance_policy='secondary-target-soft-v1',
                target_met=bounds['target_output_min_chars'] <= actual <= bounds['target_output_max_chars'],
                below_target_reduction=actual > bounds['target_output_max_chars'],
                weak_reduction_accepted=actual > bounds['allowed_output_max_chars'])
