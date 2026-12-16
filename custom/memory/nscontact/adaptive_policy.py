"""Owner-approved bounded compression recovery, separate from model profiles.

One family owns at most eight execution slots. The seven waits follow the
outcome of the preceding slot; restarting never begins a fresh retry cycle.
This policy never applies to replies or authorizes a model request by itself.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import stat


_APPROVED = '{"delays_seconds":[120,300,480,660,840,3600,14400],"kinds":["primary","secondary"],"max_attempts":8,"terminal_notification":"General","unknown_outcome_retry":true,"version":1,"winner":"first_valid_complete_receipt"}'
DEFAULT_RECOVERY_POLICY = json.loads(_APPROVED)
RECOVERY_CONFIG_PATH = Path(__file__).resolve().parent.parent / 'compression-recovery-policy.json'


class RecoveryPolicyError(ValueError):
    pass


def default_recovery_policy():
    return json.loads(_APPROVED)


def validate_recovery_policy(value):
    expected = default_recovery_policy()
    if type(value) is not dict or set(value) != set(expected):
        raise RecoveryPolicyError('unrecognized_recovery_policy')
    for key, target in expected.items():
        found = value[key]
        if type(found) is not type(target) or found != target:
            raise RecoveryPolicyError('agreed_recovery_policy_changed:' + key)
        if isinstance(target, list) and any(type(a) is not type(b) for a, b in zip(found, target)):
            raise RecoveryPolicyError('agreed_recovery_policy_type_changed:' + key)
    return json.loads(json.dumps(value))


def recovery_policy_hash(value):
    policy = validate_recovery_policy(value)
    return hashlib.sha256(json.dumps(policy, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=False).encode()).hexdigest()


def load_recovery_policy(path=None, *, require_root_owned=True):
    path = RECOVERY_CONFIG_PATH if path is None else Path(path)
    try:
        before = path.lstat()
    except FileNotFoundError:
        raise RecoveryPolicyError('recovery_configuration_missing') from None
    if (not stat.S_ISREG(before.st_mode) or before.st_mode & 0o022
            or (require_root_owned and before.st_uid != 0) or before.st_size > 4096):
        raise RecoveryPolicyError('unsafe_recovery_configuration')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'r', encoding='utf-8') as stream:
        opened = os.fstat(stream.fileno())
        raw = stream.read(4097)
        after = os.fstat(stream.fileno())
    key = lambda state: (state.st_dev, state.st_ino, state.st_size, state.st_mtime_ns)
    if key(before) != key(opened) or key(opened) != key(after) or len(raw) > 4096:
        raise RecoveryPolicyError('recovery_configuration_changed_during_read')
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError):
        raise RecoveryPolicyError('invalid_recovery_configuration_json') from None
    return validate_recovery_policy(value)


def recovery_retry_delay(completed_slots, metadata=None, *, now=None):
    """Return a delay, not an authorization; the store persists the due time.

    Retry-After is already normalized by the adapter. Malformed/unrepresentable
    values do not change the approved schedule. A valid longer provider delay
    is not shortened, and no arbitrary product cooldown cap is imposed.
    """
    if type(completed_slots) is not int or not 1 <= completed_slots < 8:
        raise RecoveryPolicyError('recovery_slot_has_no_successor')
    base = default_recovery_policy()['delays_seconds'][completed_slots - 1]
    value = metadata.get('retry_after_seconds') if isinstance(metadata, dict) else None
    if type(value) not in (int, float):
        return float(base)
    try:
        if not math.isfinite(value) or value < 0:
            return float(base)
        instant = datetime.now(timezone.utc) if now is None else now
        if not isinstance(instant, datetime) or instant.tzinfo is None:
            raise RecoveryPolicyError('recovery_delay_requires_aware_time')
        maximum = (datetime.max.replace(tzinfo=timezone.utc) - instant.astimezone(timezone.utc)).total_seconds()
        return float(max(base, value)) if value <= maximum else float(base)
    except (OverflowError, TypeError):
        return float(base)
