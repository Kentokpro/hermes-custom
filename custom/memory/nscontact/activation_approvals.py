"""Explicit owner authorization to activate exactly scoped legacy generations.

This file is configuration authority, not a semantic review. A grant includes
future blocks only inside the already frozen initial source scope. It neither
starts compression nor changes contact permissions, and expires by use rather
than by an invented time limit. Activation retains every existing technical gate.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Callable
import uuid


ACTIVATION_APPROVALS_PATH = Path(__file__).resolve().parent.parent / 'activation-approvals.json'
_DOCUMENT_KEYS = {'version', 'purpose', 'owner_decision', 'semantic_review_claim',
                  'recorded_at', 'approvals'}
_ENTRY_KEYS = {'authorization_id', 'scope', 'expected_active_generation_id'}
_SCOPE_KEYS = {'owner_tg_user_id', 'peer_tg_user_id', 'generation_id', 'reason',
               'through_message_id', 'initial_target_hash', 'initial_target_count'}
_MAX_BYTES = 16384


class ActivationApprovalError(ValueError):
    pass


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


def _uuid(value):
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except (ValueError, AttributeError):
        return False


def _scope(value):
    if not isinstance(value, dict) or set(value) != _SCOPE_KEYS:
        raise ActivationApprovalError('activation_approval_scope_invalid')
    if (any(type(value[k]) is not int or value[k] <= 0 for k in
            ('owner_tg_user_id', 'peer_tg_user_id', 'through_message_id'))
            or type(value['initial_target_count']) is not int or value['initial_target_count'] < 0
            or not _uuid(value['generation_id']) or value['reason'] != 'legacy_rebuild'
            or not isinstance(value['initial_target_hash'], str)
            or re.fullmatch('[0-9a-f]{64}', value['initial_target_hash']) is None):
        raise ActivationApprovalError('activation_approval_scope_invalid')
    return dict(value)


def empty_activation_approvals():
    return dict(version=1, purpose='activate_completed_legacy_generations',
        owner_decision='activate_when_technical_checks_pass', semantic_review_claim=False,
        recorded_at=None, approvals=[])


def validate_activation_approvals(value):
    if (not isinstance(value, dict) or set(value) != _DOCUMENT_KEYS
            or type(value['version']) is not int or value['version'] != 1
            or value['purpose'] != 'activate_completed_legacy_generations'
            or value['owner_decision'] != 'activate_when_technical_checks_pass'
            or value['semantic_review_claim'] is not False
            or not isinstance(value['approvals'], list) or len(value['approvals']) > 32):
        raise ActivationApprovalError('activation_approvals_invalid')
    recorded_at = value['recorded_at']
    if recorded_at is None and not value['approvals']:
        pass
    elif not isinstance(recorded_at, str) or len(recorded_at) > 40:
        raise ActivationApprovalError('activation_approval_timestamp_invalid')
    else:
        try:
            if datetime.fromisoformat(recorded_at).tzinfo is None:
                raise ValueError('naive')
        except ValueError:
            raise ActivationApprovalError('activation_approval_timestamp_invalid') from None
    seen_ids, seen_scopes = set(), set()
    for entry in value['approvals']:
        if (not isinstance(entry, dict) or set(entry) != _ENTRY_KEYS
                or not _uuid(entry['authorization_id'])
                or (entry['expected_active_generation_id'] is not None
                    and not _uuid(entry['expected_active_generation_id']))):
            raise ActivationApprovalError('activation_approval_entry_invalid')
        scope = _scope(entry['scope'])
        identity = (scope['owner_tg_user_id'], scope['peer_tg_user_id'], scope['generation_id'])
        if entry['authorization_id'] in seen_ids or identity in seen_scopes:
            raise ActivationApprovalError('activation_approval_duplicate')
        if entry['expected_active_generation_id'] == scope['generation_id']:
            raise ActivationApprovalError('activation_approval_already_active_scope')
        seen_ids.add(entry['authorization_id']); seen_scopes.add(identity)
    return json.loads(_canonical(value))


def activation_approvals_hash(value):
    return hashlib.sha256(_canonical(validate_activation_approvals(value)).encode()).hexdigest()


def load_activation_approvals(path=None, *, require_root_owned=True):
    path = ACTIVATION_APPROVALS_PATH if path is None else Path(path)
    try:
        before = path.lstat()
    except FileNotFoundError:
        return empty_activation_approvals()
    if (not stat.S_ISREG(before.st_mode) or before.st_mode & 0o022
            or (require_root_owned and before.st_uid != 0) or before.st_size > _MAX_BYTES):
        raise ActivationApprovalError('unsafe_activation_approvals')
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'r', encoding='utf-8') as stream:
        opened = os.fstat(stream.fileno())
        try:
            raw = stream.read(_MAX_BYTES + 1)
        except UnicodeError:
            raise ActivationApprovalError('invalid_activation_approvals_json') from None
        after = os.fstat(stream.fileno())
    identity = lambda item: (item.st_dev, item.st_ino, item.st_size, item.st_mtime_ns)
    if identity(before) != identity(opened) or identity(opened) != identity(after) or len(raw) > _MAX_BYTES:
        raise ActivationApprovalError('activation_approvals_changed_during_read')
    try:
        value = json.loads(raw)
    except ValueError:
        raise ActivationApprovalError('invalid_activation_approvals_json') from None
    return validate_activation_approvals(value)


def activation_scope(generation):
    snapshot = generation.get('source_snapshot') or {}
    target = snapshot.get('initial_target_ids')
    value = dict(owner_tg_user_id=generation.get('owner_tg_user_id'),
        peer_tg_user_id=generation.get('peer_tg_user_id'), generation_id=str(generation.get('id')),
        reason=generation.get('reason'), through_message_id=snapshot.get('through_message_id'),
        initial_target_hash=snapshot.get('initial_target_hash'),
        initial_target_count=len(target) if isinstance(target, list) else snapshot.get('initial_target_count'))
    return _scope(value)


def activation_scope_hash(scope):
    return hashlib.sha256(_canonical(_scope(scope)).encode()).hexdigest()


@dataclass(frozen=True)
class ActivationApproval:
    entry: dict
    document_sha256: str
    loader: Callable

    def verify(self, generation, executor):
        """Re-read authority, bind immutable scope and lock-observed active pointer."""
        value = validate_activation_approvals(self.loader())
        if (activation_approvals_hash(value) != self.document_sha256
                or self.entry not in value['approvals']):
            raise ActivationApprovalError('activation_approval_revoked_or_changed')
        if activation_scope(generation) != self.entry['scope']:
            raise ActivationApprovalError('activation_approval_scope_mismatch')
        active = executor.get('active_generation_id') if executor else None
        active = str(active) if active is not None else None
        if active != self.entry['expected_active_generation_id']:
            raise ActivationApprovalError('activation_approval_active_generation_changed')
        if generation.get('state') not in ('building', 'ready'):
            raise ActivationApprovalError('activation_approval_generation_not_pending')
        return dict(authorization_id=self.entry['authorization_id'],
            document_sha256=self.document_sha256, scope_sha256=activation_scope_hash(self.entry['scope']),
            scope=dict(self.entry['scope']), expected_active_generation_id=self.entry['expected_active_generation_id'],
            recorded_at=value['recorded_at'], owner_decision=value['owner_decision'],
            semantic_review_claim=False)


def find_activation_approval(generation, *, loader=load_activation_approvals):
    value = validate_activation_approvals(loader())
    identity = (generation.get('owner_tg_user_id'), generation.get('peer_tg_user_id'), str(generation.get('id')))
    for entry in value['approvals']:
        scope = entry['scope']
        if identity == (scope['owner_tg_user_id'], scope['peer_tg_user_id'], scope['generation_id']):
            if activation_scope(generation) != scope:
                raise ActivationApprovalError('activation_approval_scope_mismatch')
            return ActivationApproval(entry, activation_approvals_hash(value), loader)
    return None


def activation_approval_status(generation, *, loader=load_activation_approvals):
    """Read-only scheduling evidence; eligible still requires live full proofs."""
    activation = (generation.get('validation_report') or {}).get('activation') or {}
    saved = recorded_activation_approval(generation)
    if saved is not None:
        return dict(status='used', authorization_id=saved.get('authorization_id'),
            document_sha256=saved.get('document_sha256'), scope_sha256=saved.get('scope_sha256'),
            semantic_review_claim=False)
    try:
        approval = find_activation_approval(generation, loader=loader)
    except ActivationApprovalError as exc:
        return dict(status='blocked', reason=str(exc), semantic_review_claim=False)
    if approval is None:
        return dict(status='absent', semantic_review_claim=False)
    report = generation.get('validation_report') or {}
    eligible = (generation.get('state') == 'ready' and report.get('passed') is True
                and report.get('coverage_complete') is True)
    return dict(status='eligible_for_technical_activation' if eligible else 'pending_completion',
        authorization_id=approval.entry['authorization_id'], document_sha256=approval.document_sha256,
        scope_sha256=activation_scope_hash(approval.entry['scope']), semantic_review_claim=False,
        full_readiness_checked_now=False)


def recorded_activation_approval(generation):
    activation = (generation.get('validation_report') or {}).get('activation') or {}
    saved = activation.get('owner_activation_authorization') or {}
    if (activation.get('owner_activation_approved') is not True or not isinstance(saved, dict)
            or saved.get('semantic_review_claim') is not False
            or not _uuid(saved.get('authorization_id'))
            or not isinstance(saved.get('document_sha256'), str)
            or re.fullmatch('[0-9a-f]{64}', saved['document_sha256']) is None):
        return None
    try:
        scope = _scope(saved.get('scope'))
    except ActivationApprovalError:
        return None
    if (scope['generation_id'] != str(generation.get('id'))
            or saved.get('scope_sha256') != activation_scope_hash(scope)):
        return None
    return saved
