"""Root-controlled, fixed local deployment configuration, separate from auth settings."""
from __future__ import annotations

import grp
import pwd
from pathlib import Path

from .admission import trusted_json
from .errors import GatewayError
from .native_adapter import NativeSettings
from .schema import fields, principal

BASE = Path('/etc/hermes_ext-workspace-gateway')
GATEWAY_STATE = Path('/var/lib/hermes_ext/workspace-gateway/state')
WORKER_STATE = Path('/var/lib/hermes_ext/workspace-worker')
HERMES_HOME = Path('/opt/hermes-profile')


def actors(value):
    if not isinstance(value, list) or not value:
        raise GatewayError('invalid_server_identity_map', 503)
    result = tuple(principal(row) for row in value)
    if len({a.account_id for a in result}) != len(result) or len({a.actor_id for a in result}) != len(result):
        raise GatewayError('invalid_server_identity_map', 503)
    return result


def gateway_config(path):
    data = trusted_json(Path(path))
    fields(data, {'schema', 'actors', 'frontend_user', 'frontend_cgroup', 'state_directory', 'worker_socket', 'worker_group', 'policy_path'})
    fixed = {'schema': 1, 'frontend_user': 'nsauth',
             'frontend_cgroup': '/system.slice/hermes_ext-desk.service',
             'state_directory': str(GATEWAY_STATE),
             'worker_socket': '/run/hermes_ext-workspace-worker.sock',
             'worker_group': 'nsworkspace', 'policy_path': str(BASE / 'admission.json')}
    if any(type(data[key]) is not type(expected) or data[key] != expected for key, expected in fixed.items()):
        raise GatewayError('unsafe_configuration', 503)
    return {**data, 'actors': actors(data['actors']),
            'frontend_uid': pwd.getpwnam('nsauth').pw_uid,
            'worker_gid': grp.getgrnam('nsworkspace').gr_gid}


def worker_config(path):
    data = trusted_json(Path(path))
    fields(data, {'schema', 'actors', 'gateway_user', 'gateway_cgroup', 'receipt_directory', 'policy_path', 'native'},
           {'voice_transcription', 'live_speech'})
    if data.get('live_speech', 'disabled') not in ('disabled', 'openrouter_on_request'):
        raise GatewayError('unsafe_configuration', 503)
    if data.get('voice_transcription', 'supervisor') not in ('disabled', 'supervisor', 'openrouter_on_request'):
        raise GatewayError('unsafe_configuration', 503)
    fixed = {'schema': 1, 'gateway_user': 'nsworkspace',
             'gateway_cgroup': '/system.slice/hermes_ext-workspace-gateway.service',
             'receipt_directory': str(WORKER_STATE / 'receipts'),
             'policy_path': str(BASE / 'admission.json')}
    if any(type(data[key]) is not type(expected) or data[key] != expected for key, expected in fixed.items()):
        raise GatewayError('unsafe_configuration', 503)
    raw = data['native']
    fields(raw, {'code_root', 'hermes_home', 'python_executable', 'native_db_path',
                 'dependency_site_packages', 'runtime_facts', 'facts_sha256', 'source_sha256',
                 'revision', 'execution_enabled', 'tool_mode'})
    if (raw['hermes_home'] != str(HERMES_HOME) or raw['code_root'] != str(HERMES_HOME / 'hermes-agent')
            or raw['native_db_path'] != str(HERMES_HOME / 'state.db')
            or raw['tool_mode'] != 'native' or type(raw['execution_enabled']) is not bool):
        raise GatewayError('unsafe_configuration', 503)
    native = NativeSettings(**{**raw,
        **{name: Path(raw[name]) for name in ('code_root', 'hermes_home', 'python_executable',
            'native_db_path', 'dependency_site_packages', 'runtime_facts')},
        'source_sha256': tuple(sorted(raw['source_sha256'].items()))})
    return {**data, 'actors': actors(data['actors']), 'native_settings': native,
            'gateway_uid': pwd.getpwnam('nsworkspace').pw_uid}
