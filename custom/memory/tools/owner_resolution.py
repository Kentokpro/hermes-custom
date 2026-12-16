#!/usr/bin/env python3
"""Review and explicitly authorize three bounded primary successors.

--preview is read-only against PostgreSQL and writes a new sanitized plan file.
--apply requires OS root, the exact plan-file SHA256, and an explicit duplicate
provider-work acknowledgement. It uses two private child-process pipes: OS
Hermes verifies current originals; OS postgres records each owner decision.
Original proofs remain in memory. No helper opens a provider/model connection.
The already running compression worker may execute an approved queued job.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import pwd
import re
import stat
import subprocess
import sys
import uuid


RELEASE = 'contact-memory-primary-resolution-20261126-r1'
ROOT = Path('/opt/hermes_ext/contact-memory-v2/releases')
TARGET = ROOT / RELEASE
SOURCE = ROOT / 'contact-memory-acceptance-20261126-r1'
SOURCE_SHA = ''
BASE = ROOT / 'contact-memory-v2-20261124-r2'
PYTHON = BASE / 'venv/bin/python'
SHARED = ROOT / 'contact-memory-reliability-20261125-r2/compat/nscontact'
LIVE = Path('/opt/hermes_ext/contact-store')
TOP = Path(__file__).resolve().parent
INSTALLED_HELPER = TARGET / 'tools/owner_resolution.py'
OWNER = __HC_ACCOUNT_A__
JOBS = ()
EXCLUDED_REPLY = ''
REASON = ('No historical jobs configured')
ENV = {'PATH': '/usr/sbin:/usr/bin:/sbin:/bin', 'LC_ALL': 'C.UTF-8',
       'LANG': 'C.UTF-8', 'PYTHONDONTWRITEBYTECODE': '1',
       'TIKTOKEN_CACHE_DIR': str(BASE / 'offline-dependencies/tokenizer-cache')}
MAX_PLAN = 2 * 1024 * 1024
MAX_PIPE = 16 * 1024 * 1024


class ResolutionError(RuntimeError):
    pass


def sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def regular(path, *, limit=MAX_PIPE, root_owned=False):
    path = Path(path)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'rb') as handle:
        before = os.fstat(handle.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_size > limit
                or before.st_mode & 0o022 or (root_owned and before.st_uid != 0)):
            raise ResolutionError('unsafe_or_oversized_file')
        raw = handle.read(limit + 1)
        after = os.fstat(handle.fileno())
    identity = lambda value: (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns)
    if identity(before) != identity(after) or len(raw) > limit:
        raise ResolutionError('file_changed_during_read')
    return raw


def file_member(name):
    path = Path(name)
    if not isinstance(name, str) or path.is_absolute() or '..' in path.parts or str(path) != name:
        raise ResolutionError('invalid_manifest_member')
    return path


def checked_runtime(path, *, source=False):
    """Authenticate root-owned runtime members before importing executable code."""
    path = Path(path)
    for directory in (path, *path.parents):
        value = directory.lstat()
        if not stat.S_ISDIR(value.st_mode) or value.st_uid != 0 or value.st_mode & 0o022:
            raise ResolutionError('unsafe_runtime_directory')
    raw = regular(path / 'runtime-manifest.json', root_owned=True)
    if source and sha256(raw) != SOURCE_SHA:
        raise ResolutionError('source_runtime_manifest_changed')
    manifest = json.loads(raw)
    if not source and manifest.get('release') != RELEASE:
        raise ResolutionError('installed_runtime_release_mismatch')
    for name, entry in manifest['files'].items():
        member = file_member(name)
        if any((path / parent).is_symlink() for parent in member.parents):
            raise ResolutionError('runtime_member_directory_symlink')
        data = regular(path / member, root_owned=True)
        if (sha256(data) != entry['sha256']
                or stat.S_IMODE((path / member).stat().st_mode) != entry['mode']):
            raise ResolutionError('runtime_member_changed')
    if not source and TOP == INSTALLED_HELPER.parent:
        # This copy is root-owned and authenticated by the runtime manifest
        # above. OS Hermes/postgres need no access to the owner's private source
        # package directory. The public root entrypoint still checks that sealed
        # package against runtime.package_sha256 before launching these helpers.
        item = manifest['files'].get('tools/owner_resolution.py')
        if not item or sha256(regular(INSTALLED_HELPER, root_owned=True)) != item['sha256']:
            raise ResolutionError('installed_owner_helper_not_in_runtime_manifest')
    elif not source:
        package_raw = regular(TOP / 'manifest.json')
        if manifest.get('package_sha256') != sha256(package_raw):
            raise ResolutionError('installed_runtime_package_mismatch')
        package = json.loads(package_raw)
        if package.get('release') != RELEASE:
            raise ResolutionError('package_release_mismatch')
        for name, entry in package['files'].items():
            member = file_member(name)
            if any((TOP / parent).is_symlink() for parent in member.parents):
                raise ResolutionError('package_directory_symlink')
            data = regular(TOP / member)
            if sha256(data) != entry['sha256'] or len(data) != entry['bytes']:
                raise ResolutionError('sealed_package_changed')
    return manifest


def loaded_route():
    checked_runtime(TARGET)
    result = subprocess.run(['/usr/bin/systemctl', 'show', 'hermes_ext-contact-memory.service',
        '--property=ActiveState,SubState,MainPID'], check=True, capture_output=True, text=True,
        timeout=10, env=ENV)
    state = dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)
    if state.get('ActiveState') != 'active' or state.get('SubState') != 'running':
        raise ResolutionError('new_worker_not_running')
    pid = int(state.get('MainPID') or 0)
    if pid <= 0:
        raise ResolutionError('new_worker_pid_missing')
    process = Path('/proc') / str(pid)
    # /proc files report size zero; these are bounded reads, not ordinary files.
    first = (process / 'stat').read_text().rsplit(')', 1)[1].split()[19]
    argv = (process / 'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
    environment = dict(piece.split(b'=', 1) for piece in (process / 'environ').read_bytes().split(b'\0') if b'=' in piece)
    final = (process / 'stat').read_text().rsplit(')', 1)[1].split()[19]
    if (first != final or argv != [os.fsencode(PYTHON), b'-B', b'-m', b'nscontact.worker', b'--serve']
            or environment.get(b'PYTHONPATH') != os.fsencode(str(TARGET) + ':' + str(LIVE))
            or (LIVE / 'nscontact-cli').resolve() != TARGET / 'bin/nscontact'
            or (LIVE / 'nscontact').resolve() != SHARED.resolve()):
        raise ResolutionError('loaded_worker_or_cli_route_mismatch')
    return {'pid': pid, 'start_ticks': first, 'runtime': str(TARGET)}


def import_api(*, preview=False):
    path = TARGET if TARGET.exists() else SOURCE
    if not preview and path != TARGET:
        raise ResolutionError('install_mechanism_before_owner_approval')
    checked_runtime(path, source=(path == SOURCE))
    sys.path[:0] = [str(path), str(LIVE)]
    if path == SOURCE:
        # Read-only pre004 preview uses the authenticated installed implementation
        # plus this new pure owner-planning module. No runtime is overwritten.
        import nscontact
        module_path = TOP / 'patch/nscontact/primary_resolution.py'
        spec = importlib.util.spec_from_file_location('nscontact.primary_resolution', module_path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module
    from nscontact import primary_resolution
    return primary_resolution


def validate_plan(plan, api=None):
    expected_keys = {'format', 'release', 'operation', 'created_at', 'owner_tg_user_id',
                     'entries', 'excluded_reply_job_id', 'possible_duplicate_provider_compute',
                     'installation_schedules_jobs'}
    if (not isinstance(plan, dict) or set(plan) != expected_keys
            or type(plan['format']) is not int or plan['format'] != 1
            or plan['release'] != RELEASE or plan['operation'] != 'approve_three_primary_successors'
            or plan['owner_tg_user_id'] != OWNER or plan['excluded_reply_job_id'] != EXCLUDED_REPLY
            or plan['possible_duplicate_provider_compute'] is not True
            or plan['installation_schedules_jobs'] is not False
            or not isinstance(plan['entries'], list) or len(plan['entries']) != len(JOBS)):
        raise ResolutionError('approval_plan_scope_mismatch')
    for supplied, (label, job_id, peer) in zip(plan['entries'], JOBS):
        if (not isinstance(supplied, dict) or set(supplied) != {'contact', 'entry', 'entry_sha256'}
                or supplied['contact'] != label):
            raise ResolutionError('approval_plan_entry_invalid')
        entry = supplied['entry']
        if not isinstance(entry, dict):
            raise ResolutionError('approval_plan_entry_invalid')
        checksum = (api.plan_sha256(entry) if api is not None else
                    sha256(json.dumps(entry, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()))
        if (entry.get('original_job_id') != job_id or entry.get('owner_tg_user_id') != OWNER
                or entry.get('peer_tg_user_id') != peer or 'approval' in entry
                or supplied['entry_sha256'] != checksum):
            raise ResolutionError('approval_plan_entry_mismatch')
    return plan


def connection(*, owner=False):
    import psycopg
    from psycopg.rows import dict_row
    role = 'postgres' if owner else 'hermes'
    options = '-c statement_timeout=60000 -c lock_timeout=15000 -c application_name=nscontact-owner-resolution'
    if not owner:
        options += ' -c default_transaction_read_only=on'
    return psycopg.connect('dbname=hermes_ext user=' + role + ' host=/var/run/postgresql port=5432',
                           autocommit=True, row_factory=dict_row, options=options)


def preview_plan(api):
    entries = []
    with connection() as db:
        for label, job_id, _peer in JOBS:
            request_id = str(uuid.uuid5(uuid.NAMESPACE_URL, RELEASE + ':' + job_id))
            prepared = api.preview_primary(db, job_id, request_id, REASON)
            entry = prepared['entry']
            entries.append({'contact': label, 'entry': entry, 'entry_sha256': api.plan_sha256(entry)})
    plan = {'format': 1, 'release': RELEASE, 'operation': 'approve_three_primary_successors',
            'created_at': datetime.now(timezone.utc).isoformat(), 'owner_tg_user_id': OWNER,
            'entries': entries, 'excluded_reply_job_id': EXCLUDED_REPLY,
            'possible_duplicate_provider_compute': True, 'installation_schedules_jobs': False}
    return validate_plan(plan, api)


def fresh_proofs(plan, api):
    """Original I/O uses OS Hermes; exact approved entries remain unchanged."""
    validate_plan(plan, api)
    proofs = []
    with connection() as db:
        for item in plan['entries']:
            entry = item['entry']
            prepared = api.preview_primary(db, entry['original_job_id'], entry['request_id'], entry['reason'])
            fresh = prepared['entry']
            if {k: v for k, v in fresh.items() if k != 'observed_at'} != {
                    k: v for k, v in entry.items() if k != 'observed_at'}:
                raise ResolutionError('approved_plan_changed_refresh_and_review')
            proofs.append(api.serialize_original_proofs(prepared['original_proofs']))
    return {'plan': plan, 'proofs': proofs}


def apply_decisions(payload, api):
    if (not isinstance(payload, dict) or set(payload) != {'plan', 'proofs', 'explicit_owner_ack'}
            or payload['explicit_owner_ack'] is not True):
        raise ResolutionError('explicit_owner_acknowledgement_required')
    plan = validate_plan(payload['plan'], api)
    if not isinstance(payload['proofs'], list) or len(payload['proofs']) != len(JOBS):
        raise ResolutionError('original_proof_envelope_invalid')
    results = []
    with connection(owner=True) as db:
        for item, proof_data in zip(plan['entries'], payload['proofs']):
            approved = dict(item['entry'], approval={'plan_sha256': item['entry_sha256'],
                'possible_duplicate_provider_compute_acknowledged': True})
            try:
                result = api.apply_primary(db, approved,
                    original_proofs=api.deserialize_original_proofs(proof_data))
            except Exception as error:
                # Earlier entries may already be committed; never imply a batch
                # rollback and never replay a possibly committed operation here.
                return {'status': 'owner_resolution_requires_review', 'results': results,
                        'stopped_at': item['contact'], 'code': safe_error(error),
                        'retry_only_same_approved_plan': True, 'model_calls_by_owner_tool': 0}
            results.append(dict(contact=item['contact'], **result))
    return {'status': 'successors_scheduled', 'results': results,
            'old_provider_outcomes': 'remain_unknown', 'excluded_reply_job_id': EXCLUDED_REPLY,
            'model_calls_by_owner_tool': 0, 'worker_may_start_approved_model_work': True,
            'telegram_calls_by_owner_tool': 0}


def run_helper(user, flag, payload=None):
    if not INSTALLED_HELPER.is_file():
        raise ResolutionError('installed_owner_helper_missing_use_os_hermes_copy_for_preinstall_preview')
    command = ['/usr/sbin/runuser', '-u', user, '--', str(PYTHON), '-B', str(INSTALLED_HELPER), flag]
    result = subprocess.run(command, input='' if payload is None else json.dumps(payload, ensure_ascii=False),
                            capture_output=True, text=True, timeout=1200, env=ENV)
    if len(result.stdout) > MAX_PIPE:
        raise ResolutionError('owner_helper_response_too_large')
    try:
        response = json.loads(result.stdout)
    except (ValueError, TypeError):
        # Never echo stderr: a database/client exception can include source data.
        raise ResolutionError('owner_helper_response_unavailable_' + str(result.returncode)) from None
    if result.returncode or response.get('status') == 'error':
        raise ResolutionError('owner_helper_' + safe_error(ResolutionError(response.get('code', 'failed'))))
    return response


def safe_error(error):
    name = type(error).__name__
    # Only our deliberate identifier exceptions are printable. Database errors
    # and arbitrary third-party text never cross the operator/report boundary.
    if name in {'ResolutionError', 'StoreError', 'ContextError', 'PolicyDenied', 'ConfigurationError'}:
        value = str(error)
        if re.fullmatch(r'[a-zA-Z0-9_:.-]{1,180}', value):
            return value
    return name


def internal(flag):
    required = 'postgres' if flag == '--internal-apply' else 'hermes'
    if os.geteuid() != pwd.getpwnam(required).pw_uid:
        raise ResolutionError('owner_helper_os_identity_mismatch')
    api = import_api(preview=(flag == '--internal-preview'))
    if flag == '--internal-preview':
        return preview_plan(api)
    raw = sys.stdin.read(MAX_PIPE + 1)
    if len(raw) > MAX_PIPE:
        raise ResolutionError('owner_helper_input_too_large')
    payload = json.loads(raw)
    if flag == '--internal-preflight':
        return fresh_proofs(payload, api)
    return apply_decisions(payload, api)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if len(argv) == 1 and argv[0] in {'--internal-preview', '--internal-preflight', '--internal-apply'}:
        print(json.dumps(internal(argv[0]), ensure_ascii=False, sort_keys=True))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--preview', action='store_true')
    mode.add_argument('--apply', action='store_true')
    parser.add_argument('--output', type=Path, help='New plan file for --preview; never overwritten')
    parser.add_argument('--plan', type=Path, help='Exact reviewed plan file for --apply')
    parser.add_argument('--plan-sha256', help='SHA256 of the exact reviewed plan bytes')
    parser.add_argument('--ack-possible-duplicate-provider-work', action='store_true')
    args = parser.parse_args(argv)
    if args.preview:
        if not args.output or args.plan or args.plan_sha256 or args.ack_possible_duplicate_provider_work:
            raise ResolutionError('preview_requires_only_new_output_path')
        if args.output.exists() or args.output.is_symlink():
            raise ResolutionError('preview_output_already_exists')
        if os.geteuid() == 0:
            plan = run_helper('hermes', '--internal-preview')
        elif os.geteuid() == pwd.getpwnam('hermes').pw_uid:
            plan = preview_plan(import_api(preview=True))
        else:
            raise ResolutionError('preview_requires_os_hermes')
        raw = (json.dumps(plan, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
        with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), 'wb') as handle:
            handle.write(raw)
        print(json.dumps({'status': 'read_only_plan_prepared', 'path': str(args.output),
            'plan_sha256': sha256(raw), 'entries': len(plan['entries']), 'database_changes': False,
            'model_calls': 0, 'telegram_calls': 0}, ensure_ascii=False, sort_keys=True))
        return 0
    if (args.output or not args.plan or not re.fullmatch(r'[0-9a-f]{64}', args.plan_sha256 or '')
            or not args.ack_possible_duplicate_provider_work):
        raise ResolutionError('apply_requires_exact_plan_hash_and_explicit_acknowledgement')
    if os.geteuid() != 0:
        raise ResolutionError('owner_apply_requires_os_root')
    raw = regular(args.plan, limit=MAX_PLAN)
    if sha256(raw) != args.plan_sha256:
        raise ResolutionError('reviewed_plan_file_sha256_mismatch')
    plan = json.loads(raw)
    # Pure envelope/scope/hash checks precede every subprocess. The restricted
    # helper additionally validates the exact API schema before any DB access.
    validate_plan(plan)
    route = loaded_route()
    # Both helpers revalidate exact scope; neither may trust a raw pipe body.
    prepared = run_helper('hermes', '--internal-preflight', plan)
    loaded_route()
    result = run_helper('postgres', '--internal-apply', dict(prepared, explicit_owner_ack=True))
    result.update(plan_sha256=args.plan_sha256, loaded_worker=route)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0 if result['status'] == 'successors_scheduled' else 2


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as error:
        print(json.dumps({'status': 'error', 'code': safe_error(error),
            'model_calls_by_owner_tool': 0, 'never_repeat_with_a_new_plan_after_uncertain_apply': True},
            ensure_ascii=False, sort_keys=True))
        raise SystemExit(2)
