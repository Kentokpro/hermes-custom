"""Execute a durable bridge job in the installed Hermes managed runtime.

There is no second model configuration or bridge-wide model deadline here.  A
separate process owns each turn, while Hermes owns its normal provider budgets,
tools, memory and session history.  Started jobs are never blindly retried.
"""
from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import time
import uuid

HERMES = '/opt/hermes-home/.local/bin/hermes'
RUNNER = Path(__file__).resolve().with_name('runner.py')
OWNER_ID = '__HC_ACCOUNT_A__'


def _write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.tmp')
    with temporary.open('x', encoding='utf-8') as handle:
        os.chmod(temporary, 0o600)
        json.dump(value, handle, ensure_ascii=False, separators=(',', ':'))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _private_run_dir(root, jid):
    root = Path(root)
    run_root = root / 'runs'
    run_root.mkdir(mode=0o700, exist_ok=True)
    if run_root.is_symlink() or not run_root.is_dir():
        raise ValueError('invalid runtime directory')
    run_dir = run_root / str(uuid.UUID(jid))
    # A claimed job gets one execution directory.  Reusing it could re-execute
    # an external action after a crash; a new continuation must get a new ID.
    run_dir.mkdir(mode=0o700)
    return run_dir


def _child_env():
    env = os.environ.copy()
    # Set these before any Hermes/approval imports: YOLO is frozen at import.
    env.update(HOME='/opt/hermes-home', USER='hermes', LOGNAME='hermes',
               HERMES_HOME='/opt/hermes-profile', HERMES_YOLO_MODE='0',
               HERMES_SINGLE_QUERY_SESSION='0', HERMES_INTERACTIVE='1',
               HERMES_ACCEPT_HOOKS='0', HERMES_CRON_SESSION='0',
               PYTHONUNBUFFERED='1')
    for key in ('HERMES_GATEWAY_SESSION', 'HERMES_EXEC_ASK',
                'HERMES_SESSION_PLATFORM', 'HERMES_SESSION_SOURCE',
                'HERMES_SESSION_KEY', 'HERMES_SESSION_ID', 'HERMES_SESSION_USER_ID',
                'HERMES_SESSION_CHAT_ID', 'HERMES_KANBAN_TASK',
                'HERMES_INFERENCE_MODEL', 'HERMES_INFERENCE_PROVIDER'):
        env.pop(key, None)
    return env


def _dispatch_runner(command, arguments, runner_path):
    """Preserve the launcher's managed bootstrap and replace only its entry.

    The public machine boundary exposes --module but not the helper's code=
    option.  stdlib runpy's CLI accepts a module, not a file.  Transform exactly
    the verified final run_module('runpy', ...) statement to run_path(the fixed
    server runner).  Fail on changed launcher syntax rather than guess.
    """
    if (not isinstance(command, list) or len(command) < 4
            or not all(isinstance(x, str) for x in command)
            or command[1:3] != ['-I', '-c'] or command[4:] != arguments):
        raise RuntimeError('Hermes runtime command shape changed')
    tree = ast.parse(command[3], mode='exec')
    last = tree.body[-1] if tree.body else None
    call = last.value if isinstance(last, ast.Expr) else None
    valid = (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id == 'runpy' and call.func.attr == 'run_module'
        and len(call.args) == 1 and isinstance(call.args[0], ast.Constant)
        and call.args[0].value == 'runpy'
        and len(call.keywords) == 2
        and {kw.arg: kw.value.value for kw in call.keywords
             if isinstance(kw.value, ast.Constant)} == {'run_name': '__main__', 'alter_sys': True}
    )
    if not valid:
        raise RuntimeError('Hermes managed entry statement changed; adapter needs review')
    replacement = ast.parse(
        'runpy.run_path(' + repr(str(runner_path)) + ", run_name='__main__')", mode='exec').body[0]
    tree.body[-1] = replacement
    updated = list(command)
    updated[3] = ast.unparse(tree)
    return updated


def managed_command(request_path=None, *, env=None, check=False, runner_path=None):
    """Ask the published launcher for its stable bootstrap command.

    The launcher leases its dependencies before our fixed root-owned runner.
    Its verified final dispatch is adapted from run_module to run_path.
    The finite timeout here bounds launcher discovery, not a model turn.
    """
    if not check and request_path is None:
        raise ValueError('runtime request path required')
    arguments = ['--check'] if check else ['--request', str(request_path)]
    result = subprocess.run(
        [HERMES, '--print-runtime-command', '--module', 'runpy', '--', *arguments],
        capture_output=True, text=True, timeout=30, env=env, cwd='/opt/hermes-home')
    if result.returncode:
        raise RuntimeError('Hermes runtime command discovery failed')
    try:
        command = json.loads(result.stdout)
    except (ValueError, TypeError):
        raise RuntimeError('Hermes launcher returned an invalid runtime command') from None
    return _dispatch_runner(command, arguments, runner_path or RUNNER)


def _group_has_running_members(pgid):
    """Check Linux process-group members; zombies cannot execute more work."""
    uncertain = False
    for entry in Path('/proc').iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            # comm may contain spaces and ')'; the final ')' ends that field.
            fields = (entry / 'stat').read_text().rsplit(')', 1)[1].split()
            if int(fields[2]) == pgid and fields[0] not in ('Z', 'X'):
                return True
        except (FileNotFoundError, ProcessLookupError):
            continue
        except (OSError, ValueError, IndexError):
            uncertain = True
    if uncertain:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return False
        return True  # Do not claim a confirmed stop after an incomplete scan.
    return False


def _terminate_group(process, *, grace_seconds=5):
    """Stop all members of this turn's group, even after its leader exits.

    This is a per-turn cancellation, not host OFF: independently detached
    sessions and services require their own explicit cancellation.
    """
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        process.poll()
        return
    deadline = time.monotonic() + grace_seconds
    while True:
        process.poll()  # Reap the leader without confusing it with the group.
        if not _group_has_running_members(process.pid):
            return
        if time.monotonic() >= deadline:
            break
        time.sleep(0.05)
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    deadline = time.monotonic() + 3
    while True:
        process.poll()
        if not _group_has_running_members(process.pid):
            return
        if time.monotonic() >= deadline:
            raise RuntimeError('Hermes process group termination is unconfirmed')
        time.sleep(0.05)


def _result_file(run_dir, name):
    path = run_dir / name
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid():
        raise ValueError('invalid runtime result file')
    return path


def run_job(job, bridge, stop_event):
    jid = str(uuid.UUID(job['id']))
    row = bridge.jobs.get(jid)
    if row is None or row['status'] != 'running':
        raise ValueError('job is not claimed for execution')
    if row['cancel_requested'] or stop_event.is_set():
        bridge.jobs.finish(jid, status='cancelled' if row['cancel_requested'] else 'interrupted',
                           error_type='ExecutionNotStarted', error_detail='Stopped before model execution.')
        return
    options = json.loads(row.get('options') or '{}')
    conversation = bridge.jobs.conversation(row['conversation_id'])
    if conversation is None:
        raise ValueError('conversation not found')
    meta = bridge.payloads.get(row['payload_id'])
    if not meta or meta['status'] != 'complete' or meta['kind'] != 'text':
        raise ValueError('verified question payload is required')
    run_dir = _private_run_dir(bridge.root, jid)
    materials = [bridge.materials.get(mid) for mid in options.get('material_ids', [])]
    contact = bridge.contact_context_payload(options['peer_id']) if 'peer_id' in options else None
    _write_json(run_dir / 'sources.json', {'materials': materials, 'contact_context': contact})
    request = {
        'version': 1, 'job_id': jid, 'root': str(Path(bridge.root).resolve()),
        'conversation_id': row['conversation_id'], 'conversation_name': conversation['name'],
        'resume_session_id': conversation.get('hermes_session_id'),
        'input': meta, 'sources_path': str(run_dir / 'sources.json'),
        'material_count': len(materials), 'has_contact_context': contact is not None,
        'owner_id': OWNER_ID,
    }
    request_path = run_dir / 'request.json'
    _write_json(request_path, request)
    env = _child_env()
    bridge.jobs.progress(jid, 'loading_hermes_runtime')
    command = managed_command(request_path, env=env)
    current = bridge.jobs.get(jid)
    if current['cancel_requested'] or stop_event.is_set():
        bridge.jobs.finish(jid, status='cancelled' if current['cancel_requested'] else 'interrupted',
                           error_type='ExecutionNotStarted', error_detail='Stopped before model execution.')
        return
    with (run_dir / 'events.jsonl').open('xb') as events, (run_dir / 'runtime.log').open('xb') as errors:
        os.chmod(events.name, 0o600)
        os.chmod(errors.name, 0o600)
        process = subprocess.Popen(command, cwd='/opt/hermes-home', env=env,
                                   stdin=subprocess.DEVNULL, stdout=events, stderr=errors,
                                   start_new_session=True)
        bridge.jobs.progress(jid, 'hermes_starting', pid=process.pid,
                             process_start=str(time.time()))
        interrupted = cancelled = False
        try:
            while process.poll() is None:
                current = bridge.jobs.get(jid)
                cancelled = bool(current and current['cancel_requested'])
                interrupted = stop_event.is_set()
                if cancelled or interrupted:
                    _terminate_group(process)
                    break
                time.sleep(0.25)
        except BaseException:
            _terminate_group(process)
            raise

    result_payload = None
    answer_path = run_dir / 'answer.txt'
    if answer_path.exists():
        answer_path = _result_file(run_dir, 'answer.txt')
        result_payload = bridge.payloads.import_file(
            answer_path, str(uuid.uuid5(uuid.UUID(jid), 'full-result')), 'result', name='answer.txt')['id']
    if cancelled or interrupted:
        bridge.jobs.finish(jid, result_payload_id=result_payload,
                           status='cancelled' if cancelled else 'interrupted',
                           error_type='CancelledExecution' if cancelled else 'InterruptedExecution',
                           error_detail='Turn process group stopped. Completed external actions were not reversed; detached sessions or separately started services may remain active. Inspect effects before continuing.')
        return
    outcome_path = run_dir / 'outcome.json'
    if not outcome_path.exists():
        bridge.jobs.finish(jid, result_payload_id=result_payload, error_type='RuntimeExit',
                           error_detail=f'Hermes process exited without a final outcome (exit {process.returncode}); do not blindly repeat actions.')
        return
    outcome = json.loads(_result_file(run_dir, 'outcome.json').read_text(encoding='utf-8'))
    if outcome.get('job_id') != jid:
        raise ValueError('runtime outcome job mismatch')
    successful = process.returncode == 0 and outcome.get('completed') is True and result_payload is not None
    bridge.jobs.finish(jid, result_payload_id=result_payload,
                       error_type=None if successful else outcome.get('error_type', 'HermesIncomplete'),
                       error_detail=None if successful else outcome.get('error_detail', 'Hermes did not complete this turn; any available answer is preserved.'),
                       status='completed' if successful else 'failed')
