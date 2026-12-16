"""Create four authorized forum topics once, with a durable unknown-outcome fence."""
from __future__ import annotations
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

CHAT = '-__HC_GROUP__'
PROFILES = ('kimi', 'deepseek', 'qwen', 'minimax')
LABELS = {'kimi': 'Kimi · high', 'deepseek': 'DeepSeek · high',
          'qwen': 'Qwen · medium', 'minimax': 'MiniMax · medium'}
CONFIG = Path('/opt/hermes_ext/model-routing/profiles.json')
JOURNAL = Path('/var/lib/hermes_ext/model-routing-topics.json')


def atomic_json(path, value, mode=0o600):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.topics-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as stream:
            os.fchmod(stream.fileno(), mode)
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
        dfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def telegram_call(method, params):
    bootstrap = '''import sys,json,subprocess
sys.path.insert(0,'/opt/hermes_ext/chatgpt-bridge')
from runtime_adapter import managed_command,_child_env
env=_child_env()
cmd=managed_command(check=True,env=env,runner_path='/opt/hermes_ext/model-routing/telegram_api_helper.py')
result=subprocess.run(cmd,input=sys.stdin.read(),text=True,capture_output=True,env=env,cwd='/opt/hermes-home')
if result.returncode: raise SystemExit('Telegram operation did not confirm success; inspect durable topic journal')
sys.stdout.write(result.stdout)
'''
    result = subprocess.run(['runuser', '-u', 'hermes', '--', 'python3', '-c', bootstrap],
                            input=json.dumps({'method': method, 'params': params}),
                            text=True, capture_output=True, timeout=90)
    if result.returncode:
        raise RuntimeError('Telegram operation did not confirm success; no automatic retry')
    return json.loads(result.stdout)


def preflight(call):
    me = call('getMe', {})
    chat = call('getChat', {'chat_id': CHAT})
    member = call('getChatMember', {'chat_id': CHAT, 'user_id': me['id']})
    if str(chat.get('id')) != CHAT or chat.get('is_forum') is not True:
        raise RuntimeError('Target group is not the approved forum')
    if member.get('status') != 'creator' and not (
        member.get('status') == 'administrator' and member.get('can_manage_topics') is True
    ):
        raise RuntimeError('Bot cannot manage forum topics')
    return {'chat_id': CHAT, 'forum': True, 'bot_id': me['id'], 'can_manage_topics': True}


def create_topics(config_path=CONFIG, journal_path=JOURNAL, *, call=telegram_call):
    config_path, journal_path = Path(config_path), Path(journal_path)
    config = json.loads(config_path.read_text())
    if config.get('control_chat') != CHAT or any(p not in config['profiles'] for p in PROFILES):
        raise RuntimeError('Approved routing configuration mismatch')
    preflight(call)
    journal = json.loads(journal_path.read_text()) if journal_path.exists() else {'chat_id': CHAT, 'topics': {}}
    if journal.get('chat_id') != CHAT:
        raise RuntimeError('Topic journal belongs to another group')
    for profile in PROFILES:
        row = journal['topics'].get(profile)
        bindings = [r for r in config['topic_profiles']
                    if r.get('chat_id') == CHAT and r.get('profile') == profile]
        if row is None and bindings:
            raise RuntimeError('Existing profile binding has no matching creation receipt')
        if row and row.get('state') != 'created':
            raise RuntimeError('Uncertain prior topic creation for ' + profile + '; reconcile its ID before continuing')
        if row is None:
            # Persist intent BEFORE the irreversible remote operation. Any timeout,
            # crash or lost reply leaves this record and forbids blind re-creation.
            row = {'state': 'attempting', 'name': LABELS[profile]}
            journal['topics'][profile] = row
            atomic_json(journal_path, journal)
            result = call('createForumTopic', {'chat_id': CHAT, 'name': row['name']})
            thread_id = result.get('message_thread_id')
            if type(thread_id) is not int or thread_id <= 0:
                raise RuntimeError('Telegram did not confirm a valid topic ID')
            row.update(state='created', thread_id=str(thread_id))
            atomic_json(journal_path, journal)
        binding = {'chat_id': CHAT, 'thread_id': row['thread_id'], 'profile': profile}
        if bindings and bindings != [binding]:
            raise RuntimeError('Topic routing binding conflict')
        if not bindings:
            config['topic_profiles'].append(binding)
            atomic_json(config_path, config, mode=0o644)
    return journal


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--preflight', action='store_true')
    parser.add_argument('--create', action='store_true')
    args = parser.parse_args()
    if args.preflight == args.create:
        parser.error('choose --preflight or --create')
    if os.geteuid() != 0:
        raise SystemExit('Run as root; bot credentials are read only in the hermes subprocess')
    if args.preflight:
        print(json.dumps(preflight(telegram_call)))
        return
    with open('/run/lock/hermes_ext-model-topics.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(json.dumps(create_topics(), ensure_ascii=False))


if __name__ == '__main__':
    main()
