"""One-time speech ledger initialization; no model, secret or provider calls.

Operator entry (from a verified, root-owned release, worker stopped):
  sudo -u hermes -- /usr/bin/python3 -I \
    "$RELEASE/workspace_gateway/initialize_speech.py" --confirm-first-deployment

No directory/config/text/model arguments are accepted. Never use as loss repair.
"""
import argparse
import os
from pathlib import Path
import pwd
import stat
import sys


def initialize_ledger(directory):
    """Internal testable operation; CLI always supplies the fixed worker path."""
    from workspace_gateway.errors import GatewayError
    from workspace_gateway.engine import ProcessLock
    from workspace_gateway.speech import SpeechService
    from workspace_gateway.worker_transport import WorkerReceipts

    directory = Path(directory)
    # Open, validate, and NEVER create/migrate normal inference receipts.
    try:
        WorkerReceipts(directory, initialize=False)
    except (OSError, GatewayError):
        raise GatewayError('speech_storage_unavailable', 503) from None
    lock = ProcessLock(directory / 'worker.lock')
    service = None
    try:
        paths = [directory / 'speech.initialized', directory / 'speech.sqlite3']
        paths += [directory / ('speech.sqlite3' + suffix) for suffix in ('-journal', '-wal', '-shm')]
        if any(path.exists() or path.is_symlink() for path in paths):
            raise GatewayError('speech_storage_unavailable', 503)
        service = SpeechService(directory, synthesize=None, enabled=lambda *_: False, initialize=True)
        with service._db():
            pass
        # Independent open-existing validation before reporting completion.
        check = SpeechService(directory, synthesize=None, enabled=lambda *_: False, initialize=False)
        try:
            with check._db():
                pass
        finally:
            check.close()
    finally:
        if service is not None:
            service.close()
        lock.close()


def _trusted_release():
    release = Path(__file__).absolute().parents[1]
    # Include bytecode and all package dependencies, not just this entry file.
    paths = [release, *release.parents]
    package = release / 'workspace_gateway'
    paths += [package, *package.rglob('*')]
    for path in paths:
        info = path.lstat()
        if (info.st_uid != 0 or info.st_mode & 0o022 or stat.S_ISLNK(info.st_mode)
                or not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode))):
            raise RuntimeError('initializer requires a root-owned, non-writable release and ancestors')
    return release


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--confirm-first-deployment', action='store_true', required=True)
    args = parser.parse_args(argv)
    try:
        if os.geteuid() != pwd.getpwnam('hermes').pw_uid or os.geteuid() == 0:
            raise RuntimeError('initializer must run as hermes, not root')
        release = _trusted_release()
        sys.path.insert(0, str(release))
        from workspace_gateway.settings import WORKER_STATE
        initialize_ledger(WORKER_STATE / 'receipts')
    except Exception:
        print('Speech ledger NOT initialized. Keep speech disabled; inspect storage/release, never reset existing state.', file=sys.stderr)
        return 1
    print('Speech ledger initialized and verified (no provider calls).')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
