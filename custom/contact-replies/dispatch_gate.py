#!/usr/bin/env python3
"""Installation-only next-poll fence. Never reads a dialogue or calls a model."""
import argparse
import json
import os
from pathlib import Path
import stat
import time

RELEASE = 'contact-reply-supersession-20261202-r1'
GATE = Path('/run/hermes_ext-reply-deploy') / (RELEASE + '.gate')


def matches(token):
    try:
        fd = os.open(GATE, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or stat.S_IMODE(info.st_mode) != 0o644:
            raise RuntimeError('invalid_deployment_gate')
        return stream.read(1024).decode().strip() == token


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gate-token', required=True)
    args = parser.parse_args(argv)
    if len(args.gate_token) != 64 or any(c not in '0123456789abcdef' for c in args.gate_token):
        raise SystemExit('invalid_gate_token')
    while matches(args.gate_token):
        time.sleep(0.25)
    # A released gate never claims a job itself; the normal worker polls again.
    print(json.dumps({'candidate': None, 'deployment_gate_released': True}))


if __name__ == '__main__':
    main()
