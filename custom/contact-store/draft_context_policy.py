"""Explicit, permanent fallback policy for drafts with incomplete historical memory."""
import json
import os
from pathlib import Path
import stat

POLICY_PATH = Path('/etc/hermes_ext-draft-context.json')
KEY = 'allow_incomplete_context_for_drafts'


def allow_incomplete_context(path=POLICY_PATH):
    """Missing policy is off; malformed or mutable policy fails closed.

    drafts-cli runs with a constrained application account. The root-owned file
    survives that boundary without relying on inherited environment variables.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0
                or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
            raise ValueError('untrusted_partial_draft_policy')
        with os.fdopen(fd, 'r', encoding='utf-8') as stream:
            fd = None
            value = json.load(stream)
        if (not isinstance(value, dict) or set(value) != {KEY}
                or type(value[KEY]) is not bool):
            raise ValueError('invalid_partial_draft_policy')
        return value[KEY]
    finally:
        if fd is not None:
            os.close(fd)
