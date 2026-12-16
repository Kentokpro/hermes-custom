"""One-shot description capacity overlay; baseline configuration remains unchanged."""
from __future__ import annotations
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
import time

BASELINE = 20
CEILING = 24
MAX_DURATION_SECONDS = 6 * 3600
POLICY_PATH = Path('/etc/hermes_ext-description-burst.json')

def evaluate(value, baseline=BASELINE, now=None):
    """Pure, fail-closed policy evaluation. Expiry never cancels an active call."""
    now = time.time() if now is None else now
    if type(baseline) is not int or not 1 <= baseline <= BASELINE:
        raise ValueError('invalid_burst_baseline')
    if not isinstance(value, dict) or set(value) != {'version','model_concurrency','starts_at','expires_at'}:
        return baseline
    if type(value['version']) is not int or value['version'] != 1:
        return baseline
    if type(value['model_concurrency']) is not int or value['model_concurrency'] != CEILING:
        return baseline
    if any(type(value[k]) not in (int,float) for k in ('starts_at','expires_at')):
        return baseline
    start, end = value['starts_at'], value['expires_at']
    if not 0 < end-start <= MAX_DURATION_SECONDS or not start <= now < end:
        return baseline
    return CEILING if baseline == BASELINE else baseline

def effective_limit(baseline=BASELINE, path=POLICY_PATH, now=None):
    path = Path(path)
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            return baseline
        if info.st_size > 4096 or any(p.is_symlink() for p in (path,*path.parents)):
            return baseline
        value=json.loads(path.read_text())
    except (OSError, ValueError, TypeError):
        return baseline
    return evaluate(value, baseline, now)

def policy_value(now=None):
    now = int(time.time() if now is None else now)
    return dict(version=1,model_concurrency=CEILING,starts_at=now,
                expires_at=now+MAX_DURATION_SECONDS)
