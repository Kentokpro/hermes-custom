"""Fail closed before the native updater touches an HermesExt installation.

The release installer owns this file and managed.json under /opt.  There is
deliberately no command-line/environment bypass: reviewed candidates are
deployed by the release installer, not by the native source updater.
"""

import json
from pathlib import Path
import re
import stat
import sys


POLICY = Path(__file__).with_name("managed.json")
FORMAT = "hermes_ext-hermes-update-policy-v1"


def read_policy(path):
    path = Path(path)
    for component in (path, *path.parents):
        info = component.lstat()
        if stat.S_ISLNK(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise ValueError("guard policy must have root-owned, non-writable parents")
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("guard policy is not a regular file")
    policy = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(policy, dict) or policy.get("format") != FORMAT:
        raise ValueError("unknown policy format")
    if not re.fullmatch(r"[0-9a-f]{40}", policy.get("upstream_head", "")):
        raise ValueError("missing pinned upstream commit")
    if not re.fullmatch(r"[0-9a-f]{64}", policy.get("bundle_sha256", "")):
        raise ValueError("missing frozen bundle digest")
    root = policy.get("managed_root")
    if not isinstance(root, str) or not Path(root).is_absolute():
        raise ValueError("missing managed checkout path")
    return policy


def enforce_update(project_root):
    """Always stop this managed updater; invalid/missing policy also stops it."""
    try:
        policy = read_policy(POLICY)
        if Path(project_root).resolve() != Path(policy["managed_root"]).resolve():
            raise ValueError("checkout does not match the managed installation")
        detail = "Pinned upstream: " + policy["upstream_head"]
    except (OSError, ValueError, TypeError) as error:
        detail = "Guard policy cannot be verified: " + str(error)
    print(
        "HermesExt: native Hermes update stopped before source/dependency/service changes.\n"
        "This installation contains project changes which the native updater may leave in stash.\n"
        + detail + "\n"
        "Prepare a separate candidate on an explicitly supported upstream commit, reapply the\n"
        "complete project bundle, run compatibility checks, then deploy with the version-checked\n"
        "HermesExt release installer and its rollback. Do not bypass this guard with update flags.",
        file=sys.stderr,
    )
    raise SystemExit(78)
