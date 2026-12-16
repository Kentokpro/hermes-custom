"""Private Workspace admission and model catalog readiness without inference.

Run only as the planned ExecStartPost of the Gateway or frontend service. A
fresh challenge is an observation correlation value, never an authorization
token. The installer separately verifies systemd's successful ExecStartPost and
the current invocation; this receipt cannot replace those checks.
"""

from __future__ import annotations

import argparse
import grp
import json
import os
import pwd
import re
import secrets
import stat
import sys
import time
import uuid
from pathlib import Path

POLICY = Path("/etc/hermes_ext-workspace-gateway/admission.json")
GATEWAY_SOCKET = Path("/run/hermes_ext-workspace-gateway.sock")
WORKER_SOCKET = Path("/run/hermes_ext-workspace-worker.sock")
ROLES = {
    "gateway": ("nsworkspace", "hermes_ext-workspace-gateway.service",
                Path("/run/hermes_ext-workspace-gateway/readiness.json")),
    "frontend": ("nsauth", "hermes_ext-desk.service",
                 Path("/var/lib/hermes_ext/desk-workspace/workspace-readiness.json")),
}
_NONCE = re.compile(r"[0-9a-f]{64}\Z")
_INVOCATION = re.compile(r"[0-9a-f]{32}\Z")
_RUNTIME = re.compile(r"/opt/hermes_ext/desk-workspace/releases/desk-workspace-task03-1-r[1-9][0-9]*\Z")


class ReadinessRefusal(RuntimeError):
    """Fixed safe code only; never include RPC or configuration contents."""


def require(condition, code):
    if not condition:
        raise ReadinessRefusal(code)


def nonce(value):
    require(isinstance(value, str) and _NONCE.fullmatch(value) is not None, "readiness_nonce_invalid")
    return value


def generation(value):
    try:
        valid = isinstance(value, str) and str(uuid.UUID(value)) == value and uuid.UUID(value).int != 0
    except ValueError:
        valid = False
    require(valid, "readiness_generation_invalid")
    return value


# Only states with a definite cause can certify a functioning transport.
_STATES = {
    "execution_not_authorized": ("ready_closed", False),
    "workspace_chat": ("ready_workspace_chat", True),
    "hermes_estop_active": ("ready_stopped", False),
}


def observed_status(value):
    require(isinstance(value, dict) and set(value) == {"reason", "allowed", "generation"},
            "readiness_admission_invalid")
    generation(value["generation"])
    reason = value["reason"]
    require(isinstance(reason, str) and reason in _STATES and value["allowed"] is _STATES[reason][1],
            "readiness_admission_unconfirmed")
    return _STATES[reason][0]


def matching_observations(local, worker):
    observed_status(local)
    observed_status(worker)
    require(local == worker, "readiness_state_mismatch")
    return worker


def channel_policy(loader):
    value = loader(POLICY)
    require(isinstance(value, dict) and {"schema", "mode", "generation"}.issubset(value)
            and not set(value) - {"schema", "mode", "generation", "expires_at", "probe"}
            and type(value["schema"]) is int and value["schema"] == 1, "readiness_policy_invalid")
    mode = value["mode"]
    require(mode == "closed" or (mode == "workspace_chat" and set(value) == {"schema", "mode", "generation"}),
            "readiness_policy_unsupported")
    return {"allowed": mode == "workspace_chat",
            "reason": "workspace_chat" if mode == "workspace_chat" else "execution_not_authorized",
            "generation": generation(value["generation"])}


def closed_policy(loader):
    """Closed-only diagnostic consumers must still reject a live policy."""
    state = channel_policy(loader)
    require(state["reason"] == "execution_not_authorized", "readiness_policy_not_closed")
    return state


def closed_pair(local, worker):
    state = matching_observations(local, worker)
    require(state["reason"] == "execution_not_authorized", "readiness_admission_not_closed")
    return state["generation"]


def check_configured_state(configured, worker):
    if configured["reason"] == "workspace_chat" and worker.get("reason") == "hermes_estop_active":
        # The worker reads the native stop file with its own UID. A stopped
        # workspace can serve history and settings without accepting turns.
        observed_status(worker)
        require(worker["generation"] == configured["generation"], "readiness_generation_mismatch")
    else:
        matching_observations(configured, worker)


def gateway_reply(challenge, local, worker):
    """Called only after Server's UID+cgroup peer check."""
    challenge = nonce(challenge)
    state = matching_observations(local, worker)
    return {"schema": 1, "status": observed_status(state), "nonce": challenge,
            "worker_reachable": True, "execution_allowed": state["allowed"], "admission_generation": state["generation"],
            "gateway_pid": os.getpid(), "gateway_uid": os.geteuid(),
            "runtime": str(Path(__file__).resolve().parents[1])}


def frontend_probe(challenge, runtime, *, connector, gateway_uid, diagnostics=None):
    """One read-only framed RPC; no actor, job, session, project or text fields."""
    # Keep direct -I -S script entry free of candidate imports until run()
    # has verified the runtime path and inserted that immutable directory.
    from workspace_gateway.diagnostics import diagnostic_step, protocol_failure_value
    from workspace_gateway.errors import GatewayError
    with diagnostic_step(diagnostics, "frontend_challenge"):
        challenge = nonce(challenge)
    with diagnostic_step(diagnostics, "frontend_connect"):
        connection = connector()
    try:
        with diagnostic_step(diagnostics, "frontend_send"):
            connection.send({"version": 1, "op": "health", "body": {"nonce": challenge}})
        with diagnostic_step(diagnostics, "frontend_receive"):
            value = connection.receive()
    finally:
        connection.close()
    with diagnostic_step(diagnostics, "frontend_reply_envelope"):
        if not (isinstance(value, dict) and set(value) == {"ok", "result"} and value["ok"] is True):
            # The public refusal stays unchanged; only a reviewed fixed code
            # may become a private diagnostic cause. Never retain the reply.
            code = protocol_failure_value(value.get("error")) if isinstance(value, dict) else None
            if code is not None:
                raise ReadinessRefusal("readiness_gateway_unavailable") from GatewayError(code, 503)
            raise ReadinessRefusal("readiness_gateway_unavailable")
    result = value["result"]
    with diagnostic_step(diagnostics, "frontend_reply_fields"):
        require(isinstance(result, dict) and set(result) == {
            "schema", "status", "nonce", "worker_reachable", "execution_allowed", "admission_generation",
            "gateway_pid", "gateway_uid", "runtime"}, "readiness_gateway_reply_invalid")
    with diagnostic_step(diagnostics, "frontend_reply_identity"):
        expected = next((reason for reason, (status, allowed) in _STATES.items()
                         if result["status"] == status and result["execution_allowed"] is allowed), None)
        require(type(result["schema"]) is int and result["schema"] == 1
                and expected is not None and result["nonce"] == challenge
                and result["worker_reachable"] is True
                and type(result["gateway_pid"]) is int and result["gateway_pid"] > 0
                and type(result["gateway_uid"]) is int and result["gateway_uid"] == gateway_uid
                and result["runtime"] == runtime, "readiness_gateway_reply_invalid")
    with diagnostic_step(diagnostics, "frontend_generation"):
        selected = generation(result["admission_generation"])
    return {"allowed": result["execution_allowed"], "reason": expected, "generation": selected}


def _trusted_runtime(source):
    source = Path(source).absolute()
    runtime = source.parent.parent
    require(_RUNTIME.fullmatch(str(runtime)) is not None
            and source == runtime / "workspace_gateway/readiness.py", "readiness_runtime_invalid")
    for path in (source, *source.parents):
        info = path.lstat()
        expected = stat.S_ISREG(info.st_mode) if path == source else stat.S_ISDIR(info.st_mode)
        require(expected and info.st_uid == 0 and not info.st_mode & 0o022
                and (path != source or info.st_nlink == 1), "readiness_source_untrusted")
    require(Path.cwd() == runtime, "readiness_working_directory_mismatch")
    return str(runtime)


def process_identity(role, *, source=__file__):
    require(role in ROLES, "readiness_role_invalid")
    user, unit, receipt = ROLES[role]
    account, group = pwd.getpwnam(user), grp.getgrnam(user)
    require(os.getuid() == os.geteuid() == account.pw_uid
            and os.getgid() == os.getegid() == group.gr_gid, "readiness_caller_identity_mismatch")
    lines = Path("/proc/self/cgroup").read_text(encoding="ascii").splitlines()
    unified = [line[3:] for line in lines if line.startswith("0::")]
    require(unified == ["/system.slice/" + unit], "readiness_caller_cgroup_mismatch")
    invocation = os.environ.get("INVOCATION_ID", "")
    require(_INVOCATION.fullmatch(invocation) is not None, "readiness_invocation_missing")
    return {"role": role, "unit": unit, "uid": account.pw_uid, "gid": group.gr_gid,
            "invocation_id": invocation, "runtime": _trusted_runtime(source), "receipt": receipt}


def _file_identity(info):
    return info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid, info.st_nlink, info.st_mtime_ns, info.st_ctime_ns


def write_receipt(path, value, *, uid, gid):
    """Atomic private result only; reject link replacement and foreign files."""
    path = Path(path)
    parent = path.parent
    for ancestor in parent.parents:
        info = ancestor.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022,
                "readiness_receipt_parent_untrusted")
    directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    temporary = ".readiness-" + nonce(value["nonce"]) + ".tmp"
    created = False
    try:
        info = os.fstat(directory)
        require(stat.S_ISDIR(info.st_mode) and (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (uid, gid, 0o700),
                "readiness_receipt_parent_untrusted")

        def existing():
            try:
                item = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
            except FileNotFoundError:
                return None
            require(stat.S_ISREG(item.st_mode) and item.st_nlink == 1
                    and (item.st_uid, item.st_gid, stat.S_IMODE(item.st_mode)) == (uid, gid, 0o600),
                    "readiness_receipt_untrusted")
            return _file_identity(item)

        before = existing()
        data = (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()
        require(len(data) <= 16384, "readiness_receipt_too_large")
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
        created = True
        try:
            info = os.fstat(fd)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                    and (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (uid, gid, 0o600),
                    "readiness_receipt_untrusted")
            pending = memoryview(data)
            while pending:
                written = os.write(fd, pending)
                require(written > 0, "readiness_receipt_write_failed")
                pending = pending[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        require(existing() == before, "readiness_receipt_changed")
        os.replace(temporary, path.name, src_dir_fd=directory, dst_dir_fd=directory)
        created = False
        os.fsync(directory)
    finally:
        if created:
            os.unlink(temporary, dir_fd=directory)
        os.close(directory)


def run(role):
    identity = process_identity(role)
    # -I -S: add only the already verified immutable release, never CWD/PYTHONPATH.
    sys.path.insert(0, identity["runtime"])
    from workspace_gateway.admission import trusted_json
    from workspace_gateway.wire import connect
    from workspace_gateway.worker_transport import RemoteExecutor

    before = channel_policy(trusted_json)
    challenge = nonce(secrets.token_hex(32))
    if role == "gateway":
        client = RemoteExecutor(WORKER_SOCKET, grp.getgrnam("nsworkspace").gr_gid)
        worker = client.admission(None)
        check_configured_state(before, worker)
        try:
            # Uses the same validated Worker RPC as the authenticated model selector.
            profiles = client.model_catalog()
        except Exception:
            raise ReadinessRefusal("worker_model_catalog_unavailable") from None
        # An upstream catalog outage must not take the running site offline.
        # The deployer separately accepts the subscription count on initial cutover.
    else:
        worker = frontend_probe(challenge, identity["runtime"],
                                connector=lambda: connect(GATEWAY_SOCKET, grp.getgrnam("nsauth").gr_gid),
                                gateway_uid=pwd.getpwnam("nsworkspace").pw_uid)
    check_configured_state(before, worker)
    require(channel_policy(trusted_json) == before, "readiness_policy_changed")
    receipt = {"schema": 1, "kind": "workspace_admission_readiness", "role": role,
               "unit": identity["unit"], "status": observed_status(worker), "invocation_id": identity["invocation_id"],
               "runtime": identity["runtime"], "nonce": challenge, "observed_ns": time.time_ns(),
               "worker_reachable": True, "execution_allowed": worker["allowed"], "admission_generation": worker["generation"],
               "model_calls": 0}
    if role == "gateway":
        receipt["catalog_profiles"] = len(profiles)
        receipt["subscription_models"] = len({p["model"] for p in profiles if p.get("provider") == "openai-codex"})
    write_receipt(identity["receipt"], receipt, uid=identity["uid"], gid=identity["gid"])
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role", required=True, choices=tuple(ROLES))
    args = parser.parse_args(argv)
    try:
        result = run(args.role)
    except Exception as exc:
        code = str(exc) if isinstance(exc, ReadinessRefusal) else "readiness_failed"
        print(json.dumps({"status": "refused_or_failed", "reason": code, "role": args.role}))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
