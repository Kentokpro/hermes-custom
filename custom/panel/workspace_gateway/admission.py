"""Root-owned admission for the Workspace channel and bounded diagnostic permits.
"""
from __future__ import annotations

import hashlib
import os
import stat
import time
from pathlib import Path

from .diagnostics import diagnostic_step
from .errors import GatewayError
from .schema import fields, identifier, integer, json_load, principal


def trusted_json(path: Path, *, owner_uid=0) -> dict:
    path = Path(path)
    if not path.is_absolute():
        raise GatewayError("unsafe_configuration", 503)
    for parent in path.parents:
        info = parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != owner_uid or info.st_mode & 0o022:
            raise GatewayError("unsafe_configuration", 503)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != owner_uid or before.st_mode & 0o022
                or before.st_nlink != 1 or before.st_size > 262144):
            raise GatewayError("unsafe_configuration", 503)
        raw = os.read(fd, 262145)
        after = os.fstat(fd)
        if len(raw) != before.st_size or (before.st_mtime_ns, before.st_ctime_ns) != (after.st_mtime_ns, after.st_ctime_ns):
            raise GatewayError("configuration_changed", 503)
        return json_load(raw)
    finally:
        os.close(fd)


class Admission:
    """Worker-side permit: the worker can inspect Hermes ESTOP with its real UID."""
    def __init__(self, path: Path, estop: Path, *, loader=trusted_json, clock=time.time, tool_mode="deny_all",
                 diagnostics=None, actors=(), execution_enabled=False):
        self.actors = frozenset(actors)
        self.execution_enabled = execution_enabled
        self.path, self.estop, self.loader, self.clock = Path(path), Path(estop), loader, clock
        self.diagnostics = diagnostics
        self.tool_mode = tool_mode
        self.permit_mode = {"deny_all": "bounded_native_probe", "native": "native_execution"}.get(tool_mode)

    def _allows_chat_job(self, job, generation):
        if job is None:
            return True  # Capability observation only. No job is accepted on this path.
        context = job.context
        identifier(context.get("client_request_id"))
        return (job.actor in self.actors and context.get("source") == "workspace_web"
                and context.get("type") == "text" and context.get("execution_scope") == "text_chat"
                and context.get("verified_account_id") == job.actor.account_id
                and context.get("verified_actor_id") == job.actor.actor_id
                and context.get("request_id") == identifier(job.request_id)
                and context.get("conversation_id") == identifier(job.conversation_id)
                and context.get("admission_generation") == generation)

    def __call__(self, job=None):
        denied = {"allowed": False, "reason": "admission_unavailable", "generation": None}
        try:
            with diagnostic_step(self.diagnostics, "admission_policy_read"):
                policy = self.loader(self.path)
            with diagnostic_step(self.diagnostics, "admission_policy_validate"):
                fields(policy, {"schema", "mode", "generation"}, {"expires_at", "probe"})
                if type(policy["schema"]) is not int or policy["schema"] != 1:
                    return denied
                generation = identifier(policy["generation"])
                denied["generation"] = generation
                mode = policy["mode"]
                if mode == "closed":
                    return {**denied, "reason": "execution_not_authorized"}
                if mode == "workspace_chat":
                    fields(policy, {"schema", "mode", "generation"})
                    if (generation == "00000000-0000-0000-0000-000000000000"
                            or self.tool_mode != "native" or self.execution_enabled is not True or not self.actors):
                        return {**denied, "reason": "policy_not_approved"}
                    allowed_job = self._allows_chat_job(job, generation)
                elif mode == self.permit_mode and self.permit_mode is not None:
                    expires = integer(policy["expires_at"])
                    if not self.clock() < expires <= self.clock() + 1800:
                        return {**denied, "reason": "permit_expired"}
                    probe = policy["probe"]
                    fields(probe, {"actor", "conversation_id", "client_request_id", "text_sha256", "tool_mode"})
                    actor = principal(probe["actor"])
                    identifier(probe["conversation_id"])
                    identifier(probe["client_request_id"])
                    if probe["tool_mode"] != self.tool_mode or len(probe["text_sha256"]) != 64:
                        return denied
                    allowed_job = job is None or (
                        job.actor == actor and job.conversation_id == probe["conversation_id"]
                        and hashlib.sha256(job.text.encode()).hexdigest() == probe["text_sha256"]
                        and job.context.get("admission_generation") == generation
                        and job.context.get("client_request_id") == probe["client_request_id"])
                else:
                    return {**denied, "reason": "policy_not_approved"}
            with diagnostic_step(self.diagnostics, "admission_estop_check"):
                # EACCES or a missing Hermes home must never be treated as a clear stop.
                try:
                    self.estop.lstat()
                except FileNotFoundError:
                    self.estop.parent.stat()
                else:
                    return {**denied, "reason": "hermes_estop_active"}
            if not allowed_job:
                return {**denied, "reason": "request_outside_permit"}
            return {"allowed": True, "reason": mode, "generation": generation}
        except (OSError, ValueError, TypeError, KeyError, AttributeError, GatewayError):
            return denied


class CombinedAdmission:
    """Gateway observes both root intent and fresh worker admission; it cannot bypass either."""
    def __init__(self, policy_path: Path, worker, *, loader=trusted_json, diagnostics=None):
        self.path, self.worker, self.loader = Path(policy_path), worker, loader
        self.diagnostics = diagnostics

    def __call__(self, job=None):
        denied = {"allowed": False, "reason": "admission_unavailable", "generation": None}
        try:
            with diagnostic_step(self.diagnostics, "admission_policy_read"):
                policy = self.loader(self.path)
            with diagnostic_step(self.diagnostics, "admission_policy_validate"):
                fields(policy, {"schema", "mode", "generation"}, {"expires_at", "probe"})
                if type(policy["schema"]) is not int or policy["schema"] != 1:
                    return denied
                generation = identifier(policy["generation"])
                if policy["mode"] == "closed":
                    return {**denied, "reason": "execution_not_authorized", "generation": generation}
                if policy["mode"] == "workspace_chat":
                    fields(policy, {"schema", "mode", "generation"})
                elif policy["mode"] not in {"bounded_native_probe", "native_execution"}:
                    return {**denied, "reason": "policy_not_approved", "generation": generation}
            with diagnostic_step(self.diagnostics, "admission_worker_probe"):
                remote = self.worker.admission(job)
            with diagnostic_step(self.diagnostics, "admission_policy_validate"):
                if (policy["mode"] == "workspace_chat" and remote.get("allowed") is False
                        and remote.get("reason") == "hermes_estop_active" and remote.get("generation") == generation):
                    return {**denied, "reason": "hermes_estop_active", "generation": generation}
                if (remote.get("allowed") is not True or remote.get("generation") != generation
                        or remote.get("reason") != policy["mode"]):
                    return {**denied, "generation": generation}
                if job is not None and job.context.get("admission_generation") != generation:
                    return {**denied, "generation": generation, "reason": "permit_changed"}
            return {"allowed": True, "reason": policy["mode"], "generation": generation}
        except Exception:
            return denied
