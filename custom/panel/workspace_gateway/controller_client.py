"""Read root-managed scoped voice permissions, independently of model credentials."""
import json
import os
import secrets
import socket
import stat
import struct
from threading import Event
from pathlib import Path

from .errors import GatewayError
from .schema import identifier, json_load
from .settings import worker_config

SOCKET = Path("/run/hermes_ext-hermes-control/status.sock")


def read_decision(actor, conversation_id, capability):
    """One decision per check. No cached authority, tokens, audio or message text."""
    if capability != "voice.transcribe":
        return {}
    try:
        request = {"schema": 1, "action": "check", "capability": capability, "nonce": secrets.token_hex(16),
                   "account_id": actor.account_id, "actor_id": actor.actor_id,
                   "conversation_id": identifier(conversation_id)}
        for parent in SOCKET.parents:
            st = parent.lstat()
            if not stat.S_ISDIR(st.st_mode) or st.st_uid != 0 or st.st_mode & 0o022:
                return {}
        st = SOCKET.lstat()
        if not stat.S_ISSOCK(st.st_mode) or st.st_uid != 0 or st.st_mode & 0o002:
            return {}
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(0.5)
            conn.connect(os.fspath(SOCKET))
            pid, uid, _ = struct.unpack("3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            if pid < 1 or uid != 0:
                return {}
            conn.sendall(json.dumps(request, separators=(",", ":")).encode() + b"\n")
            with conn.makefile("rb") as reader:
                line = reader.readline(4097)
            if len(line) > 4096 or not line.endswith(b"\n"):
                return {}
            return bound_decision(request, json_load(line))
    except (OSError, ValueError, GatewayError, TypeError, KeyError):
        return {}


def bound_decision(request, answer):
    if not isinstance(answer, dict) or set(answer) != {"check", "controller_state", "allowed"}:
        return {}
    binding = answer["check"]
    if (not isinstance(binding, dict) or set(binding) != set(request)
            or any(type(binding[k]) is not type(v) or binding[k] != v for k, v in request.items())
            or answer["controller_state"] not in ("on", "off") or answer["allowed"] is not True):
        return {}
    return {"controller_state": answer["controller_state"], "capability": request["capability"], "allowed": True}


class VoicePermission:
    """Only explicit owner requests can use the configured Workspace STT provider."""

    def __init__(self, config_path, admission, *, config_reader=worker_config,
                 supervisor=read_decision, supervisor_directory=SOCKET.parent):
        self.config_path = config_path
        self.admission = admission
        self.config_reader = config_reader
        self.supervisor = supervisor
        self.supervisor_directory = supervisor_directory
        self.supervisor_observed = Event()

    def __call__(self, actor, cid, capability):
        if capability != "voice.transcribe":
            return {}
        try:
            identifier(cid)
            config = self.config_reader(self.config_path)
            if actor not in config["actors"]:
                return {}
            mode = config.get("voice_transcription", "supervisor")
            if mode == "supervisor":
                self.supervisor_observed.set()
                return self.supervisor(actor, cid, capability)
            if mode != "openrouter_on_request":
                return {}
            channel = self.admission(None)
            if channel.get("reason") != "workspace_chat" or channel.get("allowed") is not True:
                return {}
            generation = identifier(channel["generation"])

            # A configured external authority can veto the local grant. Keep
            # requiring it if its socket directory disappears mid-activation.
            try:
                self.supervisor_directory.lstat()
            except FileNotFoundError:
                pass
            else:
                self.supervisor_observed.set()
            if self.supervisor_observed.is_set():
                decision = self.supervisor(actor, cid, capability)
                if (decision.get("allowed") is not True or decision.get("capability") != capability
                        or decision.get("controller_state") not in ("on", "off")):
                    return {}
            return {"authority": "workspace", "allowed": True, "capability": capability, "generation": generation}
        except (OSError, ValueError, TypeError, KeyError, AttributeError, GatewayError):
            return {}
