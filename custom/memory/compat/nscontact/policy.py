"""Backend operation gates. Contact-model output cannot grant permissions."""
from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path
import stat

from .config import load_config, validate_config


class PolicyDenied(RuntimeError):
    pass


def _row(row, names):
    return dict(row) if isinstance(row, Mapping) else dict(zip(names, row))


def external_gate(path: str | None) -> dict:
    if path is None:
        # The existing global controller is a separate E3 acceptance. The
        # contact service's root-owned enabled flag is still mandatory below.
        return {"external_controller": "not_integrated"}
    try:
        p = Path(path)
        st = p.lstat()
        if not stat.S_ISREG(st.st_mode) or st.st_uid != 0 or st.st_mode & 0o022 or st.st_size > 4096:
            raise PolicyDenied("unsafe_external_gate")
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, 'r', encoding='utf-8') as stream:
            opened = os.fstat(stream.fileno())
            if ((opened.st_dev, opened.st_ino, opened.st_mtime_ns) !=
                    (st.st_dev, st.st_ino, st.st_mtime_ns) or opened.st_uid != 0
                    or opened.st_mode & 0o022):
                raise PolicyDenied('external_gate_changed_during_read')
            raw = stream.read(4097)
            if len(raw) > 4096:
                raise PolicyDenied('oversized_external_gate')
            value = json.loads(raw)
        if not isinstance(value, dict) or value.get("enabled") is not True:
            raise PolicyDenied("external_gate_off")
        return {"external_controller": "enabled", "external_gate_revision": value.get("revision")}
    except (OSError, ValueError, TypeError) as exc:
        raise PolicyDenied("external_gate_unavailable") from exc


def guard(db, owner: int, peer: int, mode: str, *, config: dict | None = None) -> dict:
    cfg = load_config() if config is None else validate_config(config)
    if mode not in ("primary", "secondary", "reply", "compression", "delivery"):
        raise PolicyDenied("invalid_operation_mode")
    if not cfg["enabled"]:
        raise PolicyDenied("contact_handler_disabled")
    if mode in ("primary", "secondary", "compression") and not cfg["compression_enabled"]:
        raise PolicyDenied("compression_paused")
    if mode in ("reply", "delivery") and not cfg["replies_enabled"]:
        raise PolicyDenied("replies_paused")
    gate = external_gate(cfg["external_gate_path"])
    row = db.execute("""SELECT c.policy,c.history_enabled,c.auto_send_enabled,c.category,
            e.paused,e.revision AS executor_revision
        FROM public.contacts c JOIN public.nscontact_executors e
        USING(owner_tg_user_id,peer_tg_user_id)
        WHERE c.owner_tg_user_id=%s AND c.peer_tg_user_id=%s""", (owner, peer)).fetchone()
    if row is None:
        raise PolicyDenied("unregistered_contact_handler")
    value = _row(row, ("policy", "history_enabled", "auto_send_enabled", "category", "paused", "executor_revision"))
    if value["policy"] != "draft_only" or value["history_enabled"] is not True:
        raise PolicyDenied("contact_access_disabled")
    if value["paused"]:
        raise PolicyDenied("contact_handler_paused")
    # This release generates and publishes drafts only. An enabled future
    # auto-send flag does not silently gain a delivery implementation here.
    return dict(value, **gate, mode=mode, handler_enabled=True)

