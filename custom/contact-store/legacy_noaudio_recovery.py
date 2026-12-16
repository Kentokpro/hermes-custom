"""Pinned inspection of legacy no-audio labels using the existing STT session.

No model calls, transcript writes, STT state resets, automatic retries, or source
deletions. The ordinary nsbridge role already owns the required write grants.
"""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import time
import uuid

from psycopg.types.json import Jsonb

from media_diagnostics import confirmed_no_audio

_IMPORTED_SOURCE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
_STAMPED_PROCESS = None


REASON = "legacy_no_audio_verification"
VERSION = "legacy-noaudio-verification-v1"
PINS_SHA256 = ''
GUARD_BODY_SHA256 = ''
PINS_FILE = Path(__file__).with_name("legacy_noaudio_pins.json")
ORIGINAL_ROOT = Path("/var/lib/hermes_ext/telegram-bridge/stt-legacy-noaudio-originals")
RESERVE_BYTES = 1024**3
OWNER = __HC_ACCOUNT_A__
PEERS = frozenset((__HC_PEER_A__, __HC_PEER_B__, __HC_PEER_C__))
# This allowlist is disjoint from the readiness gate's historical STT waiver
# scope (Vasya/Konstantin). nsbridge has no access to that separate waiver API;
# do not broaden its grants or pretend to validate that API under this role.
HISTORICAL_STT_WAIVER_PEERS = frozenset()
assert PEERS.isdisjoint(HISTORICAL_STT_WAIVER_PEERS)
DEPENDENCY_HASHES = {}


class RecoveryError(ValueError):
    """Fixed safe error code; never include Telegram references or message text."""


def first(row):
    if row is None:
        return None
    return next(iter(row.values())) if isinstance(row, Mapping) else row[0]


def parse_time(value):
    result = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise RecoveryError("invalid_pin_timestamp")
    return result


def load_pins(path=PINS_FILE):
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != PINS_SHA256:
        raise RecoveryError("pin_manifest_changed")
    document = json.loads(raw)
    if document.get("version") != VERSION or len(document.get("sources", ())) != 147:
        raise RecoveryError("invalid_pin_manifest")
    result = {}
    for pin in document["sources"]:
        ids = (pin.get("owner_tg_user_id"), pin.get("peer_tg_user_id"), pin.get("message_id"), pin.get("tg_message_id"))
        if any(type(value) is not int or value <= 0 for value in ids):
            raise RecoveryError("invalid_pin_identity")
        if pin["owner_tg_user_id"] != OWNER or pin["peer_tg_user_id"] not in PEERS:
            raise RecoveryError("pin_outside_authorized_scope")
        if pin["message_id"] in result:
            raise RecoveryError("duplicate_pin")
        if not re.fullmatch("[0-9a-f]{64}", pin.get("source_fingerprint", "")):
            raise RecoveryError("invalid_pin_fingerprint")
        if pin.get("state") != "skipped_no_audio" or pin.get("last_error_type") != "no_audio_stream":
            raise RecoveryError("invalid_pin_state")
        if type(pin.get("attempts")) is not int or pin["attempts"] < 0:
            raise RecoveryError("invalid_pin_attempts")
        parse_time(pin["updated_at"])
        result[pin["message_id"]] = pin
    return result


SOURCE_SQL = """SELECT jsonb_build_object(
    'message_id',m.id,'owner_tg_user_id',m.owner_tg_user_id,
    'peer_tg_user_id',m.peer_tg_user_id,'tg_message_id',m.tg_message_id,
    'media_type',m.media_type,'history_enabled',c.history_enabled,'policy',c.policy,
    'state',j.state,'last_error_type',j.last_error_type,'attempts',j.attempts,'updated_at',j.updated_at,
    'source_fingerprint',encode(sha256(convert_to(jsonb_build_array(m.tg_message_id,
        m.media_type,m.body,m.direction,extract(epoch from m.sent_at))::text,'UTF8')),'hex'),
    'transcript_exists',EXISTS(SELECT FROM public.message_transcripts t
        WHERE t.message_id=m.id AND btrim(COALESCE(t.transcript,''))<>''),
    'verified_outcome',public.hermes_ext_stt_no_audio_outcome(m.id),
    'terminal_evidence_exists',EXISTS(SELECT FROM public.hermes_ext_stt_terminal_evidence e WHERE e.message_id=m.id),
    'empty_excluded',public.hermes_ext_stt_empty_excluded(m.id))
    FROM public.conversation_messages m
    JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
    JOIN public.stt_jobs j ON j.message_id=m.id
    WHERE m.id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s"""


def inspect_pin(db, pin, *, lock=False):
    sql = SOURCE_SQL + (" FOR SHARE OF m,j" if lock else "")
    source = first(db.execute(sql, (pin["message_id"], pin["owner_tg_user_id"], pin["peer_tg_user_id"])).fetchone())
    if source is None:
        raise RecoveryError("source_unavailable")
    if not source["history_enabled"] or source["policy"] != "draft_only":
        raise RecoveryError("source_permission_revoked")
    for key in ("message_id", "owner_tg_user_id", "peer_tg_user_id", "tg_message_id", "source_fingerprint"):
        if source[key] != pin[key]:
            raise RecoveryError("source_changed")
    if source["media_type"] not in ("video", "video_note"):
        raise RecoveryError("source_media_kind_changed")
    for key in ("state", "last_error_type", "attempts"):
        if source[key] != pin[key]:
            raise RecoveryError("stt_result_changed")
    if parse_time(source["updated_at"]) != parse_time(pin["updated_at"]):
        raise RecoveryError("stt_result_changed")
    if source["verified_outcome"] is not None:
        raise RecoveryError("source_already_verified")
    if source["terminal_evidence_exists"]:
        raise RecoveryError("terminal_evidence_requires_review")
    if source["transcript_exists"]:
        raise RecoveryError("transcript_requires_review")
    if source["empty_excluded"]:
        raise RecoveryError("source_already_excluded")
    return source


def source_matches_telegram(db, pin, message, media_type):
    """Reject changed captions/dates/directions before sync has imported them.

    Body text is compared inside PostgreSQL; it is not returned or logged.
    The media-kind order matches sync_worker.message_kind for audio/video.
    """
    kind = next((name for name in ("voice", "video_note", "audio", "video") if getattr(message, name, None)), None)
    if kind is None:
        mime = (getattr(getattr(message, "document", None), "mime_type", None) or "").split(";", 1)[0].strip().lower()
        kind = "video" if mime.startswith("video/") else "audio" if mime.startswith("audio/") else None
    if kind != media_type:
        raise RecoveryError("telegram_media_kind_changed")
    if not hasattr(message, "date") or not hasattr(message, "out") or not hasattr(message, "message"):
        raise RecoveryError("telegram_metadata_incomplete")
    matched = first(db.execute("""SELECT EXISTS(SELECT FROM public.conversation_messages m
        WHERE m.id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
          AND m.tg_message_id=%s AND m.media_type=%s AND m.sent_at=%s
          AND m.direction=%s AND COALESCE(m.body,'')=%s)""",
        (pin["message_id"], pin["owner_tg_user_id"], pin["peer_tg_user_id"], pin["tg_message_id"],
         media_type, message.date, "outgoing" if message.out else "incoming", message.message or "")).fetchone())
    if not matched:
        raise RecoveryError("telegram_source_changed")


def diagnostic_row(db, message_id):
    return first(db.execute("""SELECT jsonb_build_object('state',state,'requested_reason',requested_reason,
        'requested_source_fingerprint',requested_source_fingerprint,'attempts',attempts,
        'error_type',error_type,'lease_token',lease_token,'evidence',evidence)
        FROM public.hermes_ext_stt_diagnostic_jobs WHERE message_id=%s""", (message_id,)).fetchone())


def plan(db, pins):
    result = []
    for mid, pin in sorted(pins.items()):
        item = {"message_id": mid, "peer_tg_user_id": pin["peer_tg_user_id"], "tg_message_id": pin["tg_message_id"]}
        try:
            inspect_pin(db, pin)
            item["source_status"] = "pinned_unverified_no_audio"
        except RecoveryError as error:
            item["source_status"] = str(error)
        previous = diagnostic_row(db, mid)
        item["diagnostic"] = None if previous is None else {key: previous[key] for key in ("state", "requested_reason", "attempts", "error_type")}
        item["queueable"] = item["source_status"] == "pinned_unverified_no_audio" and previous is None
        result.append(item)
    return result


def enqueue(db, pins, selected):
    """Atomic explicit opt-in. Never resets or replaces an existing diagnostic."""
    if first(db.execute("SELECT current_user").fetchone()) != "nsbridge":
        raise RecoveryError("nsbridge_role_required")
    require_loaded_runtime()
    require_database_contract(db)
    if not selected or len(set(selected)) != len(selected) or any(mid not in pins for mid in selected):
        raise RecoveryError("invalid_pin_selection")
    # Serialize this narrow enqueue operation, independently of STT's session lock.
    db.execute("SELECT pg_advisory_xact_lock(hashtextextended('hermes_ext:legacy-noaudio:enqueue:v1',0))")
    # A scoped installer/rollback holds this same fence while replacing sync
    # code. A CLI which waited for it must re-attest after the wait as well.
    require_loaded_runtime()
    require_database_contract(db)
    for mid in selected:
        pin = pins[mid]
        inspect_pin(db, pin, lock=True)
        if diagnostic_row(db, mid) is not None:
            raise RecoveryError("diagnostic_already_exists_review_required")
    for mid in selected:
        pin = pins[mid]
        db.execute("""INSERT INTO public.hermes_ext_stt_diagnostic_jobs
            (message_id,requested_reason,requested_source_fingerprint,diagnostic_version,state,evidence)
            VALUES(%s,%s,%s,'media-evidence-v1','pending',%s)""",
            (mid, REASON, pin["source_fingerprint"], Jsonb({"verification_version": VERSION,
             "pins_sha256": PINS_SHA256, "provider_called": False, "job_state_changed": False,
             "automatic_retry": False, "stage": "explicitly_queued", "source_pin": pin})))
    db.commit()
    return {"status": "queued", "count": len(selected), "message_ids": selected,
            "model_calls": 0, "telegram_calls_by_cli": 0, "stt_jobs_changed": False,
            "execution": "Existing sync/STT diagnostic loop may process queued items."}


def ensure_session_lock(db):
    locked = first(db.execute("""SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
        AND pid=pg_backend_pid() AND classid=0 AND objid=730303014 AND granted)""").fetchone())
    if not locked:
        raise RecoveryError("stt_session_lock_required")


def require_database_contract(db):
    row = first(db.execute("""SELECT jsonb_build_object(
        'owner',pg_catalog.pg_get_userbyid(p.proowner),'definer',p.prosecdef,
        'body_sha256',pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p.prosrc,'UTF8')),'hex'),
        'caller_can_execute',pg_catalog.has_function_privilege(current_user,p.oid,'EXECUTE'),
        'enabled',t.tgenabled,'search_path',p.proconfig,
        'trigger_type',t.tgtype,'trigger_qual',t.tgqual::text,'trigger_args',t.tgnargs)
        FROM pg_catalog.pg_trigger t
        JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid
        JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
        WHERE t.tgrelid='public.hermes_ext_stt_terminal_evidence'::regclass
          AND t.tgname='hermes_ext_guard_legacy_noaudio_proof'
          AND n.nspname='public' AND p.proname='hermes_ext_guard_legacy_noaudio_proof'
          AND NOT t.tgisinternal""").fetchone())
    if (row is None or row["owner"] != "hermes_ext_app" or row["definer"] is not True
            or row["body_sha256"] != GUARD_BODY_SHA256 or row["caller_can_execute"] is not False
            or row["enabled"] != "O" or row["search_path"] != ["search_path=pg_catalog, public"]
            or row["trigger_type"] != 7 or row["trigger_qual"] is not None or row["trigger_args"] != 0):
        raise RecoveryError("legacy_publication_guard_not_installed")


def check_lease(db, pin, token, *, lock=False):
    sql = """SELECT requested_reason,requested_source_fingerprint,state,lease_token,attempts
        FROM public.hermes_ext_stt_diagnostic_jobs WHERE message_id=%s""" + (" FOR UPDATE" if lock else "")
    row = db.execute(sql, (pin["message_id"],)).fetchone()
    values = list(row.values()) if isinstance(row, Mapping) else row
    if not values or tuple(values[:3]) != (REASON, pin["source_fingerprint"], "running") or str(values[3]) != str(token) or values[4] != 1:
        raise RecoveryError("diagnostic_lease_changed")


def checkpoint(db, pin, token, evidence, stage):
    evidence["stage"] = stage
    evidence.setdefault("events", []).append({"stage": stage, "at": datetime.now(timezone.utc).isoformat()})
    check_lease(db, pin, token, lock=True)
    db.execute("UPDATE public.hermes_ext_stt_diagnostic_jobs SET evidence=%s,updated_at=now() WHERE message_id=%s",
               (Jsonb(evidence), pin["message_id"]))
    db.commit()


def private_attempt(root, mid, token):
    root = Path(root)
    if not root.is_absolute() or any(p.is_symlink() for p in (root, *root.parents)):
        raise RecoveryError("original_root_symlink")
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise RecoveryError("original_root_permissions")
    token = str(uuid.UUID(str(token)))
    target = root / (str(mid) + "-" + token)
    target.mkdir(mode=0o700, exist_ok=False)
    fsync_directory(root)
    return target


def fsync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def process_identity(pid):
    if type(pid) is not int or pid <= 0:
        raise RecoveryError("invalid_runtime_pid")
    proc = Path("/proc") / str(pid)
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    argv = (proc / "cmdline").read_bytes().split(b"\0")
    cwd = (proc / "cwd").resolve(strict=True)
    expected_script = Path(__file__).with_name("sync_worker.py").resolve()
    is_sync = any((cwd / os.fsdecode(arg)).resolve() == expected_script for arg in argv if arg)
    return {"pid": pid, "start_ticks": int(fields[19]), "uid": proc.stat().st_uid,
            "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "is_sync_worker": is_sync}


def current_runtime_hashes():
    parent = Path(__file__).parent
    result = {}
    for name in ("legacy_noaudio_recovery.py", "stt_diagnostics.py", *DEPENDENCY_HASHES):
        path = parent / name
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise RecoveryError("runtime_file_not_trusted")
        result[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    if any(result[name] != digest for name, digest in DEPENDENCY_HASHES.items()):
        raise RecoveryError("runtime_dependency_changed")
    return result


def validate_runtime_stamp(stamp, observed, installed_hashes, uid):
    if stamp.get("version") != VERSION or stamp.get("pins_sha256") != PINS_SHA256:
        raise RecoveryError("runtime_contract_changed")
    if not observed.get("is_sync_worker") or observed.get("uid") != uid:
        raise RecoveryError("runtime_process_not_sync")
    if any(stamp.get(key) != observed.get(key) for key in ("pid", "start_ticks", "boot_id", "uid")):
        raise RecoveryError("runtime_process_changed")
    if stamp.get("source_hashes") != installed_hashes:
        raise RecoveryError("runtime_modules_not_reloaded")
    return stamp


def record_loaded_runtime():
    """Only new loaded sync code can publish this marker; no DB/API access."""
    global _STAMPED_PROCESS
    import stt_diagnostics as diagnostics
    observed = process_identity(os.getpid())
    if not observed["is_sync_worker"]:
        return False
    identity = (observed["pid"], observed["start_ticks"], observed["boot_id"])
    if identity == _STAMPED_PROCESS:
        return True
    hashes = current_runtime_hashes()
    loaded = dict(hashes)
    loaded["legacy_noaudio_recovery.py"] = _IMPORTED_SOURCE_SHA256
    loaded["stt_diagnostics.py"] = diagnostics._IMPORTED_SOURCE_SHA256
    stamp = {**observed, "version": VERSION, "pins_sha256": PINS_SHA256,
             "source_hashes": loaded, "recorded_at": datetime.now(timezone.utc).isoformat()}
    validate_runtime_stamp(stamp, observed, hashes, os.geteuid())
    root = ORIGINAL_ROOT
    info = root.lstat()
    if root.is_symlink() or not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise RecoveryError("original_root_permissions")
    path = root / ("runtime-" + str(observed["pid"]) + "-" + str(observed["start_ticks"]) + ".json")
    write_manifest(path, stamp)
    pointer = root / (".runtime-current-" + uuid.uuid4().hex)
    write_manifest(pointer, stamp)
    os.replace(pointer, root / "runtime-current.json")
    fsync_directory(root)
    _STAMPED_PROCESS = identity
    return True


def require_loaded_runtime():
    path = ORIGINAL_ROOT / "runtime-current.json"
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_size > 32768:
            raise RecoveryError("runtime_marker_permissions")
        stamp = json.loads(path.read_text())
        return validate_runtime_stamp(stamp, process_identity(stamp.get("pid")), current_runtime_hashes(), os.geteuid())
    except (OSError, ValueError, KeyError, TypeError) as error:
        if isinstance(error, RecoveryError):
            raise
        raise RecoveryError("new_sync_runtime_not_verified") from None


def write_manifest(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(value, stream, ensure_ascii=False, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    fsync_directory(Path(path).parent)


def secure_download(path, attempt):
    path = Path(path)
    if path.parent != attempt or path.is_symlink():
        raise RecoveryError("download_path_outside_attempt")
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
        raise RecoveryError("download_file_permissions")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        opened = os.fstat(fd)
        if (opened.st_ino, opened.st_dev, opened.st_size) != (info.st_ino, info.st_dev, info.st_size):
            raise RecoveryError("download_file_changed")
        os.fchmod(fd, 0o600)
        os.fsync(fd)
        digest = hashlib.sha256()
        with os.fdopen(os.dup(fd), "rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
    finally:
        os.close(fd)
    fsync_directory(attempt)
    return path, info.st_size, digest.hexdigest()


def inspection_outcome(inspection, digest, expected_size, media_type):
    if type(inspection.get("actual_size")) is not int or type(inspection.get("expected_size")) is not int:
        raise RecoveryError("inspection_size_missing")
    if inspection["actual_size"] != expected_size or inspection["expected_size"] != expected_size:
        raise RecoveryError("incomplete_download")
    outcome = confirmed_no_audio(inspection, source_sha256=digest, media_type=media_type)
    # Any audio track stays blocked, including digital silence. The pinned STT
    # outcome is no_audio_stream, and this task never rewrites it to another one.
    if outcome != "no_audio_stream":
        raise RecoveryError("audio_present_requires_review" if inspection.get("audio_streams") else "inspection_incomplete_requires_review")
    return outcome


def publish(db, pin, token, identity, digest, inspection, evidence):
    """Append actual proof + finish the lease atomically; STT row is untouched."""
    require_database_contract(db)
    db.execute("SET LOCAL lock_timeout='5s'")
    check_lease(db, pin, token, lock=True)
    source = inspect_pin(db, pin, lock=True)
    outcome = inspection_outcome(inspection, digest, identity[1], source["media_type"])
    proof = dict(inspection, legacy_noaudio_verification={"version": VERSION,
        "pins_sha256": PINS_SHA256, "lease_token": str(token)})
    db.execute("""INSERT INTO public.hermes_ext_stt_terminal_evidence
        (message_id,source_sha256,source_fingerprint,document_id,expected_size_bytes,outcome,inspection)
        VALUES(%s,%s,%s,%s,%s,%s,%s)""",
        (pin["message_id"], digest, pin["source_fingerprint"], identity[0], identity[1], outcome, Jsonb(proof)))
    evidence.update(stage="verified_no_audio_published", terminal_outcome=outcome,
                    terminal_evidence_saved=True, automatic_retry=False)
    db.execute("""UPDATE public.hermes_ext_stt_diagnostic_jobs SET state='inspected',lease_token=NULL,
        evidence=%s,error_type=NULL,retry_after=NULL,finished_at=now(),updated_at=now()
        WHERE message_id=%s AND state='running' AND lease_token=%s""",
        (Jsonb(evidence), pin["message_id"], token))
    if first(db.execute("SELECT public.hermes_ext_stt_no_audio_outcome(%s)", (pin["message_id"],)).fetchone()) != "no_audio_stream":
        raise RecoveryError("published_proof_not_accepted")
    db.commit()


def reconcile_publication(db, mid, fingerprint):
    """Read persisted completion after an ambiguous commit acknowledgement."""
    row = diagnostic_row(db, mid)
    if (row is None or row["state"] != "inspected" or row["requested_reason"] != REASON
            or row["requested_source_fingerprint"] != fingerprint
            or row["evidence"].get("terminal_evidence_saved") is not True
            or row["evidence"].get("pins_sha256") != PINS_SHA256):
        return False
    accepted = first(db.execute("SELECT public.hermes_ext_stt_no_audio_outcome(%s)", (mid,)).fetchone())
    return accepted == "no_audio_stream"


async def process_claim(tg, db, owner, claimed):
    """Called only by the existing diagnostic dispatcher after durable claim."""
    import stt_diagnostics as diagnostics
    from telethon.errors import FloodWaitError
    mid, reason, fingerprint, previous_attempts, token = claimed
    evidence = {"diagnostic_version": diagnostics.VERSION, "verification_version": VERSION,
                "requested_reason": REASON, "source_fingerprint": fingerprint,
                "pins_sha256": PINS_SHA256, "provider_called": False, "job_state_changed": False,
                "automatic_retry": False, "terminal_evidence_saved": False}
    attempt = None
    try:
        ensure_session_lock(db)
        if reason != REASON or previous_attempts != 0:
            raise RecoveryError("prior_attempt_requires_review")
        pin = load_pins().get(mid)
        if pin is None or pin["owner_tg_user_id"] != owner or pin["source_fingerprint"] != fingerprint:
            raise RecoveryError("source_not_pinned")
        source = inspect_pin(db, pin)
        check_lease(db, pin, token)
        require_database_contract(db)
        db.commit()
        attempt = private_attempt(ORIGINAL_ROOT, mid, token)
        evidence["retained_attempt_path"] = str(attempt)
        evidence["source_pin"] = pin
        write_manifest(attempt / "request.json", {**evidence, "pin": pin, "lease_token": str(token)})
        checkpoint(db, pin, token, evidence, "telegram_identity_read_started")
        message = await tg.get_messages(pin["peer_tg_user_id"], ids=pin["tg_message_id"])
        identity = diagnostics.telegram_identity(message, pin["peer_tg_user_id"], pin["tg_message_id"])
        source_matches_telegram(db, pin, message, source["media_type"])
        inspect_pin(db, pin)
        evidence.update(document_id=identity[0], expected_size=identity[1], media_type=source["media_type"])
        if shutil.disk_usage(attempt).free < identity[1] + RESERVE_BYTES:
            raise RecoveryError("storage_reserve")
        checkpoint(db, pin, token, evidence, "download_started")
        path, trace = await diagnostics.download_with_evidence(tg, message, str(attempt / "raw.media"),
            db, mid, owner, source["media_type"], identity, fingerprint,
            stage="diagnostic", timeout=diagnostics.DOWNLOAD_TIMEOUT)
        if not path:
            raise RecoveryError("download_failed")
        path, actual_size, digest = await asyncio.to_thread(secure_download, path, attempt)
        evidence.update(original_path=str(path), actual_size=actual_size, source_sha256=digest, download_trace=trace)
        write_manifest(attempt / "download.json", evidence)
        if actual_size != identity[1]:
            diagnostics.record_download_mismatch(db, mid, owner, source["media_type"], identity[0],
                identity[1], actual_size, trace, fingerprint, stage="diagnostic")
            raise RecoveryError("incomplete_download")
        # Identity is checked both after download and after full local decode.
        latest = await tg.get_messages(pin["peer_tg_user_id"], ids=pin["tg_message_id"])
        if diagnostics.telegram_identity(latest, pin["peer_tg_user_id"], pin["tg_message_id"]) != identity:
            raise RecoveryError("telegram_identity_changed")
        inspect_pin(db, pin)
        source_matches_telegram(db, pin, latest, source["media_type"])
        checkpoint(db, pin, token, evidence, "original_retained_identity_confirmed")
        inspection = await diagnostics.inspect_local(path, identity[1])
        evidence["media_inspection"] = inspection
        write_manifest(attempt / "inspection.json", inspection)
        inspection_outcome(inspection, digest, identity[1], source["media_type"])
        latest = await tg.get_messages(pin["peer_tg_user_id"], ids=pin["tg_message_id"])
        if diagnostics.telegram_identity(latest, pin["peer_tg_user_id"], pin["tg_message_id"]) != identity:
            raise RecoveryError("telegram_identity_changed")
        inspect_pin(db, pin)
        source_matches_telegram(db, pin, latest, source["media_type"])
        _, final_size, final_digest = await asyncio.to_thread(secure_download, path, attempt)
        if final_size != actual_size or final_digest != digest:
            raise RecoveryError("retained_source_changed")
        publish(db, pin, token, identity, digest, inspection, evidence)
        return {"status": "inspected", "message_id": mid, "result": "verified_no_audio_stream",
                "model_calls": 0, "stt_jobs_changed": False, "original_retained": True}
    except asyncio.CancelledError:
        # Do not convert cancellation into an automatic redownload. If the DB is
        # unavailable, next claim_one marks this interrupted mode blocked instead.
        db.rollback()
        evidence["stage"] = "interrupted_review_required"
        try:
            diagnostics.finish(db, mid, token, "blocked", evidence, "interrupted_review_required", owner=owner)
        except Exception:
            db.rollback()
        raise
    except Exception as error:
        db.rollback()
        if reconcile_publication(db, mid, fingerprint):
            db.commit()
            return {"status": "inspected", "message_id": mid, "result": "verified_no_audio_stream",
                    "reconciled_after_commit_error": True, "model_calls": 0, "stt_jobs_changed": False}
        if isinstance(error, FloodWaitError):
            tg._ns_flood_until = max(getattr(tg, "_ns_flood_until", 0), time.monotonic() + int(error.seconds) + 5)
            code = "FloodWaitError"
        else:
            code = str(error) if isinstance(error, (RecoveryError, diagnostics.DiagnosticError)) else type(error).__name__
        if not re.fullmatch("[A-Za-z0-9_]{1,80}", code):
            code = "diagnostic_failed_requires_review"
        evidence.update(stage="blocked_review_required", error_type=code)
        if attempt is not None:
            # All downloaded bytes, including incomplete ones, remain in this
            # private attempt directory. No cleanup or source replacement occurs.
            try:
                write_manifest(attempt / "failure.json", evidence)
            except (OSError, ValueError):
                evidence["failure_manifest_write_failed"] = True
        state = "cancelled" if code in ("source_already_verified", "source_already_excluded") else "blocked"
        diagnostics.finish(db, mid, token, state, evidence, code, owner=owner)
        return {"status": state, "message_id": mid, "error_type": code,
                "model_calls": 0, "automatic_retry": False, "stt_jobs_changed": False}
