"""One-off owner recordings. Speech recognition never starts a Hermes turn."""
from __future__ import annotations

import base64
import binascii
import hashlib
import http.client
import json
import os
import stat
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from pathlib import Path

from .errors import GatewayError
from .voice_timing import record as record_timing
from .schema import fields, identifier, integer, text

MAX_AUDIO = 900 * 1024
STT_MODEL = "openai/whisper-large-v3-turbo"
FORMATS = {"audio/webm": "webm", "audio/ogg": "ogg", "audio/mp4": "mp4"}


def checked_audio(encoded, mime):
    if mime not in FORMATS or not isinstance(encoded, str) or len(encoded) > 4 * ((MAX_AUDIO + 2) // 3):
        raise GatewayError("voice_invalid", 400)
    try:
        data = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise GatewayError("voice_invalid") from exc
    matches = {"audio/webm": data.startswith(bytes.fromhex("1a45dfa3")),
               "audio/ogg": data.startswith(b"OggS"),
               "audio/mp4": data[4:8] == b"ftyp"}
    if not 16 <= len(data) <= MAX_AUDIO or not matches[mime]:
        raise GatewayError("voice_invalid")
    return data


def openrouter_transcribe(data, mime, api_key, authorize, *, language="ru"):
    """Direct STT only. Never follow redirects or replay an uncertain provider POST."""
    if not api_key:
        raise GatewayError("voice_provider_unavailable", 503)
    payload = {"model": STT_MODEL, "input_audio": {
        "format": FORMATS[mime], "data": base64.b64encode(data).decode("ascii")}}
    if language is not None:
        payload["language"] = language
    body = json.dumps(payload).encode()
    with closing(http.client.HTTPSConnection("openrouter.ai", timeout=90)) as conn:
        if not authorize():
            raise GatewayError("voice_permission_unavailable", 423)
        conn.request("POST", "/api/v1/audio/transcriptions", body=body, headers={
            "Content-Type": "application/json", "Authorization": "Bearer " + api_key})
        reply = conn.getresponse()
        if reply.status != 200:
            raise GatewayError("voice_provider_failed", 503)
        raw = reply.read(262145)
    if len(raw) > 262144:
        raise GatewayError("voice_transcript_invalid", 503)
    result = json.loads(raw)
    if (not isinstance(result, dict) or result.get("error") or result.get("incomplete")
            or result.get("status") in ("partial", "incomplete", "failed")
            or result.get("finish_reason") in ("length", "error", "content_filter")):
        raise GatewayError("voice_transcript_invalid", 503)
    transcript = result.get("text")
    if isinstance(transcript, str) and not transcript.strip():
        raise GatewayError("voice_empty_transcript", 422)
    return text(transcript)


class VoiceDrafts:
    def __init__(self, directory, *, permit=None, recognize=None, recognize_live=None, archive=None):
        self.path = Path(directory) / "voice.sqlite3"
        self.archive = archive
        self.archiving = set()
        self.permit = permit
        self.recognize = recognize
        self.recognize_live = recognize_live
        self.instance = str(uuid.uuid4())
        self.lock = threading.Lock()

    def _db(self):
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_nlink != 1:
                raise GatewayError("voice_storage_unavailable", 503)
        finally:
            os.close(fd)
        db = sqlite3.connect(self.path, timeout=3)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA secure_delete=ON")
            db.execute("""CREATE TABLE IF NOT EXISTS voice(
                seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, account INTEGER NOT NULL,
                actor TEXT NOT NULL, cid TEXT NOT NULL, mime TEXT NOT NULL, digest TEXT NOT NULL,
                audio BLOB, status TEXT NOT NULL, transcript TEXT, runner TEXT, attempt INTEGER NOT NULL DEFAULT 0)""")
            # SQLite serializes concurrent upgrades of a pre-R18 spool.
            db.execute("BEGIN IMMEDIATE")
            columns = {col[1] for col in db.execute("PRAGMA table_info(voice)")}
            if "mode" not in columns:
                db.execute("ALTER TABLE voice ADD COLUMN mode TEXT NOT NULL DEFAULT 'one_off'")
            if "push_to_talk" not in columns:
                db.execute("ALTER TABLE voice ADD COLUMN push_to_talk INTEGER NOT NULL DEFAULT 0")
            if "archived" not in columns:
                db.execute("ALTER TABLE voice ADD COLUMN archived INTEGER NOT NULL DEFAULT 0")
            if "archive_retry_at" not in columns:
                db.execute("ALTER TABLE voice ADD COLUMN archive_retry_at INTEGER NOT NULL DEFAULT 0")
            db.commit()
            return db
        except BaseException:
            db.close()
            raise

    def _grant(self, actor, cid):
        if self.permit is None or self.recognize is None:
            return None
        try:
            decision = self.permit(actor, cid, "voice.transcribe")
            if (not isinstance(decision, dict) or decision.get("capability") != "voice.transcribe"
                    or decision.get("allowed") is not True):
                return None
            if decision.get("authority") == "workspace":
                return ("workspace", identifier(decision["generation"]))
            if decision.get("controller_state") in ("on", "off"):
                return ("supervisor", decision["controller_state"])
        except Exception:
            pass
        return None

    def handle(self, actor, body):
        action = body.get("action")
        if not isinstance(action, str):
            raise GatewayError("voice_invalid")
        extras = {"permission": set(), "latest": set(), "save": {"recording_id", "mime", "audio"},
                  "transcribe": {"recording_id", "expected_attempt", "repeat_uncertain"},
                  "discard": {"recording_id", "expected_attempt"}}.get(action)
        if extras is None:
            raise GatewayError("voice_invalid")
        optional = {"latest": {"recording_id"}, "save": {"mode"}}.get(action, set())
        fields(body, {"action", "conversation_id"} | extras, optional)
        cid = identifier(body["conversation_id"])
        owner = (actor.account_id, actor.actor_id, cid)
        rid = identifier(body["recording_id"]) if "recording_id" in body else None
        mode = body.get("mode", "one_off")
        if mode not in ("one_off", "conversation", "push_to_talk"):
            raise GatewayError("voice_invalid")
        grant = self._grant(actor, cid)
        available = grant is not None
        if action == "permission":
            return {"can_transcribe": available, "recording": None}
        if self.archive and not available:
            if action == "latest":
                return {"can_transcribe": False, "recording": None}
            raise GatewayError("voice_permission_unavailable", 423)
        held = mode == "push_to_talk"
        if held:
            mode = "one_off"
        if action == "discard":
            integer(body["expected_attempt"])
        if action == "transcribe":
            if not available:
                raise GatewayError("voice_permission_unavailable", 423)
            integer(body["expected_attempt"])
            if type(body["repeat_uncertain"]) is not bool:
                raise GatewayError("voice_invalid")
        data = checked_audio(body["audio"], body["mime"]) if action == "save" else None
        launch = archive_now = False
        with self.lock, closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            selection = "AND id=?" if rid else "AND mode='one_off' AND push_to_talk=0 AND status <> 'discarded'"
            row = db.execute("SELECT seq,id,digest,status,transcript,runner,attempt,archived,archive_retry_at,mode,push_to_talk "
                             "FROM voice WHERE account=? AND actor=? AND cid=? " + selection +
                             " ORDER BY seq DESC LIMIT 1", (*owner, rid) if rid else owner).fetchone()
            if action == "latest" and rid and row is None:
                raise GatewayError("not_found", 404)
            if row and row["status"] == "running" and row["runner"] != self.instance:
                db.execute("UPDATE voice SET status='uncertain' WHERE seq=?", (row["seq"],))
                row = dict(row, status="uncertain")
            if action == "discard":
                if not row:
                    raise GatewayError("not_found", 404)
                if (row["attempt"] != body["expected_attempt"]
                        or row["status"] not in {"saved","failed","uncertain","no_speech","empty_transcript","discarded"}):
                    raise GatewayError("voice_conflict", 409)
                db.execute("UPDATE voice SET audio=NULL,transcript=NULL,status='discarded' WHERE seq=?", (row["seq"],))
                row = dict(row, status="discarded", transcript=None)
            if action == "save":
                digest = hashlib.sha256(data).hexdigest()
                if row and row["id"] == rid:
                    if row["digest"] != digest or row["mode"] != mode or bool(row["push_to_talk"]) != held:
                        raise GatewayError("voice_conflict", 409)
                else:
                    pending = db.execute("SELECT count(*) FROM voice WHERE account=? AND audio IS NOT NULL",
                                         (actor.account_id,)).fetchone()[0]
                    if pending >= 3:
                        raise GatewayError("voice_storage_full", 409)
                    if db.execute("SELECT 1 FROM voice WHERE id=?", (rid,)).fetchone():
                        raise GatewayError("voice_conflict", 409)
                    if mode == "one_off" and not held and db.execute(
                        "SELECT 1 FROM voice WHERE account=? AND actor=? AND cid=? AND mode='one_off' AND push_to_talk=0 "
                        "AND status NOT IN ('ready','discarded') LIMIT 1", owner
                    ).fetchone():
                        raise GatewayError("voice_conflict", 409)
                    db.execute("INSERT INTO voice(id,account,actor,cid,mime,digest,audio,mode,push_to_talk,status) "
                               "VALUES(?,?,?,?,?,?,?,?,?,'saved')", (rid, *owner, body["mime"], digest, data, mode, int(held)))
                    row = {"id": rid, "status": "saved", "transcript": None, "attempt": 0}
            if action == "transcribe":
                if not row or row["id"] != rid:
                    raise GatewayError("not_found", 404)
                current = row["attempt"] == body["expected_attempt"]
                if current and row["status"] in {"failed", "uncertain", "no_speech", "empty_transcript"} and not body["repeat_uncertain"]:
                    raise GatewayError("voice_repeat_required", 409)
                if current and row["status"] in {"saved", "failed", "uncertain", "no_speech", "empty_transcript"}:
                    if self.archive:
                        self.archive.check()
                    db.execute("UPDATE voice SET status='running', attempt=attempt+1, runner=? WHERE seq=?", (self.instance, row["seq"]))
                    row = dict(row, status="running", attempt=row["attempt"] + 1)
                    launch = True
            if row and row["status"] == "archive_pending" and self.archive:
                archive_now = (action == "transcribe" or time.time() >= row["archive_retry_at"])
            if row and row["status"] == "ready" and row["transcript"] and not self.archive:
                db.execute("UPDATE voice SET audio=NULL WHERE id=? AND audio IS NOT NULL", (row["id"],))
        if launch:
            threading.Thread(target=self._run, args=(actor, cid, rid, grant), daemon=True, name="workspace-voice").start()
        if archive_now:
            self._start_archive(row["id"])
        transcript = row["transcript"] if row and row["status"] == "ready" else None
        if row and row["status"] == "ready" and self.archive and row["archived"]:
            transcript = self.archive.read(actor, cid, row["id"])
        if self.archive and self._grant(actor, cid) != grant:
            return {"can_transcribe": False, "recording": None}
        return {"can_transcribe": available, "recording": (None if not row else {
            "id": row["id"], "status": row["status"], "transcript": transcript, "attempt": row["attempt"]})}

    def verified_live_transcript(self, actor, cid, rid):
        """Bind the presentation hint to an owned, archived live-mode recording."""
        initial_grant = self._grant(actor, cid)
        if not initial_grant:
            raise GatewayError("speech_not_live", 409)
        with closing(sqlite3.connect(self.path.absolute().as_uri() + "?mode=ro", uri=True, timeout=3)) as db:
            row = db.execute("SELECT transcript,archived FROM voice WHERE id=? AND account=? AND actor=? AND cid=? "
                             "AND status='ready' AND mode='conversation' AND push_to_talk=0",
                             (rid, actor.account_id, actor.actor_id, cid)).fetchone()
        if row is None:
            raise GatewayError("speech_not_live", 409)
        value = self.archive.read(actor, cid, rid) if self.archive and row[1] else row[0]
        if not isinstance(value, str) or not value.strip() or self._grant(actor, cid) != initial_grant:
            raise GatewayError("speech_not_live", 409)
        return value

    def _start_archive(self, rid):
        # Only retries canonical persistence. Recognition is never repeated here.
        with self.lock:
            if rid in self.archiving:
                return
            self.archiving.add(rid)
        threading.Thread(target=self._archive, args=(rid,), daemon=True, name="voice-archive").start()

    def _archive(self, rid):
        try:
            with closing(self._db()) as db:
                row = db.execute(
                    "SELECT id AS recording_id,account AS account_id,actor AS actor_id,cid AS conversation_id,"
                    "mode,mime,digest AS source_sha256,transcript FROM voice WHERE id=? AND status='archive_pending'",
                    (rid,)
                ).fetchone()
            if row is None:
                return
            record = dict(row, provider="openrouter", model=STT_MODEL)
            self.archive.put(record)
            with closing(self._db()) as db, db:
                db.execute("UPDATE voice SET status='ready',archived=1,audio=NULL,transcript=NULL "
                           "WHERE id=? AND status='archive_pending' AND transcript=?", (rid, row["transcript"]))
        except Exception:
            # Retain both the original and the recognized text across a restart.
            with closing(self._db()) as db, db:
                db.execute("UPDATE voice SET archive_retry_at=? WHERE id=? AND status='archive_pending'",
                           (int(time.time()) + 15, rid))
        finally:
            with self.lock:
                self.archiving.discard(rid)

    def _run(self, actor, cid, rid, grant):
        def allowed():
            return grant is not None and self._grant(actor, cid) == grant
        status, transcript = "uncertain", None
        try:
            with closing(self._db()) as db:
                row = db.execute("SELECT audio,mime,mode FROM voice WHERE id=? AND runner=? AND status='running'",
                                 (rid, self.instance)).fetchone()
            if row is None:
                return
            if not allowed():
                raise GatewayError("voice_permission_unavailable", 423)
            recognize = self.recognize
            if row["mode"] == "conversation" and self.recognize_live is not None:
                recognize = self.recognize_live
            recognition_started = time.monotonic()
            transcript = text(recognize(row["audio"], row["mime"], allowed))
            if row["mode"] == "conversation":
                record_timing("stt_recognized", rid, recognition_started)
            status = "archive_pending" if self.archive else "ready"
        except GatewayError as exc:
            status = {"voice_permission_unavailable": "saved", "voice_empty_transcript": "empty_transcript"}.get(exc.code, "failed")
        except Exception:
            pass
        with closing(self._db()) as db, db:
            db.execute("UPDATE voice SET status=?,transcript=? WHERE id=? AND runner=? AND status='running'",
                       (status, transcript, rid, self.instance))
        if status == "archive_pending":
            self._start_archive(rid)
        if status == "ready":
            with closing(self._db()) as db, db:
                db.execute("UPDATE voice SET audio=NULL WHERE id=? AND status='ready' AND transcript=?",
                           (rid, transcript))


def native_recognizer(settings, *, language="ru"):
    def recognize(data, mime, allow):
        # Use the installed profile's resolver without bootstrapping Hermes or opening any session.
        import sys
        from .native_adapter import native_preflight
        native_preflight(settings)
        for path in (settings.code_root, settings.dependency_site_packages):
            if str(path) not in sys.path:
                sys.path.append(str(path))
        from tools.tool_backend_helpers import resolve_provider_secret
        key = resolve_provider_secret("OPENROUTER_API_KEY", "openrouter")
        return openrouter_transcribe(data, mime, key, allow, language=language)
    return recognize
