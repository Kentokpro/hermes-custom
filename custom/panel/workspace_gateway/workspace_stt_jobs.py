"""Durable, source-neutral ledger for approved Workspace speech recognition."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import re
import logging
import signal
import threading
import stat
import sys
import uuid
from decimal import Decimal, ROUND_CEILING

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(1, "/opt/hermes_ext/contact-store")
from material_description_contract import canonical
from material_description_outcomes import (
    atomic_json,
    private_directory,
    read_json,
    sync_directory,
)

SPOOL = Path("/var/lib/hermes_ext/bot-documents/.media-pending")
RECEIPTS = Path("/var/lib/hermes_ext/bot-documents/.media-outcomes")
MODEL = "openai/whisper-large-v3-turbo"
PIPELINE = "workspace-stt-v1"
PROVIDER = "openrouter"
STT_LOCK = 730303014
MAINTENANCE_LOCK = 730303016


class SourceError(ValueError):
    pass


def connect():
    return psycopg.connect(
        "dbname=hermes_ext host=/var/run/postgresql",
        row_factory=dict_row,
        options="-c statement_timeout=30000",
    )


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def safe_id(value):
    return str(uuid.UUID(str(value)))


def reason_code(value, default):
    code = str(value)
    return code if re.fullmatch("[a-z][a-z0-9_]{0,100}", code) else default


@contextmanager
def source_fd(source, *, spool=None):
    spool = Path(spool or SPOOL)
    for folder in (spool.parent, spool):
        st = folder.lstat()
        if (
            not stat.S_ISDIR(st.st_mode)
            or st.st_uid != os.geteuid()
            or stat.S_IMODE(st.st_mode) != 0o700
        ):
            raise SourceError("stt_spool_directory_untrusted")
    if any(p.is_symlink() for p in (spool, *spool.parents)):
        raise SourceError("stt_spool_path_untrusted")
    directory = os.open(spool, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        name = safe_id(source["source_id"])
        fd = os.open(
            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        try:
            before = os.fstat(fd)
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_uid != os.geteuid()
                or stat.S_IMODE(before.st_mode) != 0o600
                or before.st_nlink != 1
                or before.st_size != source["size_bytes"]
                or (
                    "inode" in source
                    and (before.st_dev, before.st_ino)
                    != (source["device"], source["inode"])
                )
            ):
                raise SourceError("stt_temp_identity_changed")
            with os.fdopen(os.dup(fd), "rb") as stream:
                if (
                    hashlib.file_digest(stream, "sha256").hexdigest()
                    != source["source_sha256"]
                ):
                    raise SourceError("stt_temp_hash_mismatch")
            after = os.fstat(fd)
            name_stat = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if (after.st_mtime_ns, after.st_ctime_ns, after.st_size) != (
                before.st_mtime_ns,
                before.st_ctime_ns,
                before.st_size,
            ) or (name_stat.st_dev, name_stat.st_ino) != (before.st_dev, before.st_ino):
                raise SourceError("stt_temp_changed_during_verification")
            yield spool / name, before, directory
        finally:
            os.close(fd)
    finally:
        os.close(directory)


def covered_plan(media, segments):
    duration = int(
        (Decimal(str(media.duration_s)) * 1000).to_integral_value(
            rounding=ROUND_CEILING
        )
    )
    bounds = {
        track.index: (track.start_ms, track.start_ms + track.length_ms)
        for track in media.tracks
    }
    if (
        not bounds
        or len(bounds) != len(media.tracks)
        or any(
            start < 0 or end <= start or end > duration + 1
            for start, end in bounds.values()
        )
    ):
        raise SourceError("stt_invalid_audio_track_bounds")
    next_ms = {index: start for index, (start, end) in bounds.items()}
    result = []
    for i, seg in enumerate(segments):
        si = seg.stream_index
        if not all(
            type(v) is int for v in (si, seg.index, seg.start_ms, seg.end_ms)
        ) or (
            i != seg.index
            or si not in bounds
            or seg.start_ms != next_ms[si]
            or seg.end_ms <= seg.start_ms
            or seg.end_ms > bounds[si][1]
        ):
            raise SourceError("stt_segment_coverage_invalid")
        next_ms[si] = seg.end_ms
        result.append(
            dict(
                segment_index=i,
                stream_index=si,
                start_ms=seg.start_ms,
                end_ms=seg.end_ms,
            )
        )
    if any(next_ms[si] != end for si, (_start, end) in bounds.items()):
        raise SourceError("stt_segment_plan_truncated")
    return result, duration


class SpeechJobs:
    def __init__(
        self, connection=connect, *, transport=None, spool=None, receipts=None
    ):
        self.connect = connection
        self.spool = Path(spool or SPOOL)
        self.receipts = Path(receipts or RECEIPTS)
        self.transport = transport

    @property
    def engine(self):
        if self.transport is None:
            import workspace_stt_transport

            self.transport = workspace_stt_transport
        return self.transport

    def saved_tokens(self):
        if not self.receipts.exists():
            return []
        private_directory(self.receipts)
        return [
            uuid.UUID(p.stem)
            for p in self.receipts.glob("*.json")
            if re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", p.stem)
        ]

    def listing(self, excluded=()):
        with self.connect() as db:
            saved = self.saved_tokens()
            if saved:
                row = db.execute(
                    """SELECT p.job_id,min(s.occurrence_id::text) AS occurrence_id
                    FROM public.hermes_ext_workspace_stt_segments p JOIN public.hermes_ext_workspace_stt_sources s USING(job_id)
                    WHERE p.claim_token=ANY(%s::uuid[]) AND NOT p.job_id=ANY(%s::uuid[])
                    GROUP BY p.job_id ORDER BY p.job_id LIMIT 1""",
                    (saved, list(excluded)),
                ).fetchone()
            else:
                row = None
            if row is None:
                row = db.execute(
                    """SELECT j.job_id,min(s.occurrence_id::text) AS occurrence_id
              FROM public.hermes_ext_workspace_stt_jobs j JOIN public.hermes_ext_workspace_stt_sources s USING(job_id)
              WHERE NOT (j.job_id=ANY(%s::uuid[]))
               AND (j.state IN ('pending','running') AND (j.retry_after IS NULL OR j.retry_after<=now())
                OR (j.state='complete' AND s.state IN ('retained','published','cleanup_intent')))
              GROUP BY j.job_id ORDER BY j.updated_at,min(s.updated_at),j.job_id LIMIT 1""",
                    (list(excluded),),
                ).fetchone()
        return dict(
            status="ok",
            items=[]
            if not row
            else [
                dict(
                    source_kind="workspace_stt",
                    job_id=str(row["job_id"]),
                    occurrence_id=row["occurrence_id"],
                )
            ],
        )

    @staticmethod
    def job(db, key, lock=False):
        row = db.execute(
            "SELECT * FROM public.hermes_ext_workspace_stt_jobs WHERE job_id=%s"
            + (" FOR UPDATE" if lock else ""),
            (key,),
        ).fetchone()
        if row is None or (row["provider"], row["model"], row["pipeline"]) != (
            PROVIDER,
            MODEL,
            PIPELINE,
        ):
            raise SourceError("stt_job_or_profile_changed")
        return row

    @staticmethod
    def sources(db, job):
        # Resolve the original accepted Web principal on every dispatch.
        return db.execute(
            """SELECT s.*,u.account_id,u.actor_id,u.conversation_id,j.source_sha256,j.size_bytes
          FROM public.hermes_ext_workspace_stt_sources s JOIN public.hermes_ext_workspace_stt_jobs j USING(job_id)
          JOIN public.hermes_ext_file_occurrences o ON o.occurrence_id=s.occurrence_id AND o.source_kind='workspace'
          JOIN public.hermes_ext_file_upload_jobs u ON u.occurrence_id=o.occurrence_id AND u.upload_id::text=o.source_ref
          WHERE s.job_id=%s AND u.state='registered' AND u.actor_id=o.actor_id AND u.account_id=o.account_ref
          AND u.conversation_id::text=o.conversation_ref
          AND s.source_kind='workspace_upload' AND u.upload_id=s.source_id AND o.object_key='sha256:'||j.source_sha256
          ORDER BY s.created_at,s.source_id""",
            (job["job_id"],),
        ).fetchall()

    @staticmethod
    def scope(source):
        return (
            int(source["account_id"]),
            source["actor_id"],
            str(source["conversation_id"]),
        )

    def status(self, db, job, state, reason=None, delay=None):
        db.execute(
            """UPDATE public.hermes_ext_workspace_stt_jobs SET state=%s,reason=%s,
            retry_after=CASE WHEN %s::integer IS NULL THEN NULL ELSE now()+make_interval(secs=>%s) END,
            updated_at=now() WHERE job_id=%s""",
            (state, reason, delay, delay, job["job_id"]),
        )
        db.execute(
            """UPDATE public.hermes_ext_file_occurrences o SET source_status=%s,updated_at=now()
            FROM public.hermes_ext_workspace_stt_sources s
            WHERE s.job_id=%s AND s.source_kind='workspace_upload' AND s.state='retained'
            AND o.occurrence_id=s.occurrence_id""",
            ("stt_" + state, job["job_id"]),
        )

    def eligible(self, job):
        with self.connect() as db:
            sources = self.sources(db, job)
        denied = False
        for source in sources:
            if source["state"] != "retained":
                continue
            if not self.engine.authorize_source(*self.scope(source)):
                denied = True
                continue
            try:
                with source_fd(source, spool=self.spool):
                    pass
            except (OSError, SourceError):
                continue
            return source
        with self.connect() as db:
            self.status(
                db,
                job,
                "pending" if denied else "failed",
                "stt_permission_unavailable"
                if denied
                else "stt_verified_temporary_source_unavailable",
                30 if denied else None,
            )
        return None

    def install_plan(self, job, source, path):
        same_source = job["plan"] is not None and job["plan"].get("source_id") == str(
            source["source_id"]
        )
        if same_source:
            media = self.engine.restore_media(job["plan"]["media"])
        else:
            media = self.engine.probe_media(
                path,
                expected_sha256=job["source_sha256"],
                expected_size=job["size_bytes"],
            )
        if media.terminal_reason:
            if job["plan"] is not None and job["plan"]["ranges"]:
                raise SourceError("stt_saved_plan_changed")
            if media.terminal_reason not in ("digital_silence", "no_audio_stream"):
                raise SourceError("stt_unverified_audio_absence")
            with self.connect() as db:
                db.execute(
                    "UPDATE public.hermes_ext_workspace_stt_jobs SET plan=%s,segment_count=0 WHERE job_id=%s",
                    (
                        Jsonb(
                            dict(
                                source_id=str(source["source_id"]),
                                media=self.engine.serialize_media(media),
                                ranges=[],
                            )
                        ),
                        job["job_id"],
                    ),
                )
                self.status(
                    db,
                    job,
                    "no_audio",
                    "no_audio_stream"
                    if media.terminal_reason == "no_audio_stream"
                    else "no_recognizable_speech",
                )
            return None, []
        segments = list(self.engine.plan_segments(media))
        ranges, duration = covered_plan(media, segments)
        if job["plan"] is not None and job["plan"]["ranges"] != ranges:
            raise SourceError("stt_saved_plan_changed")
        if job["plan"] is None:
            with self.connect() as db:
                db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_jobs SET plan=%s,segment_count=%s,duration_ms=%s,
                    state='running',reason=NULL,updated_at=now() WHERE job_id=%s""",
                    (
                        Jsonb(
                            dict(
                                source_id=str(source["source_id"]),
                                media=self.engine.serialize_media(media),
                                ranges=ranges,
                            )
                        ),
                        len(ranges),
                        duration,
                        job["job_id"],
                    ),
                )
                with db.cursor() as cur:
                    cur.executemany(
                        """INSERT INTO public.hermes_ext_workspace_stt_segments
                        (job_id,segment_index,stream_index,start_ms,end_ms) VALUES(%s,%s,%s,%s,%s)""",
                        [
                            (
                                job["job_id"],
                                r["segment_index"],
                                r["stream_index"],
                                r["start_ms"],
                                r["end_ms"],
                            )
                            for r in ranges
                        ],
                    )
        elif not same_source:
            with self.connect() as db:
                db.execute(
                    "UPDATE public.hermes_ext_workspace_stt_jobs SET plan=%s,updated_at=now() WHERE job_id=%s",
                    (
                        Jsonb(
                            dict(
                                source_id=str(source["source_id"]),
                                media=self.engine.serialize_media(media),
                                ranges=ranges,
                            )
                        ),
                        job["job_id"],
                    ),
                )
        return media, segments

    def receipt_path(self, token):
        private_directory(self.receipts, create=True)
        return self.receipts / (safe_id(token) + ".json")

    @staticmethod
    def value(result, name, default=None):
        return getattr(result, name, default)

    def perform(self, job, source, path, media, segment):
        token = uuid.uuid4()
        request = digest(
            canonical(
                [
                    str(job["job_id"]),
                    job["source_sha256"],
                    job["size_bytes"],
                    PIPELINE,
                    MODEL,
                    segment.index,
                    segment.stream_index,
                    segment.start_ms,
                    segment.end_ms,
                ]
            )
        )
        dispatched = False

        def before_dispatch():
            nonlocal dispatched
            if dispatched:
                raise SourceError("stt_duplicate_dispatch")
            if not self.engine.authorize_source(*self.scope(source)):
                raise SourceError("stt_permission_unavailable")
            with source_fd(source, spool=self.spool):
                pass
            with self.connect() as db:
                current = self.job(db, job["job_id"], lock=True)
                if current["state"] not in ("pending", "running") or source[
                    "source_id"
                ] not in (
                    s["source_id"]
                    for s in self.sources(db, current)
                    if s["state"] == "retained"
                ):
                    raise SourceError("stt_source_no_longer_current")
                changed = db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_segments SET state='dispatched',
                    claim_token=%s,source_id=%s,request_sha256=%s,dispatched_at=now()
                    WHERE job_id=%s AND segment_index=%s AND state='pending' RETURNING claim_token""",
                    (token, source["source_id"], request, job["job_id"], segment.index),
                ).fetchone()
                if not changed:
                    raise SourceError("stt_segment_already_claimed")
            dispatched = True

        receipt = self.receipt_path(token)
        try:
            native = self.engine.get_native_stt_context(*self.scope(source))
            result = self.engine.transcribe_segment(
                path,
                media,
                segment,
                api_key=native,
                model=MODEL,
                before_dispatch=before_dispatch,
            )
        except Exception as exc:
            code = reason_code(getattr(exc, "code", str(exc)), "stt_transport_failed")
            if not dispatched:
                transient = code in (
                    "stt_permission_unavailable",
                    "permission_denied",
                    "stt_secret_unavailable",
                    "stt_scope_denied",
                    "source_permission_denied",
                    "workspace_authority_unavailable",
                    "native_stt_credential_unavailable",
                    "managed_runtime_unavailable",
                )
                with self.connect() as db:
                    self.status(
                        db,
                        job,
                        "pending" if transient else "failed",
                        code,
                        30 if transient else None,
                    )
                return dict(status="blocked", error_type=code)
            packet = dict(
                state="unknown",
                reason="stt_unknown_after_dispatch",
                text="",
                provider_called=True,
                cost_usd=None,
                provider_request_id=None,
                segment_sha256=None,
            )
        else:
            cost = self.value(result, "cost_usd")
            packet = dict(
                state=result.state,
                reason=self.value(result, "reason"),
                text=self.value(result, "text", "") or "",
                provider_called=self.value(result, "provider_called", dispatched),
                cost_usd=None if cost is None else str(cost),
                provider_request_id=self.value(result, "provider_request_id"),
                segment_sha256=self.value(result, "segment_sha256"),
            )
            if str(self.value(result, "start_ms", segment.start_ms)) != str(
                segment.start_ms
            ) or str(self.value(result, "end_ms", segment.end_ms)) != str(
                segment.end_ms
            ):
                packet.update(
                    state="unknown" if dispatched else "partial",
                    text="",
                    reason="stt_reported_range_mismatch",
                )
        if not dispatched:
            if (
                packet["state"] != "no_speech"
                or packet["reason"] != "digital_silence"
                or packet["provider_called"]
            ):
                raise SourceError("stt_unfenced_result")
            # Local digital silence is proven by the existing decoder; no paid
            # attempt or invented zero-dollar provider receipt is created.
            with self.connect() as db:
                db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_segments SET state='no_speech',reason='digital_silence',
                    segment_sha256=%s,source_id=%s,finished_at=now() WHERE job_id=%s AND segment_index=%s AND state='pending'""",
                    (
                        packet["segment_sha256"],
                        source["source_id"],
                        job["job_id"],
                        segment.index,
                    ),
                )
            return {"status": "local_silence"}
        packet.update(
            claim_token=str(token),
            job_id=str(job["job_id"]),
            source_sha256=job["source_sha256"],
            segment_index=segment.index,
            request_sha256=request,
        )
        atomic_json(receipt, packet)
        return self.apply_receipt(job, packet, receipt)

    @staticmethod
    def discard_committed_receipt(path):
        # The database is authoritative once committed. A failed unlink/fsync is
        # retried by the receipt reconciler and can never invalidate paid work.
        try:
            path.unlink(missing_ok=True)
            sync_directory(path.parent)
        except OSError:
            return False
        return True

    def apply_receipt(self, job, packet, path):
        with self.connect() as db:
            seg = db.execute(
                """SELECT * FROM public.hermes_ext_workspace_stt_segments WHERE job_id=%s AND claim_token=%s
                    AND segment_index=%s AND request_sha256=%s FOR UPDATE""",
                (
                    job["job_id"],
                    packet["claim_token"],
                    packet["segment_index"],
                    packet["request_sha256"],
                ),
            ).fetchone()
            if (
                not seg
                or packet["source_sha256"] != job["source_sha256"]
                or packet["job_id"] != str(job["job_id"])
                or type(packet.get("provider_called")) is not bool
            ):
                raise SourceError("stt_receipt_identity_mismatch")
            if seg["state"] not in ("dispatched", "unknown"):
                if not (
                    (
                        seg["state"] == "pending"
                        and packet.get("provider_called") is False
                        and packet.get("reason") == "source_permission_denied"
                    )
                    or (
                        seg["state"] in ("done", "partial", "rejected")
                        and str(seg["transcript"]) == (packet.get("text") or "")
                        and seg["segment_sha256"] == packet.get("segment_sha256")
                    )
                ):
                    raise SourceError("stt_receipt_existing_segment_mismatch")
                removed = self.discard_committed_receipt(path)
                return {
                    "status": "already_saved" if removed else "receipt_cleanup_pending"
                }
            if packet.get("provider_called") is False:
                if (
                    packet.get("state") != "rejected"
                    or packet.get("reason") != "source_permission_denied"
                ):
                    raise SourceError("stt_no_dispatch_proof_missing")
                db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_segments SET state='pending',dispatched_at=NULL,
                    reason='source_permission_denied' WHERE claim_token=%s""",
                    (seg["claim_token"],),
                )
                self.status(db, job, "pending", "source_permission_denied", 30)
                db.commit()
                removed = self.discard_committed_receipt(path)
                return {
                    "status": "permission_changed_before_post"
                    if removed
                    else "receipt_cleanup_pending"
                }
            state = {
                "complete": "done",
                "partial": "partial",
                "rejected": "rejected",
                "unknown": "unknown",
            }.get(packet["state"], "unknown")
            reason = reason_code(packet.get("reason") or state, state)
            text = packet.get("text") or ""
            sha = packet.get("segment_sha256")
            if state == "done" and (
                not text.strip()
                or not isinstance(sha, str)
                or not re.fullmatch("[0-9a-f]{64}", sha)
            ):
                state = "partial"
                reason = "stt_invalid_success_receipt"
            cost = (
                Decimal(packet["cost_usd"])
                if packet.get("cost_usd") is not None
                else None
            )
            if cost is not None and (not cost.is_finite() or cost < 0):
                raise SourceError("stt_invalid_usage_receipt")
            db.execute(
                """UPDATE public.hermes_ext_workspace_stt_segments SET state=%s,transcript=%s,reason=%s,
                segment_sha256=%s,cost_usd=%s,provider_request_id=%s,finished_at=now() WHERE claim_token=%s""",
                (
                    state,
                    text,
                    reason,
                    sha,
                    cost,
                    packet.get("provider_request_id"),
                    seg["claim_token"],
                ),
            )
            db.execute(
                """UPDATE public.hermes_ext_workspace_stt_jobs j SET known_cost_usd=q.cost,unpriced_segments=q.unpriced,updated_at=now()
                FROM (SELECT coalesce(sum(cost_usd),0) AS cost,count(*) FILTER (WHERE dispatched_at IS NOT NULL AND
                  cost_usd IS NULL) AS unpriced FROM public.hermes_ext_workspace_stt_segments WHERE job_id=%s) q WHERE j.job_id=%s""",
                (job["job_id"], job["job_id"]),
            )
            if state != "done":
                self.status(
                    db,
                    job,
                    "unknown"
                    if state == "unknown"
                    else "partial"
                    if state == "partial"
                    or db.execute(
                        "SELECT 1 FROM public.hermes_ext_workspace_stt_segments WHERE job_id=%s AND state='done' LIMIT 1",
                        (job["job_id"],),
                    ).fetchone()
                    else "failed",
                    reason,
                )
            elif job["state"] == "unknown":
                self.status(db, job, "running")
        # A committed segment is now its own durable receipt. No copies of the
        # original or of complete transcript bodies are left in the filesystem.
        removed = self.discard_committed_receipt(path)
        return {"status": state if removed else "receipt_cleanup_pending"}

    def finalize(self, db, job):
        job = self.job(db, job["job_id"], lock=True)
        rows = db.execute(
            """SELECT segment_index,stream_index,start_ms,end_ms,state,transcript,reason FROM
            public.hermes_ext_workspace_stt_segments WHERE job_id=%s ORDER BY segment_index FOR SHARE""",
            (job["job_id"],),
        ).fetchall()
        if (
            not job["plan"]
            or len(rows) != job["segment_count"]
            or not rows
            or len(rows) != len(job["plan"]["ranges"])
        ):
            self.status(db, job, "partial", "stt_missing_required_segment")
            return
        for row, expected in zip(rows, job["plan"]["ranges"]):
            if {
                k: row[k]
                for k in ("segment_index", "stream_index", "start_ms", "end_ms")
            } != expected or (
                row["state"] not in ("done", "no_speech")
                or (row["state"] == "done" and not row["transcript"].strip())
                or (row["state"] == "no_speech" and row["reason"] != "digital_silence")
            ):
                self.status(db, job, "partial", "stt_segment_coverage_incomplete")
                return
        transcript = "\n".join(
            r["transcript"].strip() for r in rows if r["state"] == "done"
        )
        if not transcript:
            self.status(db, job, "no_audio", "no_recognizable_speech")
            return
        db.execute(
            """UPDATE public.hermes_ext_workspace_stt_jobs SET state='complete',transcript=%s,
            transcript_sha256=%s,reason=NULL,updated_at=now() WHERE job_id=%s""",
            (transcript, digest(transcript), job["job_id"]),
        )

    def publish(self, db, job, source):
        if (
            job["state"] != "complete"
            or not job["transcript"]
            or digest(job["transcript"]) != job["transcript_sha256"]
        ):
            raise SourceError("stt_publish_missing_verified_transcript")
        if source["source_kind"] == "workspace_upload":
            object_key = "sha256:" + job["source_sha256"]
            db.execute(
                "SELECT object_key FROM public.hermes_ext_file_objects WHERE object_key=%s FOR UPDATE",
                (object_key,),
            )
            if not db.execute(
                """SELECT 1 FROM public.hermes_ext_file_derivatives WHERE object_key=%s AND source_sha256=%s
                AND kind='transcript' AND complete AND structured_content->>'stt_job_id'=%s""",
                (object_key, job["source_sha256"], str(job["job_id"])),
            ).fetchone():
                db.execute(
                    """INSERT INTO public.hermes_ext_file_derivatives (object_key,source_sha256,kind,version,state,
                    method,method_version,model,complete,structured_content,created_by_kind,created_by_id)
                    SELECT %s,%s,'transcript',coalesce(max(version),0)+1,'complete','speech_transcription',%s,%s,true,
                    %s,'workspace_stt',%s FROM public.hermes_ext_file_derivatives WHERE object_key=%s AND kind='transcript'""",
                    (
                        object_key,
                        job["source_sha256"],
                        PIPELINE,
                        MODEL,
                        Jsonb(
                            dict(
                                stt_job_id=str(job["job_id"]),
                                source_sha256=job["source_sha256"],
                                transcript_sha256=job["transcript_sha256"],
                                total_chars=len(job["transcript"]),
                                segment_count=job["segment_count"],
                            )
                        ),
                        str(source["source_id"]),
                        object_key,
                    ),
                )
        db.execute(
            """UPDATE public.hermes_ext_workspace_stt_sources SET state='published',verified_result_sha256=%s,
            updated_at=now() WHERE source_id=%s AND state='retained'""",
            (job["transcript_sha256"], source["source_id"]),
        )

    def cleanup(self, job, source):
        # Published text and every completed segment must have committed before
        # the separate cleanup-intent transaction can remove one temporary inode.
        with self.connect() as db:
            current = self.job(db, job["job_id"], lock=True)
            selected = db.execute(
                "SELECT * FROM public.hermes_ext_workspace_stt_sources WHERE source_id=%s FOR UPDATE",
                (source["source_id"],),
            ).fetchone()
            if (
                current["state"] != "complete"
                or current["transcript_sha256"] != selected["verified_result_sha256"]
                or (digest(current["transcript"]) != selected["verified_result_sha256"])
            ):
                raise SourceError("stt_cleanup_result_unverified")
            checked = db.execute(
                """SELECT count(*) AS total,
                count(*) FILTER(WHERE ((s.state='done' AND length(btrim(s.transcript))>0)
                    OR (s.state='no_speech' AND s.reason='digital_silence')) AND
                    (j.plan->'ranges'->s.segment_index) = jsonb_build_object('segment_index',s.segment_index,
                    'stream_index',s.stream_index,'start_ms',s.start_ms,'end_ms',s.end_ms)) AS matching,
                encode(sha256(convert_to(string_agg(s.transcript,E'\\n' ORDER BY s.segment_index)
                    FILTER(WHERE s.state='done'),'UTF8')),'hex') AS transcript_sha256
                FROM public.hermes_ext_workspace_stt_segments s JOIN public.hermes_ext_workspace_stt_jobs j USING(job_id)
                WHERE s.job_id=%s""",
                (job["job_id"],),
            ).fetchone()
            if (
                checked["matching"] != current["segment_count"]
                or checked["total"] != current["segment_count"]
                or not checked["total"]
                or checked["transcript_sha256"] != selected["verified_result_sha256"]
            ):
                raise SourceError("stt_cleanup_coverage_changed")
            if (
                source["source_kind"] == "workspace_upload"
                and not db.execute(
                    """SELECT 1 FROM public.hermes_ext_file_derivatives
                WHERE object_key=%s AND kind='transcript' AND state='complete' AND complete AND
                structured_content->>'stt_job_id'=%s AND structured_content->>'transcript_sha256'=%s""",
                    (
                        "sha256:" + job["source_sha256"],
                        str(job["job_id"]),
                        current["transcript_sha256"],
                    ),
                ).fetchone()
            ):
                raise SourceError("stt_cleanup_missing_catalog_result")
            if selected["state"] == "published":
                with source_fd(source, spool=self.spool):
                    pass
                db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_sources SET state='cleanup_intent',
                    updated_at=now() WHERE source_id=%s""",
                    (source["source_id"],),
                )
                return {"status": "cleanup_intent"}
            if selected["state"] != "cleanup_intent":
                return {"status": "cleanup_state_changed"}
            removal = "verified_own_temp_removed"
            try:
                with source_fd(source, spool=self.spool) as (_, st, directory):
                    actual = os.stat(
                        safe_id(source["source_id"]),
                        dir_fd=directory,
                        follow_symlinks=False,
                    )
                    if (
                        actual.st_ino != st.st_ino
                        or actual.st_dev != st.st_dev
                        or actual.st_nlink != 1
                    ):
                        raise SourceError("stt_cleanup_identity_changed")
                    os.unlink(safe_id(source["source_id"]), dir_fd=directory)
                    os.fsync(directory)
            except FileNotFoundError:
                # The intent/verified identity was committed in a distinct step.
                if not self.spool.is_dir():
                    raise SourceError("stt_cleanup_spool_missing") from None
                removal = "absent_after_verified_cleanup_intent"
            db.execute(
                """UPDATE public.hermes_ext_workspace_stt_sources SET state='retired',reason=%s,
                updated_at=now() WHERE source_id=%s""",
                (removal, source["source_id"]),
            )
            if source["source_kind"] == "workspace_upload":
                db.execute(
                    """UPDATE public.hermes_ext_file_replicas SET state='retired_after_transcription',updated_at=now()
                    WHERE adapter='workspace_media_temp' AND source_ref=%s AND object_key=%s
                      AND (locator->>'inode')::bigint=%s AND (locator->>'device')::bigint=%s""",
                    (
                        str(source["source_id"]),
                        "sha256:" + job["source_sha256"],
                        source["inode"],
                        source["device"],
                    ),
                )
                db.execute(
                    """UPDATE public.hermes_ext_file_objects SET state='registered',updated_at=now()
                    WHERE object_key=%s AND state='verified' AND NOT EXISTS (SELECT FROM public.hermes_ext_file_replicas
                      WHERE object_key=%s AND state IN ('registered','verified'))""",
                    (
                        "sha256:" + job["source_sha256"],
                        "sha256:" + job["source_sha256"],
                    ),
                )
                db.execute(
                    """UPDATE public.hermes_ext_file_occurrences SET source_status='transcribed_original_removed',
                    updated_at=now() WHERE occurrence_id=%s AND source_kind='workspace' AND source_ref=%s""",
                    (source["occurrence_id"], str(source["source_id"])),
                )
            return {"status": "retired"}

    def step(self, req):
        key = uuid.UUID(req["job_id"])
        with self.connect() as guard:
            locks = guard.execute(
                """SELECT pg_try_advisory_lock(%s) AS stt,
                  pg_try_advisory_lock_shared(%s) AS available""",
                (STT_LOCK, MAINTENANCE_LOCK),
            ).fetchone()
            guard.commit()
            if not locks["stt"] or not locks["available"]:
                return {"status": "capacity_busy", "retry_after": 2}
            return self.process(key)

    def process(self, key):
        with self.connect() as db:
            job = self.job(db, key)
            saved = self.saved_tokens()
            if saved:
                known = db.execute(
                    """SELECT claim_token FROM public.hermes_ext_workspace_stt_segments WHERE job_id=%s
                    AND claim_token=ANY(%s::uuid[]) ORDER BY segment_index LIMIT 1""",
                    (key, saved),
                ).fetchone()
                if known:
                    path = self.receipt_path(known["claim_token"])
                    return self.apply_receipt(job, read_json(path), path)
            if job["state"] == "complete":
                sources = self.sources(db, job)
                source = next(
                    (
                        s
                        for s in sources
                        if s["state"] in ("retained", "published", "cleanup_intent")
                    ),
                    None,
                )
                if not source:
                    return {"status": "complete"}
                if source["state"] == "retained":
                    try:
                        with source_fd(source, spool=self.spool):
                            pass
                    except (SourceError, OSError) as exc:
                        db.execute(
                            """UPDATE public.hermes_ext_workspace_stt_sources SET state='cleanup_blocked',
                            reason=%s,updated_at=now() WHERE source_id=%s""",
                            (
                                reason_code(
                                    str(exc),
                                    "source_missing_before_transcript_publication",
                                ),
                                source["source_id"],
                            ),
                        )
                        return {"status": "source_integrity_error"}
                    self.publish(db, job, source)
                    return {"status": "published"}
            else:
                source = None
            dispatched = db.execute(
                """SELECT * FROM public.hermes_ext_workspace_stt_segments WHERE job_id=%s
                AND state IN ('dispatched','unknown') ORDER BY segment_index LIMIT 1""",
                (key,),
            ).fetchone()
        if source is not None:
            try:
                return self.cleanup(job, source)
            except (OSError, SourceError) as exc:
                with self.connect() as db:
                    db.execute(
                        """UPDATE public.hermes_ext_workspace_stt_sources SET state='cleanup_blocked',reason=%s,
                        updated_at=now() WHERE source_id=%s""",
                        (
                            reason_code(str(exc), "stt_temp_cleanup_failed"),
                            source["source_id"],
                        ),
                    )
                return {"status": "cleanup_blocked"}
        if dispatched:
            path = self.receipt_path(dispatched["claim_token"])
            if path.exists():
                return self.apply_receipt(job, read_json(path), path)
            if dispatched["state"] == "unknown":
                return {"status": "unknown"}
            with self.connect() as db:
                db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_segments SET state='unknown',reason='stt_interrupted_after_dispatch'
                    WHERE job_id=%s AND segment_index=%s AND state='dispatched'""",
                    (key, dispatched["segment_index"]),
                )
                db.execute(
                    """UPDATE public.hermes_ext_workspace_stt_jobs SET unpriced_segments=(SELECT count(*)
                         FROM public.hermes_ext_workspace_stt_segments WHERE job_id=%s AND dispatched_at IS NOT NULL AND cost_usd IS NULL)
                         WHERE job_id=%s""",
                    (key, key),
                )
                self.status(db, job, "unknown", "stt_interrupted_after_dispatch")
            return {"status": "unknown"}
        if job["state"] not in ("running", "pending"):
            return {"status": job["state"]}
        source = self.eligible(job)
        if source is None:
            return {"status": "blocked"}
        try:
            with source_fd(source, spool=self.spool) as (path, _st, _dir):
                media, segments = self.install_plan(job, source, path)
                if media is None:
                    return {"status": "no_audio"}
                with self.connect() as db:
                    row = db.execute(
                        """SELECT segment_index FROM public.hermes_ext_workspace_stt_segments
                        WHERE job_id=%s AND state='pending' ORDER BY segment_index LIMIT 1""",
                        (key,),
                    ).fetchone()
                    if row is None:
                        self.finalize(db, job)
                        return {"status": "segments_checked"}
                return self.perform(
                    job, source, path, media, segments[row["segment_index"]]
                )
        except (SourceError, OSError) as exc:
            with self.connect() as db:
                inflight = db.execute(
                    """SELECT 1 FROM public.hermes_ext_workspace_stt_segments
                    WHERE job_id=%s AND state='dispatched'""",
                    (key,),
                ).fetchone()
                if not inflight:
                    self.status(
                        db,
                        job,
                        "failed",
                        reason_code(str(exc), "stt_source_or_local_io_failed"),
                    )
                # A dispatched part is kept in the normal recovery route. It may
                # already have a saved receipt even if fsync/acknowledgement failed.
            return {"status": "blocked"}
        except self.engine.TransportError as exc:
            with self.connect() as db:
                self.status(
                    db,
                    job,
                    "failed",
                    reason_code(
                        getattr(exc, "code", str(exc)), "stt_media_probe_failed"
                    ),
                )
            return {"status": "blocked"}


def serve(stopping, ledger=None, *, idle_seconds=2):
    ledger = ledger or SpeechJobs()
    while not stopping.is_set():
        try:
            items = ledger.listing()["items"]
            result = ledger.step(items[0]) if items and not stopping.is_set() else {}
            if items and result.get("status") not in (
                "capacity_busy",
                "blocked",
                "unknown",
                "receipt_cleanup_pending",
            ):
                continue
        except Exception as exc:
            logging.getLogger(__name__).warning(
                "Workspace attachment STT unavailable (%s)", type(exc).__name__
            )
        stopping.wait(idle_seconds)


if __name__ == "__main__":
    if sys.argv[1:] != ["--serve"]:
        raise SystemExit(2)
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda _signum, _frame: stop.set())
    serve(stop)
