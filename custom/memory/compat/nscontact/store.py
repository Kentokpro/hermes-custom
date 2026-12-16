"""Durable contact work and append-only memory, independent of Hermes SessionDB.

All methods use short PostgreSQL transactions. No method calls a model. Callers
publishing primary memory must re-read/lock the selected source set in an outer
transaction on the same connection and supply its current canonical hash.
"""
from __future__ import annotations

import hashlib
import json
import uuid
from datetime import date, datetime
from typing import Any, Iterable

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


class StoreError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def text_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _plain(value: Any) -> Any:
    if isinstance(value, (uuid.UUID, datetime, date)):
        return value.isoformat() if isinstance(value, (datetime, date)) else str(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def _json(value: Any) -> Jsonb:
    return Jsonb(_plain(value))


def _ident(value: Any) -> str | None:
    return str(value) if value is not None else None


def _key(key: dict) -> tuple[datetime, int]:
    value = key.get("sent_at") or key.get("date")
    if not isinstance(value, str):
        raise StoreError("invalid_source_key")
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        telegram_id = int(key.get("telegram_id", key.get("tg_message_id")))
    except (TypeError, ValueError):
        raise StoreError("invalid_source_key") from None
    if stamp.tzinfo is None:
        raise StoreError("source_key_requires_timezone")
    return stamp, telegram_id


class Store:
    def __init__(self, conn, *, max_attempts: int = 3):
        self.conn = conn
        self.max_attempts = max_attempts

    def _rows(self, query: str, args=()) -> list[dict]:
        with self.conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, args)
            return [_plain(r) for r in cur.fetchall()] if cur.description else []

    def _one(self, query: str, args=()) -> dict | None:
        rows = self._rows(query, args)
        return rows[0] if rows else None

    def _attempt_limit(self, job: dict) -> int:
        # An operator-created child cannot acquire a larger retry budget later
        # merely because the global service configuration changes.
        manual = (job.get("request_metadata") or {}).get("manual_retry_of") is not None
        return min(self.max_attempts, 3) if manual else self.max_attempts

    def _policy(self, owner: int, peer: int) -> dict:
        # The fixed SECURITY DEFINER function provides a short FOR SHARE lock
        # without granting the worker permission to change contact policies.
        row = self._one("SELECT * FROM public.nscontact_lock_contact(%s,%s)", (owner, peer))
        if not row:
            raise StoreError("contact_not_allowed")
        return row

    def _executor(self, owner: int, peer: int, *, allow_paused=False) -> dict:
        row = self._one("SELECT * FROM public.nscontact_executors WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE", (owner, peer))
        if not row:
            raise StoreError("executor_missing")
        if row["paused"] and not allow_paused:
            raise StoreError("executor_paused")
        return row

    def ensure_executor(self, owner_id: int, peer_id: int) -> dict:
        with self.conn.transaction():
            policy = self._policy(owner_id, peer_id)
            self._rows("""INSERT INTO public.nscontact_executors(owner_tg_user_id,peer_tg_user_id,category)
                VALUES(%s,%s,%s) ON CONFLICT(owner_tg_user_id,peer_tg_user_id) DO NOTHING""",
                (owner_id, peer_id, policy["category"]))
            return self._executor(owner_id, peer_id, allow_paused=True)

    def create_generation(self, owner_id: int, peer_id: int, source_snapshot: dict,
                          reason: str, activate: bool = False) -> dict:
        if activate:
            raise StoreError("generation_requires_acceptance_before_activation")
        if not reason or not isinstance(source_snapshot, dict):
            raise StoreError("invalid_generation_snapshot")
        with self.conn.transaction():
            self.ensure_executor(owner_id, peer_id)
            return self._one("""INSERT INTO public.nscontact_generations
                (id,owner_tg_user_id,peer_tg_user_id,source_snapshot,reason)
                VALUES(%s,%s,%s,%s,%s) RETURNING *""",
                (uuid.uuid4(), owner_id, peer_id, _json(source_snapshot), reason))

    def enqueue(self, owner_id: int, peer_id: int, kind: str, *, generation_id=None,
                input_manifest: dict, input_text: str, prompt_version: str,
                idempotency_key: str, expected_previous_block_id=None,
                source_candidate_id=None, request_metadata=None) -> dict:
        if kind not in {"primary", "secondary", "reply"}:
            raise StoreError("invalid_job_kind")
        if not input_text or not prompt_version or not idempotency_key or not isinstance(input_manifest, dict):
            raise StoreError("invalid_job_input")
        if (kind == "reply") != (generation_id is None):
            raise StoreError("invalid_generation_for_job_kind")
        if kind == "primary":
            messages = input_manifest.get("messages")
            if not isinstance(messages, list) or not messages or not input_manifest.get("hash"):
                raise StoreError("primary_requires_source_manifest")
            _key(input_manifest["first"])
            _key(input_manifest["last"])
        digest = text_hash(input_text)
        with self.conn.transaction():
            self.ensure_executor(owner_id, peer_id)
            if generation_id:
                generation = self._one("""SELECT * FROM public.nscontact_generations
                    WHERE id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE""",
                    (generation_id, owner_id, peer_id))
                if not generation or generation["state"] not in {"building", "active", "ready"}:
                    raise StoreError("generation_not_writable")
            if source_candidate_id is not None:
                candidate = self._one("""SELECT owner_tg_user_id,peer_tg_user_id FROM public.reply_candidates WHERE id=%s""", (source_candidate_id,))
                if not candidate or (candidate["owner_tg_user_id"], candidate["peer_tg_user_id"]) != (owner_id, peer_id):
                    raise StoreError("candidate_contact_mismatch")
            row = self._one("""INSERT INTO public.nscontact_jobs
                (id,owner_tg_user_id,peer_tg_user_id,generation_id,kind,source_candidate_id,
                 idempotency_key,input_manifest,input_text,input_sha256,prompt_version,
                 expected_previous_block_id,request_metadata)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(owner_tg_user_id,peer_tg_user_id,kind,idempotency_key) DO NOTHING RETURNING *""",
                (uuid.uuid4(), owner_id, peer_id, generation_id, kind, source_candidate_id,
                 idempotency_key, _json(input_manifest), input_text, digest, prompt_version,
                 expected_previous_block_id, _json(request_metadata or {})))
            if row:
                return row
            row = self._one("""SELECT * FROM public.nscontact_jobs
                WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND kind=%s AND idempotency_key=%s""",
                (owner_id, peer_id, kind, idempotency_key))
            expected = (digest, input_manifest, prompt_version, _ident(generation_id), _ident(expected_previous_block_id), source_candidate_id)
            actual = (row["input_sha256"], row["input_manifest"], row["prompt_version"], row["generation_id"], row["expected_previous_block_id"], row["source_candidate_id"])
            if expected != actual:
                raise StoreError("idempotency_key_conflict")
            return row

    def recover_expired(self, *, kind=None) -> dict:
        if kind not in (None, 'primary', 'secondary', 'reply'):
            raise StoreError('invalid_recovery_kind')
        with self.conn.transaction():
            rows = self._rows("""SELECT * FROM public.nscontact_jobs
                WHERE state IN ('leased','dispatched','completed') AND lease_until<clock_timestamp()
                  AND (%s::text IS NULL OR kind=%s)
                FOR UPDATE SKIP LOCKED""", (kind, kind))
            counts = {"not_submitted": 0, "unknown_outcome": 0, "completed_retained": 0}
            for row in rows:
                if row["state"] == "leased":
                    state = "failed" if row["attempt_count"] >= self._attempt_limit(row) else "pending"
                    self._rows("""UPDATE public.nscontact_attempts SET state='not_submitted',error_type='lease_expired_before_dispatch',finished_at=clock_timestamp()
                        WHERE id=%s AND state='prepared'""", (row["attempt_id"],))
                    self._rows("""UPDATE public.nscontact_jobs SET state=%s,lease_token=NULL,lease_until=NULL,
                        error_type='lease_expired_before_dispatch',updated_at=clock_timestamp() WHERE id=%s""", (state, row["id"]))
                    counts["not_submitted"] += 1
                elif row["state"] == "dispatched":
                    self._rows("""UPDATE public.nscontact_attempts SET state='unknown_outcome',error_type='lease_expired_after_dispatch',finished_at=clock_timestamp()
                        WHERE id=%s AND state='dispatched'""", (row["attempt_id"],))
                    self._rows("""UPDATE public.nscontact_jobs SET state='unknown_outcome',error_type='lease_expired_after_dispatch',updated_at=clock_timestamp()
                        WHERE id=%s""", (row["id"],))
                    counts["unknown_outcome"] += 1
                else:
                    # Completed responses can be reclaimed for publication, never resent.
                    counts["completed_retained"] += 1
            self._rows("""UPDATE public.nscontact_jobs SET state='failed',error_type='attempts_exhausted',updated_at=clock_timestamp()
                WHERE state='pending' AND (%s::text IS NULL OR kind=%s) AND attempt_count>=CASE
                  WHEN request_metadata->>'manual_retry_of' IS NOT NULL THEN LEAST(%s,3) ELSE %s END""",
                (kind,kind,self.max_attempts,self.max_attempts))
            return counts

    def _claim_locked(self, job: dict, worker_id: str, lease_seconds: int) -> dict | None:
        self._policy(job["owner_tg_user_id"], job["peer_tg_user_id"])
        self._executor(job["owner_tg_user_id"], job["peer_tg_user_id"])
        other = self._one("""SELECT id FROM public.nscontact_jobs
            WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND kind=%s AND id<>%s
            AND state IN ('leased','dispatched','completed','unknown_outcome') LIMIT 1""",
            (job["owner_tg_user_id"], job["peer_tg_user_id"], job["kind"], job["id"]))
        if other:
            return None
        if job["state"] != "pending" or job["attempt_count"] >= self._attempt_limit(job):
            return None
        token, attempt = str(uuid.uuid4()), uuid.uuid4()
        row = self._one("""UPDATE public.nscontact_jobs SET state='leased',worker_id=%s,
            lease_token=%s,lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+(%s*interval '1 second'),
            attempt_count=attempt_count+1,attempt_id=%s,updated_at=clock_timestamp(),error_type=NULL
            WHERE id=%s RETURNING *""", (worker_id, token, lease_seconds, attempt, job["id"]))
        self._rows("""INSERT INTO public.nscontact_attempts(id,job_id,ordinal,lease_token,lease_epoch,request_metadata)
            VALUES(%s,%s,%s,%s,%s,%s)""", (attempt, job["id"], row["attempt_count"], token, row["lease_epoch"], _json(job["request_metadata"])))
        return row

    def claim(self, worker_id: str, *, kind=None, owner_id=None, peer_id=None, lease_seconds=300) -> dict | None:
        if lease_seconds <= 0:
            raise StoreError("invalid_lease_seconds")
        with self.conn.transaction():
            self.recover_expired(kind=kind)
            job = self._one("""SELECT j.* FROM public.nscontact_jobs j
                JOIN public.nscontact_executors e USING(owner_tg_user_id,peer_tg_user_id)
                JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
                WHERE j.state='pending' AND j.attempt_count<CASE
                    WHEN j.request_metadata->>'manual_retry_of' IS NOT NULL THEN LEAST(%s,3) ELSE %s END
                  AND (j.retry_after IS NULL OR j.retry_after<=clock_timestamp())
                  AND NOT e.paused AND c.history_enabled AND c.policy<>'disabled'
                  AND (%s::text IS NULL OR j.kind=%s)
                  AND (%s::bigint IS NULL OR j.owner_tg_user_id=%s)
                  AND (%s::bigint IS NULL OR j.peer_tg_user_id=%s)
                  AND NOT EXISTS(SELECT 1 FROM public.nscontact_jobs active
                    WHERE active.owner_tg_user_id=j.owner_tg_user_id AND active.peer_tg_user_id=j.peer_tg_user_id
                    AND active.kind=j.kind AND active.state IN ('leased','dispatched','completed','unknown_outcome'))
                ORDER BY j.created_at,j.id FOR UPDATE OF j SKIP LOCKED LIMIT 1""",
                (self.max_attempts, self.max_attempts, kind, kind, owner_id, owner_id, peer_id, peer_id))
            return self._claim_locked(job, worker_id, lease_seconds) if job else None

    def claim_job(self, job_id, worker_id: str, *, lease_seconds=300) -> dict | None:
        if lease_seconds <= 0:
            raise StoreError("invalid_lease_seconds")
        with self.conn.transaction():
            observed = self._one('SELECT kind FROM public.nscontact_jobs WHERE id=%s', (job_id,))
            if not observed:
                return None
            self.recover_expired(kind=observed['kind'])
            job = self._one("""SELECT * FROM public.nscontact_jobs WHERE id=%s AND state='pending'
                AND (retry_after IS NULL OR retry_after<=clock_timestamp()) FOR UPDATE SKIP LOCKED""", (job_id,))
            return self._claim_locked(job, worker_id, lease_seconds) if job else None

    def _lease(self, job_id, token: str, allowed: Iterable[str]) -> dict:
        job = self._one("""SELECT *,lease_until>clock_timestamp() AS lease_valid
            FROM public.nscontact_jobs WHERE id=%s FOR UPDATE""", (job_id,))
        if not job or job["lease_token"] != token or not job["lease_valid"]:
            raise StoreError("lease_lost")
        if job["state"] not in allowed:
            raise StoreError("invalid_job_state")
        self._policy(job["owner_tg_user_id"], job["peer_tg_user_id"])
        self._executor(job["owner_tg_user_id"], job["peer_tg_user_id"])
        return job

    def heartbeat(self, job_id, lease_token: str, lease_seconds=300) -> bool:
        if lease_seconds <= 0:
            raise StoreError("invalid_lease_seconds")
        with self.conn.transaction():
            self._lease(job_id, lease_token, {"leased", "dispatched", "completed"})
            self._rows("UPDATE public.nscontact_jobs SET lease_until=clock_timestamp()+(%s*interval '1 second'),updated_at=clock_timestamp() WHERE id=%s", (lease_seconds, job_id))
            return True

    def mark_dispatched(self, job_id, lease_token: str, request_metadata=None) -> dict:
        with self.conn.transaction():
            job = self._lease(job_id, lease_token, {"leased"})
            metadata = request_metadata if request_metadata is not None else job["request_metadata"]
            self._rows("""UPDATE public.nscontact_attempts SET state='dispatched',dispatched_at=clock_timestamp(),request_metadata=%s
                WHERE id=%s AND state='prepared'""", (_json(metadata), job["attempt_id"]))
            return self._one("UPDATE public.nscontact_jobs SET state='dispatched',request_metadata=%s,updated_at=clock_timestamp() WHERE id=%s RETURNING *", (_json(metadata), job_id))

    def record_result(self, job_id, lease_token: str, *, result_text: str | None,
                      result_metadata: dict, status: str = "completed") -> dict:
        if status not in {"completed", "rejected", "failed", "unknown_outcome"}:
            raise StoreError("invalid_result_status")
        # The caller cannot turn an explicitly uncertain transport outcome into
        # a terminal failure that would release this contact for another request.
        if (result_metadata.get("outcome_known") is False or result_metadata.get("status") == "unknown"
                or (status == "failed" and result_metadata.get("outcome_known") is not True)):
            status = "unknown_outcome"
        if status == "completed" and not self._complete(result_text, result_metadata):
            status = "rejected"
        with self.conn.transaction():
            # Responses are evidence even when a lease expired or a contact was
            # paused. Recording cannot grant publication rights to the old worker.
            job = self._one("SELECT *,lease_until>clock_timestamp() AS lease_valid FROM public.nscontact_jobs WHERE id=%s FOR UPDATE", (job_id,))
            if not job or job["lease_token"] != lease_token or job["state"] not in {"dispatched", "unknown_outcome"}:
                raise StoreError("result_attempt_mismatch")
            expected_wire = job["request_metadata"].get("wire_request_hash")
            if status == "completed" and expected_wire and result_metadata.get("request_hash") != expected_wire:
                status = "unknown_outcome"
                result_metadata = dict(result_metadata, completed=False, outcome_known=False,
                                       error_type="completed_response_identity_mismatch")
            attempt = self._one("SELECT * FROM public.nscontact_attempts WHERE id=%s FOR UPDATE", (job["attempt_id"],))
            if attempt["state"] not in {"dispatched", "unknown_outcome"}:
                raise StoreError("attempt_already_finished")
            if job["state"] == "unknown_outcome" and status == "unknown_outcome":
                return job
            self._append_receipt(job["attempt_id"], "model_result", result_text, result_metadata, status)
            self._rows("""UPDATE public.nscontact_attempts SET state=%s,result_text=%s,result_metadata=%s,
                error_type=%s,finished_at=clock_timestamp() WHERE id=%s""",
                (status, result_text, _json(result_metadata), result_metadata.get("error_type"), job["attempt_id"]))
            # Retain complete response for later reclaim without another API call.
            return self._one("""UPDATE public.nscontact_jobs SET state=%s,result_text=%s,result_metadata=%s,
                error_type=%s,updated_at=clock_timestamp(),finished_at=CASE WHEN %s IN ('failed','rejected') THEN clock_timestamp() ELSE NULL END
                WHERE id=%s RETURNING *""", (status, result_text, _json(result_metadata), result_metadata.get("error_type"), status, job_id))

    def _append_receipt(self, attempt_id, source, result_text, metadata, status):
        payload = _plain({"source":source,"status":status,"result_text":result_text,"metadata":metadata})
        digest = text_hash(json.dumps(payload,sort_keys=True,separators=(",",":"),ensure_ascii=False))
        row = self._one("""INSERT INTO public.nscontact_attempt_receipts
            (id,attempt_id,source,status,result_text,metadata,receipt_sha256) VALUES(%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(attempt_id,receipt_sha256) DO NOTHING RETURNING *""",
            (uuid.uuid4(),attempt_id,source,status,result_text,_json(metadata),digest))
        return row or self._one("SELECT * FROM public.nscontact_attempt_receipts WHERE attempt_id=%s AND receipt_sha256=%s",(attempt_id,digest))

    def record_late_result(self, attempt_id, lease_token: str, *, result_text,
                           result_metadata: dict, status: str) -> dict:
        """Append evidence only; never modify a newer job/lease or publish memory."""
        with self.conn.transaction():
            attempt=self._one("SELECT * FROM public.nscontact_attempts WHERE id=%s FOR SHARE",(attempt_id,))
            if not attempt or attempt["lease_token"]!=lease_token:
                raise StoreError("result_attempt_mismatch")
            return self._append_receipt(attempt_id,"late_result",result_text,result_metadata,status)

    def reconcile_completed_receipt(self, job_id, receipt_id, *, evidence: dict,
                                    worker_id="reconciliation", lease_seconds=300) -> dict:
        """Recover a matched, already received response without a provider retry."""
        if not evidence or not isinstance(evidence,dict) or lease_seconds<=0:
            raise StoreError("reconciliation_evidence_required")
        with self.conn.transaction():
            job=self._one("SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE",(job_id,))
            receipt=self._one("SELECT * FROM public.nscontact_attempt_receipts WHERE id=%s",(receipt_id,))
            if not job or job["state"]!="unknown_outcome" or not receipt or receipt["attempt_id"]!=job["attempt_id"]:
                raise StoreError("reconciliation_attempt_mismatch")
            if receipt["status"]!="completed" or not self._complete(receipt["result_text"],receipt["metadata"]):
                raise StoreError("reconciliation_requires_complete_response")
            expected_wire = job["request_metadata"].get("wire_request_hash")
            if expected_wire and receipt["metadata"].get("request_hash") != expected_wire:
                raise StoreError("reconciliation_response_identity_mismatch")
            self._policy(job["owner_tg_user_id"],job["peer_tg_user_id"])
            self._executor(job["owner_tg_user_id"],job["peer_tg_user_id"])
            self._append_receipt(job["attempt_id"],"reconciliation",receipt["result_text"],
                {"evidence":evidence,"source_receipt_id":str(receipt_id)},"completed")
            self._rows("""UPDATE public.nscontact_attempts SET state='completed',result_text=%s,result_metadata=%s,
                finished_at=clock_timestamp() WHERE id=%s""",(receipt["result_text"],_json(receipt["metadata"]),job["attempt_id"]))
            return self._one("""UPDATE public.nscontact_jobs SET state='completed',result_text=%s,result_metadata=%s,
                worker_id=%s,lease_token=%s,lease_epoch=lease_epoch+1,lease_until=clock_timestamp()+(%s*interval '1 second'),
                error_type=NULL,updated_at=clock_timestamp() WHERE id=%s RETURNING *""",
                (receipt["result_text"],_json(receipt["metadata"]),worker_id,str(uuid.uuid4()),lease_seconds,job_id))

    @staticmethod
    def _complete(text, metadata) -> bool:
        return bool(text and text.strip() and metadata.get("completed") is True
                    and metadata.get("status") == "completed"
                    and metadata.get("dispatched") is True
                    and metadata.get("finish_reason") == "stop"
                    and not metadata.get("refusal"))

    @staticmethod
    def _request_matches_result(job) -> bool:
        expected = job["request_metadata"].get("wire_request_hash")
        return not expected or (job.get("result_metadata") or {}).get("request_hash") == expected

    def reclaim_completed(self, job_id, worker_id: str, *, lease_seconds=300) -> dict:
        with self.conn.transaction():
            row = self._one("SELECT *,lease_until>clock_timestamp() AS lease_valid FROM public.nscontact_jobs WHERE id=%s FOR UPDATE", (job_id,))
            if not row or row["state"] != "completed" or row["lease_valid"]:
                raise StoreError("completed_job_not_reclaimable")
            self._policy(row["owner_tg_user_id"], row["peer_tg_user_id"])
            self._executor(row["owner_tg_user_id"], row["peer_tg_user_id"])
            return self._one("""UPDATE public.nscontact_jobs SET worker_id=%s,lease_token=%s,lease_epoch=lease_epoch+1,
                lease_until=clock_timestamp()+(%s*interval '1 second'),updated_at=clock_timestamp() WHERE id=%s RETURNING *""",
                (worker_id, str(uuid.uuid4()), lease_seconds, job_id))

    def retry_not_submitted(self, job_id, lease_token: str, reason: str, delay_seconds=0) -> dict:
        if not reason or delay_seconds < 0:
            raise StoreError("invalid_retry_reason")
        with self.conn.transaction():
            job = self._lease(job_id, lease_token, {"leased"})
            state = "failed" if job["attempt_count"] >= self._attempt_limit(job) else "pending"
            self._rows("UPDATE public.nscontact_attempts SET state='not_submitted',error_type=%s,finished_at=clock_timestamp() WHERE id=%s", (reason, job["attempt_id"]))
            return self._one("""UPDATE public.nscontact_jobs SET state=%s,lease_token=NULL,lease_until=NULL,retry_after=clock_timestamp()+(%s*interval '1 second'),
                error_type=%s,updated_at=clock_timestamp() WHERE id=%s RETURNING *""", (state, delay_seconds, reason, job_id))

    def publish_block(self, job_id, lease_token: str, *, expected_previous_block_id,
                      current_input_hash: str, summary_text=None, metadata=None) -> dict:
        with self.conn.transaction():
            job = self._lease(job_id, lease_token, {"completed"})
            if job["kind"] != "primary":
                raise StoreError("not_primary_job")
            if current_input_hash != job["input_manifest"].get("hash"):
                raise StoreError("source_snapshot_changed")
            if summary_text is not None and summary_text != job["result_text"]:
                raise StoreError("summary_result_mismatch")
            text = job["result_text"]
            if not self._complete(text, job["result_metadata"] or {}):
                raise StoreError("incomplete_model_result")
            if not self._request_matches_result(job):
                raise StoreError("model_response_identity_mismatch")
            generation = self._one("SELECT * FROM public.nscontact_generations WHERE id=%s FOR UPDATE", (job["generation_id"],))
            if generation["state"] not in {"building", "active", "ready"}:
                raise StoreError("generation_not_writable")
            previous = _ident(expected_previous_block_id)
            if previous != generation["last_block_id"] or previous != job["expected_previous_block_id"]:
                raise StoreError("memory_chain_changed")
            manifest = job["input_manifest"]
            messages = manifest["messages"]
            source_ids = [str(item["id"]) for item in messages]
            if len(set(source_ids)) != len(source_ids):
                raise StoreError("duplicate_source_in_manifest")
            keys = [_key(item) for item in messages]
            if keys != sorted(keys) or len(set(keys)) != len(keys):
                raise StoreError("source_order_invalid")
            if _key(manifest["first"]) != keys[0] or _key(manifest["last"]) != keys[-1]:
                raise StoreError("manifest_boundary_mismatch")
            if generation["through_key"] and _key(manifest["first"]) <= _key(generation["through_key"]):
                raise StoreError("source_coverage_overlap")
            prior = self._rows("SELECT input_manifest FROM public.nscontact_blocks WHERE generation_id=%s", (job["generation_id"],))
            prior_ids = {str(m["id"]) for block in prior for m in block["input_manifest"]["messages"]}
            if prior_ids.intersection(source_ids):
                raise StoreError("source_coverage_overlap")
            block_id = uuid.uuid4()
            if {"model_result","request","prompt_version"}.intersection(metadata or {}):
                raise StoreError("reserved_provenance_field")
            provenance = {"model_result": job["result_metadata"], "request": job["request_metadata"], "prompt_version": job["prompt_version"], **(metadata or {})}
            chars = int(manifest.get("chars", len(job["input_text"])))
            row = self._one("""INSERT INTO public.nscontact_blocks
                (id,owner_tg_user_id,peer_tg_user_id,generation_id,ordinal,job_id,attempt_id,previous_block_id,
                 input_manifest,input_sha256,source_char_count,source_message_count,first_key,last_key,
                 summary_text,summary_sha256,metadata)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (block_id, job["owner_tg_user_id"], job["peer_tg_user_id"], job["generation_id"], generation["block_count"]+1,
                 job["id"], job["attempt_id"], previous, _json(manifest), job["input_sha256"], chars, len(messages),
                 _json(manifest["first"]), _json(manifest["last"]), text, text_hash(text), _json(provenance)))
            self._rows("""UPDATE public.nscontact_generations SET last_block_id=%s,through_key=%s,block_count=block_count+1,
                source_char_count=source_char_count+%s,validation_report=NULL,
                state=CASE WHEN state='ready' THEN 'building' ELSE state END,updated_at=clock_timestamp() WHERE id=%s""",
                (block_id, _json(manifest["last"]), chars, job["generation_id"]))
            self._published(job_id)
            return row

    def publish_view(self, job_id, lease_token: str, *, covered_block_ids,
                     summary_text=None, metadata=None) -> dict:
        ids = [str(x) for x in covered_block_ids]
        if not ids or len(ids) != len(set(ids)):
            raise StoreError("invalid_view_coverage")
        with self.conn.transaction():
            job = self._lease(job_id, lease_token, {"completed"})
            if job["kind"] != "secondary":
                raise StoreError("not_secondary_job")
            if summary_text is not None and summary_text != job["result_text"]:
                raise StoreError("summary_result_mismatch")
            if not self._complete(job["result_text"], job["result_metadata"] or {}):
                raise StoreError("incomplete_model_result")
            if not self._request_matches_result(job):
                raise StoreError("model_response_identity_mismatch")
            manifest = job["input_manifest"]
            expected = manifest.get("block_ids")
            if expected is None:
                expected = [b["id"] for b in manifest.get("blocks", [])]
            if [str(x) for x in expected] != ids:
                raise StoreError("view_input_coverage_mismatch")
            generation = self._one("SELECT * FROM public.nscontact_generations WHERE id=%s FOR UPDATE", (job["generation_id"],))
            if generation["state"] not in {"building", "active", "ready"}:
                raise StoreError("generation_not_writable")
            blocks = self.list_blocks(job["generation_id"])
            if [b["id"] for b in blocks[:len(ids)]] != ids:
                raise StoreError("view_coverage_not_prefix")
            if generation["active_view_id"]:
                previous = self._one("SELECT covered_through_ordinal FROM public.nscontact_views WHERE id=%s", (generation["active_view_id"],))
                if previous["covered_through_ordinal"] > len(ids):
                    raise StoreError("view_coverage_regression")
            declared_hashes = {str(b["id"]): b.get("summary_sha256") for b in manifest.get("blocks", [])}
            for block in blocks[:len(ids)]:
                if declared_hashes and declared_hashes.get(block["id"]) != block["summary_sha256"]:
                    raise StoreError("view_input_hash_mismatch")
            coverage = [{"id": b["id"], "sha256": b["summary_sha256"]} for b in blocks[:len(ids)]]
            digest = text_hash(json.dumps(coverage, sort_keys=True, separators=(",", ":")))
            view_id = uuid.uuid4()
            if {"model_result","request","prompt_version"}.intersection(metadata or {}):
                raise StoreError("reserved_provenance_field")
            provenance = {"model_result": job["result_metadata"], "request": job["request_metadata"], "prompt_version": job["prompt_version"], **(metadata or {})}
            row = self._one("""INSERT INTO public.nscontact_views(id,owner_tg_user_id,peer_tg_user_id,generation_id,
                job_id,attempt_id,covered_block_ids,covered_through_ordinal,coverage_sha256,summary_text,summary_sha256,metadata)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (view_id, job["owner_tg_user_id"], job["peer_tg_user_id"], job["generation_id"], job["id"], job["attempt_id"],
                 _json(ids), len(ids), digest, job["result_text"], text_hash(job["result_text"]), _json(provenance)))
            self._rows("UPDATE public.nscontact_generations SET active_view_id=%s,updated_at=clock_timestamp() WHERE id=%s", (view_id, job["generation_id"]))
            self._published(job_id)
            return row

    def _published(self, job_id):
        self._rows("""UPDATE public.nscontact_jobs SET state='published',lease_until=NULL,finished_at=clock_timestamp(),updated_at=clock_timestamp()
            WHERE id=%s""", (job_id,))

    def finish_reply(self, job_id, lease_token: str, *, published: bool, reason: str | None = None) -> dict:
        with self.conn.transaction():
            if published:
                job = self._lease(job_id, lease_token, {"completed"})
            else:
                # Cancelling cannot publish anything and must remain possible
                # after pause/revocation/expiry. A superseding lease still fences it.
                job = self._one("SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE", (job_id,))
                if not job or job["lease_token"] != lease_token:
                    raise StoreError("lease_lost")
                if job["state"] not in {"completed", "cancelled"}:
                    raise StoreError("invalid_job_state")
            if job["kind"] != "reply":
                raise StoreError("not_reply_job")
            state = "published" if published else "cancelled"
            return self._one("""UPDATE public.nscontact_jobs SET state=%s,error_type=%s,lease_until=NULL,
                finished_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=%s RETURNING *""", (state, reason, job_id))

    def retry_rejected(self, job_id, reason: str, *, delay_seconds=0) -> dict:
        """Retry only a positively known transient HTTP rejection, never ambiguity.

        The transport must supply both receipt of the HTTP response and explicit
        rejection evidence. Credential errors require a separate operator action.
        """
        if not reason or delay_seconds < 0:
            raise StoreError("invalid_retry_reason")
        with self.conn.transaction():
            job = self._one("SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE", (job_id,))
            if not job or job["state"] != "rejected":
                raise StoreError("rejection_retry_not_allowed")
            evidence = job["result_metadata"] or {}
            if evidence.get("http_status") != 429 or evidence.get("outcome_known") is not True or evidence.get("request_rejected") is not True:
                raise StoreError("rejection_not_proven_retryable")
            self._policy(job["owner_tg_user_id"], job["peer_tg_user_id"])
            self._executor(job["owner_tg_user_id"], job["peer_tg_user_id"])
            if job["attempt_count"] >= self._attempt_limit(job):
                return self._one("UPDATE public.nscontact_jobs SET state='failed',error_type='attempts_exhausted',updated_at=clock_timestamp() WHERE id=%s RETURNING *", (job_id,))
            required_delay = max(delay_seconds, float(evidence.get("retry_after_seconds") or 0))
            return self._one("""UPDATE public.nscontact_jobs SET state='pending',lease_token=NULL,lease_until=NULL,
                retry_after=clock_timestamp()+(%s*interval '1 second'),error_type=%s,result_text=NULL,result_metadata=NULL,
                updated_at=clock_timestamp(),finished_at=NULL WHERE id=%s RETURNING *""", (required_delay, reason, job_id))

    def retry_not_sent(self, job_id, reason: str, *, delay_seconds=0) -> dict:
        """Resolve a durable dispatch intent using explicit transport non-send evidence."""
        if not reason or delay_seconds<0:
            raise StoreError("invalid_retry_reason")
        with self.conn.transaction():
            job=self._one("SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE",(job_id,))
            if not job or job["state"] not in {"failed","rejected"}:
                raise StoreError("not_sent_retry_not_allowed")
            evidence=job["result_metadata"] or {}
            if not(evidence.get("status")=="not_sent" and evidence.get("outcome_known") is True and evidence.get("dispatched") is False):
                raise StoreError("not_sent_not_proven")
            self._policy(job["owner_tg_user_id"],job["peer_tg_user_id"])
            self._executor(job["owner_tg_user_id"],job["peer_tg_user_id"])
            if job["attempt_count"]>=self._attempt_limit(job):
                return self._one("UPDATE public.nscontact_jobs SET state='failed',error_type='attempts_exhausted',updated_at=clock_timestamp() WHERE id=%s RETURNING *",(job_id,))
            return self._one("""UPDATE public.nscontact_jobs SET state='pending',lease_token=NULL,lease_until=NULL,
                retry_after=clock_timestamp()+(%s*interval '1 second'),error_type=%s,result_text=NULL,result_metadata=NULL,
                updated_at=clock_timestamp(),finished_at=NULL WHERE id=%s RETURNING *""",(delay_seconds,reason,job_id))

    def retry_secondary_failed(self, job_id, reason: str, delay_seconds=0) -> dict:
        """Explicit operator recovery only; never invoke from an automatic scheduler."""
        if not isinstance(reason,str) or not reason.strip() or type(delay_seconds) not in (int,float) or delay_seconds<0:
            raise StoreError("invalid_manual_secondary_retry")
        with self.conn.transaction():
            job=self._one("SELECT * FROM public.nscontact_jobs WHERE id=%s FOR UPDATE",(job_id,))
            if not job or job['kind']!='secondary' or job['state'] not in ('failed','rejected'):
                raise StoreError('secondary_retry_requires_known_terminal_failure')
            evidence=job.get('result_metadata') or {}
            http_status=evidence.get('http_status')
            if (evidence.get('outcome_known') is not True or evidence.get('status')=='unknown'
                    or http_status in (401,403,408,409)
                    or (isinstance(http_status,int) and http_status>=500)):
                raise StoreError('secondary_retry_outcome_not_safely_repeatable')
            self._policy(job['owner_tg_user_id'],job['peer_tg_user_id'])
            self._executor(job['owner_tg_user_id'],job['peer_tg_user_id'])
            if job['attempt_count']>=self._attempt_limit(job):
                raise StoreError('attempts_exhausted')
            for demand_id in job['request_metadata'].get('demand_ids',[]):
                self._rows("""UPDATE public.nscontact_secondary_demands SET state='pending',
                    completed_at=NULL,completion_reason=NULL,result_view_id=NULL
                    WHERE id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s AND state='blocked'""",
                    (demand_id,job['owner_tg_user_id'],job['peer_tg_user_id']))
            return self._one("""UPDATE public.nscontact_jobs SET state='pending',lease_token=NULL,lease_until=NULL,
                worker_id=NULL,result_text=NULL,result_metadata=NULL,retry_after=clock_timestamp()+(%s*interval '1 second'),
                error_type=%s,finished_at=NULL,updated_at=clock_timestamp() WHERE id=%s RETURNING *""",
                (delay_seconds,'manual_secondary_retry:'+reason,job_id))

    def mark_generation_ready(self, generation_id, *, validation_report: dict) -> dict:
        if validation_report.get("passed") is not True or validation_report.get("coverage_complete") is not True:
            raise StoreError("generation_validation_required")
        with self.conn.transaction():
            generation = self._one("SELECT * FROM public.nscontact_generations WHERE id=%s FOR UPDATE", (generation_id,))
            if not generation or generation["state"] not in {"building", "ready"}:
                raise StoreError("generation_not_building")
            if self._one("SELECT id FROM public.nscontact_jobs WHERE generation_id=%s AND state IN ('pending','leased','dispatched','completed','unknown_outcome') LIMIT 1", (generation_id,)):
                raise StoreError("generation_has_unfinished_jobs")
            report = {**validation_report, "block_count": generation["block_count"], "last_block_id": generation["last_block_id"]}
            return self._one("UPDATE public.nscontact_generations SET state='ready',validation_report=%s,updated_at=clock_timestamp() WHERE id=%s RETURNING *", (_json(report), generation_id))

    def activate_generation(self, owner_id: int, peer_id: int, generation_id, *, validation_report: dict) -> dict:
        if validation_report.get("passed") is not True or validation_report.get("coverage_complete") is not True:
            raise StoreError("generation_validation_required")
        with self.conn.transaction():
            self._policy(owner_id, peer_id)
            self._executor(owner_id, peer_id)
            generation = self._one("SELECT * FROM public.nscontact_generations WHERE id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE", (generation_id, owner_id, peer_id))
            if not generation or generation["state"] not in {"ready", "active"}:
                raise StoreError("generation_not_ready")
            report = generation["validation_report"] or {}
            if report.get("passed") is not True or report.get("block_count") != generation["block_count"] or report.get("last_block_id") != generation["last_block_id"]:
                raise StoreError("generation_validation_stale")
            self._rows("UPDATE public.nscontact_generations SET state='retired',updated_at=clock_timestamp() WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND state='active' AND id<>%s", (owner_id, peer_id, generation_id))
            self._rows("UPDATE public.nscontact_generations SET state='active',validation_report=%s,updated_at=clock_timestamp() WHERE id=%s", (_json({**report, "activation": validation_report}), generation_id))
            return self._one("UPDATE public.nscontact_executors SET active_generation_id=%s,revision=revision+1,updated_at=clock_timestamp() WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s RETURNING *", (generation_id, owner_id, peer_id))

    def list_blocks(self, generation_id) -> list[dict]:
        return self._rows("SELECT * FROM public.nscontact_blocks WHERE generation_id=%s ORDER BY ordinal", (generation_id,))

    def active_memory(self, owner_id: int, peer_id: int) -> dict:
        executor = self._one("SELECT * FROM public.nscontact_executors WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s", (owner_id, peer_id))
        generation = self._one("SELECT * FROM public.nscontact_generations WHERE id=%s", (executor["active_generation_id"],)) if executor and executor["active_generation_id"] else None
        blocks = self.list_blocks(generation["id"]) if generation else []
        view = self._one("SELECT * FROM public.nscontact_views WHERE id=%s", (generation["active_view_id"],)) if generation and generation["active_view_id"] else None
        return {"executor": executor, "generation": generation, "blocks": blocks, "view": view}

    def get_job(self, job_id) -> dict | None:
        return self._one("SELECT * FROM public.nscontact_jobs WHERE id=%s", (job_id,))

    def get_style(self, owner_id: int, category: str | None) -> dict | None:
        if not category:
            return None
        return self._one("SELECT * FROM public.nscontact_styles WHERE owner_tg_user_id=%s AND category=%s AND approved AND active", (owner_id, category))

    def reply_attempt_unresolved(self, candidate_id: int) -> bool:
        return self._one("SELECT id FROM public.nscontact_jobs WHERE source_candidate_id=%s AND state IN ('dispatched','unknown_outcome') LIMIT 1", (candidate_id,)) is not None

    def request_secondary(self, owner_id: int, peer_id: int, reason: str,
                          context_hash: str, metadata: dict | None = None) -> dict:
        if (not isinstance(context_hash, str) or len(context_hash) != 64
                or any(c not in "0123456789abcdef" for c in context_hash)
                or not isinstance(reason, str) or not reason
                or (metadata is not None and not isinstance(metadata, dict))):
            raise StoreError("invalid_secondary_demand")
        with self.conn.transaction():
            self._policy(owner_id, peer_id)
            self._executor(owner_id, peer_id)
            row = self._one("""INSERT INTO public.nscontact_secondary_demands
                (id,owner_tg_user_id,peer_tg_user_id,reason,context_hash,metadata)
                VALUES(%s,%s,%s,%s,%s,%s)
                ON CONFLICT(owner_tg_user_id,peer_tg_user_id,context_hash) DO NOTHING RETURNING *""",
                (uuid.uuid4(), owner_id, peer_id, reason, context_hash, _json(metadata or {})))
            return row or self._one("""SELECT * FROM public.nscontact_secondary_demands
                WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND context_hash=%s""",
                (owner_id, peer_id, context_hash))

    def pending_secondary(self, owner_id=None, peer_id=None) -> list[dict]:
        return self._rows("""SELECT * FROM public.nscontact_secondary_demands WHERE state='pending'
            AND (%s::bigint IS NULL OR owner_tg_user_id=%s)
            AND (%s::bigint IS NULL OR peer_tg_user_id=%s) ORDER BY created_at,id""",
            (owner_id, owner_id, peer_id, peer_id))

    def finish_secondary_request(self, demand_id, *, view_id=None, reason=None, blocked=False) -> dict:
        with self.conn.transaction():
            demand = self._one("SELECT * FROM public.nscontact_secondary_demands WHERE id=%s FOR UPDATE", (demand_id,))
            if not demand:
                raise StoreError("secondary_demand_missing")
            if demand["state"] != "pending":
                return demand
            if view_id:
                view = self._one("""SELECT id FROM public.nscontact_views
                    WHERE id=%s AND owner_tg_user_id=%s AND peer_tg_user_id=%s""",
                    (view_id, demand["owner_tg_user_id"], demand["peer_tg_user_id"]))
                if not view:
                    raise StoreError("secondary_view_scope_mismatch")
            if not view_id and not reason:
                raise StoreError("secondary_completion_evidence_required")
            return self._one("""UPDATE public.nscontact_secondary_demands SET state=%s,
                result_view_id=%s,completion_reason=%s,completed_at=clock_timestamp()
                WHERE id=%s RETURNING *""",
                ("blocked" if blocked else "completed", view_id, reason, demand_id))

    def set_paused(self, owner_id: int, peer_id: int, paused: bool) -> dict:
        with self.conn.transaction():
            row = self._one("UPDATE public.nscontact_executors SET paused=%s,revision=revision+1,updated_at=clock_timestamp() WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s RETURNING *", (bool(paused), owner_id, peer_id))
            if not row:
                raise StoreError("executor_missing")
            return row

    def status(self, owner_id=None, peer_id=None) -> list[dict]:
        return self._rows("""SELECT e.owner_tg_user_id,e.peer_tg_user_id,e.category,e.paused,e.active_generation_id,e.revision,
            g.state AS generation_state,g.block_count,g.source_char_count,g.through_key,g.active_view_id,
            (SELECT COALESCE(sum(length(b.summary_text)),0) FROM public.nscontact_blocks b WHERE b.generation_id=g.id) AS primary_summary_chars,
            (SELECT jsonb_object_agg(x.state,x.n) FROM (SELECT state,count(*) AS n FROM public.nscontact_jobs j
              WHERE j.owner_tg_user_id=e.owner_tg_user_id AND j.peer_tg_user_id=e.peer_tg_user_id GROUP BY state) x) AS jobs
            FROM public.nscontact_executors e LEFT JOIN public.nscontact_generations g ON g.id=e.active_generation_id
            WHERE (%s::bigint IS NULL OR e.owner_tg_user_id=%s) AND (%s::bigint IS NULL OR e.peer_tg_user_id=%s)
            ORDER BY e.owner_tg_user_id,e.peer_tg_user_id""", (owner_id, owner_id, peer_id, peer_id))
