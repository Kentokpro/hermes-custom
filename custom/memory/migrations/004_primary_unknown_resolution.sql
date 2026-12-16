-- Add an explicit owner scheduling disposition without inventing an outcome.
-- Run transactionally as the owner. This migration schedules no work.
ALTER TABLE public.nscontact_jobs ADD COLUMN IF NOT EXISTS superseded_by_job_id uuid;

CREATE TABLE IF NOT EXISTS public.nscontact_primary_resolutions (
 id uuid PRIMARY KEY,
 original_job_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
 original_attempt_id uuid NOT NULL REFERENCES public.nscontact_attempts(id) ON DELETE CASCADE,
 successor_job_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
 owner_tg_user_id bigint NOT NULL,
 peer_tg_user_id bigint NOT NULL,
 generation_id uuid NOT NULL,
 plan_sha256 text NOT NULL CHECK (plan_sha256 ~ '^[0-9a-f]{64}$'),
 approval jsonb NOT NULL CHECK (jsonb_typeof(approval)='object'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CONSTRAINT nscontact_primary_resolution_distinct_jobs CHECK (original_job_id<>successor_job_id),
 CONSTRAINT nscontact_primary_resolution_ack CHECK ((
   approval->'authorization'->'possible_duplicate_provider_compute_acknowledged'='true'::jsonb
   AND approval->'authorization'->>'plan_sha256'=plan_sha256) IS TRUE),
 FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id,original_job_id)
  REFERENCES public.nscontact_jobs(owner_tg_user_id,peer_tg_user_id,generation_id,id) ON DELETE CASCADE,
 FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id,successor_job_id)
  REFERENCES public.nscontact_jobs(owner_tg_user_id,peer_tg_user_id,generation_id,id) ON DELETE CASCADE
);
ALTER TABLE public.nscontact_primary_resolutions OWNER TO hermes_ext_app;
REVOKE ALL ON public.nscontact_primary_resolutions FROM PUBLIC,hermes;
GRANT SELECT ON public.nscontact_primary_resolutions TO hermes;

DO $ddl$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='public.nscontact_jobs'::regclass
                 AND conname='nscontact_superseded_primary_scope') THEN
  ALTER TABLE public.nscontact_jobs ADD CONSTRAINT nscontact_superseded_primary_scope
    CHECK (superseded_by_job_id IS NULL OR (kind='primary' AND state='unknown_outcome'));
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='public.nscontact_jobs'::regclass
                 AND conname='nscontact_superseded_primary_successor_fk') THEN
  ALTER TABLE public.nscontact_jobs ADD CONSTRAINT nscontact_superseded_primary_successor_fk
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id,superseded_by_job_id)
    REFERENCES public.nscontact_jobs(owner_tg_user_id,peer_tg_user_id,generation_id,id)
    DEFERRABLE INITIALLY DEFERRED;
 END IF;
END
$ddl$;

DROP INDEX IF EXISTS public.nscontact_one_outstanding_kind;
CREATE UNIQUE INDEX nscontact_one_outstanding_kind
 ON public.nscontact_jobs(owner_tg_user_id,peer_tg_user_id,kind)
 WHERE state IN ('leased','dispatched','completed','unknown_outcome')
   AND superseded_by_job_id IS NULL;

CREATE OR REPLACE FUNCTION public.nscontact_primary_resolution_job_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE resolution public.nscontact_primary_resolutions%ROWTYPE;
BEGIN
 IF TG_OP='INSERT' THEN
  IF NEW.superseded_by_job_id IS NOT NULL THEN
   RAISE EXCEPTION 'primary_resolution_disposition_requires_existing_job' USING ERRCODE='55000';
  END IF;
 ELSE
  IF OLD.superseded_by_job_id IS NOT NULL THEN
   IF to_jsonb(NEW) IS DISTINCT FROM to_jsonb(OLD) THEN
    RAISE EXCEPTION 'superseded_primary_job_is_immutable' USING ERRCODE='55000';
   END IF;
   RETURN NEW;
  END IF;
  IF ROW(NEW.request_metadata->'owner_successor_of',NEW.request_metadata->'owner_resolution_id')
     IS DISTINCT FROM ROW(OLD.request_metadata->'owner_successor_of',OLD.request_metadata->'owner_resolution_id') THEN
   RAISE EXCEPTION 'primary_resolution_job_identity_is_immutable' USING ERRCODE='55000';
  END IF;
  IF OLD.request_metadata ? 'owner_successor_of'
     AND ROW(NEW.request_metadata->'after_key',NEW.request_metadata->'through_message_id',
             NEW.request_metadata->'batch',NEW.request_metadata->'format')
      IS DISTINCT FROM ROW(OLD.request_metadata->'after_key',OLD.request_metadata->'through_message_id',
             OLD.request_metadata->'batch',OLD.request_metadata->'format') THEN
   RAISE EXCEPTION 'primary_resolution_child_source_snapshot_is_immutable' USING ERRCODE='55000';
  END IF;
  IF NEW.superseded_by_job_id IS NOT NULL THEN
   IF OLD.kind<>'primary' OR OLD.state<>'unknown_outcome'
      OR (to_jsonb(NEW)-'superseded_by_job_id') IS DISTINCT FROM (to_jsonb(OLD)-'superseded_by_job_id') THEN
    RAISE EXCEPTION 'primary_resolution_parent_changed' USING ERRCODE='55000';
   END IF;
   SELECT * INTO resolution FROM public.nscontact_primary_resolutions
    WHERE original_job_id=OLD.id AND successor_job_id=NEW.superseded_by_job_id;
   IF NOT FOUND OR resolution.original_attempt_id IS DISTINCT FROM OLD.attempt_id
      OR ROW(resolution.owner_tg_user_id,resolution.peer_tg_user_id,resolution.generation_id)
       IS DISTINCT FROM ROW(OLD.owner_tg_user_id,OLD.peer_tg_user_id,OLD.generation_id) THEN
    RAISE EXCEPTION 'primary_resolution_owner_decision_required' USING ERRCODE='55000';
   END IF;
  END IF;
 END IF;
 IF (NEW.request_metadata ? 'owner_successor_of') <> (NEW.request_metadata ? 'owner_resolution_id') THEN
  RAISE EXCEPTION 'primary_resolution_child_identity_incomplete' USING ERRCODE='55000';
 END IF;
 IF NEW.request_metadata ? 'owner_successor_of' THEN
  IF NEW.kind<>'primary' OR jsonb_typeof(NEW.request_metadata->'owner_successor_of')<>'string'
     OR jsonb_typeof(NEW.request_metadata->'owner_resolution_id')<>'string' THEN
   RAISE EXCEPTION 'primary_resolution_requires_primary_child' USING ERRCODE='55000';
  END IF;
  IF NEW.state<>'pending' THEN
   SELECT * INTO resolution FROM public.nscontact_primary_resolutions
    WHERE id=(NEW.request_metadata->>'owner_resolution_id')::uuid
      AND original_job_id=(NEW.request_metadata->>'owner_successor_of')::uuid
      AND successor_job_id=NEW.id;
   IF NOT FOUND OR NOT EXISTS (SELECT 1 FROM public.nscontact_jobs p
         WHERE p.id=resolution.original_job_id AND p.state='unknown_outcome'
           AND p.superseded_by_job_id=NEW.id) THEN
    RAISE EXCEPTION 'primary_resolution_child_not_authorized' USING ERRCODE='55000';
   END IF;
  END IF;
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_primary_resolution_attempt_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE replacement uuid;
BEGIN
 -- Lock the job, not another attempt, so receipt insertion and owner approval
 -- share one serialization point. The owner transaction never locks attempts.
 IF TG_OP='UPDATE' THEN
  SELECT superseded_by_job_id INTO replacement FROM public.nscontact_jobs
   WHERE id=OLD.job_id AND kind='primary' FOR UPDATE;
  IF replacement IS NOT NULL THEN
   RAISE EXCEPTION 'superseded_primary_attempt_is_immutable' USING ERRCODE='55000';
  END IF;
 END IF;
 IF TG_OP='INSERT' OR NEW.job_id IS DISTINCT FROM OLD.job_id THEN
  SELECT superseded_by_job_id INTO replacement FROM public.nscontact_jobs
   WHERE id=NEW.job_id AND kind='primary' FOR UPDATE;
  IF replacement IS NOT NULL THEN
   RAISE EXCEPTION 'superseded_primary_attempt_is_immutable' USING ERRCODE='55000';
  END IF;
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_primary_resolution_receipt_lock() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 PERFORM j.id FROM public.nscontact_jobs j JOIN public.nscontact_attempts a ON a.job_id=j.id
  WHERE a.id=NEW.attempt_id AND j.kind='primary' FOR UPDATE OF j;
 IF NOT FOUND AND NOT EXISTS (SELECT 1 FROM public.nscontact_attempts WHERE id=NEW.attempt_id) THEN
  RAISE EXCEPTION 'primary_resolution_receipt_attempt_missing' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_primary_resolution_immutable() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 -- Keep the existing explicit contact-deletion cascade contract.
 IF TG_OP='DELETE' AND NOT EXISTS (SELECT 1 FROM public.contacts
     WHERE owner_tg_user_id=OLD.owner_tg_user_id AND peer_tg_user_id=OLD.peer_tg_user_id) THEN
  RETURN OLD;
 END IF;
 RAISE EXCEPTION 'primary_resolution_decision_is_immutable' USING ERRCODE='55000';
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_primary_resolution_integrity() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE
 resolution public.nscontact_primary_resolutions%ROWTYPE;
 parent public.nscontact_jobs%ROWTYPE;
 child public.nscontact_jobs%ROWTYPE;
 decision_id uuid;
BEGIN
 IF TG_TABLE_NAME='nscontact_jobs' THEN
  IF NOT (NEW.request_metadata ? 'owner_successor_of') THEN RETURN NULL; END IF;
  decision_id=(NEW.request_metadata->>'owner_resolution_id')::uuid;
 ELSE
  decision_id=NEW.id;
 END IF;
 SELECT * INTO resolution FROM public.nscontact_primary_resolutions WHERE id=decision_id;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'primary_resolution_owner_decision_required' USING ERRCODE='55000';
 END IF;
 SELECT * INTO parent FROM public.nscontact_jobs WHERE id=resolution.original_job_id;
 SELECT * INTO child FROM public.nscontact_jobs WHERE id=resolution.successor_job_id;
 IF parent.id IS NULL OR child.id IS NULL OR parent.kind<>'primary' OR child.kind<>'primary'
    OR parent.state<>'unknown_outcome' OR parent.superseded_by_job_id IS DISTINCT FROM child.id
    OR parent.attempt_id IS DISTINCT FROM resolution.original_attempt_id
    OR ROW(parent.owner_tg_user_id,parent.peer_tg_user_id,parent.generation_id)
      IS DISTINCT FROM ROW(resolution.owner_tg_user_id,resolution.peer_tg_user_id,resolution.generation_id)
    OR ROW(parent.owner_tg_user_id,parent.peer_tg_user_id,parent.generation_id,parent.input_text,
           parent.input_manifest,parent.input_sha256,parent.expected_previous_block_id)
      IS DISTINCT FROM ROW(child.owner_tg_user_id,child.peer_tg_user_id,child.generation_id,child.input_text,
           child.input_manifest,child.input_sha256,child.expected_previous_block_id)
    OR (parent.request_metadata->'after_key') IS DISTINCT FROM (child.request_metadata->'after_key')
    OR (parent.request_metadata->'through_message_id') IS DISTINCT FROM (child.request_metadata->'through_message_id')
    OR child.request_metadata->>'owner_successor_of' IS DISTINCT FROM parent.id::text
    OR child.request_metadata->>'owner_resolution_id' IS DISTINCT FROM resolution.id::text
    OR child.idempotency_key IS DISTINCT FROM ('owner-primary-successor:'||parent.id::text)
    OR NOT EXISTS (SELECT 1 FROM public.nscontact_attempts
       WHERE id=resolution.original_attempt_id AND job_id=parent.id AND state='unknown_outcome') THEN
  RAISE EXCEPTION 'primary_resolution_identity_conflict' USING ERRCODE='55000';
 END IF;
 IF parent.request_metadata ? 'owner_successor_of' OR parent.request_metadata ? 'manual_retry_of' THEN
  RAISE EXCEPTION 'primary_resolution_successor_chain_forbidden' USING ERRCODE='55000';
 END IF;
 IF resolution.approval->'plan'->>'request_id' IS DISTINCT FROM resolution.id::text
    OR resolution.approval->'plan'->>'original_job_id' IS DISTINCT FROM parent.id::text
    OR resolution.approval->'plan'->>'original_attempt_id' IS DISTINCT FROM resolution.original_attempt_id::text
    OR resolution.approval->'plan'->>'input_sha256' IS DISTINCT FROM parent.input_sha256
    OR resolution.approval->'plan'->>'prompt_version' IS DISTINCT FROM child.prompt_version
    OR resolution.approval->'plan'->>'compression_policy_sha256'
       IS DISTINCT FROM child.request_metadata->>'compression_policy_sha256'
    OR resolution.approval->'plan'->'compression_profile'
       IS DISTINCT FROM child.request_metadata->'compression_profile' THEN
  RAISE EXCEPTION 'primary_resolution_approved_plan_mismatch' USING ERRCODE='55000';
 END IF;
 RETURN NULL;
END
$fn$;

ALTER FUNCTION public.nscontact_primary_resolution_job_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_primary_resolution_attempt_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_primary_resolution_receipt_lock() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_primary_resolution_immutable() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_primary_resolution_integrity() OWNER TO hermes_ext_app;
REVOKE ALL ON FUNCTION public.nscontact_primary_resolution_job_guard(),public.nscontact_primary_resolution_attempt_guard(),
 public.nscontact_primary_resolution_receipt_lock(),public.nscontact_primary_resolution_immutable(),
 public.nscontact_primary_resolution_integrity() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.nscontact_primary_resolution_job_guard(),public.nscontact_primary_resolution_attempt_guard(),
 public.nscontact_primary_resolution_receipt_lock(),public.nscontact_primary_resolution_immutable(),
 public.nscontact_primary_resolution_integrity() TO hermes;

DROP TRIGGER IF EXISTS nscontact_primary_resolution_job_guard_trg ON public.nscontact_jobs;
CREATE TRIGGER nscontact_primary_resolution_job_guard_trg BEFORE INSERT OR UPDATE ON public.nscontact_jobs
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_primary_resolution_job_guard();
DROP TRIGGER IF EXISTS nscontact_primary_resolution_attempt_guard_trg ON public.nscontact_attempts;
CREATE TRIGGER nscontact_primary_resolution_attempt_guard_trg BEFORE INSERT OR UPDATE ON public.nscontact_attempts
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_primary_resolution_attempt_guard();
DROP TRIGGER IF EXISTS nscontact_primary_resolution_receipt_lock_trg ON public.nscontact_attempt_receipts;
CREATE TRIGGER nscontact_primary_resolution_receipt_lock_trg BEFORE INSERT ON public.nscontact_attempt_receipts
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_primary_resolution_receipt_lock();
DROP TRIGGER IF EXISTS nscontact_primary_resolution_immutable_trg ON public.nscontact_primary_resolutions;
CREATE TRIGGER nscontact_primary_resolution_immutable_trg BEFORE UPDATE OR DELETE ON public.nscontact_primary_resolutions
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_primary_resolution_immutable();
DROP TRIGGER IF EXISTS nscontact_primary_resolution_decision_integrity_trg ON public.nscontact_primary_resolutions;
CREATE CONSTRAINT TRIGGER nscontact_primary_resolution_decision_integrity_trg
 AFTER INSERT ON public.nscontact_primary_resolutions DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_primary_resolution_integrity();
DROP TRIGGER IF EXISTS nscontact_primary_resolution_child_integrity_trg ON public.nscontact_jobs;
CREATE CONSTRAINT TRIGGER nscontact_primary_resolution_child_integrity_trg
 AFTER INSERT ON public.nscontact_jobs DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_primary_resolution_integrity();
