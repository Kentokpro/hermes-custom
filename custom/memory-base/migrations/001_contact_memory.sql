-- HermesExt §26. Additive migration; run by the deployment owner, never by the model.
-- No source/legacy summary is altered and no generation is activated here.
BEGIN;

CREATE TABLE IF NOT EXISTS public.nscontact_schema_migrations (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS public.nscontact_executors (
    owner_tg_user_id bigint NOT NULL,
    peer_tg_user_id bigint NOT NULL,
    category text,
    paused boolean NOT NULL DEFAULT false,
    active_generation_id uuid,
    revision bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(owner_tg_user_id, peer_tg_user_id),
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id)
      REFERENCES public.contacts(owner_tg_user_id,peer_tg_user_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS public.nscontact_styles (
    owner_tg_user_id bigint NOT NULL,
    category text NOT NULL,
    version text NOT NULL,
    instructions text NOT NULL CHECK (length(instructions)>0),
    approved boolean NOT NULL DEFAULT false,
    active boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(owner_tg_user_id,category,version),
    CHECK (NOT active OR approved)
);
CREATE UNIQUE INDEX IF NOT EXISTS nscontact_one_active_style
 ON public.nscontact_styles(owner_tg_user_id,category) WHERE active;

CREATE TABLE IF NOT EXISTS public.nscontact_generations (
    id uuid PRIMARY KEY,
    owner_tg_user_id bigint NOT NULL,
    peer_tg_user_id bigint NOT NULL,
    reason text NOT NULL,
    state text NOT NULL DEFAULT 'building'
      CHECK(state IN ('building','ready','active','retired','failed')),
    source_snapshot jsonb NOT NULL,
    through_key jsonb,
    last_block_id uuid,
    active_view_id uuid,
    block_count integer NOT NULL DEFAULT 0 CHECK(block_count>=0),
    source_char_count bigint NOT NULL DEFAULT 0 CHECK(source_char_count>=0),
    validation_report jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(owner_tg_user_id,peer_tg_user_id,id),
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id)
      REFERENCES public.nscontact_executors(owner_tg_user_id,peer_tg_user_id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS nscontact_one_active_generation
 ON public.nscontact_generations(owner_tg_user_id,peer_tg_user_id) WHERE state='active';

-- Capacity demand is a signal. Model work still uses the fenced job queue.
CREATE TABLE IF NOT EXISTS public.nscontact_secondary_demands (
    id uuid PRIMARY KEY,
    owner_tg_user_id bigint NOT NULL,
    peer_tg_user_id bigint NOT NULL,
    context_hash text NOT NULL CHECK(context_hash ~ '^[0-9a-f]{64}$'),
    reason text NOT NULL CHECK(length(reason)>0),
    state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','completed','blocked')),
    metadata jsonb NOT NULL DEFAULT '{}',
    result_view_id uuid,
    completion_reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    UNIQUE(owner_tg_user_id,peer_tg_user_id,context_hash),
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id)
      REFERENCES public.nscontact_executors(owner_tg_user_id,peer_tg_user_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS public.nscontact_jobs (
    id uuid PRIMARY KEY,
    owner_tg_user_id bigint NOT NULL,
    peer_tg_user_id bigint NOT NULL,
    generation_id uuid,
    kind text NOT NULL CHECK(kind IN ('primary','secondary','reply')),
    source_candidate_id bigint,
    idempotency_key text NOT NULL,
    state text NOT NULL DEFAULT 'pending'
      CHECK(state IN ('pending','leased','dispatched','completed','published','rejected','failed','unknown_outcome','cancelled')),
    input_manifest jsonb NOT NULL,
    input_text text NOT NULL,
    input_sha256 text NOT NULL CHECK(input_sha256 ~ '^[0-9a-f]{64}$'),
    prompt_version text NOT NULL,
    expected_previous_block_id uuid,
    request_metadata jsonb NOT NULL DEFAULT '{}',
    worker_id text,
    lease_token text,
    lease_epoch bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    attempt_count integer NOT NULL DEFAULT 0 CHECK(attempt_count>=0),
    attempt_id uuid,
    retry_after timestamptz,
    error_type text,
    result_text text,
    result_metadata jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    UNIQUE(owner_tg_user_id,peer_tg_user_id,kind,idempotency_key),
    UNIQUE(owner_tg_user_id,peer_tg_user_id,generation_id,id),
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id)
      REFERENCES public.nscontact_executors(owner_tg_user_id,peer_tg_user_id) ON DELETE CASCADE,
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id)
      REFERENCES public.nscontact_generations(owner_tg_user_id,peer_tg_user_id,id) ON DELETE CASCADE,
    FOREIGN KEY(source_candidate_id) REFERENCES public.reply_candidates(id) ON DELETE SET NULL,
    CHECK ((kind='reply' AND generation_id IS NULL) OR (kind<>'reply' AND generation_id IS NOT NULL)),
    CHECK (kind='reply' OR source_candidate_id IS NULL)
);
CREATE INDEX IF NOT EXISTS nscontact_jobs_schedule
 ON public.nscontact_jobs(kind,retry_after,created_at) WHERE state='pending';
CREATE INDEX IF NOT EXISTS nscontact_jobs_reply_candidate
 ON public.nscontact_jobs(source_candidate_id) WHERE source_candidate_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS nscontact_one_outstanding_kind
 ON public.nscontact_jobs(owner_tg_user_id,peer_tg_user_id,kind)
 WHERE state IN ('leased','dispatched','completed','unknown_outcome');

CREATE TABLE IF NOT EXISTS public.nscontact_attempts (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
    ordinal integer NOT NULL CHECK(ordinal>0),
    lease_token text NOT NULL,
    lease_epoch bigint NOT NULL,
    state text NOT NULL DEFAULT 'prepared'
      CHECK(state IN ('prepared','dispatched','completed','rejected','failed','unknown_outcome','not_submitted')),
    request_metadata jsonb NOT NULL DEFAULT '{}',
    result_text text,
    result_metadata jsonb,
    error_type text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    dispatched_at timestamptz,
    finished_at timestamptz,
    UNIQUE(job_id,ordinal),
    UNIQUE(job_id,lease_token)
);

CREATE TABLE IF NOT EXISTS public.nscontact_blocks (
    id uuid PRIMARY KEY,
    owner_tg_user_id bigint NOT NULL,
    peer_tg_user_id bigint NOT NULL,
    generation_id uuid NOT NULL,
    ordinal integer NOT NULL CHECK(ordinal>0),
    job_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_jobs(id),
    attempt_id uuid NOT NULL REFERENCES public.nscontact_attempts(id),
    previous_block_id uuid,
    input_manifest jsonb NOT NULL,
    input_sha256 text NOT NULL CHECK(input_sha256 ~ '^[0-9a-f]{64}$'),
    source_char_count bigint NOT NULL CHECK(source_char_count>=0),
    source_message_count bigint NOT NULL CHECK(source_message_count>0),
    first_key jsonb NOT NULL,
    last_key jsonb NOT NULL,
    summary_text text NOT NULL CHECK(length(btrim(summary_text))>0),
    summary_sha256 text NOT NULL CHECK(summary_sha256 ~ '^[0-9a-f]{64}$'),
    metadata jsonb NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(generation_id,ordinal),
    UNIQUE(owner_tg_user_id,peer_tg_user_id,generation_id,id),
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id)
      REFERENCES public.nscontact_generations(owner_tg_user_id,peer_tg_user_id,id) ON DELETE CASCADE,
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id,previous_block_id)
      REFERENCES public.nscontact_blocks(owner_tg_user_id,peer_tg_user_id,generation_id,id)
      DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE IF NOT EXISTS public.nscontact_attempt_receipts (
    id uuid PRIMARY KEY,
    attempt_id uuid NOT NULL REFERENCES public.nscontact_attempts(id) ON DELETE CASCADE,
    source text NOT NULL CHECK(source IN ('model_result','late_result','reconciliation')),
    status text NOT NULL,
    result_text text,
    metadata jsonb NOT NULL,
    receipt_sha256 text NOT NULL CHECK(receipt_sha256 ~ '^[0-9a-f]{64}$'),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(attempt_id,receipt_sha256)
);

CREATE TABLE IF NOT EXISTS public.nscontact_views (
    id uuid PRIMARY KEY,
    owner_tg_user_id bigint NOT NULL,
    peer_tg_user_id bigint NOT NULL,
    generation_id uuid NOT NULL,
    job_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_jobs(id),
    attempt_id uuid NOT NULL REFERENCES public.nscontact_attempts(id),
    covered_block_ids jsonb NOT NULL CHECK(jsonb_typeof(covered_block_ids)='array'),
    covered_through_ordinal integer NOT NULL CHECK(covered_through_ordinal>0),
    coverage_sha256 text NOT NULL CHECK(coverage_sha256 ~ '^[0-9a-f]{64}$'),
    summary_text text NOT NULL CHECK(length(btrim(summary_text))>0),
    summary_sha256 text NOT NULL CHECK(summary_sha256 ~ '^[0-9a-f]{64}$'),
    metadata jsonb NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(owner_tg_user_id,peer_tg_user_id,generation_id,id),
    FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id)
      REFERENCES public.nscontact_generations(owner_tg_user_id,peer_tg_user_id,id) ON DELETE CASCADE
);

DO $constraints$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conname='nscontact_executor_active_generation') THEN
  ALTER TABLE public.nscontact_executors ADD CONSTRAINT nscontact_executor_active_generation
   FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,active_generation_id)
   REFERENCES public.nscontact_generations(owner_tg_user_id,peer_tg_user_id,id)
   DEFERRABLE INITIALLY DEFERRED;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conname='nscontact_generation_last_block') THEN
  ALTER TABLE public.nscontact_generations ADD CONSTRAINT nscontact_generation_last_block
   FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,id,last_block_id)
   REFERENCES public.nscontact_blocks(owner_tg_user_id,peer_tg_user_id,generation_id,id)
   DEFERRABLE INITIALLY DEFERRED;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conname='nscontact_generation_active_view') THEN
  ALTER TABLE public.nscontact_generations ADD CONSTRAINT nscontact_generation_active_view
   FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,id,active_view_id)
   REFERENCES public.nscontact_views(owner_tg_user_id,peer_tg_user_id,generation_id,id)
   DEFERRABLE INITIALLY DEFERRED;
 END IF;
END
$constraints$;

CREATE OR REPLACE FUNCTION public.nscontact_immutable_memory() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 -- Preserve the existing explicitly authorized contact-delete operation. Direct
 -- deletion/replacement of blocks while the registered contact exists is forbidden.
 IF TG_OP='DELETE' AND NOT EXISTS(
  SELECT 1 FROM public.contacts WHERE owner_tg_user_id=OLD.owner_tg_user_id
   AND peer_tg_user_id=OLD.peer_tg_user_id
 ) THEN RETURN OLD; END IF;
 RAISE EXCEPTION 'published_contact_memory_is_immutable' USING ERRCODE='55000';
END
$fn$;
DROP TRIGGER IF EXISTS nscontact_blocks_immutable ON public.nscontact_blocks;
CREATE TRIGGER nscontact_blocks_immutable BEFORE UPDATE OR DELETE ON public.nscontact_blocks
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_immutable_memory();
DROP TRIGGER IF EXISTS nscontact_views_immutable ON public.nscontact_views;
CREATE TRIGGER nscontact_views_immutable BEFORE UPDATE OR DELETE ON public.nscontact_views
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_immutable_memory();

CREATE OR REPLACE FUNCTION public.nscontact_job_input_immutable() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF ROW(NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.generation_id,NEW.kind,
        NEW.idempotency_key,NEW.input_manifest,NEW.input_text,NEW.input_sha256,
        NEW.prompt_version,NEW.expected_previous_block_id,
        NEW.request_metadata->'instructions',NEW.request_metadata->'instructions_sha256',
        NEW.request_metadata->'manual_retry_of',NEW.request_metadata->'manual_retry_max_attempts')
    IS DISTINCT FROM ROW(OLD.owner_tg_user_id,OLD.peer_tg_user_id,OLD.generation_id,OLD.kind,
        OLD.idempotency_key,OLD.input_manifest,OLD.input_text,OLD.input_sha256,
        OLD.prompt_version,OLD.expected_previous_block_id,
        OLD.request_metadata->'instructions',OLD.request_metadata->'instructions_sha256',
        OLD.request_metadata->'manual_retry_of',OLD.request_metadata->'manual_retry_max_attempts') THEN
  RAISE EXCEPTION 'contact_job_input_is_immutable' USING ERRCODE='55000';
 END IF;
 IF OLD.request_metadata->>'wire_request_hash' IS NOT NULL
    AND NEW.request_metadata->'wire_request_hash' IS DISTINCT FROM OLD.request_metadata->'wire_request_hash' THEN
  RAISE EXCEPTION 'contact_wire_request_identity_is_immutable' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;
CREATE OR REPLACE FUNCTION public.nscontact_receipt_immutable() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF TG_OP='DELETE' AND NOT EXISTS(
  SELECT 1 FROM public.nscontact_attempts a JOIN public.nscontact_jobs j ON j.id=a.job_id
   JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id) WHERE a.id=OLD.attempt_id
 ) THEN RETURN OLD; END IF;
 RAISE EXCEPTION 'contact_attempt_receipt_is_immutable' USING ERRCODE='55000';
END
$fn$;
DROP TRIGGER IF EXISTS nscontact_receipts_immutable ON public.nscontact_attempt_receipts;
CREATE TRIGGER nscontact_receipts_immutable BEFORE UPDATE OR DELETE ON public.nscontact_attempt_receipts
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_receipt_immutable();
DROP TRIGGER IF EXISTS nscontact_jobs_input_immutable ON public.nscontact_jobs;
CREATE TRIGGER nscontact_jobs_input_immutable BEFORE UPDATE ON public.nscontact_jobs
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_job_input_immutable();

CREATE OR REPLACE FUNCTION public.nscontact_register_contact() RETURNS trigger
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF NEW.history_enabled AND NEW.policy<>'disabled' THEN
  INSERT INTO public.nscontact_executors(owner_tg_user_id,peer_tg_user_id,category)
   VALUES(NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.category)
   ON CONFLICT(owner_tg_user_id,peer_tg_user_id) DO UPDATE
    SET category=EXCLUDED.category,updated_at=clock_timestamp(),revision=public.nscontact_executors.revision+1
    WHERE public.nscontact_executors.category IS DISTINCT FROM EXCLUDED.category;
 END IF;
 RETURN NEW;
END
$fn$;
CREATE OR REPLACE FUNCTION public.nscontact_lock_contact(owner_id bigint, peer_id bigint)
 RETURNS TABLE(category text,policy text,history_enabled boolean,auto_send_enabled boolean)
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $fn$
DECLARE c public.contacts%ROWTYPE;
BEGIN
 SELECT * INTO c FROM public.contacts
  WHERE owner_tg_user_id=owner_id AND peer_tg_user_id=peer_id FOR SHARE;
 IF NOT FOUND OR NOT c.history_enabled OR c.policy='disabled' THEN
  RAISE EXCEPTION 'contact_not_allowed' USING ERRCODE='42501';
 END IF;
 RETURN QUERY SELECT c.category,c.policy,c.history_enabled,c.auto_send_enabled;
END
$fn$;
DROP TRIGGER IF EXISTS nscontact_contact_registration ON public.contacts;
CREATE TRIGGER nscontact_contact_registration
 AFTER INSERT OR UPDATE OF history_enabled,policy,category ON public.contacts
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_register_contact();

ALTER TABLE public.nscontact_schema_migrations OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_executors OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_styles OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_generations OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_jobs OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_attempts OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_blocks OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_views OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_attempt_receipts OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_secondary_demands OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_immutable_memory() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_job_input_immutable() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_receipt_immutable() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_register_contact() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_lock_contact(bigint,bigint) OWNER TO hermes_ext_app;
REVOKE ALL ON public.nscontact_schema_migrations,public.nscontact_executors,
 public.nscontact_styles,public.nscontact_generations,public.nscontact_jobs,
 public.nscontact_attempts,public.nscontact_blocks,public.nscontact_views,public.nscontact_attempt_receipts,
 public.nscontact_secondary_demands FROM PUBLIC;
REVOKE ALL ON FUNCTION public.nscontact_immutable_memory(),public.nscontact_job_input_immutable(),
 public.nscontact_register_contact(),public.nscontact_lock_contact(bigint,bigint),public.nscontact_receipt_immutable() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.nscontact_lock_contact(bigint,bigint) TO hermes;
GRANT SELECT ON public.nscontact_schema_migrations,public.nscontact_styles TO hermes;
GRANT SELECT,INSERT,UPDATE ON public.nscontact_executors,public.nscontact_generations,
 public.nscontact_jobs,public.nscontact_attempts,public.nscontact_secondary_demands TO hermes;
GRANT SELECT,INSERT ON public.nscontact_blocks,public.nscontact_views,public.nscontact_attempt_receipts TO hermes;
DO $grant$
BEGIN
 IF EXISTS(SELECT FROM pg_roles WHERE rolname='nsbridge') THEN
  GRANT SELECT ON public.nscontact_executors,public.nscontact_styles,
   public.nscontact_generations,public.nscontact_jobs,public.nscontact_blocks,
   public.nscontact_views TO nsbridge;
 END IF;
END
$grant$;
-- Seed existing contacts only after every DDL/ownership/permission change on
-- nscontact_executors. Its deferred active-generation FK queues trigger events
-- even when active_generation_id is NULL; a following ALTER TABLE in the same
-- install transaction would fail with SQLSTATE 55006 (pending trigger events).
-- Do not disable the FK or force unrelated deferred constraints to immediate.
INSERT INTO public.nscontact_executors(owner_tg_user_id,peer_tg_user_id,category)
 SELECT owner_tg_user_id,peer_tg_user_id,category FROM public.contacts
 WHERE history_enabled AND policy<>'disabled'
 ON CONFLICT(owner_tg_user_id,peer_tg_user_id) DO NOTHING;

INSERT INTO public.nscontact_schema_migrations(version) VALUES(1) ON CONFLICT DO NOTHING;
COMMIT;
