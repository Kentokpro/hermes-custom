-- Additive recovery execution families. The caller owns the installation
-- transaction. This migration grants no new source permissions, adopts no
-- historical job, enqueues no request and leaves every schema004 guard intact.

-- The existing notifier claims only pending rows. A late winning response can
-- cancel this family's still-pending notice without forging delivery evidence.
-- No rows, other constraints, table ownership or privileges change here.
DO $alerts$
DECLARE actual text;
BEGIN
 SELECT pg_get_constraintdef(oid,false) INTO actual FROM pg_constraint
 WHERE conrelid='public.system_alerts'::regclass AND conname='system_alerts_state_check' AND contype='c';
 IF actual = $$CHECK ((state = ANY (ARRAY['pending'::text, 'sending'::text, 'delivered'::text, 'uncertain'::text, 'cancelled'::text])))$$ THEN
  NULL;
 ELSIF actual = $$CHECK ((state = ANY (ARRAY['pending'::text, 'sending'::text, 'delivered'::text, 'uncertain'::text])))$$ THEN
  ALTER TABLE public.system_alerts DROP CONSTRAINT system_alerts_state_check;
  ALTER TABLE public.system_alerts ADD CONSTRAINT system_alerts_state_check
   CHECK(state IN ('pending','sending','delivered','uncertain','cancelled'));
 ELSE
  RAISE EXCEPTION 'system_alerts_state_contract_changed' USING ERRCODE='55000';
 END IF;
END
$alerts$;

CREATE TABLE IF NOT EXISTS public.nscontact_recovery_authorizations (
 id uuid PRIMARY KEY,
 anchor_job_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
 policy jsonb NOT NULL CHECK(policy='{"delays_seconds":[120,300,480,660,840,3600,14400],"kinds":["primary","secondary"],"max_attempts":8,"terminal_notification":"General","unknown_outcome_retry":true,"version":1,"winner":"first_valid_complete_receipt"}'::jsonb),
 policy_sha256 text NOT NULL CHECK(policy_sha256='a38b50d85e485b3c647bec78d680ede293552a0f848d929a0fc61e5385bb688a'),
 historical_job_ids jsonb NOT NULL CHECK(jsonb_typeof(historical_job_ids)='array' AND jsonb_array_length(historical_job_ids)>0),
 plan_sha256 text NOT NULL CHECK(plan_sha256 ~ '^[0-9a-f]{64}$'),
 approval jsonb NOT NULL CHECK((approval->'possible_duplicate_provider_compute_acknowledged'='true'::jsonb) IS TRUE),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS public.nscontact_recovery_families (
 id uuid PRIMARY KEY,
 anchor_job_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
 owner_tg_user_id bigint NOT NULL,
 peer_tg_user_id bigint NOT NULL,
 generation_id uuid NOT NULL,
 kind text NOT NULL CHECK(kind IN ('primary','secondary')),
 policy jsonb NOT NULL CHECK(policy='{"delays_seconds":[120,300,480,660,840,3600,14400],"kinds":["primary","secondary"],"max_attempts":8,"terminal_notification":"General","unknown_outcome_retry":true,"version":1,"winner":"first_valid_complete_receipt"}'::jsonb),
 policy_sha256 text NOT NULL CHECK(policy_sha256='a38b50d85e485b3c647bec78d680ede293552a0f848d929a0fc61e5385bb688a'),
 identity_sha256 text NOT NULL CHECK(identity_sha256 ~ '^[0-9a-f]{64}$'),
 state text NOT NULL DEFAULT 'active' CHECK(state IN ('active','candidate','published','exhausted','blocked')),
 publication_blocked boolean NOT NULL DEFAULT false,
 used_slots integer NOT NULL DEFAULT 0 CHECK(used_slots BETWEEN 0 AND 8),
 next_due_at timestamptz,
 last_error_type text CHECK(last_error_type IS NULL OR last_error_type ~ '^[A-Za-z0-9_.:-]{1,160}$'),
 last_result_metadata jsonb,
 winner_receipt_id uuid REFERENCES public.nscontact_attempt_receipts(id),
 winner_slot_id uuid,
 result_block_id uuid REFERENCES public.nscontact_blocks(id),
 result_view_id uuid REFERENCES public.nscontact_views(id),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 finished_at timestamptz,
 UNIQUE(owner_tg_user_id,peer_tg_user_id,generation_id,kind,identity_sha256),
 FOREIGN KEY(owner_tg_user_id,peer_tg_user_id,generation_id,anchor_job_id)
   REFERENCES public.nscontact_jobs(owner_tg_user_id,peer_tg_user_id,generation_id,id) ON DELETE CASCADE,
 CHECK((winner_receipt_id IS NULL)=(winner_slot_id IS NULL)),
 CHECK(NOT publication_blocked OR state='blocked'),
 CHECK(result_block_id IS NULL OR kind='primary'),
 CHECK(result_view_id IS NULL OR kind='secondary'),
 CHECK(state<>'published' OR (winner_receipt_id IS NOT NULL AND
   ((kind='primary' AND result_block_id IS NOT NULL) OR (kind='secondary' AND result_view_id IS NOT NULL))))
);
CREATE UNIQUE INDEX IF NOT EXISTS nscontact_one_unresolved_recovery_kind
 ON public.nscontact_recovery_families(owner_tg_user_id,peer_tg_user_id,kind) WHERE state<>'published';

CREATE TABLE IF NOT EXISTS public.nscontact_recovery_members (
 job_id uuid PRIMARY KEY REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
 family_id uuid NOT NULL REFERENCES public.nscontact_recovery_families(id) ON DELETE CASCADE,
 eligible_winner boolean NOT NULL,
 identity_sha256 text NOT NULL CHECK(identity_sha256 ~ '^[0-9a-f]{64}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(family_id,job_id)
);

CREATE TABLE IF NOT EXISTS public.nscontact_recovery_slots (
 id uuid PRIMARY KEY,
 family_id uuid NOT NULL REFERENCES public.nscontact_recovery_families(id) ON DELETE CASCADE,
 ordinal integer NOT NULL CHECK(ordinal BETWEEN 1 AND 8),
 job_id uuid NOT NULL REFERENCES public.nscontact_jobs(id) ON DELETE CASCADE,
 attempt_id uuid UNIQUE REFERENCES public.nscontact_attempts(id) DEFERRABLE INITIALLY DEFERRED,
 is_legacy boolean NOT NULL DEFAULT false,
 state text NOT NULL CHECK(state IN ('pending','leased','dispatched','unknown_outcome','completed','failed','not_sent','cancelled')),
 due_at timestamptz NOT NULL,
 worker_id text,
 lease_token text,
 lease_epoch bigint NOT NULL DEFAULT 0,
 lease_until timestamptz,
 request_metadata jsonb NOT NULL DEFAULT '{}',
 result_metadata jsonb,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 dispatched_at timestamptz,
 ended_at timestamptz,
 UNIQUE(family_id,ordinal),
 UNIQUE(family_id,id),
 FOREIGN KEY(family_id,job_id) REFERENCES public.nscontact_recovery_members(family_id,job_id) ON DELETE CASCADE,
 CHECK(attempt_id IS NULL OR attempt_id=id),
 CHECK(NOT is_legacy OR attempt_id IS NOT NULL),
 CHECK((state IN ('pending','cancelled') AND attempt_id IS NULL) OR
       (state NOT IN ('pending','cancelled') AND attempt_id IS NOT NULL)),
 CHECK(state NOT IN ('leased','dispatched') OR
       (lease_token IS NOT NULL AND lease_until IS NOT NULL AND lease_epoch>0))
);
CREATE UNIQUE INDEX IF NOT EXISTS nscontact_one_pending_recovery_slot
 ON public.nscontact_recovery_slots(family_id) WHERE state='pending';
CREATE UNIQUE INDEX IF NOT EXISTS nscontact_one_live_recovery_slot
 ON public.nscontact_recovery_slots(family_id) WHERE state IN ('leased','dispatched');

CREATE TABLE IF NOT EXISTS public.nscontact_recovery_candidates (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 family_id uuid NOT NULL REFERENCES public.nscontact_recovery_families(id) ON DELETE CASCADE,
 slot_id uuid NOT NULL REFERENCES public.nscontact_recovery_slots(id) ON DELETE CASCADE,
 receipt_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_attempt_receipts(id) ON DELETE CASCADE,
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','rejected','accepted')),
 reason text CHECK(reason IS NULL OR reason ~ '^[A-Za-z0-9_.:-]{1,160}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY(family_id,slot_id) REFERENCES public.nscontact_recovery_slots(family_id,id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS nscontact_recovery_pending_candidates
 ON public.nscontact_recovery_candidates(family_id,id) WHERE status='pending';

DO $ddl$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='public.nscontact_recovery_families'::regclass
               AND conname='nscontact_recovery_winner_slot_fk') THEN
  ALTER TABLE public.nscontact_recovery_families ADD CONSTRAINT nscontact_recovery_winner_slot_fk
   FOREIGN KEY(id,winner_slot_id) REFERENCES public.nscontact_recovery_slots(family_id,id)
   DEFERRABLE INITIALLY DEFERRED;
 END IF;
END
$ddl$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_authorization_immutable() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF TG_OP='DELETE' AND NOT EXISTS(SELECT 1 FROM public.nscontact_jobs WHERE id=OLD.anchor_job_id) THEN RETURN OLD; END IF;
 RAISE EXCEPTION 'recovery_authorization_is_immutable' USING ERRCODE='55000';
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_family_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE j public.nscontact_jobs%ROWTYPE;
BEGIN
 IF TG_OP='DELETE' THEN
  IF NOT EXISTS(SELECT 1 FROM public.contacts WHERE owner_tg_user_id=OLD.owner_tg_user_id AND peer_tg_user_id=OLD.peer_tg_user_id) THEN RETURN OLD; END IF;
  RAISE EXCEPTION 'recovery_family_cannot_be_deleted' USING ERRCODE='55000';
 END IF;
 IF TG_OP='INSERT' THEN
  SELECT * INTO j FROM public.nscontact_jobs WHERE id=NEW.anchor_job_id FOR UPDATE;
  IF NOT FOUND OR j.kind NOT IN ('primary','secondary') OR j.superseded_by_job_id IS NOT NULL
     OR ROW(j.owner_tg_user_id,j.peer_tg_user_id,j.generation_id,j.kind)
      IS DISTINCT FROM ROW(NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.generation_id,NEW.kind) THEN
   RAISE EXCEPTION 'recovery_anchor_scope_invalid' USING ERRCODE='55000';
  END IF;
  IF NOT ((j.state='pending' AND j.attempt_count=0 AND NOT EXISTS(SELECT 1 FROM public.nscontact_attempts WHERE job_id=j.id)
           AND j.request_metadata->'recovery_policy'=NEW.policy
           AND j.request_metadata->>'recovery_policy_sha256'=NEW.policy_sha256)
          OR (j.state='unknown_outcome' AND EXISTS(SELECT 1 FROM public.nscontact_recovery_authorizations a
                 WHERE a.anchor_job_id=j.id AND a.policy=NEW.policy AND a.policy_sha256=NEW.policy_sha256))) THEN
   RAISE EXCEPTION 'recovery_anchor_authorization_required' USING ERRCODE='42501';
  END IF;
 ELSE
  IF ROW(NEW.id,NEW.anchor_job_id,NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.generation_id,
         NEW.kind,NEW.policy,NEW.policy_sha256,NEW.identity_sha256,NEW.created_at)
     IS DISTINCT FROM ROW(OLD.id,OLD.anchor_job_id,OLD.owner_tg_user_id,OLD.peer_tg_user_id,OLD.generation_id,
         OLD.kind,OLD.policy,OLD.policy_sha256,OLD.identity_sha256,OLD.created_at)
     OR NEW.used_slots<OLD.used_slots OR NEW.used_slots>OLD.used_slots+1 THEN
   RAISE EXCEPTION 'recovery_family_identity_or_budget_changed' USING ERRCODE='55000';
  END IF;
  IF OLD.winner_receipt_id IS NOT NULL AND
     ROW(NEW.winner_receipt_id,NEW.winner_slot_id,NEW.result_block_id,NEW.result_view_id,NEW.state)
      IS DISTINCT FROM ROW(OLD.winner_receipt_id,OLD.winner_slot_id,OLD.result_block_id,OLD.result_view_id,OLD.state) THEN
   -- Selecting a winner and appending memory are one transaction. The only
   -- permitted intermediate transition fills the result immediately after it.
   IF NOT (OLD.state='candidate' AND NEW.state='published'
       AND NEW.winner_receipt_id=OLD.winner_receipt_id AND NEW.winner_slot_id=OLD.winner_slot_id
       AND OLD.result_block_id IS NULL AND OLD.result_view_id IS NULL) THEN
    RAISE EXCEPTION 'recovery_winner_is_immutable' USING ERRCODE='55000';
   END IF;
  END IF;
  IF OLD.publication_blocked AND NOT NEW.publication_blocked THEN
   RAISE EXCEPTION 'recovery_publication_hold_is_immutable' USING ERRCODE='55000';
  END IF;
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_member_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE f public.nscontact_recovery_families%ROWTYPE; j public.nscontact_jobs%ROWTYPE;
BEGIN
 IF TG_OP<>'INSERT' THEN
  IF TG_OP='DELETE' AND NOT EXISTS(SELECT 1 FROM public.nscontact_jobs WHERE id=OLD.job_id) THEN RETURN OLD; END IF;
  RAISE EXCEPTION 'recovery_membership_is_immutable' USING ERRCODE='55000';
 END IF;
 SELECT * INTO f FROM public.nscontact_recovery_families WHERE id=NEW.family_id;
 SELECT * INTO j FROM public.nscontact_jobs WHERE id=NEW.job_id FOR UPDATE;
 IF f.id IS NULL OR j.id IS NULL OR ROW(j.owner_tg_user_id,j.peer_tg_user_id,j.generation_id,j.kind)
   IS DISTINCT FROM ROW(f.owner_tg_user_id,f.peer_tg_user_id,f.generation_id,f.kind)
   OR (NEW.eligible_winner AND NEW.identity_sha256<>f.identity_sha256) THEN
  RAISE EXCEPTION 'recovery_member_scope_invalid' USING ERRCODE='55000';
 END IF;
 IF NEW.job_id<>f.anchor_job_id AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_authorizations a
     WHERE a.anchor_job_id=f.anchor_job_id AND a.historical_job_ids ? NEW.job_id::text) THEN
  RAISE EXCEPTION 'recovery_legacy_member_not_authorized' USING ERRCODE='42501';
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_job_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF EXISTS(SELECT 1 FROM public.nscontact_recovery_members WHERE job_id=OLD.id) AND to_jsonb(NEW) IS DISTINCT FROM to_jsonb(OLD) THEN
  RAISE EXCEPTION 'recovery_managed_job_is_historical' USING ERRCODE='55000';
 END IF;
 IF NEW.kind IN ('primary','secondary') AND NEW.state IN ('leased','dispatched','completed')
    AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_members WHERE job_id=NEW.id)
    AND EXISTS(SELECT 1 FROM public.nscontact_recovery_families f
       WHERE f.owner_tg_user_id=NEW.owner_tg_user_id AND f.peer_tg_user_id=NEW.peer_tg_user_id
         AND f.kind=NEW.kind) THEN
  RAISE EXCEPTION 'recovery_family_controls_contact_kind' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_attempt_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE s public.nscontact_recovery_slots%ROWTYPE; f public.nscontact_recovery_families%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_members WHERE job_id=NEW.job_id) THEN RETURN NEW; END IF;
 SELECT * INTO s FROM public.nscontact_recovery_slots WHERE attempt_id=NEW.id;
 IF s.id IS NULL OR s.is_legacy THEN
  RAISE EXCEPTION 'recovery_historical_attempt_is_immutable' USING ERRCODE='55000';
 END IF;
 SELECT * INTO f FROM public.nscontact_recovery_families WHERE id=s.family_id;
 IF NEW.job_id<>f.anchor_job_id OR s.job_id<>NEW.job_id
    OR NEW.lease_token IS DISTINCT FROM s.lease_token OR NEW.lease_epoch<>s.lease_epoch THEN
  RAISE EXCEPTION 'recovery_attempt_slot_mismatch' USING ERRCODE='55000';
 END IF;
 IF TG_OP='INSERT' AND (s.state<>'leased' OR NEW.state<>'prepared') THEN
  RAISE EXCEPTION 'recovery_attempt_not_admitted' USING ERRCODE='55000';
 END IF;
 IF TG_OP='UPDATE' AND OLD.state NOT IN ('prepared','dispatched') AND to_jsonb(NEW) IS DISTINCT FROM to_jsonb(OLD) THEN
  RAISE EXCEPTION 'recovery_terminal_attempt_is_immutable' USING ERRCODE='55000';
 END IF;
 IF TG_OP='UPDATE' AND ROW(NEW.id,NEW.job_id,NEW.ordinal,NEW.lease_token,NEW.lease_epoch,NEW.created_at)
       IS DISTINCT FROM ROW(OLD.id,OLD.job_id,OLD.ordinal,OLD.lease_token,OLD.lease_epoch,OLD.created_at) THEN
  RAISE EXCEPTION 'recovery_attempt_identity_is_immutable' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_memory_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE f public.nscontact_recovery_families%ROWTYPE; s public.nscontact_recovery_slots%ROWTYPE; r public.nscontact_attempt_receipts%ROWTYPE;
BEGIN
 SELECT family.* INTO f FROM public.nscontact_recovery_members m
   JOIN public.nscontact_recovery_families family ON family.id=m.family_id WHERE m.job_id=NEW.job_id FOR UPDATE OF family;
 IF f.id IS NULL THEN RETURN NEW; END IF;
 SELECT * INTO s FROM public.nscontact_recovery_slots WHERE id=f.winner_slot_id;
 SELECT * INTO r FROM public.nscontact_attempt_receipts WHERE id=f.winner_receipt_id;
 IF f.state<>'candidate' OR r.id IS NULL OR s.id IS NULL
   OR NEW.job_id<>s.job_id OR NEW.attempt_id<>s.attempt_id OR r.attempt_id<>s.attempt_id
   OR NEW.summary_text IS DISTINCT FROM r.result_text
   OR NEW.metadata->'recovery'->>'family_id' IS DISTINCT FROM f.id::text
   OR NEW.metadata->'recovery'->>'receipt_id' IS DISTINCT FROM r.id::text
   OR NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_members WHERE family_id=f.id AND job_id=s.job_id AND eligible_winner)
   OR (TG_TABLE_NAME='nscontact_blocks')<>(f.kind='primary') THEN
  RAISE EXCEPTION 'recovery_memory_requires_winner_authority' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_slot_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE f public.nscontact_recovery_families%ROWTYPE; a public.nscontact_attempts%ROWTYPE;
BEGIN
 SELECT * INTO f FROM public.nscontact_recovery_families WHERE id=NEW.family_id FOR UPDATE;
 IF TG_OP='INSERT' THEN
  IF NEW.is_legacy THEN
   SELECT * INTO a FROM public.nscontact_attempts WHERE id=NEW.attempt_id;
   IF a.id IS NULL OR a.job_id<>NEW.job_id OR NEW.id<>a.id OR NEW.ordinal>f.used_slots THEN
    RAISE EXCEPTION 'recovery_historical_slot_invalid' USING ERRCODE='55000';
   END IF;
  ELSIF NEW.job_id<>f.anchor_job_id OR NEW.ordinal<>f.used_slots+1 OR NEW.attempt_id IS NOT NULL
     OR NEW.state<>'pending' OR f.state NOT IN ('active','candidate') THEN
   RAISE EXCEPTION 'recovery_pending_slot_invalid' USING ERRCODE='55000';
  END IF;
 ELSE
  IF ROW(NEW.id,NEW.family_id,NEW.ordinal,NEW.job_id,NEW.is_legacy,NEW.due_at,NEW.created_at)
      IS DISTINCT FROM ROW(OLD.id,OLD.family_id,OLD.ordinal,OLD.job_id,OLD.is_legacy,OLD.due_at,OLD.created_at)
     OR (OLD.attempt_id IS NOT NULL AND NEW.attempt_id IS DISTINCT FROM OLD.attempt_id)
     OR (OLD.is_legacy AND to_jsonb(NEW) IS DISTINCT FROM to_jsonb(OLD)) THEN
   RAISE EXCEPTION 'recovery_slot_identity_is_immutable' USING ERRCODE='55000';
  END IF;
  IF OLD.state NOT IN ('pending','leased','dispatched') AND to_jsonb(NEW) IS DISTINCT FROM to_jsonb(OLD) THEN
   RAISE EXCEPTION 'recovery_terminal_slot_is_immutable' USING ERRCODE='55000';
  END IF;
  IF NEW.attempt_id IS NOT NULL AND OLD.attempt_id IS NULL AND
     (OLD.state<>'pending' OR NEW.state<>'leased' OR NEW.ordinal<>f.used_slots+1 OR f.state<>'active') THEN
   RAISE EXCEPTION 'recovery_slot_admission_invalid' USING ERRCODE='55000';
  END IF;
  IF OLD.attempt_id IS NOT NULL AND ROW(NEW.worker_id,NEW.lease_token,NEW.lease_epoch)
       IS DISTINCT FROM ROW(OLD.worker_id,OLD.lease_token,OLD.lease_epoch) THEN
   RAISE EXCEPTION 'recovery_slot_lease_identity_is_immutable' USING ERRCODE='55000';
  END IF;
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_candidate_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE r public.nscontact_attempt_receipts%ROWTYPE; s public.nscontact_recovery_slots%ROWTYPE;
BEGIN
 IF TG_OP='UPDATE' THEN
  IF ROW(NEW.id,NEW.family_id,NEW.slot_id,NEW.receipt_id,NEW.created_at)
     IS DISTINCT FROM ROW(OLD.id,OLD.family_id,OLD.slot_id,OLD.receipt_id,OLD.created_at)
     OR (OLD.status<>'pending' AND to_jsonb(NEW) IS DISTINCT FROM to_jsonb(OLD)) THEN
   RAISE EXCEPTION 'recovery_candidate_identity_is_immutable' USING ERRCODE='55000';
  END IF;
 END IF;
 SELECT * INTO r FROM public.nscontact_attempt_receipts WHERE id=NEW.receipt_id;
 SELECT * INTO s FROM public.nscontact_recovery_slots WHERE id=NEW.slot_id;
 IF r.id IS NULL OR s.id IS NULL OR s.family_id<>NEW.family_id OR s.attempt_id<>r.attempt_id THEN
  RAISE EXCEPTION 'recovery_candidate_receipt_mismatch' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION public.nscontact_recovery_integrity() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE fid uuid; f public.nscontact_recovery_families%ROWTYPE; used integer; pending integer; high integer;
BEGIN
 IF TG_TABLE_NAME='nscontact_recovery_families' THEN fid=NEW.id;
 ELSE fid=NEW.family_id;
 END IF;
 SELECT * INTO f FROM public.nscontact_recovery_families WHERE id=fid;
 IF f.id IS NULL THEN RETURN NULL; END IF;
 SELECT count(*) FILTER(WHERE attempt_id IS NOT NULL),count(*) FILTER(WHERE state='pending'),coalesce(max(ordinal),0)
 INTO used,pending,high FROM public.nscontact_recovery_slots WHERE family_id=fid;
 IF used<>f.used_slots OR used>8 OR pending>1 OR high>8
   OR NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_members WHERE family_id=fid AND job_id=f.anchor_job_id AND eligible_winner)
   OR (f.winner_receipt_id IS NOT NULL AND f.state<>'published') THEN
  RAISE EXCEPTION 'recovery_family_integrity_failed' USING ERRCODE='55000';
 END IF;
 IF f.state='published' AND (pending>0 OR NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_candidates
      WHERE family_id=fid AND receipt_id=f.winner_receipt_id AND slot_id=f.winner_slot_id AND status='accepted')) THEN
  RAISE EXCEPTION 'recovery_published_family_integrity_failed' USING ERRCODE='55000';
 END IF;
 IF f.state='published' THEN
  IF f.kind='primary' THEN
   IF NOT EXISTS(SELECT 1 FROM public.nscontact_blocks b
       JOIN public.nscontact_recovery_slots s ON s.id=f.winner_slot_id
       WHERE b.id=f.result_block_id AND b.job_id=s.job_id AND b.attempt_id=s.attempt_id
        AND b.generation_id=f.generation_id AND b.owner_tg_user_id=f.owner_tg_user_id AND b.peer_tg_user_id=f.peer_tg_user_id
        AND b.metadata->'recovery'->>'family_id'=f.id::text
        AND b.metadata->'recovery'->>'receipt_id'=f.winner_receipt_id::text) THEN
    RAISE EXCEPTION 'recovery_published_block_identity_failed' USING ERRCODE='55000';
   END IF;
  ELSE
   IF NOT EXISTS(SELECT 1 FROM public.nscontact_views v
       JOIN public.nscontact_recovery_slots s ON s.id=f.winner_slot_id
       WHERE v.id=f.result_view_id AND v.job_id=s.job_id AND v.attempt_id=s.attempt_id
        AND v.generation_id=f.generation_id AND v.owner_tg_user_id=f.owner_tg_user_id AND v.peer_tg_user_id=f.peer_tg_user_id
        AND v.metadata->'recovery'->>'family_id'=f.id::text
        AND v.metadata->'recovery'->>'receipt_id'=f.winner_receipt_id::text) THEN
    RAISE EXCEPTION 'recovery_published_view_identity_failed' USING ERRCODE='55000';
   END IF;
  END IF;
 END IF;
 RETURN NULL;
END
$fn$;

ALTER TABLE public.nscontact_recovery_authorizations OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_recovery_families OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_recovery_members OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_recovery_slots OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_recovery_candidates OWNER TO hermes_ext_app;
REVOKE ALL ON public.nscontact_recovery_authorizations,public.nscontact_recovery_families,
 public.nscontact_recovery_members,public.nscontact_recovery_slots,public.nscontact_recovery_candidates FROM PUBLIC;
REVOKE ALL ON public.nscontact_recovery_authorizations FROM hermes;
GRANT SELECT ON public.nscontact_recovery_authorizations TO hermes;
GRANT SELECT,INSERT,UPDATE ON public.nscontact_recovery_families,public.nscontact_recovery_slots,
 public.nscontact_recovery_candidates TO hermes;
GRANT SELECT,INSERT ON public.nscontact_recovery_members TO hermes;
GRANT USAGE,SELECT ON SEQUENCE public.nscontact_recovery_candidates_id_seq TO hermes;

ALTER FUNCTION public.nscontact_recovery_authorization_immutable() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_family_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_member_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_job_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_attempt_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_memory_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_slot_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_candidate_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_recovery_integrity() OWNER TO hermes_ext_app;
REVOKE ALL ON FUNCTION public.nscontact_recovery_authorization_immutable(),public.nscontact_recovery_family_guard(),
 public.nscontact_recovery_member_guard(),public.nscontact_recovery_job_guard(),public.nscontact_recovery_attempt_guard(),
 public.nscontact_recovery_memory_guard(),public.nscontact_recovery_slot_guard(),
 public.nscontact_recovery_candidate_guard(),public.nscontact_recovery_integrity() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.nscontact_recovery_family_guard(),public.nscontact_recovery_member_guard(),
 public.nscontact_recovery_job_guard(),public.nscontact_recovery_attempt_guard(),public.nscontact_recovery_memory_guard(),
 public.nscontact_recovery_slot_guard(),public.nscontact_recovery_candidate_guard(),public.nscontact_recovery_integrity() TO hermes;

DROP TRIGGER IF EXISTS nscontact_recovery_authorization_immutable_trg ON public.nscontact_recovery_authorizations;
CREATE TRIGGER nscontact_recovery_authorization_immutable_trg BEFORE UPDATE OR DELETE ON public.nscontact_recovery_authorizations
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_authorization_immutable();
DROP TRIGGER IF EXISTS nscontact_recovery_family_guard_trg ON public.nscontact_recovery_families;
CREATE TRIGGER nscontact_recovery_family_guard_trg BEFORE INSERT OR UPDATE OR DELETE ON public.nscontact_recovery_families
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_family_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_member_guard_trg ON public.nscontact_recovery_members;
CREATE TRIGGER nscontact_recovery_member_guard_trg BEFORE INSERT OR UPDATE OR DELETE ON public.nscontact_recovery_members
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_member_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_job_guard_trg ON public.nscontact_jobs;
CREATE TRIGGER nscontact_recovery_job_guard_trg BEFORE UPDATE ON public.nscontact_jobs
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_job_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_attempt_guard_trg ON public.nscontact_attempts;
CREATE TRIGGER nscontact_recovery_attempt_guard_trg BEFORE INSERT OR UPDATE ON public.nscontact_attempts
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_attempt_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_block_guard_trg ON public.nscontact_blocks;
CREATE TRIGGER nscontact_recovery_block_guard_trg BEFORE INSERT ON public.nscontact_blocks
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_memory_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_view_guard_trg ON public.nscontact_views;
CREATE TRIGGER nscontact_recovery_view_guard_trg BEFORE INSERT ON public.nscontact_views
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_memory_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_slot_guard_trg ON public.nscontact_recovery_slots;
CREATE TRIGGER nscontact_recovery_slot_guard_trg BEFORE INSERT OR UPDATE ON public.nscontact_recovery_slots
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_slot_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_candidate_guard_trg ON public.nscontact_recovery_candidates;
CREATE TRIGGER nscontact_recovery_candidate_guard_trg BEFORE INSERT OR UPDATE ON public.nscontact_recovery_candidates
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_candidate_guard();
DROP TRIGGER IF EXISTS nscontact_recovery_family_integrity_trg ON public.nscontact_recovery_families;
CREATE CONSTRAINT TRIGGER nscontact_recovery_family_integrity_trg AFTER INSERT OR UPDATE ON public.nscontact_recovery_families
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_integrity();
DROP TRIGGER IF EXISTS nscontact_recovery_slot_integrity_trg ON public.nscontact_recovery_slots;
CREATE CONSTRAINT TRIGGER nscontact_recovery_slot_integrity_trg AFTER INSERT OR UPDATE ON public.nscontact_recovery_slots
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.nscontact_recovery_integrity();

INSERT INTO public.nscontact_schema_migrations(version) VALUES(5) ON CONFLICT DO NOTHING;
