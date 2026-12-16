-- A separate checkpoint per phase lets a source/family lock remain held while
-- another transaction records backoff and the deadline. Create checkpoints
-- BEFORE contention (family creation), not as a foreign-key insert on timeout.
CREATE TABLE public.nscontact_pg_recovery (
 family_id uuid NOT NULL REFERENCES public.nscontact_recovery_families(id) ON DELETE CASCADE,
 phase text NOT NULL CHECK(phase IN ('dispatch','publish')),
 work_id uuid,
 state text NOT NULL DEFAULT 'idle' CHECK(state IN ('idle','running','waiting','done','stopped')),
 attempt integer NOT NULL DEFAULT 0 CHECK(attempt BETWEEN 0 AND 7),
 started_at timestamptz, deadline timestamptz, next_due_at timestamptz,
 token uuid, owner_pid integer, owner_start timestamptz, attempt_at timestamptz,
 last_stage text, last_diagnostics jsonb, alert_queued boolean NOT NULL DEFAULT false,
 PRIMARY KEY(family_id,phase),
 CHECK(deadline IS NOT DISTINCT FROM started_at + interval '20 minutes'),
 CHECK((state='running')=(token IS NOT NULL)),
 CHECK((state='waiting')=(next_due_at IS NOT NULL)),
 CHECK(state='idle' OR (work_id IS NOT NULL AND attempt>0 AND started_at IS NOT NULL))
);
CREATE TABLE public.nscontact_pg_recovery_events (
 token uuid PRIMARY KEY,
 family_id uuid NOT NULL, phase text NOT NULL, work_id uuid NOT NULL,
 attempt integer NOT NULL CHECK(attempt BETWEEN 1 AND 7),
 attempt_at timestamptz NOT NULL, finished_at timestamptz NOT NULL,
 stage text NOT NULL, outcome text NOT NULL, diagnostics jsonb NOT NULL,
 FOREIGN KEY(family_id,phase) REFERENCES public.nscontact_pg_recovery(family_id,phase) ON DELETE CASCADE
);
CREATE FUNCTION public.nscontact_pg_recovery_initialize() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 INSERT INTO public.nscontact_pg_recovery(family_id,phase) VALUES(NEW.id,'dispatch'),(NEW.id,'publish');
 RETURN NEW;
END
$fn$;
CREATE TRIGGER nscontact_pg_recovery_initialize_trg AFTER INSERT ON public.nscontact_recovery_families
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_pg_recovery_initialize();
INSERT INTO public.nscontact_pg_recovery(family_id,phase)
 SELECT f.id,p.phase FROM public.nscontact_recovery_families f
 CROSS JOIN (VALUES ('dispatch'),('publish')) AS p(phase);

-- Fail closed on stale writers and preserve stopped-state evidence. In
-- particular a restart cannot lower an attempt count or move its deadline.
CREATE FUNCTION public.nscontact_pg_recovery_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF TG_OP='INSERT' THEN
   IF NEW.state<>'idle' OR NEW.attempt<>0 OR NEW.work_id IS NOT NULL THEN
     RAISE EXCEPTION 'invalid_initial_pg_checkpoint' USING ERRCODE='55000';
   END IF;
   RETURN NEW;
 END IF;
 IF ROW(NEW.family_id,NEW.phase) IS DISTINCT FROM ROW(OLD.family_id,OLD.phase)
     OR (OLD.alert_queued AND NOT NEW.alert_queued) THEN
   RAISE EXCEPTION 'local_pg_checkpoint_identity_changed' USING ERRCODE='55000';
 END IF;
 IF OLD.state='stopped' THEN
   IF (to_jsonb(NEW)-'alert_queued') IS DISTINCT FROM (to_jsonb(OLD)-'alert_queued') THEN
     RAISE EXCEPTION 'local_pg_stop_evidence_is_immutable' USING ERRCODE='55000';
   END IF;
   RETURN NEW;
 END IF;
 IF NEW.state='running' THEN
   IF NEW.attempt_at>=NEW.deadline OR NEW.token IS NULL OR NEW.owner_pid IS NULL OR NEW.owner_start IS NULL OR
      NOT ((OLD.state IN ('done','idle') AND NEW.attempt=1 AND NEW.started_at=NEW.attempt_at
           AND (OLD.state='idle' OR NEW.work_id<>OLD.work_id))
        OR (OLD.state='waiting' AND NEW.work_id=OLD.work_id AND NEW.started_at=OLD.started_at
            AND NEW.attempt=OLD.attempt+1 AND NEW.attempt_at>=OLD.next_due_at)) THEN
     RAISE EXCEPTION 'local_pg_attempt_fence_invalid' USING ERRCODE='55000';
   END IF;
   IF (NEW.phase='publish' AND NEW.work_id<>NEW.family_id) OR (NEW.phase='dispatch' AND NOT EXISTS(
       SELECT 1 FROM public.nscontact_recovery_slots s WHERE s.family_id=NEW.family_id AND s.id=NEW.work_id
       AND s.state='pending')) THEN
     RAISE EXCEPTION 'local_pg_work_scope_invalid' USING ERRCODE='55000';
   END IF;
 ELSIF ROW(NEW.work_id,NEW.attempt,NEW.started_at,NEW.attempt_at,NEW.owner_pid,NEW.owner_start)
       IS DISTINCT FROM ROW(OLD.work_id,OLD.attempt,OLD.started_at,OLD.attempt_at,OLD.owner_pid,OLD.owner_start)
       OR NOT (OLD.state='running' AND NEW.state IN ('idle','waiting','stopped','done')
               OR OLD.state='waiting' AND NEW.state='stopped') THEN
   RAISE EXCEPTION 'local_pg_attempt_transition_invalid' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;
CREATE TRIGGER nscontact_pg_recovery_guard_trg BEFORE INSERT OR UPDATE ON public.nscontact_pg_recovery
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_pg_recovery_guard();

-- Operator-scoped credits preserve two old immutable local not-sent records.
-- No new general-purpose entry point for increasing the external budget.
CREATE TABLE public.nscontact_pg_slot_credits (
 family_id uuid PRIMARY KEY REFERENCES public.nscontact_recovery_families(id) ON DELETE CASCADE
   CHECK(family_id IN ('__HC_LINK_A__','__HC_LINK_B__')),
 slot_id uuid NOT NULL UNIQUE, receipt_id uuid NOT NULL UNIQUE REFERENCES public.nscontact_attempt_receipts(id),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY(family_id,slot_id) REFERENCES public.nscontact_recovery_slots(family_id,id)
);
CREATE FUNCTION public.nscontact_pg_slot_credit_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_families f
   JOIN public.nscontact_recovery_slots s ON s.family_id=f.id AND s.id=NEW.slot_id
   JOIN public.nscontact_attempts a ON a.id=s.attempt_id
   JOIN public.nscontact_attempt_receipts r ON r.id=NEW.receipt_id AND r.attempt_id=a.id
   WHERE f.id=NEW.family_id AND f.kind='primary' AND f.state='blocked' AND f.used_slots=1
     AND f.owner_tg_user_id=__HC_ACCOUNT_A__ AND NOT f.publication_blocked AND f.winner_receipt_id IS NULL
     AND s.ordinal=1 AND s.state='not_sent' AND s.dispatched_at IS NULL AND NOT s.is_legacy
     AND a.state='not_submitted' AND a.dispatched_at IS NULL AND r.status='not_sent'
     AND r.metadata @> '{"status":"not_sent","dispatched":false,"outcome_known":true}'::jsonb
     AND ((f.id='__HC_LINK_A__' AND f.peer_tg_user_id=__HC_PEER_A__
           AND r.metadata->>'error_type'='LockNotAvailable' AND r.metadata->>'error_code'='recovery_adapter_exception')
       OR (f.id='__HC_LINK_B__' AND f.peer_tg_user_id=__HC_PEER_B__
           AND r.metadata->>'error_code'='dispatch_guard_failed'
           AND r.metadata @> '{"transport_phase":"dispatch_guard","http_send_started":false}'::jsonb))
     AND NOT EXISTS(SELECT 1 FROM public.nscontact_attempt_receipts r2 WHERE r2.attempt_id=a.id AND r2.id<>r.id)
     AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_candidates c WHERE c.family_id=f.id)
     AND NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_slots s2 WHERE s2.family_id=f.id AND s2.id<>s.id)
 ) THEN RAISE EXCEPTION 'unproved_historical_non_submission' USING ERRCODE='55000'; END IF;
 RETURN NEW;
END
$fn$;
CREATE TRIGGER nscontact_pg_slot_credit_guard_trg BEFORE INSERT ON public.nscontact_pg_slot_credits
 FOR EACH ROW EXECUTE FUNCTION public.nscontact_pg_slot_credit_guard();
ALTER TABLE public.nscontact_pg_slot_credits OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_pg_recovery OWNER TO hermes_ext_app;
ALTER TABLE public.nscontact_pg_recovery_events OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_pg_recovery_guard() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_pg_recovery_initialize() OWNER TO hermes_ext_app;
ALTER FUNCTION public.nscontact_pg_slot_credit_guard() OWNER TO hermes_ext_app;
REVOKE ALL ON public.nscontact_pg_slot_credits, public.nscontact_pg_recovery,
 public.nscontact_pg_recovery_events FROM PUBLIC,hermes;
GRANT SELECT ON public.nscontact_pg_slot_credits TO hermes;
GRANT SELECT,INSERT,UPDATE ON public.nscontact_pg_recovery TO hermes;
GRANT SELECT,INSERT ON public.nscontact_pg_recovery_events TO hermes;
REVOKE ALL ON FUNCTION public.nscontact_pg_recovery_guard(),public.nscontact_pg_recovery_initialize(),public.nscontact_pg_slot_credit_guard() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.nscontact_pg_recovery_guard(),public.nscontact_pg_recovery_initialize() TO hermes;

ALTER TABLE public.nscontact_recovery_slots DROP CONSTRAINT nscontact_recovery_slots_ordinal_check;
ALTER TABLE public.nscontact_recovery_slots ADD CHECK (ordinal BETWEEN 1 AND 9);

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
     OR (NEW.used_slots<OLD.used_slots AND NOT (
            OLD.used_slots=1 AND NEW.used_slots=0 AND OLD.state='blocked' AND NEW.state='active'
            AND EXISTS(SELECT 1 FROM public.nscontact_pg_slot_credits c WHERE c.family_id=NEW.id)
            AND (SELECT count(*) FROM public.nscontact_recovery_slots s WHERE s.family_id=NEW.id)=1)) OR NEW.used_slots>OLD.used_slots+1 THEN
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
  ELSIF NEW.job_id<>f.anchor_job_id OR NEW.ordinal<>f.used_slots+1+(SELECT count(*) FROM public.nscontact_pg_slot_credits WHERE family_id=f.id) OR NEW.attempt_id IS NOT NULL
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
     (OLD.state<>'pending' OR NEW.state<>'leased' OR NEW.ordinal<>f.used_slots+1+(SELECT count(*) FROM public.nscontact_pg_slot_credits WHERE family_id=f.id) OR f.state<>'active') THEN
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

CREATE OR REPLACE FUNCTION public.nscontact_recovery_integrity() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE fid uuid; f public.nscontact_recovery_families%ROWTYPE; used integer; pending integer; high integer; credit integer;
BEGIN
 IF TG_TABLE_NAME='nscontact_recovery_families' THEN fid=NEW.id;
 ELSE fid=NEW.family_id;
 END IF;
 SELECT * INTO f FROM public.nscontact_recovery_families WHERE id=fid;
 IF f.id IS NULL THEN RETURN NULL; END IF;
 SELECT count(*) FILTER(WHERE attempt_id IS NOT NULL),count(*) FILTER(WHERE state='pending'),coalesce(max(ordinal),0)
 INTO used,pending,high FROM public.nscontact_recovery_slots WHERE family_id=fid;
 SELECT count(*) INTO credit FROM public.nscontact_pg_slot_credits WHERE family_id=fid;
 IF used-credit<>f.used_slots OR used-credit>8 OR pending>1 OR high>8+credit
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

INSERT INTO public.nscontact_schema_migrations(version) VALUES(7);
