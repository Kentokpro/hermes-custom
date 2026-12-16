-- Additive invariant: preserve the compression contract captured at enqueue.
-- Replacing the existing function keeps trigger identity, ownership and grants.
-- No table ALTER, data UPDATE, attempt reset or external request is performed.
-- Safe to apply repeatedly. Retain on runtime rollback: old code does not mutate
-- these fields either, and newly created contracts must not be reinterpreted.
CREATE OR REPLACE FUNCTION public.nscontact_job_input_immutable() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF ROW(NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.generation_id,NEW.kind,
        NEW.idempotency_key,NEW.input_manifest,NEW.input_text,NEW.input_sha256,
        NEW.prompt_version,NEW.expected_previous_block_id,
        NEW.request_metadata->'instructions',NEW.request_metadata->'instructions_sha256',
        NEW.request_metadata->'manual_retry_of',NEW.request_metadata->'manual_retry_max_attempts',
        NEW.request_metadata->'compression_policy',NEW.request_metadata->'compression_policy_sha256',
        NEW.request_metadata->'compression_profile',NEW.request_metadata->'compression_retry_policy')
    IS DISTINCT FROM ROW(OLD.owner_tg_user_id,OLD.peer_tg_user_id,OLD.generation_id,OLD.kind,
        OLD.idempotency_key,OLD.input_manifest,OLD.input_text,OLD.input_sha256,
        OLD.prompt_version,OLD.expected_previous_block_id,
        OLD.request_metadata->'instructions',OLD.request_metadata->'instructions_sha256',
        OLD.request_metadata->'manual_retry_of',OLD.request_metadata->'manual_retry_max_attempts',
        OLD.request_metadata->'compression_policy',OLD.request_metadata->'compression_policy_sha256',
        OLD.request_metadata->'compression_profile',OLD.request_metadata->'compression_retry_policy') THEN
  RAISE EXCEPTION 'contact_job_input_is_immutable' USING ERRCODE='55000';
 END IF;
 IF OLD.request_metadata->>'wire_request_hash' IS NOT NULL
    AND NEW.request_metadata->'wire_request_hash' IS DISTINCT FROM OLD.request_metadata->'wire_request_hash' THEN
  RAISE EXCEPTION 'contact_wire_request_identity_is_immutable' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END
$fn$;
