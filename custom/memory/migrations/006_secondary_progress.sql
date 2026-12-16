-- Secondary interval publication; no source, block, view or evidence rows change.
-- The v1 receipt equality remains intact. A v2 view is an exact composition
-- of immutable parent slices and the elected model receipt. Keep this forward
-- compatible guard on rollback; never rewrite already published memory.
CREATE OR REPLACE FUNCTION public.nscontact_recovery_memory_guard() RETURNS trigger
 LANGUAGE plpgsql SET search_path=pg_catalog,public AS $fn$
DECLARE
 f public.nscontact_recovery_families%ROWTYPE;
 s public.nscontact_recovery_slots%ROWTYPE;
 r public.nscontact_attempt_receipts%ROWTYPE;
 j public.nscontact_jobs%ROWTYPE;
 v public.nscontact_views%ROWTYPE;
 g public.nscontact_generations%ROWTYPE;
 c jsonb; selection jsonb; coverage jsonb; selected_ids jsonb;
 base_text text; expected_text text; prefix_chars integer; suffix_from integer;
 first_ordinal integer; last_ordinal integer;
BEGIN
 SELECT family.* INTO f FROM public.nscontact_recovery_members m
   JOIN public.nscontact_recovery_families family ON family.id=m.family_id WHERE m.job_id=NEW.job_id FOR UPDATE OF family;
 IF f.id IS NULL THEN RETURN NEW; END IF;
 SELECT * INTO s FROM public.nscontact_recovery_slots WHERE id=f.winner_slot_id;
 SELECT * INTO r FROM public.nscontact_attempt_receipts WHERE id=f.winner_receipt_id;
 IF f.state<>'candidate' OR r.id IS NULL OR s.id IS NULL
   OR NEW.job_id<>s.job_id OR NEW.attempt_id<>s.attempt_id OR r.attempt_id<>s.attempt_id
   OR NEW.metadata->'recovery'->>'family_id' IS DISTINCT FROM f.id::text
   OR NEW.metadata->'recovery'->>'receipt_id' IS DISTINCT FROM r.id::text
   OR NOT EXISTS(SELECT 1 FROM public.nscontact_recovery_members WHERE family_id=f.id AND job_id=s.job_id AND eligible_winner)
   OR (TG_TABLE_NAME='nscontact_blocks')<>(f.kind='primary') THEN
  RAISE EXCEPTION 'recovery_memory_requires_winner_authority' USING ERRCODE='55000';
 END IF;
 SELECT * INTO j FROM public.nscontact_jobs WHERE id=NEW.job_id;
 IF f.kind='secondary' AND j.input_manifest->>'version'='memory-view-v2' THEN
  c=j.input_manifest->'composition'; selection=j.input_manifest->'selection';
  IF jsonb_typeof(c) IS DISTINCT FROM 'object'
    OR c->>'version' IS DISTINCT FROM 'secondary-composition-v1'
    OR jsonb_typeof(selection) IS DISTINCT FROM 'object'
    OR jsonb_typeof(c->'prefix_chars') IS DISTINCT FROM 'number'
    OR jsonb_typeof(c->'suffix_from_char') IS DISTINCT FROM 'number'
    OR jsonb_typeof(selection->'first_ordinal') IS DISTINCT FROM 'number'
    OR jsonb_typeof(selection->'last_ordinal') IS DISTINCT FROM 'number'
    OR (c->>'prefix_chars') !~ '^[0-9]{1,9}$'
    OR (c->>'suffix_from_char') !~ '^[0-9]{1,9}$'
    OR (selection->>'first_ordinal') !~ '^[0-9]{1,9}$'
    OR (selection->>'last_ordinal') !~ '^[0-9]{1,9}$'
    OR jsonb_typeof(j.input_manifest->'block_ids') IS DISTINCT FROM 'array'
    OR jsonb_typeof(selection->'block_ids') IS DISTINCT FROM 'array'
    OR NEW.metadata->'secondary_composition' IS DISTINCT FROM
       (c || jsonb_build_object('selection',selection))
    OR NEW.metadata->'secondary_pass' IS DISTINCT FROM j.input_manifest->'secondary_pass'
    OR NEW.covered_block_ids IS DISTINCT FROM j.input_manifest->'block_ids' THEN
   RAISE EXCEPTION 'recovery_secondary_composition_invalid' USING ERRCODE='55000';
  END IF;
  prefix_chars=(c->>'prefix_chars')::integer; suffix_from=(c->>'suffix_from_char')::integer;
  first_ordinal=(selection->>'first_ordinal')::integer; last_ordinal=(selection->>'last_ordinal')::integer;
  SELECT * INTO g FROM public.nscontact_generations WHERE id=NEW.generation_id FOR UPDATE;
  IF g.id IS NULL OR g.state NOT IN ('building','ready','active')
    OR ROW(NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.generation_id)
       IS DISTINCT FROM ROW(j.owner_tg_user_id,j.peer_tg_user_id,j.generation_id)
    OR g.active_view_id::text IS DISTINCT FROM c->>'base_view_id'
    OR c->>'base_view_id' IS DISTINCT FROM j.input_manifest->>'input_view_id'
    OR first_ordinal<1 OR first_ordinal>last_ordinal
    OR last_ordinal>NEW.covered_through_ordinal
    OR NEW.covered_through_ordinal<>jsonb_array_length(NEW.covered_block_ids) THEN
   RAISE EXCEPTION 'recovery_secondary_composition_identity_mismatch' USING ERRCODE='55000';
  END IF;
  SELECT jsonb_agg(b.id::text ORDER BY b.ordinal) INTO coverage
   FROM public.nscontact_blocks b WHERE b.generation_id=NEW.generation_id AND b.ordinal<=NEW.covered_through_ordinal;
  SELECT jsonb_agg(b.id::text ORDER BY b.ordinal) INTO selected_ids
   FROM public.nscontact_blocks b WHERE b.generation_id=NEW.generation_id AND b.ordinal BETWEEN first_ordinal AND last_ordinal;
  IF coverage IS DISTINCT FROM NEW.covered_block_ids
     OR selected_ids IS DISTINCT FROM selection->'block_ids' THEN
   RAISE EXCEPTION 'recovery_secondary_composition_coverage_mismatch' USING ERRCODE='55000';
  END IF;
  base_text='';
  IF c->>'base_view_id' IS NOT NULL THEN
   SELECT * INTO v FROM public.nscontact_views WHERE id=(c->>'base_view_id')::uuid;
   IF v.id IS NULL OR ROW(v.owner_tg_user_id,v.peer_tg_user_id,v.generation_id)
      IS DISTINCT FROM ROW(NEW.owner_tg_user_id,NEW.peer_tg_user_id,NEW.generation_id)
      OR v.summary_sha256 IS DISTINCT FROM c->>'base_view_sha256'
      OR v.summary_sha256 IS DISTINCT FROM encode(sha256(convert_to(v.summary_text,'UTF8')),'hex')
      OR v.covered_through_ordinal>NEW.covered_through_ordinal THEN
    RAISE EXCEPTION 'recovery_secondary_base_view_mismatch' USING ERRCODE='55000';
   END IF;
   base_text=v.summary_text;
  ELSIF c->>'base_view_sha256' IS NOT NULL OR prefix_chars<>0 OR suffix_from<>0 THEN
   RAISE EXCEPTION 'recovery_secondary_empty_base_invalid' USING ERRCODE='55000';
  END IF;
  IF prefix_chars>suffix_from OR suffix_from>char_length(base_text)
     OR r.result_text IS NULL OR char_length(r.result_text)=0 THEN
   RAISE EXCEPTION 'recovery_secondary_slice_invalid' USING ERRCODE='55000';
  END IF;
  expected_text=concat_ws(E'\n\n',nullif(left(base_text,prefix_chars),''),
      r.result_text,nullif(substr(base_text,suffix_from+1),''));
  IF NEW.summary_text IS DISTINCT FROM expected_text
     OR NEW.summary_sha256 IS DISTINCT FROM encode(sha256(convert_to(expected_text,'UTF8')),'hex') THEN
   RAISE EXCEPTION 'recovery_secondary_result_composition_mismatch' USING ERRCODE='55000';
  END IF;
 ELSE
  IF NEW.summary_text IS DISTINCT FROM r.result_text THEN
   RAISE EXCEPTION 'recovery_memory_requires_winner_authority' USING ERRCODE='55000';
  END IF;
 END IF;
 RETURN NEW;
END
$fn$;
