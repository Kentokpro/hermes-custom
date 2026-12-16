-- Additional evidence for an exact comparison of Telegram's editable draft.
-- NULL preserves legacy records without inventing a previously observed state.
ALTER TABLE public.managed_cloud_drafts
  ADD COLUMN IF NOT EXISTS last_state jsonb;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid='public.managed_cloud_drafts'::regclass
      AND conname='managed_cloud_drafts_state_object'
  ) THEN
    ALTER TABLE public.managed_cloud_drafts
      ADD CONSTRAINT managed_cloud_drafts_state_object
      CHECK (last_state IS NULL OR
        (jsonb_typeof(last_state)='object' AND
         last_state->>'schema'='telegram-draft-v1'));
  END IF;
END $$;

COMMENT ON COLUMN public.managed_cloud_drafts.last_state IS
  'Canonical editable DraftMessage state last acknowledged by the system; excludes server date. NULL is legacy, not proof of arbitrary editable fields.';
