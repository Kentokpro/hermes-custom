BEGIN;
CREATE TABLE IF NOT EXISTS tg_accounts (
  tg_user_id BIGINT PRIMARY KEY,
  label TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS contacts (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  owner_tg_user_id BIGINT NOT NULL REFERENCES tg_accounts(tg_user_id),
  peer_tg_user_id BIGINT NOT NULL,
  display_name TEXT,
  category TEXT,
  details TEXT,
  policy TEXT NOT NULL DEFAULT 'draft_only'
    CHECK (policy IN ('disabled', 'draft_only')),
  history_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(owner_tg_user_id, peer_tg_user_id)
);
CREATE INDEX IF NOT EXISTS contacts_owner_idx ON contacts(owner_tg_user_id);
CREATE TABLE IF NOT EXISTS import_jobs (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  owner_tg_user_id BIGINT NOT NULL REFERENCES tg_accounts(tg_user_id),
  state TEXT NOT NULL DEFAULT 'pending'
    CHECK (state IN ('pending', 'running', 'done', 'failed')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS import_job_contacts (
  job_id BIGINT NOT NULL REFERENCES import_jobs(id) ON DELETE CASCADE,
  contact_id BIGINT NOT NULL REFERENCES contacts(id),
  PRIMARY KEY(job_id,contact_id)
);
COMMIT;
