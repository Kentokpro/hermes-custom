-- Extension draft for future history ingestion. Requires 001_init.sql first.
BEGIN;
CREATE TABLE IF NOT EXISTS conversation_messages (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  owner_tg_user_id BIGINT NOT NULL REFERENCES tg_accounts(tg_user_id),
  peer_tg_user_id BIGINT NOT NULL,
  tg_message_id BIGINT NOT NULL,
  sent_at TIMESTAMPTZ NOT NULL,
  sender_tg_user_id BIGINT,
  direction TEXT NOT NULL CHECK (direction IN ('incoming','outgoing','unknown')),
  body TEXT,
  media_type TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(owner_tg_user_id,peer_tg_user_id,tg_message_id),
  FOREIGN KEY(owner_tg_user_id,peer_tg_user_id)
    REFERENCES contacts(owner_tg_user_id,peer_tg_user_id)
);
CREATE INDEX IF NOT EXISTS messages_dialog_time_idx ON conversation_messages(owner_tg_user_id,peer_tg_user_id,sent_at);
CREATE TABLE IF NOT EXISTS message_transcripts (
  message_id BIGINT PRIMARY KEY REFERENCES conversation_messages(id) ON DELETE CASCADE,
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  transcript TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS import_progress (
  job_id BIGINT NOT NULL REFERENCES import_jobs(id) ON DELETE CASCADE,
  contact_id BIGINT NOT NULL REFERENCES contacts(id),
  state TEXT NOT NULL DEFAULT 'pending'
    CHECK (state IN ('pending','running','done','failed','waiting_flood')),
  last_tg_message_id BIGINT,
  imported_count BIGINT NOT NULL DEFAULT 0,
  retry_after TIMESTAMPTZ,
  last_error TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(job_id,contact_id)
);
COMMIT;
