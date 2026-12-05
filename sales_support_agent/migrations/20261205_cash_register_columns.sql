-- Four nullable cash_events columns approved by David on Dec 4, 2026.
-- No defaults, so Postgres does not rewrite existing rows.
-- No backfill and no other statements. Idempotent.
-- The role that owns cash_events must run this. The application role cannot.

ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS account_key VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS counterparty_account_key VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS certainty VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS pay_url TEXT;
