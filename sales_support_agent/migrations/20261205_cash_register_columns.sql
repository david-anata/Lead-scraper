-- Cash register columns on cash_events.
-- Run this as the role that owns cash_events. The preview application role
-- cannot ALTER the table (it is not the owner). Do not run it from the app.
--
-- Each column is nullable and has no default, so Postgres adds it as a
-- catalog change and does not rewrite existing rows.
-- Idempotent: a second run does nothing.

ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS account_key VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS counterparty_account_key VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS certainty VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS origin VARCHAR(16);
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS finbot_note TEXT;
ALTER TABLE cash_events ADD COLUMN IF NOT EXISTS pay_url TEXT;

CREATE INDEX IF NOT EXISTS ix_cash_events_account_key ON cash_events (account_key);
