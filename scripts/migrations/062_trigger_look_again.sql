-- A Notion webhook event can ask for a look later than the next one (a changed item counts only
-- after five quiet minutes), so the time it asked for is kept beside next_look_at.
-- The release before this one works beside it: it neither reads nor writes the column.
-- Run as the owner role, after 061. Safe to run more than once.

ALTER TABLE trigger_watches ADD COLUMN IF NOT EXISTS look_again_at timestamptz;

INSERT INTO schema_migrations (version) VALUES ('062') ON CONFLICT DO NOTHING;
