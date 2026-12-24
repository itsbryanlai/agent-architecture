-- A watch that ends without its item being done is listed as 'untracked', not 'done': the
-- tasks state check gains that value (old rows stay as they are). agent_health gains
-- recheck_at, set when a watched item answers not-found and its database cannot be read, so
-- the worker's next health pass checks that agent again.
-- Run as the owner role, after 044. Safe to run more than once.

ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_state_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_state_check CHECK (
  state IN ('awaiting_approval', 'filed', 'watching', 'done', 'failed', 'cancelled', 'untracked'));

ALTER TABLE agent_health ADD COLUMN IF NOT EXISTS recheck_at timestamptz;

INSERT INTO schema_migrations (version) VALUES ('045') ON CONFLICT DO NOTHING;
