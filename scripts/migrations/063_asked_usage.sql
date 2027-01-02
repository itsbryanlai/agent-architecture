-- One agent can ask another. The calls of the agent that was asked keep that agent's ID, and name
-- here the conversation or run they were made for, so that its limits count them too.
-- The release before this one works beside it: it neither reads nor writes the column.
-- Run as the owner role, after 062. Safe to run more than once.

ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS root_conversation_id text;

CREATE INDEX IF NOT EXISTS usage_events_by_root
  ON usage_events (tenant_id, root_conversation_id) WHERE root_conversation_id IS NOT NULL;

INSERT INTO schema_migrations (version) VALUES ('063') ON CONFLICT DO NOTHING;
