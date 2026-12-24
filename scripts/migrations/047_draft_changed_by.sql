-- Who changed an agent version last, set beside changed_at, so a person whose edit is refused
-- is told whose change came first. Existing rows keep NULL: nobody recorded it. Nullable with
-- no default, so the previous release keeps writing while this one starts.
-- Run as the owner role, after 046. Safe to run more than once.

ALTER TABLE agent_versions ADD COLUMN IF NOT EXISTS changed_by text;

INSERT INTO schema_migrations (version) VALUES ('047') ON CONFLICT DO NOTHING;
