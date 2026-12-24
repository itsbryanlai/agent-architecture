-- People, channels and user groups by name, so the console can find them without asking
-- Slack at each keystroke. slack_directory holds Slack IDs and names, whether a person is a
-- guest and whether a channel is private: no email, picture or title. search_name is the
-- name without case or accents, as the application makes it. The "C" collation orders both
-- key columns as the application does, whatever the database's locale. The worker fills the
-- table; nothing is backfilled. Run as the owner role, after 047. Safe to run more than once.

CREATE TABLE IF NOT EXISTS slack_directory (
  tenant_id    text             NOT NULL,
  kind         text             NOT NULL CHECK (kind IN ('person', 'channel', 'group')),
  slack_id     text COLLATE "C" NOT NULL,
  name         text             NOT NULL,
  search_name  text COLLATE "C" NOT NULL,
  is_guest     boolean          NOT NULL DEFAULT false,
  is_private   boolean          NOT NULL DEFAULT false,
  seen_at      timestamptz      NOT NULL,
  PRIMARY KEY (tenant_id, kind, slack_id)
);

GRANT USAGE ON SCHEMA public TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON slack_directory TO agentos_app;

ALTER TABLE slack_directory ENABLE ROW LEVEL SECURITY;
ALTER TABLE slack_directory FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON slack_directory;
CREATE POLICY tenant_isolation ON slack_directory
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('048') ON CONFLICT DO NOTHING;
