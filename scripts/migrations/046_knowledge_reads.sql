-- Content is read as soon as it is chosen. agent_versions gains changed_at: when the
-- definition last changed, or the version was submitted or withdrawn; existing rows take
-- created_at. A draft or pending version older than seven days is no longer read for.
-- knowledge_reads has one row per scope the worker reads: the state of its first read. It
-- holds IDs, states, counts, times and error type names only, never a title or page text.
-- The backfill reads every tenant's rows, so run this as the owner role that bypasses
-- row-level security. Run as the owner role, after 045. Safe to run more than once.

ALTER TABLE agent_versions ADD COLUMN IF NOT EXISTS changed_at timestamptz;

-- The guard forbids changes to published rows; the backfill is the one change it must allow.
ALTER TABLE agent_versions DISABLE TRIGGER agent_versions_guard;
UPDATE agent_versions SET changed_at = created_at WHERE changed_at IS NULL;
ALTER TABLE agent_versions ENABLE TRIGGER agent_versions_guard;

ALTER TABLE agent_versions ALTER COLUMN changed_at SET DEFAULT now();
ALTER TABLE agent_versions ALTER COLUMN changed_at SET NOT NULL;

CREATE TABLE IF NOT EXISTS knowledge_reads (
  tenant_id    text        NOT NULL,
  scope        text        NOT NULL,
  connector    text        NOT NULL CHECK (connector IN ('notion', 'drive')),
  state        text        NOT NULL CHECK (state IN ('reading', 'done', 'failed')),
  started_at   timestamptz NOT NULL,
  finished_at  timestamptz,
  failed_items integer     NOT NULL DEFAULT 0,
  error        text,
  PRIMARY KEY (tenant_id, scope)
);

GRANT USAGE ON SCHEMA public TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON knowledge_reads TO agentos_app;

ALTER TABLE knowledge_reads ENABLE ROW LEVEL SECURITY;
ALTER TABLE knowledge_reads FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON knowledge_reads;
CREATE POLICY tenant_isolation ON knowledge_reads
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('046') ON CONFLICT DO NOTHING;
