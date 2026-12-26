-- A second person who must approve a change: why they declined it, and whom a task waits for.
-- A reason is a person's words. It goes when the tenant's messages go.
-- The release before this one works beside it: it names neither the table nor the column.
-- Run as the owner role, after 054. Safe to run more than once.

CREATE TABLE IF NOT EXISTS approval_reasons (
  tenant_id       text        NOT NULL,
  task_id         text        NOT NULL,
  approver_nonce  text        NOT NULL,   -- the offer the approver answered
  decided_by      text        NOT NULL,
  reason          text        NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, task_id, approver_nonce)
);

CREATE INDEX IF NOT EXISTS approval_reasons_created ON approval_reasons (tenant_id, created_at);

REVOKE ALL ON approval_reasons FROM agentos_app;
GRANT SELECT, INSERT, DELETE ON approval_reasons TO agentos_app;

ALTER TABLE approval_reasons ENABLE ROW LEVEL SECURITY;
ALTER TABLE approval_reasons FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON approval_reasons;
CREATE POLICY tenant_isolation ON approval_reasons
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- The Slack user or user group that must approve next; empty while nobody else has to.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS approver_id text NOT NULL DEFAULT '';

INSERT INTO schema_migrations (version) VALUES ('055') ON CONFLICT DO NOTHING;
