-- What goes wrong in an agent's use: what its maker was told and what was closed. The findings
-- themselves are counted from other tables and never stored. These rows hold IDs, counts and
-- the name of an edited field; no question, value or person's words.
-- Run as the owner role, after 053. Safe to run more than once.

CREATE TABLE IF NOT EXISTS agent_findings (
  tenant_id     text        NOT NULL,
  agent_id      text        NOT NULL,
  kind          text        NOT NULL,
  subject       text        NOT NULL,   -- which action, and for an edited card which field
  told_count    integer,                -- the count named in the last message; null: never told
  told_at       timestamptz,
  closed_why    text        CONSTRAINT agent_findings_why_check
    CHECK (closed_why IN ('fixed', 'not_a_problem')),
  closed_count  integer,
  closed_at     timestamptz,
  closed_by     text,
  PRIMARY KEY (tenant_id, agent_id, kind, subject)
);

-- One message to one person about one week. The row with person '' says the week was composed.
CREATE TABLE IF NOT EXISTS finding_messages (
  tenant_id   text        NOT NULL,
  week        text        NOT NULL,     -- the ISO week in UTC, such as 2026-W53
  person      text        NOT NULL,
  items       jsonb       NOT NULL,     -- agent, kind, subject and counts of what it names
  state       text        NOT NULL CONSTRAINT finding_messages_state_check
    CHECK (state IN ('waiting', 'sent', 'refused', 'nothing_left')),
  created_at  timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, week, person)
);

REVOKE ALL ON agent_findings, finding_messages FROM agentos_app;
GRANT SELECT, INSERT, UPDATE ON agent_findings TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON finding_messages TO agentos_app;

ALTER TABLE agent_findings ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_findings FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON agent_findings;
CREATE POLICY tenant_isolation ON agent_findings
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE finding_messages ENABLE ROW LEVEL SECURITY;
ALTER TABLE finding_messages FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON finding_messages;
CREATE POLICY tenant_isolation ON finding_messages
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE tenants ADD COLUMN IF NOT EXISTS weekly_findings boolean NOT NULL DEFAULT true;

INSERT INTO audit_kinds (kind) VALUES ('finding_close') ON CONFLICT DO NOTHING;

INSERT INTO schema_migrations (version) VALUES ('054') ON CONFLICT DO NOTHING;
