-- Alerts to the people who run this deployment (AGENTOS_ALERT_CHANNEL): one row per open fault.
-- The rows belong to the tenant whose Slack channel is told. They hold IDs and counts only.
-- A check writes is_open, changed_at and ids. The poster writes the rest.
-- Run as the owner role, after 052. Safe to run more than once.

CREATE TABLE IF NOT EXISTS alerts (
  tenant_id      text        NOT NULL,
  kind           text        NOT NULL,
  key            text        NOT NULL,   -- what is at fault: a queue, a schedule, a tenant
  ids            jsonb       NOT NULL,
  is_open        boolean     NOT NULL,
  changed_at     timestamptz NOT NULL,   -- when is_open last changed
  said           text        NOT NULL DEFAULT 'nothing' CONSTRAINT alerts_said_check
    CHECK (said IN ('nothing', 'open', 'over')),
  opened_at      timestamptz NOT NULL,   -- when the message in the channel was sent
  posted_ts      text,                   -- that message; what follows goes in its thread
  pending        text,                   -- the step being posted, until it is recorded
  claimed_until  timestamptz,
  PRIMARY KEY (tenant_id, kind, key)
);

REVOKE ALL ON alerts FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON alerts TO agentos_app;

ALTER TABLE alerts ENABLE ROW LEVEL SECURITY;
ALTER TABLE alerts FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON alerts;
CREATE POLICY tenant_isolation ON alerts
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('053') ON CONFLICT DO NOTHING;
