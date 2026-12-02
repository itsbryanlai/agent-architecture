-- Connector health (D-55): one row per tenant and connector, written by the worker's
-- checks and the console's reconnect. A connector whose own access is gone is 'broken'
-- with a cause ('sign_in_lost' or 'deployment_setup') and the time it broke; a passing
-- check stores 'healthy' with no cause and no since. No row means healthy. checked_at is
-- when the last check ran: it names the transition's audit event and notices, and bounds
-- the next re-check of a broken connector. The app role can SELECT, INSERT and UPDATE;
-- nothing deletes a health row here. connector_health is the audit kind for a transition;
-- it names the connector, not an agent, so it joins the tenant-wide kinds.
-- Run as the owner role, after 043. Safe to run more than once.

CREATE TABLE IF NOT EXISTS connector_health (
  tenant_id  text        NOT NULL,
  connector  text        NOT NULL CHECK (connector IN ('notion', 'drive')),
  status     text        NOT NULL CHECK (status IN ('healthy', 'broken')),
  cause      text,
  since      timestamptz,
  checked_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, connector),
  CONSTRAINT connector_health_cause_matches_status CHECK (
    (status = 'broken') = (cause IS NOT NULL)),
  CONSTRAINT connector_health_since_matches_status CHECK (
    (status = 'broken') = (since IS NOT NULL)),
  CONSTRAINT connector_health_cause_known CHECK (
    cause IS NULL OR cause IN ('sign_in_lost', 'deployment_setup'))
);

GRANT USAGE ON SCHEMA public TO agentos_app;
REVOKE ALL ON connector_health FROM agentos_app;
GRANT SELECT, INSERT, UPDATE ON connector_health TO agentos_app;

ALTER TABLE connector_health ENABLE ROW LEVEL SECURITY;
ALTER TABLE connector_health FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON connector_health;
CREATE POLICY tenant_isolation ON connector_health
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO audit_kinds (kind) VALUES ('connector_health') ON CONFLICT DO NOTHING;

-- A connector_health event names a connector, not an agent: it joins the tenant-wide kinds
-- of the agent-required rule (same list as migration 040, plus this kind).
ALTER TABLE audit_events DROP CONSTRAINT IF EXISTS audit_events_agent_required;
ALTER TABLE audit_events ADD CONSTRAINT audit_events_agent_required CHECK (
  kind IN ('member_add', 'member_remove', 'member_role', 'budget_set',
           'switch_off', 'switch_on', 'usage_repriced', 'retention_set', 'webhook_token',
           'payload_key', 'install', 'uninstall', 'connector', 'tenant_settings',
           'policy_change', 'connector_health')
  OR (kind = 'audience_resume' AND agent_id IS NOT NULL)
  OR (agent_id IS NOT NULL AND agent_version IS NOT NULL));
