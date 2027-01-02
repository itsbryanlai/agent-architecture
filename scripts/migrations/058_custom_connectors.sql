-- Systems a tenant connects itself.
-- custom_connectors: one row per system a tenant's admin connected (AGENTOS_CUSTOM_CONNECTORS).
-- Its sign-in, and any client secret, is the credential of kind 'connector:<id>'. The lease lets
-- one process at a time renew that sign-in: a refresh token works once.
-- custom_tools: what an admin reviewed of one system's tools. Goes with the system's row.
-- The release before this one works beside it: it reads and writes neither table, and the check on
-- credential kinds still holds every kind it knows.
-- Run as the owner role, after 057. Safe to run more than once.

CREATE TABLE IF NOT EXISTS custom_connectors (
  tenant_id            text        NOT NULL,
  connector            text        NOT NULL CONSTRAINT custom_connectors_connector_check
    CHECK (connector ~ '^custom:[a-z0-9]{10}$'),
  name                 text        NOT NULL,   -- what people see
  name_key             text        NOT NULL,   -- the name as a person reads it
  address              text        NOT NULL,   -- can hold a secret: never on a page or in a log
  issuer               text,                   -- where the admin signed in; null for no sign-in
  token_endpoint       text,
  revocation_endpoint  text,
  client_id            text,
  connected_by         text        NOT NULL,
  connected_at         timestamptz NOT NULL,
  lease_holder         text,                   -- who is renewing the sign-in just now
  lease_until          timestamptz,
  PRIMARY KEY (tenant_id, connector),
  CONSTRAINT custom_connectors_name_key UNIQUE (tenant_id, name_key),
  CONSTRAINT custom_connectors_address_key UNIQUE (tenant_id, address),
  CONSTRAINT custom_connectors_sign_in_check
    CHECK ((issuer IS NULL) = (token_endpoint IS NULL)
           AND (issuer IS NULL) = (client_id IS NULL)
           AND (issuer IS NOT NULL OR revocation_endpoint IS NULL))
);

CREATE TABLE IF NOT EXISTS custom_tools (
  tenant_id      text     NOT NULL,
  connector      text     NOT NULL,
  tool_name      text     NOT NULL,   -- the system's own name for it
  action         text     NOT NULL,   -- the name a definition and the model know it by
  title          text     NOT NULL,
  description    text     NOT NULL,
  input_schema   jsonb    NOT NULL,
  annotations    jsonb    NOT NULL,   -- the system's hints about it
  sha256         text     NOT NULL,   -- of all the system said about it
  effect         text     NOT NULL DEFAULT 'write' CONSTRAINT custom_tools_effect_check
    CHECK (effect IN ('read', 'write')),
  is_on          boolean  NOT NULL DEFAULT false,
  paused         jsonb,               -- why it is paused, since when, and what it is now
  PRIMARY KEY (tenant_id, connector, tool_name),
  CONSTRAINT custom_tools_action_key UNIQUE (tenant_id, action),
  CONSTRAINT custom_tools_connector_fkey FOREIGN KEY (tenant_id, connector)
    REFERENCES custom_connectors (tenant_id, connector) ON DELETE CASCADE
);

REVOKE ALL ON custom_connectors, custom_tools FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON custom_connectors, custom_tools TO agentos_app;

ALTER TABLE custom_connectors ENABLE ROW LEVEL SECURITY;
ALTER TABLE custom_connectors FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON custom_connectors;
CREATE POLICY tenant_isolation ON custom_connectors
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE custom_tools ENABLE ROW LEVEL SECURITY;
ALTER TABLE custom_tools FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON custom_tools;
CREATE POLICY tenant_isolation ON custom_tools
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE tenant_credentials DROP CONSTRAINT IF EXISTS tenant_credentials_kind_check;
ALTER TABLE tenant_credentials ADD CONSTRAINT tenant_credentials_kind_check
  CHECK (kind IN ('slack_bot', 'notion', 'google_user', 'google_calendar_user')
         OR kind ~ '^notion_creator:[A-Z0-9_]{1,64}$'
         OR kind ~ '^connector:[a-z0-9]{10}$');

INSERT INTO schema_migrations (version) VALUES ('058') ON CONFLICT DO NOTHING;
