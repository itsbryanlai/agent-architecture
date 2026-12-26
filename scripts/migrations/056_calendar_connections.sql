-- Google Calendar as a third connector, and who holds a Google user's address.
-- 1. google_user_addresses: the one place that says which tenant holds the address of an
--    agent's own Google user, whichever of the tenant's Google connections use it. Google ends
--    every sign-in of a user at once, so a sign-in is only revoked when no tenant holds its
--    address. Written in the unit of work of the connection. google_user_tenant finds the
--    tenant of an address and returns nothing else.
-- 2. calendar_connections: one row per tenant, the Google account the agent reads Calendar as.
--    The address and the last check, never a credential.
-- 3. connector_health and tenant_credentials accept the calendar's names.
-- The release before this one works beside it: it names neither new table, and
-- drive_user_tenant stays for it. It writes no address, so no agent may be signed in as its own
-- Google user from it while both run.
-- Run as the owner role, after 055. Safe to run more than once.

CREATE TABLE IF NOT EXISTS google_user_addresses (
  address    text NOT NULL PRIMARY KEY CHECK (address = lower(address)),
  tenant_id  text NOT NULL
);

CREATE INDEX IF NOT EXISTS google_user_addresses_tenant ON google_user_addresses (tenant_id);

REVOKE ALL ON google_user_addresses FROM agentos_app;
GRANT SELECT, INSERT, DELETE ON google_user_addresses TO agentos_app;

ALTER TABLE google_user_addresses ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON google_user_addresses;
CREATE POLICY tenant_isolation ON google_user_addresses
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- Row security is forced on the owner too, which would copy nothing: it is lifted for the owner
-- during the copy, inside this script's transaction.
ALTER TABLE google_user_addresses NO FORCE ROW LEVEL SECURITY;
ALTER TABLE drive_connections NO FORCE ROW LEVEL SECURITY;
INSERT INTO google_user_addresses (address, tenant_id)
  SELECT lower(service_account_email), tenant_id FROM drive_connections WHERE kind = 'user'
  ON CONFLICT DO NOTHING;
ALTER TABLE drive_connections FORCE ROW LEVEL SECURITY;
ALTER TABLE google_user_addresses FORCE ROW LEVEL SECURITY;

-- Lets this script hand function ownership to agentos_directory (as migration 015 does).
GRANT agentos_directory TO CURRENT_USER;
GRANT USAGE ON SCHEMA public TO agentos_directory;
REVOKE ALL ON google_user_addresses FROM agentos_directory;
GRANT SELECT ON google_user_addresses TO agentos_directory;
DROP POLICY IF EXISTS tenant_directory ON google_user_addresses;
CREATE POLICY tenant_directory ON google_user_addresses FOR SELECT TO agentos_directory
  USING (true);

CREATE OR REPLACE FUNCTION google_user_tenant(account text)
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public, pg_temp AS $$
  SELECT a.tenant_id FROM google_user_addresses a WHERE a.address = lower(account)
$$;

ALTER FUNCTION google_user_tenant(text) OWNER TO agentos_directory;
REVOKE ALL ON FUNCTION google_user_tenant(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION google_user_tenant(text) TO agentos_app;

CREATE TABLE IF NOT EXISTS calendar_connections (
  tenant_id     text        NOT NULL PRIMARY KEY,
  email         text        NOT NULL,
  kind          text        NOT NULL CONSTRAINT calendar_connections_kind_check
    CHECK (kind IN ('service_account', 'user')),
  status        text        NOT NULL CHECK (status IN ('connected', 'error')),
  last_error    text,
  connected_at  timestamptz NOT NULL DEFAULT now(),
  checked_at    timestamptz,
  CONSTRAINT calendar_connections_error_matches_status CHECK (
    (status = 'error') = (last_error IS NOT NULL))
);

REVOKE ALL ON calendar_connections FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON calendar_connections TO agentos_app;

ALTER TABLE calendar_connections ENABLE ROW LEVEL SECURITY;
ALTER TABLE calendar_connections FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON calendar_connections;
CREATE POLICY tenant_isolation ON calendar_connections
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE connector_health DROP CONSTRAINT IF EXISTS connector_health_connector_check;
ALTER TABLE connector_health ADD CONSTRAINT connector_health_connector_check
  CHECK (connector IN ('notion', 'drive', 'calendar'));

-- 'google_calendar_user': the refresh token of the agent's own Google user for its calendar.
ALTER TABLE tenant_credentials DROP CONSTRAINT IF EXISTS tenant_credentials_kind_check;
ALTER TABLE tenant_credentials ADD CONSTRAINT tenant_credentials_kind_check
  CHECK (kind IN ('slack_bot', 'notion', 'google_user', 'google_calendar_user')
         OR kind ~ '^notion_creator:[A-Z0-9_]{1,64}$');

INSERT INTO schema_migrations (version) VALUES ('056') ON CONFLICT DO NOTHING;
