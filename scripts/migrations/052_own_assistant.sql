-- A person's own AI assistant, connected to the console (AGENTOS_OWN_ASSISTANT).
-- assistant_connections: one row per connection a person allowed. Deleting it ends it, with
-- every code and token it ever had.
-- assistant_tokens: what was handed out, as SHA-256 only. A code and a refresh token work once;
-- the spent row stays until it expires, so seeing one again ends the connection.
-- assistant_calls: how many calls a person's assistants made in the current minute.
-- Run as the owner role, after 051. Safe to run more than once.

CREATE TABLE IF NOT EXISTS assistant_connections (
  tenant_id      text        NOT NULL,
  connection_id  text        NOT NULL,
  user_id        text        NOT NULL,   -- the Slack user it acts as
  client_name    text        NOT NULL,   -- what the assistant calls itself; anybody may write it
  created_at     timestamptz NOT NULL,
  last_used_at   timestamptz,            -- null until the assistant came for its first token
  expires_at     timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, connection_id)
);

CREATE INDEX IF NOT EXISTS assistant_connections_by_person
  ON assistant_connections (tenant_id, user_id);

CREATE TABLE IF NOT EXISTS assistant_tokens (
  tenant_id      text        NOT NULL,
  token_hash     text        NOT NULL,
  connection_id  text        NOT NULL,
  kind           text        NOT NULL CONSTRAINT assistant_tokens_kind_check
    CHECK (kind IN ('code', 'access', 'refresh')),
  client_sha256  text        NOT NULL,   -- the client it was given to
  redirect_uri   text,                   -- codes only: where it was sent
  challenge      text,                   -- codes only: S256 of the client's verifier
  expires_at     timestamptz NOT NULL,
  spent_at       timestamptz,
  PRIMARY KEY (tenant_id, token_hash),
  CONSTRAINT assistant_tokens_connection_fkey FOREIGN KEY (tenant_id, connection_id)
    REFERENCES assistant_connections (tenant_id, connection_id) ON DELETE CASCADE,
  CONSTRAINT assistant_tokens_code_check
    CHECK (kind <> 'code' OR (redirect_uri IS NOT NULL AND challenge IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS assistant_tokens_by_connection
  ON assistant_tokens (tenant_id, connection_id);

CREATE TABLE IF NOT EXISTS assistant_calls (
  tenant_id  text        NOT NULL,
  user_id    text        NOT NULL,
  minute     timestamptz NOT NULL,
  calls      integer     NOT NULL,
  PRIMARY KEY (tenant_id, user_id)
);

REVOKE ALL ON assistant_connections, assistant_tokens, assistant_calls FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE
  ON assistant_connections, assistant_tokens, assistant_calls TO agentos_app;

ALTER TABLE assistant_connections ENABLE ROW LEVEL SECURITY;
ALTER TABLE assistant_connections FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON assistant_connections;
CREATE POLICY tenant_isolation ON assistant_connections
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE assistant_tokens ENABLE ROW LEVEL SECURITY;
ALTER TABLE assistant_tokens FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON assistant_tokens;
CREATE POLICY tenant_isolation ON assistant_tokens
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE assistant_calls ENABLE ROW LEVEL SECURITY;
ALTER TABLE assistant_calls FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON assistant_calls;
CREATE POLICY tenant_isolation ON assistant_calls
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('052') ON CONFLICT DO NOTHING;
