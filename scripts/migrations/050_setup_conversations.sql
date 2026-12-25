-- Setting an agent up by conversation: one conversation per person and agent, its messages,
-- and what each person's setup cost this month. A message's text is encrypted by the
-- application under the tenant's key; the usage tables name no person, so the per-person
-- limit reads setup_spend. Nothing is backfilled. Run as the owner role, after 049. Safe to
-- run more than once.

-- A chosen Notion list that was taken out of a draft since: nobody is asked about it again
-- until it is chosen again. The default lets the previous release keep writing.
ALTER TABLE grant_picks
  ADD COLUMN IF NOT EXISTS set_aside boolean NOT NULL DEFAULT false;

CREATE TABLE IF NOT EXISTS setup_conversations (
  tenant_id   text        NOT NULL,
  agent_id    text        NOT NULL,
  member_id   text        NOT NULL,
  thread      text        NOT NULL CHECK (thread IN ('talk', 'try')),
  state       text        NOT NULL CHECK (state IN ('waiting', 'working', 'failed')),
  turn_no     integer     NOT NULL,   -- a write of an earlier turn is refused
  last_seq    integer     NOT NULL DEFAULT 0,
  created_at  timestamptz NOT NULL,
  turn_at     timestamptz NOT NULL,   -- when the current turn began
  last_at     timestamptz NOT NULL,   -- retention counts from here
  -- A card was used while a turn of this person ran: the next turn is for it.
  card_waiting boolean    NOT NULL DEFAULT false,
  -- The turn that ran when the conversation was started again, until it ends: its model call
  -- may still be paid for, so it counts as running.
  ending_turn integer,
  PRIMARY KEY (tenant_id, agent_id, member_id, thread)
);
-- One running turn a person, whatever the agent and the thread.
CREATE UNIQUE INDEX IF NOT EXISTS setup_one_turn_a_person
  ON setup_conversations (tenant_id, member_id)
  WHERE state = 'working' OR ending_turn IS NOT NULL;

CREATE TABLE IF NOT EXISTS setup_messages (
  tenant_id       text        NOT NULL,
  agent_id        text        NOT NULL,
  member_id       text        NOT NULL,
  thread          text        NOT NULL CHECK (thread IN ('talk', 'try')),
  seq             integer     NOT NULL,
  turn_no         integer     NOT NULL,
  role            text        NOT NULL CHECK (role IN ('person', 'card', 'assistant', 'tool')),
  step_key        text        NOT NULL,   -- names the request, the model step or the tool call
  body_encrypted  bytea       NOT NULL,   -- nonce || AES-GCM ciphertext under the tenant's key
  key_version     integer     NOT NULL,
  tool            text,
  tool_ref        text,
  at              timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, agent_id, member_id, thread, seq),
  UNIQUE (tenant_id, agent_id, member_id, thread, step_key)
);

CREATE TABLE IF NOT EXISTS setup_spend (
  tenant_id  text           NOT NULL,
  usage_key  text           NOT NULL,   -- the usage row of the same call
  member_id  text           NOT NULL,
  cost_usd   numeric(20, 8) CHECK (cost_usd >= 0),   -- null: the call had no known price
  at         timestamptz    NOT NULL,
  PRIMARY KEY (tenant_id, usage_key)
);
CREATE INDEX IF NOT EXISTS setup_spend_by_member ON setup_spend (tenant_id, member_id, at);

GRANT USAGE ON SCHEMA public TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON setup_conversations TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON setup_messages TO agentos_app;
GRANT SELECT, INSERT, DELETE ON setup_spend TO agentos_app;

ALTER TABLE setup_conversations ENABLE ROW LEVEL SECURITY;
ALTER TABLE setup_conversations FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON setup_conversations;
CREATE POLICY tenant_isolation ON setup_conversations
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE setup_messages ENABLE ROW LEVEL SECURITY;
ALTER TABLE setup_messages FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON setup_messages;
CREATE POLICY tenant_isolation ON setup_messages
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE setup_spend ENABLE ROW LEVEL SECURITY;
ALTER TABLE setup_spend FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON setup_spend;
CREATE POLICY tenant_isolation ON setup_spend
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('050') ON CONFLICT DO NOTHING;
