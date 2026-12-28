-- Work agents do by themselves, on a schedule (AGENTOS_TRIGGERS).
-- trigger_state: whether a trigger of an agent is paused, and what counts towards that. No row
-- is a trigger that runs.
-- trigger_runs: one row per run that started or was refused. What a run spent is not here: it is read from
-- usage_events and usage_adjustments by its conversation.
-- The release before this one works beside it: it reads and writes neither table.
-- Run as the owner role, after 058. Safe to run more than once.

CREATE TABLE IF NOT EXISTS trigger_state (
  tenant_id         text        NOT NULL,
  agent_id          text        NOT NULL CONSTRAINT trigger_state_agent_id_check
    CHECK (agent_id ~ '^[a-z][a-z0-9-]{1,39}$'),
  trigger_id        text        NOT NULL CONSTRAINT trigger_state_trigger_id_check
    CHECK (trigger_id ~ '^tr-[0-9a-f]{8}$'),
  paused_reason     text,                   -- null while it runs
  paused_at         timestamptz,
  paused_by         text,                   -- a person; null when the runtime paused it
  failures          integer     NOT NULL DEFAULT 0 CHECK (failures >= 0),  -- in a row
  told_limit_month  text,                   -- 'YYYY-MM' the owner was last told of a limit
  updated_at        timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, agent_id, trigger_id),
  CONSTRAINT trigger_state_paused_check CHECK ((paused_reason IS NULL) = (paused_at IS NULL))
);

CREATE TABLE IF NOT EXISTS trigger_runs (
  tenant_id        text        NOT NULL,
  run_key          text        NOT NULL,    -- the workflow ID and its run ID
  agent_id         text        NOT NULL CONSTRAINT trigger_runs_agent_id_check
    CHECK (agent_id ~ '^[a-z][a-z0-9-]{1,39}$'),
  trigger_id       text        NOT NULL CONSTRAINT trigger_runs_trigger_id_check
    CHECK (trigger_id ~ '^tr-[0-9a-f]{8}$'),
  event_key        text        NOT NULL,    -- what it is for: a schedule and a local date
  agent_version    integer     NOT NULL,
  owner            text        NOT NULL,
  conversation_id  text        NOT NULL,
  started_at       timestamptz NOT NULL,
  finished_at      timestamptz,
  outcome          text        CONSTRAINT trigger_runs_outcome_check
    CHECK (outcome IN ('posted', 'silent', 'skipped', 'failed')),
  reason           text,
  channel          text,
  message_ts       text,                    -- null when Slack would not say whether it was posted
  spend_unknown    boolean     NOT NULL DEFAULT false,
  PRIMARY KEY (tenant_id, run_key),
  CONSTRAINT trigger_runs_event_key UNIQUE (tenant_id, agent_id, trigger_id, event_key),
  CONSTRAINT trigger_runs_finished_check CHECK (finished_at IS NULL OR outcome IS NOT NULL)
);

-- Whose thread a posted message is.
CREATE INDEX IF NOT EXISTS trigger_runs_posted ON trigger_runs (tenant_id, channel, message_ts);
-- The month's runs, for the limits, and the expired ones.
CREATE INDEX IF NOT EXISTS trigger_runs_started ON trigger_runs (tenant_id, started_at);
-- What a conversation cost, read before every model step of a run.
CREATE INDEX IF NOT EXISTS usage_events_by_conversation
  ON usage_events (tenant_id, conversation_id);

REVOKE ALL ON trigger_state, trigger_runs FROM agentos_app;
GRANT SELECT, INSERT, UPDATE ON trigger_state TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON trigger_runs TO agentos_app;

ALTER TABLE trigger_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE trigger_state FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON trigger_state;
CREATE POLICY tenant_isolation ON trigger_state
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE trigger_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE trigger_runs FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON trigger_runs;
CREATE POLICY tenant_isolation ON trigger_runs
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- A person pausing or resuming one.
INSERT INTO audit_kinds (kind) VALUES ('work_pause'), ('work_resume') ON CONFLICT DO NOTHING;

INSERT INTO schema_migrations (version) VALUES ('059') ON CONFLICT DO NOTHING;
