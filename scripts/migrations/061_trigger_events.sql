-- Work agents do by themselves that starts when something happens (AGENTOS_EVENT_TRIGGERS).
-- The release before this one works beside it: it reads and writes neither table.
-- Run as the owner role, after 060. Safe to run more than once.

-- trigger_watches: what each live trigger that starts by an event looks at, and how far.
-- trigger_events: what a look saw. IDs and times, never what an item says. It is both what was
-- seen and what waits, so a thing is new once for each watch.
CREATE TABLE IF NOT EXISTS trigger_watches (
  tenant_id     text        NOT NULL,
  agent_id      text        NOT NULL CONSTRAINT trigger_watches_agent_id_check
    CHECK (agent_id ~ '^[a-z][a-z0-9-]{1,39}$'),
  trigger_id    text        NOT NULL CONSTRAINT trigger_watches_trigger_id_check
    CHECK (trigger_id ~ '^tr-[0-9a-f]{8}$'),
  what_sha256   text        NOT NULL,                -- the kind and the source
  since         timestamptz NOT NULL,                -- when a version with it was first on
  cursor        timestamptz NOT NULL,                -- everything before it has been looked at
  next_look_at  timestamptz NOT NULL,
  lease_until   timestamptz,
  lease_token   text,
  failures      integer     NOT NULL DEFAULT 0 CHECK (failures >= 0),  -- looks, in a row
  own_ids       text[]      NOT NULL DEFAULT '{}',   -- who our connections were in the source
  PRIMARY KEY (tenant_id, agent_id, trigger_id)
);

CREATE TABLE IF NOT EXISTS trigger_events (
  tenant_id     text        NOT NULL,
  agent_id      text        NOT NULL CONSTRAINT trigger_events_agent_id_check
    CHECK (agent_id ~ '^[a-z][a-z0-9-]{1,39}$'),
  trigger_id    text        NOT NULL CONSTRAINT trigger_events_trigger_id_check
    CHECK (trigger_id ~ '^tr-[0-9a-f]{8}$'),
  what_sha256   text        NOT NULL,
  item          text        NOT NULL,
  seen_at       timestamptz NOT NULL,
  run_key       text        NOT NULL DEFAULT '',     -- '' waits, 'before', 'expired', or the run
  PRIMARY KEY (tenant_id, agent_id, trigger_id, what_sha256, item)
);

-- What waits, and what a run took.
CREATE INDEX IF NOT EXISTS trigger_events_waiting
  ON trigger_events (tenant_id, seen_at) WHERE run_key = '';
CREATE INDEX IF NOT EXISTS trigger_events_by_run ON trigger_events (tenant_id, run_key);

REVOKE ALL ON trigger_watches, trigger_events FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON trigger_watches, trigger_events TO agentos_app;

ALTER TABLE trigger_watches ENABLE ROW LEVEL SECURITY;
ALTER TABLE trigger_watches FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON trigger_watches;
CREATE POLICY tenant_isolation ON trigger_watches
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE trigger_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE trigger_events FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON trigger_events;
CREATE POLICY tenant_isolation ON trigger_events
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('061') ON CONFLICT DO NOTHING;
