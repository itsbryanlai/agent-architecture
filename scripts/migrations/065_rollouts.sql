-- Migration 065: what a decision affects. One run that looks for the places a decision makes
-- wrong, the documents it looked at, and the places it found.
--
-- rollouts: one run. ``decision`` is what changes, ``progress`` how far the search came and what
-- it met, ``coverage`` what was checked, written once when the search ends. The words of the
-- thread (``asked_text``, ``thread``) go when the run ends.
-- rollout_pages: one row per source document, however often it was found. ``state`` says what is
-- left to do with it. ``passages``, ``pieces`` and ``keeper`` hold text and addresses of the
-- source and go when the search ends.
-- rollout_places: what is shown: one passage that a change makes wrong, or may.
--
-- The release before this one works beside it: no code reads these tables yet.
-- Run as the owner role, after 064. Safe to run more than once.

CREATE TABLE IF NOT EXISTS rollouts (
  tenant_id         text        NOT NULL,
  rollout_id        text        NOT NULL,
  agent_id          text        NOT NULL,
  requester_user_id text        NOT NULL DEFAULT '',
  channel           text        NOT NULL DEFAULT '',   -- '' for a run without a thread
  thread_ts         text        NOT NULL DEFAULT '',
  event_key         text        NOT NULL DEFAULT '',   -- the message that asked for it
  state             text        NOT NULL CONSTRAINT rollouts_state_check CHECK (state IN
    ('reading', 'waiting', 'finding', 'found', 'posting', 'done', 'replaced', 'died', 'ended')),
  created_at        timestamptz NOT NULL,
  last_step_at      timestamptz NOT NULL,
  asked_text        text,
  thread            jsonb,
  thread_cursor     text,
  decision          jsonb,
  progress          jsonb       NOT NULL DEFAULT '{}',
  progress_no       integer     NOT NULL DEFAULT 0,
  spend_unknown     boolean     NOT NULL DEFAULT false,
  agent_version     integer,                -- the version that last took a step; null before the first
  coverage          jsonb,
  PRIMARY KEY (tenant_id, rollout_id)
);

-- One open run per thread.
CREATE UNIQUE INDEX IF NOT EXISTS rollouts_one_open ON rollouts (tenant_id, channel, thread_ts)
  WHERE channel <> '' AND state IN ('reading', 'waiting', 'finding', 'found');

CREATE TABLE IF NOT EXISTS rollout_pages (
  tenant_id   text        NOT NULL,
  rollout_id  text        NOT NULL,
  connector   text        NOT NULL,                    -- 'notion' or 'drive'
  page_id     text        NOT NULL,
  scopes      text[]      NOT NULL DEFAULT '{}',       -- the sources it is stored under
  list_id     text        NOT NULL DEFAULT '',         -- the granted list it is an item of
  via         text[]      NOT NULL DEFAULT '{}',       -- how it was found
  rank        smallint    NOT NULL,                    -- 0 exact, 1 weak, 2 by meaning
  state       text        NOT NULL CONSTRAINT rollout_pages_state_check CHECK (state IN
    ('to_search', 'searched', 'not_searched', 'found', 'unopened', 'read', 'judged', 'no_match',
     'past_limit')),
  reason      text        NOT NULL DEFAULT '',
  title       text        NOT NULL DEFAULT '',
  url         text        NOT NULL DEFAULT '',
  edited      text        NOT NULL DEFAULT '',         -- as the source writes it
  too_deep    boolean     NOT NULL DEFAULT false,
  pieces      text[],                                  -- what a search by meaning returned
  passages    jsonb,
  keeper      jsonb,                                   -- who looks after it, as the source has it
  person      jsonb,                                   -- who that is in Slack; {} nobody
  PRIMARY KEY (tenant_id, rollout_id, connector, page_id)
);

CREATE INDEX IF NOT EXISTS rollout_pages_by_state
  ON rollout_pages (tenant_id, rollout_id, state, rank);

CREATE TABLE IF NOT EXISTS rollout_places (
  tenant_id   text        NOT NULL,
  rollout_id  text        NOT NULL,
  connector   text        NOT NULL,
  page_id     text        NOT NULL,
  position    integer     NOT NULL,                    -- of the passage in the document
  change_no   integer     NOT NULL,
  verdict     text        NOT NULL CONSTRAINT rollout_places_verdict_check CHECK (verdict IN
    ('change', 'leave', 'unsure', 'not_judged')),
  kind        text        NOT NULL DEFAULT '',
  heading     text        NOT NULL DEFAULT '',
  passage     text        NOT NULL DEFAULT '',         -- empty for one that stays as it is
  old_words   text        NOT NULL DEFAULT '',
  new_words   text        NOT NULL DEFAULT '',
  PRIMARY KEY (tenant_id, rollout_id, connector, page_id, position, change_no)
);

REVOKE ALL ON rollouts, rollout_pages, rollout_places FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON rollouts, rollout_pages, rollout_places TO agentos_app;

ALTER TABLE rollouts ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollouts FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON rollouts;
CREATE POLICY tenant_isolation ON rollouts
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE rollout_pages ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollout_pages FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON rollout_pages;
CREATE POLICY tenant_isolation ON rollout_pages
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE rollout_places ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollout_places FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON rollout_places;
CREATE POLICY tenant_isolation ON rollout_places
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- What one search read, as counts and document IDs: never a title or text.
ALTER TABLE audit_events ADD COLUMN IF NOT EXISTS read jsonb;

INSERT INTO schema_migrations (version) VALUES ('065') ON CONFLICT DO NOTHING;
