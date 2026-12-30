-- Migration 066: checks of a draft on an example. A case is a decision and the documents it is
-- known to make wrong; a run looks for them with the draft.
--
-- decision_cases: the decision's words are kept with the version, never in Temporal history. Cases
-- are copied to a new draft and go with a deleted one (the foreign key).
-- decision_runs: ``results`` holds, for each case, codes and the keys of documents, never a title
-- or words of a document. ``stop_asked_at`` asks a run to stop; only its workflow closes it then.
-- ``approved_reads`` says that the version read nothing no admin has approved when it started.
--
-- New tables only: the release before works beside them.
-- Run as the owner role, after 065. Safe to run more than once.

CREATE TABLE IF NOT EXISTS decision_cases (
  tenant_id   text        NOT NULL,
  agent_id    text        NOT NULL,
  version     integer     NOT NULL CHECK (version >= 1),
  case_id     text        NOT NULL,
  decision    text        NOT NULL CHECK (char_length(decision) BETWEEN 1 AND 2000),
  places      jsonb       NOT NULL,                  -- [{connector, id, url, list_id, found}]
  seq         integer     NOT NULL CHECK (seq >= 1),
  created_by  text        NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, agent_id, version, case_id),
  FOREIGN KEY (tenant_id, agent_id, version)
    REFERENCES agent_versions (tenant_id, agent_id, version) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS decision_runs (
  tenant_id         text        NOT NULL,
  run_id            text        NOT NULL,
  agent_id          text        NOT NULL,
  version           integer     NOT NULL CHECK (version >= 1),
  status            text        NOT NULL CONSTRAINT decision_runs_status_check
    CHECK (status IN ('running', 'done', 'failed', 'stopped')),
  started_by        text        NOT NULL,
  definition_sha256 text        NOT NULL CHECK (definition_sha256 ~ '^[0-9a-f]{64}$'),
  case_ids          text[]      NOT NULL,
  approved_reads    boolean     NOT NULL DEFAULT false,
  started_at        timestamptz NOT NULL DEFAULT now(),
  finished_at       timestamptz,
  stop_asked_at     timestamptz,
  results           jsonb       NOT NULL DEFAULT '{}',
  PRIMARY KEY (tenant_id, run_id)
);

-- One running run per version.
CREATE UNIQUE INDEX IF NOT EXISTS decision_runs_one_running
  ON decision_runs (tenant_id, agent_id, version) WHERE status = 'running';
-- The version page reads a version's newest run.
CREATE INDEX IF NOT EXISTS decision_runs_by_version
  ON decision_runs (tenant_id, agent_id, version, started_at DESC);

REVOKE ALL ON decision_cases, decision_runs FROM agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON decision_cases TO agentos_app;
GRANT SELECT, INSERT, UPDATE ON decision_runs TO agentos_app;

ALTER TABLE decision_cases ENABLE ROW LEVEL SECURITY;
ALTER TABLE decision_cases FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON decision_cases;
CREATE POLICY tenant_isolation ON decision_cases
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE decision_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE decision_runs FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON decision_runs;
CREATE POLICY tenant_isolation ON decision_runs
  USING (tenant_id = current_setting('app.tenant_id', true))
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

INSERT INTO schema_migrations (version) VALUES ('066') ON CONFLICT DO NOTHING;
