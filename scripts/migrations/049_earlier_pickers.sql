-- Who else chose a Notion page or list for an agent, before picked_by, the last one to. Each of
-- them may set it up. Existing rows start with none: only the last chooser was kept. The
-- default lets the previous release keep writing while this one starts.
-- Run as the owner role, after 048. Safe to run more than once.

ALTER TABLE grant_picks
  ADD COLUMN IF NOT EXISTS earlier_pickers text[] NOT NULL DEFAULT '{}';

INSERT INTO schema_migrations (version) VALUES ('049') ON CONFLICT DO NOTHING;
