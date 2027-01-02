-- The audit kinds of a person pausing or resuming work an agent does by itself.
-- The release before this one works beside it: it writes neither.
-- Run as the owner role, after 059. Safe to run more than once.

INSERT INTO audit_kinds (kind) VALUES ('work_pause'), ('work_resume') ON CONFLICT DO NOTHING;

INSERT INTO schema_migrations (version) VALUES ('060') ON CONFLICT DO NOTHING;
