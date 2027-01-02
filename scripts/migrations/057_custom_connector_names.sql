-- connector_health accepts the name of a system a tenant connected itself, 'custom:<id>' with an
-- ID of ten lowercase letters and digits. kill_switches.target is free text and needs no change.
-- The release before this one works beside it: it writes none of these names, and the check still
-- holds every name it knows.
-- Run as the owner role, after 056. Safe to run more than once.

ALTER TABLE connector_health DROP CONSTRAINT IF EXISTS connector_health_connector_check;
ALTER TABLE connector_health ADD CONSTRAINT connector_health_connector_check
  CHECK (connector IN ('notion', 'drive', 'calendar') OR connector ~ '^custom:[a-z0-9]{10}$');

INSERT INTO schema_migrations (version) VALUES ('057') ON CONFLICT DO NOTHING;
