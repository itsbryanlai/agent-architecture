-- The platform's own limits on a workspace (open installs): US dollars a month, and how many
-- pieces of content it may have stored (platform_max_chunks: each stored page or file is one
-- piece, and each of its chunks one more). NULL, what every existing tenant keeps, is no such
-- limit; a dollar limit with no content limit lets the workspace store no more than it has.
-- The app role may give a new tenant both, since the install writes the row; a trigger
-- refuses any later change by it, so nothing a customer can reach raises, lowers or removes
-- them. The owner role changes them (`python -m agentos.tenant_ops`).
-- open_installs_today() counts the limited tenants created since 00:00 UTC. It returns one
-- number, so the app role still reads no other tenant's row, and it holds a lock until the
-- caller's transaction ends, so two installs at once are counted one after the other.
-- Run as the owner role, after 050. Safe to run more than once.

ALTER TABLE tenants ADD COLUMN IF NOT EXISTS platform_cap_usd numeric(12, 2);
ALTER TABLE tenants DROP CONSTRAINT IF EXISTS tenants_platform_cap_positive;
ALTER TABLE tenants ADD CONSTRAINT tenants_platform_cap_positive CHECK (platform_cap_usd > 0);
ALTER TABLE tenants ADD COLUMN IF NOT EXISTS platform_max_chunks integer;
ALTER TABLE tenants DROP CONSTRAINT IF EXISTS tenants_platform_max_chunks_positive;
ALTER TABLE tenants ADD CONSTRAINT tenants_platform_max_chunks_positive
  CHECK (platform_max_chunks > 0);
-- When a page of the scope was last left out because the workspace's content limit is reached.
ALTER TABLE knowledge_reads ADD COLUMN IF NOT EXISTS full_at timestamptz;

CREATE OR REPLACE FUNCTION tenants_platform_cap_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = public, pg_temp AS $$
BEGIN
  IF (NEW.platform_cap_usd, NEW.platform_max_chunks)
       IS DISTINCT FROM (OLD.platform_cap_usd, OLD.platform_max_chunks)
     AND NOT pg_has_role(
       current_user, (SELECT c.relowner FROM pg_class c WHERE c.oid = TG_RELID), 'MEMBER'
     ) THEN
    RAISE EXCEPTION 'tenants: only the owner role changes the platform''s limits'
      USING ERRCODE = 'insufficient_privilege';
  END IF;
  RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS tenants_platform_cap_guard ON tenants;
CREATE TRIGGER tenants_platform_cap_guard BEFORE UPDATE ON tenants
  FOR EACH ROW EXECUTE FUNCTION tenants_platform_cap_guard();

CREATE OR REPLACE FUNCTION open_installs_today() RETURNS bigint
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended('agentos:open_installs', 0));
  RETURN (
    SELECT count(*) FROM tenants t
    WHERE t.platform_cap_usd IS NOT NULL
      AND t.created_at >= date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
  );
END
$$;

ALTER FUNCTION open_installs_today() OWNER TO agentos_directory;
REVOKE ALL ON FUNCTION open_installs_today() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION open_installs_today() TO agentos_app;

INSERT INTO schema_migrations (version) VALUES ('051') ON CONFLICT DO NOTHING;
