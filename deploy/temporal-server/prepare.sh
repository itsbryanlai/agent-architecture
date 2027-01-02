#!/bin/sh
# Runs before every deploy, and changes nothing the second time: the server's own database role,
# its two databases, and their schemas brought up to the version of this image. A release that
# raises the version in the Dockerfile therefore upgrades the schema with no step by hand.
set -eu

: "${POSTGRES_SEEDS:?}" "${POSTGRES_USER:?}" "${POSTGRES_PWD:?}" "${OWNER_USER:?}" "${OWNER_PWD:?}"
port="${DB_PORT:-5432}"

owner_in() {  # <database> <psql arguments>
  db="$1"; shift
  PGPASSWORD="$OWNER_PWD" psql -v ON_ERROR_STOP=1 -q -h "$POSTGRES_SEEDS" -p "$port" -U "$OWNER_USER" -d "$db" "$@"
}
owner() { owner_in postgres "$@"; }

# One copy at a time: a second one waits here until the first has finished and its session ends.
if [ "${1:-}" != locked ]; then
  owner >/dev/null <<'SQL'
SET lock_timeout = '240s';
SELECT pg_advisory_lock(hashtext('temporal-server prepare'));
\! /bin/sh /etc/temporal/prepare.sh locked 1>&2
\if :SHELL_ERROR
DO $$ BEGIN RAISE 'preparing the databases failed, see above'; END $$;
\endif
SQL
  exit
fi

# A first run that was cut off leaves half a schema, which the schema tool can't continue. So a
# finished database carries the comment "ready", and one without it is dropped and made again,
# unless a server has ever written to it: a restored backup may have lost its comment.
# Each question is an assignment of its own, so one that can't be asked ends the script here.
used=f
exists=$(owner -tA -c "SELECT EXISTS (SELECT FROM pg_database WHERE datname = 'temporal')")
if [ "$exists" = t ]; then
  has_table=$(owner_in temporal -tA -c "SELECT to_regclass('cluster_metadata_info') IS NOT NULL")
  if [ "$has_table" = t ]; then
    used=$(owner_in temporal -tA -c "SELECT EXISTS (SELECT FROM cluster_metadata_info)")
  fi
fi
if [ "$used" = f ]; then
  owner <<'SQL'
SELECT format('DROP DATABASE %I WITH (FORCE)', datname) FROM pg_database
  WHERE datname IN ('temporal', 'temporal_visibility')
    AND shobj_description(oid, 'pg_database') IS DISTINCT FROM 'ready' \gexec
SQL
fi

# The password goes in as a psql variable read from the environment, never as an argument.
owner <<'SQL'
\getenv role POSTGRES_USER
\getenv password POSTGRES_PWD
SET log_statement = 'none';
SELECT format('CREATE ROLE %I LOGIN', :'role')
  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'role') \gexec
ALTER ROLE :"role" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'password';
SELECT format('CREATE DATABASE %I OWNER %I', name, :'role')
  FROM unnest(ARRAY['temporal', 'temporal_visibility']) AS name
  WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = name) \gexec
REVOKE ALL ON DATABASE temporal, temporal_visibility FROM PUBLIC;
SQL

export SQL_PLUGIN=postgres12_pgx SQL_HOST="$POSTGRES_SEEDS" SQL_PORT="$port" SQL_USER="$POSTGRES_USER" SQL_PASSWORD="$POSTGRES_PWD"

schema() {  # <database> <embedded schema>
  has=$(PGPASSWORD="$POSTGRES_PWD" psql -v ON_ERROR_STOP=1 -tA -h "$POSTGRES_SEEDS" -p "$port" -U "$POSTGRES_USER" -d "$1" \
    -c "SELECT to_regclass('schema_version') IS NOT NULL")
  [ "$has" = t ] || SQL_DATABASE="$1" temporal-sql-tool setup-schema -v 0.0
  SQL_DATABASE="$1" temporal-sql-tool update-schema --schema-name "$2"
  owner -c "COMMENT ON DATABASE $1 IS 'ready'"
}
schema temporal postgresql/v12/temporal
schema temporal_visibility postgresql/v12/visibility
