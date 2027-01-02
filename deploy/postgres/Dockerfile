# Postgres 16 with pgvector, the same image the local Compose file uses.
# The app role and the schema come from scripts/migrate.py (the worker's
# pre-deploy command, with --set-app-password): on an empty database it builds
# the schema from scripts/init_db.sql and records every migration as applied;
# on an existing one it applies the migrations the database lacks.
# See docs/operations.md, Railway.
FROM pgvector/pgvector:0.8.1-pg16
# The default is 100. The three app services may open 96 and the Temporal server opened 32 in a load
# test, and on a release the old and the new copy of each run side by side for a moment.
CMD ["postgres", "-c", "max_connections=300"]
