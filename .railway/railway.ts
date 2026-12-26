// The whole hosted project as code: three app processes from the root
// Dockerfile, four infrastructure images from deploy/. Apply with the Railway
// CLI (railway config plan, then railway config apply); deploys do not read
// this file. Secrets are never written here: each is a project shared
// variable, set once in the dashboard, and a service gets only the ones it
// references as ${{shared.NAME}}. preserve() keeps an optional value set in
// that one service's variables (unset unless needed). Non-secret values and
// references are declared below; ${{VAR}} inside a string is Railway's reference syntax,
// resolved from the same service's variables at run time.
//
// Public domains for gateway and console are generated in the dashboard (a
// generated domain is not part of this file). postgres, temporal,
// temporal-server, ollama and worker have no public domain: they are reachable
// only over the private network at <service>.railway.internal.
import { defineRailway, github, preserve, project, service, volume } from "railway/iac";

const REPO = "itsbryanlai/agent-architecture";
// Services deploy only from this branch. Work merges into main; a release moves
// deploy/prod forward to a main commit (docs/operations.md, Releases).
const DEPLOY_BRANCH = "deploy/prod";

// The app role's URL; the password is the shared AGENTOS_APP_DB_PASSWORD.
const APP_DATABASE_URL =
  "postgresql://agentos_app:${{shared.AGENTOS_APP_DB_PASSWORD}}@postgres.railway.internal:5432/agentos";
const TEMPORAL_ADDRESS = "temporal.railway.internal:7233";
// Railway records a volume's region at creation; declaring it keeps a later plan
// from reading the region as a removal.
const VOLUME_REGION = "us-west2";

export default defineRailway(() => {
  const postgresData = volume("postgres-data", { sizeMB: 5000, region: VOLUME_REGION });
  const temporalData = volume("temporal-data", { sizeMB: 1024, region: VOLUME_REGION });
  const ollamaModels = volume("ollama-models", { sizeMB: 5000, region: VOLUME_REGION });

  const postgres = service("postgres", {
    source: github(REPO, { branch: DEPLOY_BRANCH, rootDirectory: "deploy/postgres" }),
    deploy: {
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      POSTGRES_USER: "agentos",
      POSTGRES_DB: "agentos",
      // A Railway volume's root holds lost+found, and initdb refuses a non-empty
      // directory: the cluster lives in a subdirectory of the mount.
      PGDATA: "/var/lib/postgresql/data/pgdata",
      // The owner role's password; set it in the service's variables.
      POSTGRES_PASSWORD: "${{shared.AGENTOS_OWNER_DB_PASSWORD}}",
      PORT: "5432",
    },
    volumeMounts: { "/var/lib/postgresql/data": postgresData },
  });

  const temporal = service("temporal", {
    source: github(REPO, { branch: DEPLOY_BRANCH, rootDirectory: "deploy/temporal" }),
    start: "temporal server start-dev --ip 0.0.0.0 --db-filename /data/temporal.db",
    deploy: {
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      PORT: "7233",
      // Railway mounts a volume root-owned and this image runs as the non-root
      // "temporal" user, so only this service runs as root on Railway. The app
      // image stays non-root and mounts no volume.
      RAILWAY_RUN_UID: "0",
    },
    volumeMounts: { "/data": temporalData },
  });

  // Our own Temporal server, with Postgres as its store. It runs beside
  // "temporal", which the app services still use. No volume.
  const temporalServer = service("temporal-server", {
    source: github(REPO, { branch: DEPLOY_BRANCH, rootDirectory: "deploy/temporal-server" }),
    start: "/bin/sh /etc/temporal/start.sh",
    // Makes the database role, both databases and their schemas; safe to repeat.
    preDeploy: ["/bin/sh /etc/temporal/prepare.sh"],
    deploy: {
      preDeployTimeoutSeconds: 300,
      healthcheckPath: "/api/v1/system-info",
      healthcheckTimeout: 300,
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      DB: "postgres12_pgx",
      POSTGRES_SEEDS: "postgres.railway.internal",
      DB_PORT: "5432",
      // The server's own database role; the pre-deploy command makes it.
      POSTGRES_USER: "temporal",
      POSTGRES_PWD: "${{shared.AGENTOS_TEMPORAL_DB_PASSWORD}}",
      // Read only by the pre-deploy command, never by the server process.
      OWNER_USER: "agentos",
      OWNER_PWD: "${{shared.AGENTOS_OWNER_DB_PASSWORD}}",
      // Fixed for the life of the database: it can't be changed after the first start.
      NUM_HISTORY_SHARDS: "512",
      BIND_ON_IP: "0.0.0.0",
      // Smaller connection pools than the image's defaults (20 and 10).
      SQL_MAX_CONNS: "10",
      SQL_MAX_IDLE_CONNS: "5",
      SQL_VIS_MAX_CONNS: "5",
      SQL_VIS_MAX_IDLE_CONNS: "2",
      // The HTTP port, which the health check uses; clients connect to 7233.
      PORT: "7243",
      // Old and new run together for a moment on a deploy: time for the old one to hand over.
      RAILWAY_DEPLOYMENT_DRAINING_SECONDS: "30",
    },
  });

  const ollama = service("ollama", {
    source: github(REPO, { branch: DEPLOY_BRANCH, rootDirectory: "deploy/ollama" }),
    // The entrypoint reads PORT and OLLAMA_MODELS from the environment.
    start: "/bin/sh /entrypoint.sh",
    deploy: {
      healthcheckPath: "/",
      healthcheckTimeout: 300,
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      PORT: "11434",
      OLLAMA_MODELS: "/data/models",
    },
    volumeMounts: { "/data": ollamaModels },
  });

  const worker = service("worker", {
    source: github(REPO, { branch: DEPLOY_BRANCH }),
    build: { builder: "DOCKERFILE", dockerfilePath: "Dockerfile" },
    start: "python -m agentos.worker",
    // The only service that migrates: one schema writer per deploy. It runs
    // before the worker starts, with this service's variables; on the first
    // deploy it builds an empty database from scripts/init_db.sql. The gateway
    // and console wait at start-up for the migration to be applied, so a
    // release needs no deploy order.
    preDeploy: ["python scripts/migrate.py --set-app-password"],
    deploy: {
      preDeployTimeoutSeconds: 300,
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      AGENTOS_DATABASE_URL: APP_DATABASE_URL,
      AGENTOS_APP_DB_PASSWORD: "${{shared.AGENTOS_APP_DB_PASSWORD}}",
      // Read only by the pre-deploy command, never by the worker process.
      AGENTOS_OWNER_DATABASE_URL:
        "postgresql://agentos:${{shared.AGENTOS_OWNER_DB_PASSWORD}}@postgres.railway.internal:5432/agentos",
      AGENTOS_OWNER_DB_PASSWORD: "${{shared.AGENTOS_OWNER_DB_PASSWORD}}",
      AGENTOS_TEMPORAL_ADDRESS: TEMPORAL_ADDRESS,
      // Optional, and the same on all three: unset means the "default" namespace.
      AGENTOS_TEMPORAL_NAMESPACE: preserve(),
      // Optional, and the same on the gateway: where faults are posted (docs/operations.md, Alerts).
      AGENTOS_ALERT_CHANNEL: preserve(),
      AGENTOS_EMBED_BASE_URL: "http://ollama.railway.internal:11434/v1",
      AGENTOS_EMBED_MODEL: "bge-m3",
      // Tenant payload keys live in the database, wrapped by the master key; the same in the gateway
      // (docs/operations.md, Payload keys on a host without files).
      AGENTOS_KEY_SOURCE: "db",
      AGENTOS_MASTER_KEY_V1: "${{shared.AGENTOS_MASTER_KEY_V1}}",
      // The hosted chat model is Qwen qwen3.7-plus; the model must have an
      // entry in config/prices.yaml or the worker refuses to start. Anthropic
      // is supported too: AGENTOS_LLM_PROVIDER=anthropic with ANTHROPIC_API_KEY.
      AGENTOS_LLM_PROVIDER: "qwen",
      AGENTOS_MODEL: "qwen3.7-plus",
      ANTHROPIC_API_KEY: preserve(),
      // Optional, and the same on the worker and the console: refuse content nobody chose in
      // Notion, and the monthly limits of setup by conversation.
      AGENTOS_REQUIRE_GRANT_PICKER: preserve(),
      AGENTOS_SETUP_ORG_LIMIT_USD: preserve(),
      AGENTOS_SETUP_PERSON_LIMIT_USD: preserve(),
      QWEN_API_KEY: "${{shared.QWEN_API_KEY}}",
      QWEN_BASE_URL: "${{shared.QWEN_BASE_URL}}",
      SLACK_BOT_TOKEN: "${{shared.SLACK_BOT_TOKEN}}",
      NOTION_TOKEN: "${{shared.NOTION_TOKEN}}",
      // Drive (D-45): the worker mints the tenant accounts' tokens with this.
      GOOGLE_PROJECT_ID: "${{shared.GOOGLE_PROJECT_ID}}",
      GOOGLE_SERVICE_ACCOUNT_KEY: "${{shared.GOOGLE_SERVICE_ACCOUNT_KEY}}",
      // Optional (D-53): trades an agent user's stored sign-in for a Drive token.
      GOOGLE_OAUTH_CLIENT_ID: "${{shared.GOOGLE_OAUTH_CLIENT_ID}}",
      GOOGLE_OAUTH_CLIENT_SECRET: "${{shared.GOOGLE_OAUTH_CLIENT_SECRET}}",
    },
  });

  const gateway = service("gateway", {
    source: github(REPO, { branch: DEPLOY_BRANCH }),
    build: { builder: "DOCKERFILE", dockerfilePath: "Dockerfile" },
    // Dockerfile start commands run in exec form: the shell wrapper expands
    // PORT, and exec keeps uvicorn as the process the signals reach.
    start: '/bin/sh -c "exec uvicorn agentos.gateway.app:app --host 0.0.0.0 --port $PORT"',
    deploy: {
      healthcheckPath: "/healthz",
      healthcheckTimeout: 300,
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      AGENTOS_DATABASE_URL: APP_DATABASE_URL,
      AGENTOS_APP_DB_PASSWORD: "${{shared.AGENTOS_APP_DB_PASSWORD}}",
      AGENTOS_TEMPORAL_ADDRESS: TEMPORAL_ADDRESS,
      // Optional, and the same on all three: unset means the "default" namespace.
      AGENTOS_TEMPORAL_NAMESPACE: preserve(),
      // Optional, and the same on the worker: where faults are posted (docs/operations.md, Alerts).
      AGENTOS_ALERT_CHANNEL: preserve(),
      // Optional: set to 1 to hold Slack messages in Postgres (docs/operations.md, Pausing delivery).
      AGENTOS_PAUSE_DELIVERY: preserve(),
      // The same payload keys as the worker; the Notion webhook token is
      // encrypted with them in the database, so the gateway needs no volume.
      AGENTOS_KEY_SOURCE: "db",
      AGENTOS_MASTER_KEY_V1: "${{shared.AGENTOS_MASTER_KEY_V1}}",
      SLACK_SIGNING_SECRET: "${{shared.SLACK_SIGNING_SECRET}}",
      SLACK_BOT_TOKEN: "${{shared.SLACK_BOT_TOKEN}}",
      NOTION_TOKEN: "${{shared.NOTION_TOKEN}}",
      // The console's public URL, named in the not-set-up reply the gateway posts
      // for a tenant installed but not configured yet.
      AGENTOS_CONSOLE_URL: "https://${{console.RAILWAY_PUBLIC_DOMAIN}}",
      // Optional local override; leave unset so the token lives in the
      // database (docs/operations.md, Notion webhook).
      NOTION_WEBHOOK_VERIFICATION_TOKEN: preserve(),
      // Drive (D-45): the gateway deletes the tenant's account on uninstall.
      GOOGLE_PROJECT_ID: "${{shared.GOOGLE_PROJECT_ID}}",
      GOOGLE_SERVICE_ACCOUNT_KEY: "${{shared.GOOGLE_SERVICE_ACCOUNT_KEY}}",
    },
  });

  const console = service("console", {
    source: github(REPO, { branch: DEPLOY_BRANCH }),
    build: { builder: "DOCKERFILE", dockerfilePath: "Dockerfile" },
    start: '/bin/sh -c "exec python -m agentos.control_api --host 0.0.0.0 --port $PORT"',
    deploy: {
      // /healthz bypasses the console's Host guard, so Railway's
      // healthcheck.railway.app probe passes.
      healthcheckPath: "/healthz",
      healthcheckTimeout: 300,
      restartPolicyType: "ON_FAILURE",
      restartPolicyMaxRetries: 10,
    },
    env: {
      AGENTOS_DATABASE_URL: APP_DATABASE_URL,
      AGENTOS_APP_DB_PASSWORD: "${{shared.AGENTOS_APP_DB_PASSWORD}}",
      // "Run tests" on a version page starts its run on Temporal.
      AGENTOS_TEMPORAL_ADDRESS: TEMPORAL_ADDRESS,
      // Optional, and the same on all three: unset means the "default" namespace.
      AGENTOS_TEMPORAL_NAMESPACE: preserve(),
      // Sign-in with Slack is required to bind beyond loopback; all three
      // must be set. The console's Host and Origin allowlists are built from
      // AGENTOS_CONSOLE_URL, so it must be the exact public base URL.
      SLACK_CLIENT_ID: "${{shared.SLACK_CLIENT_ID}}",
      SLACK_CLIENT_SECRET: "${{shared.SLACK_CLIENT_SECRET}}",
      AGENTOS_CONSOLE_URL: "https://${{RAILWAY_PUBLIC_DOMAIN}}",
      NOTION_TOKEN: "${{shared.NOTION_TOKEN}}",
      SLACK_BOT_TOKEN: "${{shared.SLACK_BOT_TOKEN}}",
      // The install creates the tenant's key and encrypts its bot token in the database.
      AGENTOS_KEY_SOURCE: "db",
      AGENTOS_MASTER_KEY_V1: "${{shared.AGENTOS_MASTER_KEY_V1}}",
      // The pilot allowlist for "Add to Slack": comma-separated Slack team IDs.
      // Unset refuses every install (docs/operations.md, Slack OAuth install).
      AGENTOS_INSTALL_ALLOWED_TEAMS: "${{shared.AGENTOS_INSTALL_ALLOWED_TEAMS}}",
      // Workspaces that may never install, and open installs: off unless 1, and then all three
      // limits are required (docs/operations.md, Open installs).
      AGENTOS_INSTALL_BLOCKED_TEAMS: "${{shared.AGENTOS_INSTALL_BLOCKED_TEAMS}}",
      AGENTOS_OPEN_INSTALLS: "${{shared.AGENTOS_OPEN_INSTALLS}}",
      AGENTOS_OPEN_INSTALL_CAP_USD: "${{shared.AGENTOS_OPEN_INSTALL_CAP_USD}}",
      AGENTOS_OPEN_INSTALLS_PER_DAY: "${{shared.AGENTOS_OPEN_INSTALLS_PER_DAY}}",
      AGENTOS_OPEN_INSTALL_MAX_CHUNKS: "${{shared.AGENTOS_OPEN_INSTALL_MAX_CHUNKS}}",
      // Optional, and the same on the worker and the console: refuse content nobody chose in
      // Notion, and the monthly limits of setup by conversation.
      AGENTOS_REQUIRE_GRANT_PICKER: preserve(),
      AGENTOS_SETUP_ORG_LIMIT_USD: preserve(),
      AGENTOS_SETUP_PERSON_LIMIT_USD: preserve(),
      // People's own AI assistants: off unless 1 (docs/operations.md, A person's own assistant).
      AGENTOS_OWN_ASSISTANT: "${{shared.AGENTOS_OWN_ASSISTANT}}",
      AGENTOS_OWN_ASSISTANT_CALLBACKS: "${{shared.AGENTOS_OWN_ASSISTANT_CALLBACKS}}",
      // Optional: the "Choose from Notion" grant picker.
      NOTION_OAUTH_CLIENT_ID: "${{shared.NOTION_OAUTH_CLIENT_ID}}",
      NOTION_OAUTH_CLIENT_SECRET: "${{shared.NOTION_OAUTH_CLIENT_SECRET}}",
      // Drive (D-45): Connect Google Drive creates the tenant's account with this.
      GOOGLE_PROJECT_ID: "${{shared.GOOGLE_PROJECT_ID}}",
      GOOGLE_SERVICE_ACCOUNT_KEY: "${{shared.GOOGLE_SERVICE_ACCOUNT_KEY}}",
      // Optional (D-53): "Sign in as the agent's Google account" on Settings.
      GOOGLE_OAUTH_CLIENT_ID: "${{shared.GOOGLE_OAUTH_CLIENT_ID}}",
      GOOGLE_OAUTH_CLIENT_SECRET: "${{shared.GOOGLE_OAUTH_CLIENT_SECRET}}",
    },
  });

  return project("agent-architecture", {
    resources: [postgres, temporal, temporalServer, ollama, worker, gateway, console],
  });
});
