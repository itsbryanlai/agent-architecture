# Operations

How to set up, configure and run the system. What the system does is in [architecture.md](architecture.md); the first-run summary is in the [README](../README.md); what is built is in [status.md](status.md).

Contents: [Setup](#setup) · [Notion webhook](#notion-webhook-optional) · [Front door and channels](#front-door-and-channels) · [Several tenants](#several-tenants) · [Tenants in the database](#tenants-in-the-database) · [Encrypted workflow data](#encrypted-workflow-data) · [Payload keys on a host without files](#payload-keys-on-a-host-without-files) · [Model provider](#model-provider) · [Usage and cost](#usage-and-cost) · [Open installs](#open-installs) · [Monthly budgets](#monthly-budgets) · [Kill switches](#kill-switches) · [Database and migrations](#database-and-migrations) · [Connections and concurrency](#connections-and-concurrency) · [Retention](#retention) · [Slack directory](#slack-directory) · [Weekly message about what to fix](#weekly-message-about-what-to-fix) · [Creator access](#creator-access) · [Run](#run) · [Tests](#tests) · [Knowledge](#knowledge-indexing-and-search) · [Agents in the database](#agents-in-the-database) · [Members and roles](#members-and-roles) · [Audit log](#audit-log) · [Control-plane API](#control-plane-api) · [Agent audiences](#agent-audiences) · [Who else must approve](#who-else-must-approve) · [Web console](#web-console) · [Slack tunnel](#slack-tunnel-and-live-checks)

Prerequisites: [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 for you), Docker with Docker Compose, a tunnel tool (`cloudflared` or `ngrok`), a Slack workspace where you can create apps, a Notion workspace where you can create integrations, and an Anthropic API key (or Qwen, see Model provider).

## Setup

```bash
uv sync
scripts/setup-wizard.sh
```

The wizard starts Postgres and Temporal, walks you through the tunnel, the
Slack app (from `slack/app-manifest.yaml`) and the Notion integration and
database, and writes the non-secret values (Slack team ID, Notion database ID)
into `config/agents.yaml`. It then imports the tenant into the database (see
below).

It never asks for, stores or prints a secret. At the end it shows the
`export` lines you fill in and run yourself:

```bash
export SLACK_BOT_TOKEN='<paste here>'
export SLACK_SIGNING_SECRET='<paste here>'
export NOTION_TOKEN='<paste here>'
export ANTHROPIC_API_KEY='<paste here>'
```

Secrets are read only from the environment. Don't put them in a file.

In the Notion integration's settings, enable the **Read comments** and
**Insert comments** capabilities (both are off by default). The agent needs
them to comment on items.

Creators don't need the following: a list chosen with **Choose from Notion** gets its
property IDs from the console. It is for a grant written by hand in the YAML file.

After the wizard and the import, with `NOTION_TOKEN` exported, check the Notion grant
of the agent's draft and get the stable property IDs (paste the `property_ids` block into
the definition before publishing; the worker will not start on a published agent without it):

```bash
uv run python -m agentos.check_grants --tenant <tenant> --agent <agent>   # newest draft
uv run python -m agentos.check_grants                                     # every published agent
```

The property names in `config/agents.yaml` are labels; the worker addresses
Notion properties only by ID, so a rename in Notion doesn't break it. The
command reads the database's schema (it never changes it), reports any
misnamed, mistyped or missing property, and prints a `property_ids` block. Paste
that block into the grant in `config/agents.yaml`. The worker checks the same
things at startup and refuses to start if anything is wrong or an ID is
missing. The command exits 1 on any problem.

Import the tenant and its agents from the YAML file into the database, once.
It needs the `006` and `015` migrations (a fresh `docker compose up` has both):

```bash
uv run python -m agentos.tenant_store import
uv run python -m agentos.agent_store import
```

The worker, the gateway and the console refuse to start while the `tenants`
table is empty, or while a tenant's `default_agent` or a channel's agent has no
published version, so run these before them. See
[Tenants in the database](#tenants-in-the-database) and
[Agents in the database](#agents-in-the-database).

Optional settings: `AGENTOS_MODEL` (default depends on the provider; see
below),
`AGENTOS_TEMPORAL_ADDRESS` (default `localhost:7233`),
`AGENTOS_TEMPORAL_NAMESPACE` (default `default`) and `AGENTOS_CONFIG`
(default `config/agents.yaml`; a file for one tenant, or a directory with one
`*.yaml` per tenant). Only the two import commands read `AGENTOS_CONFIG`.
`AGENTOS_DATABASE_URL` is required and has no default; see
[Database and migrations](#database-and-migrations) (Compose publishes Postgres on host
port 55432, bound to 127.0.0.1 along with Temporal's 7233 and 8233; Temporal keeps
its data in the `temporal-data` volume).

If you exported `DATABASE_URL` or `TEMPORAL_ADDRESS` for this project before,
export the `AGENTOS_` names instead: the old ones are now ignored.

Knowledge settings, used only when an agent has a Notion page grant:

| Variable | Default | Meaning |
|---|---|---|
| `AGENTOS_EMBED_MODEL` | `text-embedding-v4` | Embedding model served by whichever embedding endpoint is configured. Output is 1024 dimensions, fixed to match the database column |
| `AGENTOS_EMBED_BASE_URL` | none | An OpenAI-compatible embeddings endpoint of its own, such as a local Ollama. When unset, the Qwen settings are used |
| `AGENTOS_EMBED_MAX_DISTANCE` | per model | The farthest a chunk may be from the question (cosine distance, 0 to 2) and still reach the model. Defaults: `bge-m3` 0.6 (a starting point from published scores, not measured on your pages), none for other models. Set it to tune the cut-off; an off-topic question gets "No documents this agent can read match that." |
| `EMBED_API_KEY` | none | Key for that endpoint (secret; export it, never save it). A local Ollama needs none |
| `QWEN_API_KEY`, `QWEN_BASE_URL` | none | Needed for embeddings, when any agent has a page grant, only if `AGENTOS_EMBED_BASE_URL` is unset |

## Notion webhook (optional)

The webhook makes a task notice a finished Notion item sooner than the 15-minute
poll, and makes [work that starts when something happens](#work-that-starts-when-something-happens)
start sooner. Notion signs every event, and the gateway refuses any event whose
signature it cannot check, so set it up in this order:

1. In the Notion integration, add a webhook subscription that points at
   `POST /notion/webhook/<tenant_id>` on the gateway. (`POST /notion/webhook`
   without a tenant works only while exactly one tenant is configured, so a
   subscription made before there were several tenants keeps working.)
2. Notion sends a one-time handshake. The gateway encrypts the verification
   token with the tenant's payload key and stores it in the database as
   **pending**, and logs that a token is pending (never the token). While a
   token is pending or active a second handshake gets 409 and changes nothing.
3. Show the pending token once, paste it into the Notion integration to finish
   subscribing, then confirm it. In the console (an admin): **Settings → Notion
   webhook verification → Reveal token**, Copy, paste into Notion's verify box,
   then **Confirm**. The command line does the same:

   ```bash
   uv run python -m agentos.notion_webhook show --tenant <tenant_id>
   uv run python -m agentos.notion_webhook confirm --tenant <tenant_id>
   ```

   Only a **confirmed** (active) token accepts events; a pending one never does.
   Each step is audited — as the signed-in user (`user:<Slack ID>`) from the
   console, as the operator (`operator:<OS login>`) from the command — and the
   audit row never holds the token. `show` (Reveal) refuses once the token is
   confirmed. The command reads the tenant's payload key from the same key
   source as the gateway (`AGENTOS_KEY_SOURCE`), so run it where those keys are
   available; the console uses its own.

To re-subscribe (a new subscription sends a new token), clear the stored token
first (**Clear** on the settings page, or the command), then let the new
handshake arrive:

```bash
uv run python -m agentos.notion_webhook clear --tenant <tenant_id>
```

The handshake is also refused while the tenant's webhook token variable is set
(409): the variable is a local override, and while it is set every event is
verified against it instead of the database. Unset it and restart the gateway
to use the database flow. A gateway built without a database keeps the older
file flow: the handshake writes an owner-only token file
(`notion-webhook-verification-token-<tenant_id>` in `~/.agentos`, unless
`AGENTOS_NOTION_TOKEN_DIR` is set), the operator pastes it into Notion and
exports it, and deleting the file reopens the handshake.

Until a token is active (or exported), events get a 503. Events with a missing
or wrong signature (a signature made with another tenant's token is wrong) get
a 401. A path that names no tenant gets a 404. None of these reaches a
workflow. If the tenant's config sets `notion_workspace_id`, a correctly signed
event from any other Notion workspace is ignored (200, no action).

| Variable | Default | Meaning |
|---|---|---|
| `NOTION_WEBHOOK_VERIFICATION_TOKEN` | none | Local override: Notion's verification token for a tenant that has no `secrets` block (secret; export it, never save it in a dotenv file). While it is set, events are verified against it and the handshake is refused. Other tenants name their own variable |
| `AGENTOS_NOTION_TOKEN_DIR` | `~/.agentos` | Directory where a gateway without a database writes each tenant's token file, `notion-webhook-verification-token-<tenant_id>`, at subscription time (mode `0600`, directory `0700`) |

## Front door and channels

A tenant with no `default_agent` needs none of the YAML below: the built-in
assistant passes each question to one of the published agents the asker may use
there ([architecture.md §3](architecture.md#3-workflow-model), D-57). It has no
grants. A guest reaches it only when such an agent admits guests.

Older code does not know the built-in assistant. Before rolling back past the
release that added it, set a default agent for every tenant; and choose
"Pass questions to the right agent automatically" only once every worker and
gateway runs the new version.

To define a front door of your own instead:

An agent whose config lists `specialists` is a **front door**. It answers what
it can and hands a question that belongs to one of those agents over with the
`hand_off` tool, which names only its own specialists. Each specialist needs a
`description`, which the front door reads to choose.

```yaml
default_agent: concierge          # DMs and mentions in unmapped channels land here
channels:                         # optional: Slack channel ID -> agent
  C0123456789: it-helper
agents:
  concierge:
    version: 1
    name: Concierge
    description: General questions about the company.
    system_prompt: |
      You answer general questions. Hand specialist questions to the right agent.
    max_steps: 4
    specialists: [it-helper]      # makes this agent a front door
  it-helper:
    version: 1
    name: IT helper
    description: Laptops, accounts, VPN, access and other IT requests.
    # ... prompt, grants and the rest as before
```

How the hand-off behaves is in [architecture.md §3](architecture.md#3-workflow-model); where a message lands is in §5.

- Config errors fail at load: an undefined specialist or channel agent, an
  agent listing itself, a specialist listed twice, a specialist without a `description`, or a specialist
  that is itself a front door.

## Several tenants

`AGENTOS_CONFIG` may name a **directory**. Every `*.yaml` directly inside it is
one tenant, in the same format as `config/agents.yaml`. Import them once
(`uv run python -m agentos.tenant_store import`); the gateway, the worker and
the console then serve all of them side by side from the database:

```
config/tenants/
  acme.yaml
  globex.yaml
```

```yaml
# config/tenants/globex.yaml (the agents block is as in agents.yaml)
tenant_id: globex
slack_team_id: T0GLOBEX
notion_workspace_id: "<globex's Notion workspace ID>"   # optional: webhook cross-check
secrets:                                                # names of variables, not values
  slack_bot_token_env: SLACK_BOT_TOKEN_GLOBEX
  notion_token_env: NOTION_TOKEN_GLOBEX
  notion_webhook_token_env: NOTION_WEBHOOK_VERIFICATION_TOKEN_GLOBEX
default_agent: it-helper
agents: { ... }
```

```bash
export SLACK_BOT_TOKEN_GLOBEX='<paste here>'
export NOTION_TOKEN_GLOBEX='<paste here>'
export AGENTOS_CONFIG=config/tenants
```

- Each tenant's Slack workspace and Notion webhook path (`/notion/webhook/<tenant_id>`)
  reach only that tenant, and each tenant's tokens are used only for its own
  work. The gateway drops a Slack event from a workspace it has no tenant for.
- Secrets still come only from the environment. The `secrets` block names the
  variables; a tenant without one uses `SLACK_BOT_TOKEN`, `NOTION_TOKEN` and
  `NOTION_WEBHOOK_VERIFICATION_TOKEN`, and only one tenant may. The worker
  refuses to start, naming the tenant and the variable, if one is unset.
- A `tenant_id` is 1 to 63 lowercase letters, digits and hyphens, starting with a letter or digit; anything else fails at load.
- Two tenants may not share a `tenant_id`, a `slack_team_id`, a
  `notion_workspace_id` or a secret variable; loading fails naming both.
- `SLACK_SIGNING_SECRET` stays one value, because there is one Slack app. The
  model and the embedder are the platform's own and are shared.
- `check_grants` checks every tenant. `index_knowledge` indexes every tenant,
  or one with `--tenant <tenant_id>`; schedules are kept per tenant.
- A single file keeps working exactly as before.

## Tenants in the database

After the one-time import, the `tenants` table is the source of truth for
tenant settings: the Slack workspace, whether the tenant is enabled, the
default agent, the channel routing, the admins, the Notion workspace and the
**names** of the secret variables. A secret value is never stored in this
table. A tenant's Slack bot token is read from its encrypted credential row
first (`tenant_credentials`, see [Slack OAuth install](#slack-oauth-install-pilot));
the environment variable its settings name is the fallback, so a local
single-tenant run keeps working unchanged. Agents are in their own table.

```bash
uv run python -m agentos.tenant_store import
```

- The import adds each YAML tenant that is not in the table yet and **skips**
  one that is, so running it again never overwrites a setting changed since.
  A tenant that would share a Slack workspace, a Notion workspace or a secret
  variable with a stored one is refused, with both tenants named.
- Editing the YAML file after the import changes nothing. Change a tenant in
  the database. There is no console page for it yet, so for now that is SQL
  run as the owner role, for example `UPDATE tenants SET enabled = false WHERE tenant_id = 'acme'`. A trigger moves
  `updated_at` on every update, which is how the processes notice the change.
- Every process starts even when the table is empty or every tenant is
  disabled: it logs once and serves none until a tenant is installed or
  imported. There is no silent fallback to the YAML file. An inconsistent
  table (two tenants sharing a workspace or a secret variable) still stops
  start-up.
- **No restart.** The gateway and the console re-read the table every 15
  seconds, the worker every 5. The gateway serves a new tenant at once, because
  an event from a Slack workspace it does not know is looked up in the
  database. The worker builds the new tenant's Slack client from its resolved
  token and its Notion client when it has a Notion token (a tenant whose Slack
  token is unavailable or whose payload key is unusable is skipped and logged
  once, and tried again on the next pass; a tenant with no Notion token is
  served Slack-only). The new tenant's published agents' grants are checked by
  the health refresh once it is served; a broken grant disables that agent, not
  the tenant or the worker (see [Run](#what-stops-start-up-and-what-only-disables-an-agent)).
  An activity for a tenant the worker does not know yet is
  retried, not failed: the shared retry policy (5 attempts, 1 s doubling to
  8 s, about 15 s) outlasts the 5 s refresh. A **disabled**
  tenant is dropped within that time: the gateway answers nothing for it, the
  worker no longer runs its activities, and the console refuses its sign-ins
  and sessions. Re-enabling it brings it back the same way.
- A tenant's nightly schedules are automatic (D-42): the worker ensures every
  served tenant's look at the systems it connected itself (02:00 UTC plus up to an
  hour, only with `AGENTOS_CUSTOM_CONNECTORS=1`), index schedules (03:00 UTC, one per wanted scope, D-56:
  published grants and recently changed drafts' chosen content), retention
  schedule (04:00 UTC), creator-access schedule (05:00 UTC), Slack directory
  schedule (06:00 UTC plus up to an hour) and findings schedule (07:00 UTC plus up to
  an hour) at start-up, and
  on its 5-second refresh for a tenant just admitted, a reinstall, or a changed
  wanted scope. An unchanged tenant causes no schedule call. A failure is logged
  with the tenant ID and retried on the next pass; it never stops the worker or
  serving the tenant. A disabled tenant's schedules are left as they are (its
  runs end cleanly); a reinstall re-ensures. The `--schedule` commands of
  `index_knowledge`, `retention` and `creator_access` remain as a manual repair.
  The worker decides at start-up whether it runs the indexing workflows (some
  published agent has a page grant), so restart it once when a deployment's
  first page grant is published.
- Row-level security hides every tenant's row from the others. The two reads
  that cross tenants (a Slack workspace to its tenant, and the list of tenants)
  go through two `SECURITY DEFINER` functions that return the tenant ID, the
  enabled flag and a change time only. The app role cannot delete a tenant.

## Slack OAuth install (pilot)

"Add to Slack" on the console creates a working tenant with no manual step:
the tenant row, its payload key, its bot token (encrypted with that key) and
its first admin, in one transaction, audited as `install`. The worker, the
gateway and the console pick the tenant up on their next directory refresh —
no restart, no variable to export, no key to create by hand.

**In the Slack app** (api.slack.com/apps, the same app the gateway uses):

1. OAuth & Permissions → Redirect URLs → add
   `<AGENTOS_CONSOLE_URL>/install/slack/callback` and save.
2. Manage Distribution → enable distribution (the app must be installable
   into other workspaces; the pilot allowlist below decides which).
3. The install requests exactly the bot scopes of `slack/app-manifest.yaml`;
   keep the manifest and the app's Bot Token Scopes in step.

**In the console's environment:**

```bash
export AGENTOS_INSTALL_ALLOWED_TEAMS=T0123ABCDEF,T0456GHIJKL   # the pilot workspaces
```

The allowlist is comma-separated Slack team IDs. **Unset or empty refuses
every install**, with a clear page. The install also needs the sign-in trio
(`SLACK_CLIENT_ID`, `SLACK_CLIENT_SECRET`, `AGENTOS_CONSOLE_URL`) and
`AGENTOS_KEY_SOURCE=db` (the app generates each tenant's key, wrapped by the
master key — see [Payload keys on a host without files](#payload-keys-on-a-host-without-files));
with another key source the console starts but does not offer the install.

**The flow.** A browser opens `<AGENTOS_CONSOLE_URL>/install/slack`, clicks
"Add to Slack", approves the scopes in Slack, and lands back on the console:
the installer becomes the tenant's first admin (the tenant row's `admins`
list, like a YAML tenant's). The tenant ID is stable, built from the Slack
team ID (`t-<team id lower-cased>`). A **reinstall** of a known workspace
replaces the bot token (audited as a reinstall), re-enables the tenant if an
uninstall disabled it, and creates nothing else: settings, admins, data and
key stay as they are, and every process rebuilds that tenant's Slack client
from the new token on its next read.

**A tenant with no agents yet.** An installed tenant has no agents and no
Notion. Its `default_agent` is NULL, which means the built-in assistant (below);
until an agent is published the gateway answers every DM and mention with one fixed reply — "<app name> is
installed but not set up yet. An admin can finish setup at
`<AGENTOS_CONSOLE_URL>`." — with no model call and no Notion call. The app
name is `display_information.name` from `slack/app-manifest.yaml` ("This app"
when the manifest has no name). The reply is sent at most once per event: the
event is stored delivered first, so a Slack retry posts nothing. Set
`AGENTOS_CONSOLE_URL` in the gateway's environment too, so the reply names
the console. A tenant with no Notion token is served Slack-only; connecting
Notion and publishing agents is the admin's next step in the console.

Errors render a page that names what went wrong (a Slack error code, the
allowlist refusal, a conflicting tenant) and never a token. A tenant ID that
already serves another workspace, and a workspace that already belongs to
another tenant ID, are both refused with 409: an install never takes over
another tenant's row. The bot token is
stored only as ciphertext in `tenant_credentials` (migration `032`), under
the tenant's payload key with the tenant ID as associated data; the audit row
holds IDs only.

## Open installs

Off unless `AGENTOS_OPEN_INSTALLS=1` in the console's environment; off, the allowlist above
alone decides. On, a new workspace that is not on the allowlist can install too, with no step
more for the person who installs. The console refuses to start with it on unless all three
limits are set (there is no default), and refuses any value but `1`, `0` or unset:

```bash
export AGENTOS_OPEN_INSTALLS=1
export AGENTOS_OPEN_INSTALL_CAP_USD=<dollars>      # what each new workspace may spend in a month
export AGENTOS_OPEN_INSTALLS_PER_DAY=<number>      # new workspaces a day (UTC), all together
export AGENTOS_OPEN_INSTALL_MAX_CHUNKS=<number>    # pieces of content each may have stored (see below)
```

On the host they are project shared variables of the same names, and a change needs a redeploy
of the console.

- **The most it can cost** in a month is about the number a day x the days so far x the
  spending limit, plus the overspend bound of a budget for each workspace. The most it can
  store is the number a day x the days so far x the pieces, at about 15 KB a piece. Anyone can
  make a Slack workspace for free, so choose the numbers by those two products.
- **The spending limit** is stored on the tenant (`tenants.platform_cap_usd`, migration `051`)
  when the workspace first installs. Agents, test runs and indexing stop at it, whatever
  budget the workspace's own admin sets or removes; the lower of the two stops first, and
  a call with no known price stops it too.
- **The content limit** is stored beside it (`tenants.platform_max_chunks`). It bounds indexing
  even where the embedding model costs nothing. Each stored page or file is one piece, and each
  chunk (passage) of its text one more, so one with no text counts too. A page or file that
  would take the workspace past it is left out whole, before it is embedded, and the version
  page, the agent page and Settings say so. What is stored keeps answering, and can still be
  deleted or replaced by something that takes no more pieces. Every nightly run tries again
  what was left out. A workspace with a spending limit and no content limit can store no more
  than it has.
- The app's database role can change neither limit. The worker and the gateway need no
  setting. Allowlisted and existing workspaces have no limits.
- **The day's number** counts new workspaces that got a spending limit, not allowlisted ones.
  Over it the page says to try again tomorrow and nothing is stored.
- **A reinstall** never counts towards the day, and keeps the limits and the month's spend. A
  workspace already stored with no spending limit and not on the allowlist is refused, as with
  open installs off: it is never let back without a limit.

What the limits do not stop: turns running at the same moment can pass the spending limit by a
little. One person with many free workspaces can use up a day's number; the blocked list and
the number are the answer. The embedding of a search is not checked on its own, because it
follows a model call that was.

**Change one workspace's limits**, as the database owner. A change is audited as `budget_set`
and works within a minute, with no restart. When you give a workspace its first spending limit,
set a content limit too, or it can store nothing more:

```bash
export AGENTOS_OWNER_DATABASE_URL=postgresql://<owner>:<password>@localhost:55432/agentos
uv run python -m agentos.tenant_ops --tenant t-t0123abcdef show
uv run python -m agentos.tenant_ops --tenant t-t0123abcdef cap 50
uv run python -m agentos.tenant_ops --tenant t-t0123abcdef chunks 40000
```

On the host, inside the worker service, which has the owner's URL:

```bash
railway ssh --service worker -- python -m agentos.tenant_ops --tenant t-t0123abcdef show
railway ssh --service worker -- python -m agentos.tenant_ops --tenant t-t0123abcdef cap 50
railway ssh --service worker -- python -m agentos.tenant_ops --tenant t-t0123abcdef chunks 40000
```

**Stop a workspace that is misusing the app.** Block it first, or its admin can undo the
second step by installing again. `python -m agentos.switches ... off --everything` is not
enough: the workspace's own admin can turn the switches back on.

1. Add its Slack team ID to the console's blocked list and restart the console. A blocked
   workspace can neither install nor reinstall, on the allowlist or not, open or not:

   ```bash
   export AGENTOS_INSTALL_BLOCKED_TEAMS=T0123ABCDEF,T0456GHIJKL
   ```

   On the host, change the project shared variable `AGENTOS_INSTALL_BLOCKED_TEAMS` (dashboard:
   Project Settings → Shared Variables) and redeploy the console. Until the redeploy is live,
   the old list decides.

2. Disable its tenant as the database owner. Every process stops serving it within about 15
   seconds, its pending work ends, and its data stays. This is audited as `tenant_settings`:

   ```bash
   uv run python -m agentos.tenant_ops --tenant t-t0123abcdef disable
   ```

   On the host:

   ```bash
   railway ssh --service worker -- python -m agentos.tenant_ops --tenant t-t0123abcdef disable
   ```

To let it back in, take it off the list, restart (on the host, redeploy) the console, and run the
same command with `enable`. If it removed the app from Slack meanwhile, it has to install again.

## Uninstall and reinstall

When a workspace removes the app, Slack sends `app_uninstalled` (and
`tokens_revoked` for its bot tokens). The gateway handles both for the
workspace's tenant, taken from the signed event's `team_id`: in one unit of
work it **disables the tenant**, **deletes its `slack_bot` credential** and
its Drive connection row (and, for a connection to the agent's own Google
user, its `google_user` credential, revoked at Google best effort) and the
stored Slack names (`slack_directory`) and conversations about setting agents up
(`setup_conversations`, `setup_messages`, `setup_spend`) and the connections of people's own AI
assistants (`assistant_connections`, with their tokens) and the systems it connected itself
(`custom_connectors`, `custom_tools`, their sign-ins, which are ended at their servers best effort), and
records one `uninstall` audit event (the event
type in `tool`, the team ID in `target`, never a token). The tenant's Google
service account is deleted at Google under the same tenant lock, best effort:
a refusal is logged with the tenant ID and never blocks the uninstall, and the
delete is tried even when no Drive row is stored (D-45, D-53). The
**Notion credential is kept**, with the rest of
the tenant's data, under normal retention. A retry of an event already
handled changes nothing, even after a reinstall (its audit key is checked
first), and an out-of-order event finds the tenant already disabled with no
credential and changes nothing more; an event for an unknown workspace is ignored with a log line.
`tokens_revoked` acts only when bot tokens were revoked — a user-token-only
revocation changes nothing.

**Pending work ends cleanly.** Within one directory refresh (about 15 s) and
one worker sync (5 s), the worker stops serving the tenant. A task awaiting
approval, executing or watching ends `cancelled` with no Slack post (the
token is gone) and no retry storm; its final state is still recorded for
`my_tasks`. A conversation turn in flight fails without a failure notice,
leaving history valid. A tenant *not yet loaded* (installed seconds ago) is
different: its activities stay retryable until a refresh picks it up.

**A reinstall resumes the tenant.** "Add to Slack" again into the same
workspace re-enables the row, stores the new bot token and audits a
reinstall; agents, settings, admins, the payload key and the kept data are
untouched, so the tenant works again with no manual step. Full deletion of a
tenant's data is a later admin action, not part of uninstall.

**Slack app setup (maintainer, once per deployment).** Add the bot events
`app_uninstalled` and `tokens_revoked` to the app's Event Subscriptions
(both are in `slack/app-manifest.yaml`), pointed at the same
`<URL>/slack/events`. Event subscriptions are app-level: saving them takes
effect without reinstalling the app into each workspace. The uninstall flow
needs migration `037` (the `uninstall` audit kind); a new install gets it
from `scripts/init_db.sql`.

## Google Drive (a service account per tenant, or the agent as a Workspace user)

Drive connects with one Google service account per tenant, created
automatically in the deployment's Google Cloud project when an admin clicks
**Connect Google Drive** on the settings page (D-45), or, for a customer who
needs the agent to be a real user in their Workspace, as that user (D-53,
below). Whatever that account
can see is the tenant's: isolation is by identity, there is no sharer-matching
rule. The customer's whole setup is that one click plus sharing folders and
files with the account's address — no Google Cloud console steps, no keys to
paste. A single **deployment** service account creates the tenant accounts
and mints short-lived access tokens for them through the IAM Credentials API;
no key is created or stored per tenant. The connection row
(`drive_connections`, migration `042`) holds the account email and the
connection's status and error code — not a credential. The settings page's
list of what the account can see is a live read that writes nothing; the
status changes on connect or disconnect.

**Maintainer setup (once per deployment).**

1. Create a Google Cloud project for the agents (or pick one). Note its
   project ID.
2. Enable the APIs: **IAM**, **IAM Credentials**, **Drive**, **Sheets**,
   **Docs**, **Slides** (Google Slides API) and **Forms** (Google Forms API). All of
   them work with the Drive access the agents already have, so nobody signs in
   again. While the Slides or the Forms API is off, everything else works, and an
   agent asked for a deck or a form's answers says that the deployment's Google
   setup is not working.
3. Create a **deployment service account** in the project. Grant it, on the
   project: **Service Account Admin** (`roles/iam.serviceAccountAdmin`, to
   create and delete the tenant accounts) and **Service Account Token
   Creator** (`roles/iam.serviceAccountTokenCreator`, to mint their tokens).
4. Create a JSON key for the deployment account and put the whole JSON in the
   shared variable `GOOGLE_SERVICE_ACCOUNT_KEY`; set `GOOGLE_PROJECT_ID` to
   the project ID. On Railway both are shared variables, so the console and
   the gateway read the same values. The key is a secret: it is never logged
   and never appears in a repr.

With either variable unset, Drive is simply not set up on that deployment:
the settings page says so and offers no button. A malformed key stops the
console or gateway at start-up with a plain message.

**The agent as a user in the customer's Workspace (D-53).** A customer who
needs the agent to be a real user (`it-helper@customer.com`: no shared drive,
external sharing blocked, a robot author name) connects Drive that way instead
of with the built-in account. Two settings, shared variables like the others,
turn the button on for every tenant at once:

- `GOOGLE_OAUTH_CLIENT_ID` and `GOOGLE_OAUTH_CLIENT_SECRET` — one OAuth client
  for all tenants. Set on the console and the worker; unset, the settings page
  offers only the built-in account. A worker without them cannot trade a
  stored sign-in: its Drive reads for an agent user fail with "Signing in as
  the agent's Google account is not set up on this deployment"
  (`not_configured`), not with a request to sign in again. The secret is never logged and never
  appears in a repr. Set only one of the two and the console stops at start-up
  with a plain message.

Google Cloud setup (once per deployment, in the same project):

1. Enable the **Google Drive API** (and the Sheets, Docs, Slides and Forms APIs) on the
   project, as above.
2. On the OAuth consent screen choose **Internal** (the hosting company's own
   Google organisation) and add the scopes `openid`, `email` and
   `https://www.googleapis.com/auth/drive`. Moving to **External** later is a
   change of settings, not of code, but the Drive scope is restricted: Google
   verifies the app and requires a security assessment before an External
   client may serve other organisations.
3. Create an OAuth client of type **Web application** and add the redirect URI
   `<AGENTOS_CONSOLE_URL>/auth/google/callback`. Put its ID and secret in the
   two shared variables.

The customer's side is two steps of their own: their Workspace admin creates
the Google user and allows our app (client ID above) in the Admin console's
API controls, then a console admin presses **Sign in as the agent's Google
account** on Settings and signs in once as that user, not as themselves. An
account with no Workspace (a personal Gmail) is refused: "Sign in with an
account in your organisation's Google Workspace. Without Workspace, keep the
agent's built-in Google address." The user's refresh token is stored encrypted
per tenant (the `google_user` credential, migration `043`); the connection
row's kind is `user` and its email column holds the user's address. A user
address belongs to one tenant (a second tenant's attempt is refused in plain
words and nothing is stored). Reconnecting as the same address replaces the
stored token and records a `drive_connect` event again. The old token is not
revoked: Google ends every sign-in of a user at once, the new one with it. A sign-in is
revoked only when no tenant holds the user's address any more
(`google_user_addresses`, migration `056`).
The connection gates every call made as that user: a disconnect or switch takes
effect on the next Drive call in every process. (The built-in service account is
stopped by Google too: the account is deleted once neither Drive nor Calendar
runs as it.) Files shared with the built-in address must be shared again with the user's address; grants are
file IDs and survive. If
Google stops accepting the sign-in (the user was removed or the token
revoked) the settings page says "The agent's Google account needs to sign in
again: an admin can do it on Settings." and offers the sign-in button again;
reads are not retried meanwhile. **Switch back to the built-in address**
deletes and revokes the stored sign-in and uses the service account kept at
Google; **Disconnect** removes the connection, the stored sign-in (revoked,
best effort) and that service account.

**Limits.** A project holds about **100 service accounts by default** — one
per connected tenant. Raise the quota on request to Google, or add projects,
before the product outgrows it; the account ID is deterministic from the
tenant, so a retried connect always finds the same account. The settings page
lists at most the **first 100 items** shared with the address (files and
shared drives together) and says so when more are shared. Service accounts
created after 2025-04-15 cannot own Drive files: create-from-template (D-49)
works only in Workspace shared drives. Disconnect deletes
the account at Google (unless Google Calendar runs as it) and the row (for the agent as a Workspace user: the row,
the stored sign-in revoked at Google, and the service account kept from
before, if any); files shared with the address keep their
sharing until their owners remove it. A reconnect right after a disconnect
can be refused with "Google is still removing this workspace's previous
Drive account; try Connect again in a few minutes" — Google's IAM API is
eventually consistent, so a delete takes a short while to finish. A second
click a few minutes later connects, and the re-created account is a new
identity: the old account's sharing and roles do not carry over.

**Access tokens and a reconnect.** To call Drive for a tenant, a process asks
Google for a short-lived access token for the tenant's service account. The
token lasts at most an hour, and each process (the worker, the console) keeps
its own in memory and reuses it until shortly before it expires. Disconnect
deletes the account at Google; Connect creates a new one with the **same
address**, because the account ID is derived from the tenant ID. To Google they
are two different accounts, which has two effects:

- **Share again.** Files and shared drives were shared with the deleted account.
  Remove its old entry (Google may show it as a deleted account) and add the
  address again.
- **No restart is needed.** The worker may still hold the deleted account's
  token, which Google refuses with a 401. It then drops that token, gets a new
  one and runs the call once more. Only a 401 is repeated, so a write that may
  have landed is never sent twice by this.

For the first five minutes after a new service account is connected, a refusal
does not mark Drive broken: Google can take a few minutes to accept a new
account everywhere.

**Drive knowledge (read, D-46).** Anything shared with this address is
available to every agent creator in this workspace; an admin approves each
agent before anyone can use content through it. A creator grants a folder, file, shared drive or
Sheet by picking it from what the account can see on the agent's version page —
one click adds it (a Sheet asks for its tab next), one click removes it; there
is no per-creator Google sign-in.
For a shared drive, a Workspace customer adds this address as a member of the
drive (Viewer is enough for reading) — that is the one share. What gets
indexed: Google Docs and Slides as plain text, and Sheets as CSV with each
tab's name kept as a heading; other file types are skipped and counted. A
granted folder is walked recursively; a shared drive is walked from its root.
Changes show up on the **next nightly run** (03:00 UTC, the same schedule as
Notion): the walk compares each file's Drive version and re-exports only what
changed, and removes files a complete walk no longer sees, trashed, or no
longer readable (a 404, or a 403 whose reason is lost sharing). A walk that
could not see everything — a folder whose listing kept failing, or the
discovery cap — prunes nothing that run. A quota refusal is retried with the
wait Google asked for; a disabled Drive or Sheets API counts the file failed
and keeps what is stored. One bad file never fails the run. There is no Drive
webhook in v1, so an edit is not reflected within seconds the way a Notion
page event is. A scope whose root is gone or unreadable — any failure, not
only a gone one — is kept for a few nightly runs before its index is deleted
(the same guard as Notion), and the owner is told once, with the root's label
and ID. The walk's outcome updates the connection's status on the settings
page: an error with a code when any node failed. Before a Drive passage is
cited it is re-checked live with the tenant's account, its parents walked up
to the granted root; a file that is gone, no longer shared, or moved out of
the granted folder is dropped, and the citation links to the file. The Drive
connector switch (Console → Switches) stops Drive indexing and the Drive part
of knowledge search while it is off.

**Drive writes (comment, D-47).** An agent granted Drive folders or files is
offered `comment_on_file`: it drafts a comment on a granted file (or a file
under a granted folder or shared drive), and nothing is posted until the
requester approves the card in Slack — a Drive comment always asks, whatever
the tenant's approval policy for Notion comments says. The card shows the
file's name with its link and the exact text; Edit changes the text and needs
a fresh approval. The comment posts as the workspace's Drive account, ending
with the agent's name and a reference; a retry looks the file's comments up
for that reference before posting again, so an approved comment posts once.
The file's grant is checked when the draft is made and again just before the
write: a grant removed since approval stops it, and the thread says why.
There is no follow-up watch on a Drive comment. **Commenting needs the share
to allow comments**: Viewer access is enough for reading, but the write needs
Commenter or above on the file (or its folder / shared drive); a view-only
share is refused and the task reports it could not comment. The Drive
connector switch and the writes switch (Console → Switches) stop the write
while off. The minted token now carries the full `drive` scope (reads
included); no re-consent is needed for the service accounts (the agent as a
Workspace user signs in with the `drive` scope from the start).

**Drive writes (append a row, D-48).** An agent granted a Sheet is offered
`append_row`: it drafts a row for one named tab of that Sheet, and nothing is
appended until the requester approves the card in Slack — an append always
asks, never low-risk. To grant a Sheet, the creator picks it from what the
account can see on the version page (**Choose from Google Drive**), opening
shared drives and folders one level at a time, so one share of a shared drive
is enough to pick a Sheet, a template, a destination folder or a Doc inside it;
a Sheet asks for its tab next — the platform reads the Sheet's tab titles and the
creator picks the one to append to. The definition editor can also add it
directly as `grants.drive.sheets` with the file's ID, a label and the tab name
(`{id, name, tab}`). The file must be shared with the workspace's Drive address
**as Editor** (Viewer is enough for reading, but appending writes cells). The
creator names no columns: when the version is submitted, the platform reads the
tab's header row once (row 1 only) and stores it as the grant's `columns`, so
the admin approves the columns the agent will write and the version page shows
them; a header with a duplicate column name is refused, and so is the submit when
the draft was edited while the header was read (the edit is kept). The card previews the row as a
two-column table (column, value) with the Sheet's name, link and tab; Edit shows
one input per column (empty for a cell the row left out), may clear a cell, and
needs a fresh approval. Cells land exactly as approved: text stays text — a
cell like `=1+1` is never turned into a formula — and a number the model gave
stays a number. One exception: in a column that holds dates (its last non-empty
cell is a number formatted as a date, not a time or date-time), a date written
as `YYYY-MM-DD` lands as a real date in that column's format, so sorting and
date filters work; any other date form stays text, and so does everything in a
column with no real date yet. A `YYYY-MM-DD` date stored as text below the real
ones does not change that. The model sees the granted sheets and their columns in the
tool's description, and a row may only use those columns; a name two granted
sheets share is refused, and the model must use the sheet's ID. Just before the
write the header is read again (the granted tab alone): if it changed since
publish, or the definition was republished with other columns between the draft
and the approval, the append is refused with "The sheet's columns changed since
this agent was published; ask the creator to republish" and nothing is written
— the creator republishes (which re-reads the header) and the requester asks
again. The row appends as the workspace's Drive account and carries invisible
developer metadata (key `agentos-write`, the write key's hash) that moves with
the row; the row and its metadata land in one atomic Sheets `batchUpdate`, and a
retry searches that metadata before appending again, so an approved row appends
once. There is no follow-up watch on an append. The Drive connector switch and
the writes switch stop it while off.

**Drive writes (create a Doc from a template, D-49).** An agent granted a
template is offered `create_doc_from_template`: it drafts a new Doc copied from
that template into the template's folder, and nothing is created until the
requester approves the card in Slack — a create always asks, never low-risk.
The creator writes `{{field name}}` blanks in a Google Doc (the template) and
names a shared-drive folder where the new Docs will land. Keep the blanks in
the Doc's body: the platform reads the exported body text, so blanks written
only in a header or footer are not read. To grant it, the creator picks the
template Doc and the destination folder from what the account can see on the
version page (**Choose a template**) — only Google Docs and Slides files are offered as
templates and only folders inside a shared drive as destinations (a
shared drive's top level is not one: open it and pick a folder, or browse into a
folder and choose **Put new Docs in this folder**); the
definition editor can also add it directly as `grants.drive.templates` with the
template's file ID, a label and the folder's ID (`{id, name, folder_id}`). Two
shares are needed: the template Doc shared with the workspace's Drive address
(Viewer is enough to read and copy it), and the address added as **Content
manager** of the shared drive that holds the destination folder (creating a Doc
writes into the folder). New Docs can only be created in a shared drive folder
— the pilot's service account cannot own files — so a destination folder
outside a shared drive refuses the publish with "New Docs can only be created
in a shared drive folder; pick a folder inside a shared drive." The creator
names no blanks and no drive: when the version is submitted, the platform
checks the template is an untrashed Google Doc or Slides file (anything else refuses with
"template '<name>' must be a Google Doc or a Google Slides deck"), reads its text once and stores its
`{{field name}}` names as the grant's `blanks` (duplicates collapse to one),
and reads the destination folder's shared drive as the grant's `drive_id`, so
the admin approves the blanks the agent will fill and the drive they land in,
and the version page shows them. A folder that moved out of its recorded shared
drive after the publish refuses the create before any card, and again at the
write: one now in My Drive refuses with the publish's plain words, one in
another shared drive refuses as a changed shape. The card previews the new
Doc's title, the destination folder (name and link) and every blank with its
value as a two-column table; Edit shows the title and one input per blank (an
empty value clears that blank; the title cannot be empty) and needs a fresh
approval. The model sees the granted templates and their blanks in the tool's
description, and must give a value for every blank — a missing or unknown blank
is refused for it to correct; a name two granted templates share is refused,
and the model must use the template's ID. A value or title containing a
template blank like `{{name}}` (spaced or not) or the fill sentinel's prefix
`⟦agentos-fill:` is refused at the draft and at the edit — "A value can't
contain a template blank like {{name}}; write it another way." — so the values
that land are inserted literally (a value is never read as markup) and every
form of a blank is filled, spaced (`{{ name }}`) or not. A template with no
blanks creates one finished Doc with no fill step. The template itself is not
knowledge: its boilerplate is not indexed or cited; nor is it a comment target
— a template grant is copy-only. If the definition was republished with other
blanks or another folder between the draft and the approval, the create is
refused with "The template's blanks or folder changed since this agent was
published; ask the creator to republish". Nothing is written when no copy
exists yet; when an earlier attempt's copy may exist, the thread says "I
couldn't create '<title>': <reason>", or "I couldn't confirm whether the Doc
was created; please check <folder link>" when the write could not be confirmed.
The new Doc is created as the workspace's Drive account and carries an
invisible appProperty (key `agentos_write`, the write key's hash) set in the same
`files.copy` request that makes it; the blanks are then filled with one two-pass
Docs `batchUpdate` (every raw form to a sentinel, each sentinel to its value),
and a retry searches that appProperty before copying again — a
copy an earlier attempt left unfilled is found and filled, so an approved create
makes one Doc. There is no follow-up watch on a create. The Drive connector
switch and the writes switch stop it while off.

**Drive writes (replace a section, D-50).** An agent granted a section is offered
`replace_section`: it drafts a replacement for one headed section of a granted
Google Doc, and nothing is written until the requester approves the card in Slack
— a replace always asks, never low-risk. The section is a **heading** the creator
names: everything under that heading up to the next heading of the same or higher
level (a deeper heading is part of the section); the heading itself is kept. The line
can also be a normal line whose whole text is bold or underlined (capitals alone mark
nothing); its section then ends at the next line in that style or one with more styles
(bold and underlined after a bold line), or at any heading. To
grant it, the creator shares the Doc with the workspace's Drive address **as
Editor** (Viewer is enough for reading, but replacing writes the body), picks the
Doc and chooses its heading from a one-read list of the Doc's headings (or types
it) — the definition editor can also add it directly as `grants.drive.sections`
with the Doc's file ID, a label, the same Doc ID as `doc_id` (it must equal the ID)
and the heading (`{id, name, doc_id, heading}`). A Doc already granted as a read
file shows a plain message: a Doc is granted once across kinds. The Doc is granted
as for reads: it is indexed and citable like any file. The section may hold text,
horizontal lines and tables; an inline image or any other element under the heading
refuses it, and so does a line whose text is exactly `---` or starts with `|` (it would
read like a divider or table row to the model). When the version is submitted, the platform reads the
Doc's metadata and body and checks the heading exists exactly once and the section
holds only text, lines and tables: a missing heading refuses with "I can't find the
heading '<name>' in <doc>; ask the creator to update the agent", a duplicated one with
"The heading '<name>' appears more than once in <doc>; ask the creator to update the
agent", an image with "I can only replace a section made of text, lines and tables;
'<doc>' has an image under '<heading>' that I can't edit. Ask the Doc's owner to move that out
of the section." (a chip, page break, equation or footnote is named the same way), and a divider-
or table-like line with "'<doc>' has a line that reads like a divider or table row under
'<heading>'". The version page shows
the heading. The card previews the Doc (name and link), the section's heading, the
whole current text (before, spread over section blocks, never cut) and the
replacement (after); Edit changes the new text and needs a fresh approval, keeping
the same read revision. The new text is inserted literally as plain text (bounded
to 2000 characters); a character Google Docs strips (a control character other than
newline and tab, or a private-use code point) is refused at draft and edit. The
section's current text is bounded too: over 5,000 characters refuses the draft in
plain words. The model sees the granted sections and their headings in the tool's
description, and is offered a second tool, `read_section`, exactly when it is offered
the replace: it returns the section's current text with each horizontal line as a line
holding `---` and each table as pipe rows (`| a | b |`), and the replacement must keep
the same lines and the same tables at the same rows and columns (only cell text
changes). A replacement that does not is sent back to the model in plain words before
any card, so it can read the section and draft again; a name two granted sections share is refused, and the model must use
the section's ID. The write is one Docs `batchUpdate` locked to the revision read at
the draft (`writeControl.requiredRevisionId`): it inserts the new text first at the
section's first content paragraph (so the new paragraphs keep its NORMAL style),
then deletes the shifted old range; every inserted range has bold and underline
switched off, an empty section also normalises it to NORMAL_TEXT, and a part ending
at the body end or right before a table keeps its final newline. If the Doc moved since the read — a collaborator
edited it, or a retry follows a lost response — the revision no longer holds and
nothing is written; the platform reads the section and compares it with the
approved text: equal means the earlier attempt landed (done), different refuses
with "The document changed since you approved, so nothing was written. Ask me
again and I'll draft it from the current text." If the
definition was republished with another heading between the draft and the
approval, or the heading was renamed, removed or duplicated, the replace is
refused with nothing written. The replacement lands as the workspace's Drive
account. There is no follow-up watch on a replace. The Drive connector switch and
the writes switch stop it while off.

**Drive writes (suggest edits anywhere in a Doc, D-62).** An agent whose creator chose
"Suggest edits in a Google Doc" is offered `suggest_doc_edit` for every Google Doc it can
read: a granted file, a Doc under a granted folder or shared drive, and the Doc of a granted
section; never a template. It is a new action, so no published agent has it until its
creator ticks it and an approver publishes the version, which shows as widening access. The
older `suggest_edit` below keeps its one-section meaning and is listed only for a version
that already has it. The requester always approves; there is no setting to turn that off.
Share the Doc **as Commenter**; a Doc the account can only view is answered with the role to
ask for, before any card.

The model names the Doc (link, ID or exact title) and gives 1 to 10 edits, each the exact
text to find and the text to have in its place: at most 2,000 characters each and 5,000
together. It is offered `read_doc` with it, which returns the live text around some words, at
most 8,000 characters at a time. Only the words that change are suggested, in paragraphs,
lists and table cells, with the formatting around them; headers, footers and footnotes are
out of reach. An edit is refused in plain words, before any card, when its text is not in the
Doc or is there more than once, holds an image, chip, equation or footnote mark, runs over
the edge of a table cell, meets another edit or a pending suggestion, or changes nothing. A
suggestion pending elsewhere in the Doc does not matter. A Doc with several tabs is refused.

The card links the Doc and shows each change before and after with a few words around it;
Edit offers each new text. The write is one `batchUpdate` with `writeMode: SUGGEST`, locked to
the revision the card was drawn from, and the agent's access is checked again just before it.
If anything in the Doc changed after the card, nothing is written and the thread says so.
After a lost response the platform looks for these very edits, pending or already accepted,
and never suggests them twice.

**Drive writes (create a Slides deck from a template).** A Google Slides file can be a
template too. It is picked, granted and filled in the same way as a Doc, but it is an
action of its own, `create_slides_from_template`, with its own tick: an agent that may
create Docs does not get it. Which of the two a template is for is read from the file when
the version is submitted, and stored in the grant as `file_type: slides`. A grant without
it is a Doc. Blanks are read from the slides, their speaker notes, the layouts and the
masters, and filled in all of them. After a lost response the copy is found and what is
still blank is filled; the deck counts as created when no blank is left in it. A template
that no longer has a blank the draft has refuses the create before anything is copied.

**Drive writes (change text on a slide).** An agent whose creator chose "Change text on a
slide" is offered `replace_slide_text`, and `read_slides` with it, for every deck it can
read; never a template. The deck has to be shared **as Editor**. The model gives the
slide's number, the words to change and the new words. The words must be on that slide
once, inside one text box or table cell and one paragraph; anything else is refused before
a card, as are characters that Google drops or that do not show. The card links the deck
and shows the slide's number and the text before and after; Edit offers the new text only.
The requester always approves. The write is locked to the version of the deck that was read
just before it, and to that slide. When somebody else edits the deck in between, the text is
looked up again, a few times. If the text on the slide changed after the card, nothing is
written and the thread says so. After a lost response the thread says that the change could
not be confirmed, unless the slide shows it.

**Google Forms.** `read_form_responses` reads the answers of the forms a version was given
(`grants.forms`, each `{id, name}`). A creator pastes the form's link on the agent's page;
the form has to be shared with the agents' address as Editor. A form is never reached through
a Drive folder that holds it.

- **What an admin sees.** The form's title as Google gives it, and "Can read every answer to
  this form. Answers can hold personal data." It counts as wider access. A version whose form
  can't be read is not submitted.
- **What is read.** Answers are read when somebody asks and are never indexed. Nothing is stored,
  except the answer in the conversation's own history. The newest come first, 50 at most, with how
  many more there are. Email addresses the form collected are shown. An uploaded file is only
  named.
- **More than 5,000 answers.** Google gives them in no order, so the agent stops at 5,000 and says
  that the list is incomplete. Only the answers from a given date on can then be listed
  completely.
- **The nightly check** also reads each form an agent was given. An agent whose form is no longer
  shared is unavailable until it is shared again or removed.
- The Drive connector switch stops these reads while it is off.

**Releasing decks and forms.** The release before them can't load a version that has a deck
template (`file_type`) or a form (`grants.forms`). So give no agent a deck template or a form until
every process runs the new release. Before going back, publish those agents without them. The two
new actions and the form read are unknown to the old release as well: take out their ticks too.
A Doc template's grant is stored as before.

**Drive writes (suggest an edit, D-54).** An agent whose creator chose the action
"Suggest an edit to a section of a Doc" and that holds a granted section is offered
`suggest_edit`: the same section grant, the same draft, the same approval card and Edit
as the replace above (unless an admin turned approval off for suggestions: see
[Approval policy](#approval-policy-low-risk-actions)), but the write is a tracked suggestion, not a change to the text.
Share the Doc with the workspace's Drive address **as Commenter** for suggestions only
(Editor is needed only for `replace_section`); Google itself then stops the agent
changing text directly. The Doc's owner accepts or rejects the suggestion in the Doc
with one click, and the requester is told so in the thread with the Doc's link. The
suggested text is visible in the Doc to everyone with access, and Google's notification
email carries it; the requester's card does not. The model is offered `read_section`
when either action is chosen. If Google answers without saving a suggestion the task
says "Google did not save the suggestion." A suggestion on a section that already reads
as approved refuses with "The section already reads that, so there is nothing to
suggest". A section that already holds a pending suggestion (an insertion or a deletion; a
style-only suggestion is not seen) is refused, for a suggestion and for a replace, with
"'<heading>' in '<doc>' already has a suggestion waiting for its owner. Ask them to accept
or reject it first." A retry that finds the owner already accepted the suggestion is done,
and the thread says the section already reads as approved.

## Google Calendar

An admin presses **Connect Google Calendar** on Settings. It uses the same built-in Google
address as Drive, so it needs no setting of its own. People share a calendar with that address
and choose "See all event details". A creator then pastes the calendar's address or link on the
agent's page. The connection is a row in `calendar_connections` (migration `056`), never a
credential.

**Maintainer setup (once per deployment).** Enable the **Google Calendar API** on the same Google
Cloud project as Drive. Without it, connecting works, and Settings then says that Google refused the
account's access.

- **What agents may read.** `find_free_times` says when the calendars it was given are
  free; `list_events` lists the events of one. Both look at 31 days at most and list at most 50.
  Nothing is stored, except the answer in the conversation's own history.
- **Private events.** An event marked private, and every event of a calendar shared for free and
  busy times only, is called "a private event", without a link.
- **An error is never "free".** When Google can't read one of the calendars, the agent says so.
- **The nightly check** also reads each calendar an agent was given. An agent whose calendar is
  no longer shared is unavailable until it is shared again or removed. A lost
  connection shows on Settings instead.
- **Disconnect** deletes the address at Google only when Drive does not run as it, and the other way
  round. The agent's own Google user is signed out only when Drive does not run as the same user. After it was deleted, calendars have to be shared again.
- **Scopes.** Tokens for Calendar carry `calendar.events` and `calendar.freebusy`, and tokens for
  Drive only `drive`.
- The connector switch (Console, Switches) stops all calendar reads and changes while it is off.

**Changes.** `create_event`, `move_event` and `invite_to_event` always wait for the requester's
approval. The calendar must be shared with "Make changes to events".

- **Never twice.** A new event carries an ID made from its task, so Google refuses a second one. A
  moved event carries a private mark of its task (`agentosTask`), and is moved only while it is the
  version the card showed. An event changed, deleted or started since is left alone, and the thread
  says so.
- **Not confirmed.** When the answer is lost and Google can't be asked, the thread says that the
  change could not be confirmed. Look at the calendar before asking again.
- **Guests.** Google lets a service account email nobody. An admin therefore signs in as the agent's
  own Google user on Settings, under Google Calendar. Until then the agent does not offer to
  invite people or to move an event that has guests, and its page says why.
- **The sign-in** is one of its own, beside Drive's, and asks only for calendars. It uses the OAuth
  client that Drive's uses (see "The agent as a user in the customer's Workspace"). **Maintainer, once:** add the scopes
  `https://www.googleapis.com/auth/calendar.events` and
  `https://www.googleapis.com/auth/calendar.freebusy` to its consent screen.

**Releasing migration `056`.** The release before it does not know calendar grants: a version that has
one does not load there. So don't give an agent a calendar until every process runs the new release,
and take the calendars out before going back. The old release also writes no row in
`google_user_addresses`, so nobody should sign in as the agent's own Google user while both run.

## Encrypted workflow data

Every payload the platform writes to Temporal (workflow inputs and results,
signals, queries, activity inputs and results) is encrypted with the key of the
tenant it belongs to (AES-256-GCM). The tenant comes from the workflow ID, which
always starts with the tenant ID; a payload with no tenant is never sent. Each
payload also carries its key ID (`<tenant>/v<N>`) and is bound to its workflow ID,
so a payload from another tenant, or moved to another workflow, is refused.

**Create a key for each tenant before starting the worker or the gateway:**

```bash
uv run python -m agentos.tenant_keys create <tenant_id>
```

This writes `<tenant_id>.key` (256 random bits, base64) with mode `0600` in a
`0700` directory and prints the path. It never overwrites an existing key. The
directory is `AGENTOS_KEY_DIR` (default `~/.agentos/keys`). A key file that is
missing, or readable by anyone but its owner, is refused. Keep the keys outside
the repo and back them up: **if a key is lost, that tenant's in-flight workflow
data cannot be read again.**

The worker and the gateway check every configured tenant's key before they
connect, and refuse to start with a one-line summary naming each missing or
unsafe key file or key variable and the command that creates it. Errors and failure messages in
the history are encrypted too.

**Rotate a tenant's key** with:

```bash
uv run python -m agentos.tenant_keys rotate <tenant_id>
```

This adds `<tenant_id>.v2.key` (then `.v3.key`, and so on) beside the first
one. New payloads use the newest version from the next one written; every older
version stays in the directory so histories written under it still read. Copy
the new file to every host that runs the worker, the gateway or
`index_knowledge` before rotating on any of them, and never delete an old
version while a history written under it is kept.

Payloads written before keys were versioned (key ID without `/v<N>`) still read,
as version 1 of their own tenant. A payload with no encrypted tag is refused. To
read a history written before encryption existed, start that process with
`AGENTOS_ALLOW_PLAINTEXT_PAYLOADS=1`, then unset it.

The Temporal web UI shows these payloads as encrypted until a codec server is
added (a later change). Every process that connects to Temporal (worker,
gateway, `index_knowledge`) goes through `agentos.temporal_client.build_temporal_client`,
so each needs the keys it will use. On a host without a key directory, the keys
come from variables instead: see
[Payload keys on a host without files](#payload-keys-on-a-host-without-files).

| Variable | Default | Meaning |
|---|---|---|
| `AGENTOS_KEY_DIR` | `~/.agentos/keys` | Directory of per-tenant key files, `<tenant_id>.key` and `<tenant_id>.v<N>.key` |
| `AGENTOS_KEY_SOURCE` | `files` | Where payload keys come from: `files` (`AGENTOS_KEY_DIR`) or `env` (`AGENTOS_PAYLOAD_KEY_<TENANT>_V<n>` variables) |
| `AGENTOS_ALLOW_PLAINTEXT_PAYLOADS` | off | Accept payloads that were never encrypted (old histories only) |

## Payload keys on a host without files

A hosted deployment (for example Railway) keeps payload keys in the service's
variables instead of a key directory. Set `AGENTOS_KEY_SOURCE=env` on every
service that reads or writes Temporal payloads (worker, gateway, and any
`index_knowledge` or `retention` run); the default `files` keeps local runs unchanged. Each
key version is one variable. The `db` source below instead keeps one master key
variable and stores each tenant's key in the database, so a new tenant needs no
variable at all.

```
AGENTOS_PAYLOAD_KEY_<TENANT>_V<n>=<base64 of 32 bytes>
```

`<TENANT>` is the tenant ID upper-cased with `-` turned to `_` (`acme` →
`ACME`, `my-tenant` → `MY_TENANT`). A malformed or wrong-length value is
refused at start-up with an error naming the variable and the tenant, never
the value; two variables claiming one tenant's key version are refused too.
Every variable starting `AGENTOS_PAYLOAD_KEY_` must follow that name: one that
does not (for example an old key renamed to `..._V1_OLD` to "disable" it) stops
every service from starting, for all tenants.

**Create a key** for a new tenant:

```bash
uv run python -m agentos.tenant_keys value <tenant_id>
```

It prints one new value as `AGENTOS_PAYLOAD_KEY_<TENANT>_V1=<base64>` and a
warning. Paste it into the host's variables (on Railway: the service's
Variables tab) and redeploy. The value is shown once and the command stores it
nowhere; if you lose it, that tenant's in-flight workflow data cannot be read
again. The command never reads or prints an existing key, and writes no file.

**Rotate a tenant's key**:

```bash
uv run python -m agentos.tenant_keys value <tenant_id> --next
```

It names the version after the tenant's newest, read from the key source the
command's own environment selects. Add the printed `_V2` variable beside
`_V1`, redeploy every service, and **keep `_V1`**: new payloads use the newest
version, and every older version must stay while a history written under it is
kept. Never delete an old version.

**Move an existing tenant from a key file to a variable**: copy the key file's
content yourself into `AGENTOS_PAYLOAD_KEY_<TENANT>_V1` (the command never
reads a key file), set `AGENTOS_KEY_SOURCE=env`, and redeploy. The file already
holds the base64 of the 32 bytes; paste it as-is. Keep the file as a backup
until the hosted deployment has decoded existing histories.

**Keys in the database (`db`)**: set `AGENTOS_KEY_SOURCE=db` on every service
that reads or writes Temporal payloads, and set one master key variable, once:

```
AGENTOS_MASTER_KEY_V1=<base64 of 32 bytes>
```

Print a new master value with `uv run python -m agentos.tenant_keys master-value`
and paste it into the host's variables; the value is shown once and the command
stores it nowhere. Each tenant's payload key is then generated by the app and
stored in the database (`tenant_payload_keys`), wrapped with the master key
(AES-256-GCM, bound to the tenant and key version), so a new tenant needs no
variable and no redeploy. A running process re-reads the stored keys every few
seconds, and a key it has not loaded yet is re-read on first use, so a tenant
installed seconds ago is served without a restart. A malformed or wrong-length
master value, or no master variable at all, is refused at start-up with an error
naming the variable, never the value.

Create or rotate a tenant's key by hand with:

```bash
uv run python -m agentos.tenant_keys create <tenant_id>
uv run python -m agentos.tenant_keys rotate <tenant_id>
```

In `db` mode both write to the database, print the key version, and are audited
as the operator (`payload_key`); neither prints key material. `create` is
idempotent: an existing key is left untouched. `value` is refused in this mode.

**Rotate the master key**: print the next value with `master-value --next`, add
`AGENTOS_MASTER_KEY_V2` beside `_V1`, and redeploy every service. New tenant keys
are wrapped with the highest master version; keys wrapped under older versions
still open. **Keep every older master version** while a tenant key wrapped under
it is kept: deleting one makes those tenant keys unreadable. The master key
never enters the database; a wrapped key copied to another tenant's row is
refused.

## Model provider

The worker talks to Claude by default. For testing, it can use Qwen instead,
through Qwen's OpenAI-compatible Chat Completions endpoint. The provider is
chosen once, when the worker starts. Chat history is stored in the same format
whichever provider is in use.

| Variable | Default | Meaning |
|---|---|---|
| `AGENTOS_LLM_PROVIDER` | `anthropic` | `anthropic` or `qwen` |
| `QWEN_API_KEY` | none | Qwen API key (secret; export it, never save it). Needed only for `qwen` |
| `QWEN_BASE_URL` | none | Qwen's OpenAI-compatible base URL. Needed only for `qwen` |
| `AGENTOS_QWEN_THINKING` | `false` | `true`, `1`, `yes` or `on` turns Qwen thinking on |

`AGENTOS_MODEL` defaults to `claude-sonnet-5-5` for `anthropic` and
`qwen3.7-plus` for `qwen`. With `qwen`, `ANTHROPIC_API_KEY` is not needed.

Qwen thinking is off unless `AGENTOS_QWEN_THINKING=true`: thinking output
counts toward the per-reply token limit (3072 tokens for both providers) and
makes replies slower.

```bash
export AGENTOS_LLM_PROVIDER=qwen
export QWEN_BASE_URL='<your Qwen OpenAI-compatible base URL>'
export QWEN_API_KEY='<paste here>'
```

## Usage and cost

Every model call and every embedded page is recorded as a usage row (what a row holds, and how it is priced, is in [architecture.md §10](architecture.md#10-data-and-storage)).

Prices live in `config/prices.yaml` (override the path with `AGENTOS_PRICES`):
US dollars per million input, output, cache-read and cache-write tokens for a
model, with an `effective_from` date; a model can have several entries. The file
ships with entries for `qwen3.7-plus` and `bge-m3` and a commented example; prices
come from your provider's pricing page, so add one entry per model you use and per price change. A model with no entry is recorded with its tokens and no cost, and
the page shows "no price" (a budgeted scope is then stopped, see [Monthly budgets](#monthly-budgets)). The worker reads the file when it starts, so restart it
after an edit, and refuses to start if the file is malformed or has no price for the
configured chat model (or the embedding model, when one is in use). An entry may list
`aliases:` (other exact names) and a dated name such as `qwen3.7-plus-2026-11-01` matches
the entry `qwen3.7-plus`.

To price a month whose rows were recorded without a price (a model added late, a dated
name, a price file fixed after the fact), fix the file, then run as the database owner:

    export AGENTOS_OWNER_DATABASE_URL=postgresql://<owner>:<password>@localhost:55432/agentos
    uv run python -m agentos.usage reprice --tenant <id> --month 2026-11        # dry run
    uv run python -m agentos.usage reprice --tenant <id> --month 2026-11 --yes  # write

It appends one `usage_adjustments` row per row it can now price (the stored rows never
change), audits the run as `usage_repriced`, and needs migration `019`. `--url-var NAME`
names another variable for the URL. A row whose provider never reported its token counts
can only be priced when the price of that kind is 0.

An agent may carry an optional `team: IT` label in its definition (up to 64
characters). The usage page sums cost per team across its agents; agents without
one show as "No team". The team of a call is the team of the agent version that
made it.

The usage rows need migration `011` (a new install gets the table from
`scripts/init_db.sql`):

```bash
uv run python scripts/migrate.py
```

The [web console](#web-console) has a **Usage** page: pick a UTC month and see the
total, then tables by agent, by team and by model, and embedding usage as its own
line (admins only). An admin sees every agent; a creator sees the agents they
created. **Download CSV** exports the same aggregates. The JSON API serves them as
`GET /tenants/<t>/usage?month=YYYY-MM`. There is no per-person view: nothing is
grouped, filtered or exported by who asked.

### Monthly budgets

An admin sets a monthly budget in US dollars for the whole organisation and for each agent,
for the UTC calendar month, on the console's **Usage** page or through the API
(`PUT`, `DELETE /tenants/{t}/budget` and `.../agents/{a}/budget`, see the API table). No
budget means no limit. What a budget stops, the warning levels, the overspend bound and the
stop for spend that cannot be measured are in [architecture.md §8](architecture.md#8-safety).

- A workspace may also have a limit from the platform that its admin cannot change (see
  [Open installs](#open-installs)); a budget above it has no effect, and the page says so.
- Each change is an audit event (`budget_set`). Creators see the budgets of the agents they
  created, read-only.
- A stopped scope with unpriced rows needs the price added to `config/prices.yaml`, the worker
  restarted, and the month repriced (see Usage and cost above). Raising the budget does not
  lift it.
- Indexing resumes by itself within a minute of an admin raising or removing the tenant
  budget, or when the UTC month changes; the next nightly run, or a page event, catches up.

Budgets need migration `012` (a new install gets the table from `scripts/init_db.sql`).
Run it before the worker or the console runs the new code, or the budget reads fail and the
audit insert for `budget_set` is refused:

```bash
uv run python scripts/migrate.py
```

Budget checks read a monthly rollup, `usage_month_totals` (migration `026`), which each
recorded call and each reprice updates in the same transaction. The migration fills it from
the usage rows already stored, so run it before the worker starts on the new code.

## Kill switches

An admin can turn things off at once, from the console's **Switches** page, through the API,
or from the host with a command. Each takes effect on the next step, with no restart: every
check reads the `kill_switches` table again, with no cache, in an activity or in the
gateway. Nothing turned off is held for later, and work already finished is not undone.

What each switch stops is in [architecture.md §8](architecture.md#8-safety).

Only admins turn switches off and on, never a creator, not even on their own agent. Turning
off every agent or all writes asks for a tick in the console form. Each change is an audit
event, `switch_off` or `switch_on`.

| Request | Does |
|---|---|
| `GET /tenants/{t}/switches` | every switch and its state (a creator sees their own agents) |
| `PUT`, `DELETE /tenants/{t}/switches/agents/{a}` | turn an agent off, on |
| `PUT`, `DELETE /tenants/{t}/switches/all-agents` | turn every agent off, on |
| `PUT`, `DELETE /tenants/{t}/switches/connectors/{c}` | turn a connector off, on (`{c}` is `notion`, `drive`, `calendar`, `custom:<id>`, or `custom:*` for every system the tenant connected itself) |
| `PUT`, `DELETE /tenants/{t}/switches/writes` | turn all writes off, on |

The same switches work with the console down:

```bash
uv run python -m agentos.switches --tenant acme list
uv run python -m agentos.switches --tenant acme off --agent it-helper
uv run python -m agentos.switches --tenant acme off --everything   # all agents, writes, every connector
uv run python -m agentos.switches --tenant acme off --connector custom:ab12cd34ef
uv run python -m agentos.switches --tenant acme on --writes
```

`--connector` takes `notion`, `drive`, `calendar`, or a system the tenant connected itself:
`custom:<id>` for one, where the ID is ten lowercase letters and digits, or `custom:*` for all
of them, also those connected later. The command checks only that shape, so it works when
nothing can be read about the system. `off --everything` turns `custom:*` off, and
`on --everything` also lifts a switch on a single one.

The command reads no Slack identity. It is audited as `operator:<login of the OS account
running it>`, which the runtime reads, so it cannot be typed or chosen by the model.

Switches need migration `014` (a new install gets the table from `scripts/init_db.sql`). Run
it before the worker, the gateway and the console run the new code, or the switch reads
fail and the audit insert for `switch_off` is refused. It keeps every earlier audit kind,
so run it after `013`:

```bash
uv run python scripts/migrate.py
```

## Database and migrations

Two passwords come from your shell, never from a file in the repository. Export both
before `docker compose up` (Compose refuses to start without them) and before the
migration script:

```bash
export AGENTOS_OWNER_DB_PASSWORD='<owner password>'   # the role "agentos" that owns the tables
export AGENTOS_APP_DB_PASSWORD='<app password>'       # the role "agentos_app" the app connects as
export AGENTOS_DATABASE_URL="postgresql://agentos_app:${AGENTOS_APP_DB_PASSWORD}@localhost:55432/agentos"
```

`AGENTOS_DATABASE_URL` has no default. The worker, the gateway, the console and the
command-line tools exit with a message naming it when it is unset. It must name
`agentos_app`: the table owner and any superuser bypass row-level security, so the app
never connects as `agentos`.

A new install needs nothing more. On the first start of an empty data directory,
Compose creates `agentos_app` with `AGENTOS_APP_DB_PASSWORD` and builds the whole
schema from `scripts/init_db.sql`, which also records every migration as applied.

An existing database is brought up to date with one command, run as the owner role:

```bash
export AGENTOS_OWNER_DATABASE_URL="postgresql://agentos:${AGENTOS_OWNER_DB_PASSWORD}@localhost:55432/agentos"
uv run python scripts/migrate.py
```

It applies the migrations in `scripts/migrations/` that `schema_migrations` does not list,
in order, each in its own transaction. An empty database (no tables at all) is instead
built from `scripts/init_db.sql` in one transaction, with every migration recorded as
applied. It creates `agentos_app` with
`AGENTOS_APP_DB_PASSWORD` when the role is missing and leaves an existing role's password
alone; `--set-app-password` resets it to `AGENTOS_APP_DB_PASSWORD`.

Exactly-once writes need `scripts/migrations/018_external_writes.sql` (the `external_writes` table);
the script applies it with the rest.

The worker, the gateway and the console check `schema_migrations` at start-up and
exit, naming the missing migrations, when the database is behind the code. The worker
exits at once; the gateway and the console first wait up to 210 seconds for the
migrations to arrive. Run the script before restarting them after you pull a change that
adds a migration.

A database built before `scripts/migrate.py` existed has the migrations but no record of
them. Record the ones it has, then run the script for the rest. The earlier migrations
were written for an empty table and must not be run again over data (`007` narrows a
constraint that later migrations widened), so this skips them:

```bash
uv run python scripts/migrate.py --baseline 015    # the last migration the database already has
uv run python scripts/migrate.py
```

A migration that adds an audit event kind inserts one row into `audit_kinds` and adds the
kind to `AUDIT_KINDS` in `src/agentos/models.py`; add its number to `EXPECTED_VERSIONS` in
`src/agentos/schema_version.py` too. After the first import, the tenants and agents
come from the database; import them once with
`uv run python -m agentos.tenant_store import` and `uv run python -m agentos.agent_store import`
(see [Tenants in the database](#tenants-in-the-database) and
[Agents in the database](#agents-in-the-database)).
Migration `017` stores the hash of each submitted definition; a pending version shown
before it ran must be reopened before it is published.

The new image's system library (glibc) is older than the one the previous image
used, so Postgres may warn about a collation version mismatch, and text indexes
built under the old library must be rebuilt. After recreating the container,
rebuild the indexes and refresh the collation version for the `agentos`,
`postgres` and `template1` databases:

```bash
for db in agentos postgres template1; do
  docker compose exec -T postgres psql -U agentos -d "$db" \
    -c "REINDEX DATABASE $db" \
    -c "ALTER DATABASE $db REFRESH COLLATION VERSION"
done
```

`REINDEX DATABASE` and `ALTER DATABASE ... REFRESH COLLATION VERSION` act on the
database you are connected to, so run them once per database.

## Connections and concurrency

The worker runs up to `AGENTOS_MAX_CONCURRENT_ACTIVITIES` activities at once (default 32), and a
model call makes about six queries, so each process keeps a pool of database connections between
`AGENTOS_DB_POOL_MIN` (default 2) and `AGENTOS_DB_POOL_MAX` (default 32). The worker refuses to
start with a pool maximum below its activity limit, because activities would wait for a
connection. The worker, the gateway and the console each hold their own pool, up to 96
connections together. The hosted postgres service allows 300 (`deploy/postgres`), which the
Temporal server on Postgres shares; a local Postgres keeps the default of 100. Raise both
numbers together, and the server's `max_connections` with them.

Model and embedding calls give up on their own (75 seconds for a model call, 60 for one
embeddings request) before their activity's timeout, and the provider SDKs never retry: Temporal
retries the activity.

## Retention

A nightly Temporal schedule (04:00 UTC) purges each tenant's expired rows in batches and logs
counts only. The worker creates or updates each served tenant's schedule automatically, at
start-up and when a tenant is admitted or reinstalled (D-42); the command is a manual repair:

```bash
uv run python -m agentos.retention --schedule            # repair: every tenant
uv run python -m agentos.retention --tenant acme          # purge one tenant now, without Temporal
```

A tenant's limits, in whole days, live in `tenants.retention` (an empty object means the
defaults). Set them as the owner role; the change is recorded in the audit log as `retention_set`:

```bash
export AGENTOS_OWNER_DATABASE_URL=postgresql://<owner>:<password>@localhost:55432/agentos
uv run python -m agentos.retention set --tenant acme --messages-days 180 --tool-outputs-days 60
```

| Setting | Default | What goes |
|---|---|---|
| `messages_days` | 365 | A conversation's messages, once its newest message is older than this (a thread is never cut in the middle), a thread's stored specialist idle for longer than this, why an approver declined a request, older than this, a trigger's runs that started longer ago than this, and the runs that looked for what a decision affects, with what they found, whose last step is older than this |
| `tool_outputs_days` | 90 | Tool output text, tool inputs and stored model replies older than this, in a conversation with no newer message; the drafts of a task whose newest revision is older than this; and answer feedback (votes and their reasons) older than this |
| `idempotency_days` | 90 | Idempotency records older than this, and inbound Slack events (and saved Edit, Decline and decision forms) delivered longer ago than this |
| `sessions_days` | 1 | Console sessions, this many days after they expired (they are also purged at sign-in) |

The first three are never shorter than the longest a task can live: an agent definition may
ask for at most 168 hours of approval and a 60-day watch, so with the
wait for a lost connection and the card offered again the floor is 82 days. `set` refuses
a lower value, and the nightly job raises a lower stored one to it, so nothing a live approval or
follow-up still needs is deleted. A trigger's runs are kept for at least 35 days, because its monthly
limits count them. The words of a thread and of documents that a decision's run left behind when it
died go a week after its last step. The record of when an agent's owner was last mentioned in a
refusal (`owner_pings`) is purged after two days, and a stored Slack name (`slack_directory`) after 30
days in which no complete listing returned it. A conversation about setting an agent up is purged
30 days after its last message, and what each person's setup cost (`setup_spend`) after 32 days. The connection of a person's own AI assistant is purged once its
access ran out, 30 days after it was last renewed or 90 days after it was allowed. Audit and usage rows are kept (append-only by
design), as are `external_writes`, `task_links` and agent definitions. An inbound event the relay
has not yet delivered is never purged.

## Setup by conversation

Migration `050_setup_conversations.sql` adds the conversations about setting an agent up, their
encrypted messages and what each person's setup cost (D-61). Apply it as the owner role before
starting the new worker, gateway and console; the previous release keeps working beside it. The
turns have their own task queue (`agentos-setup`), polled by the same worker process, eight
activities at a time.

Two settings limit what setup may cost in a calendar month (UTC), in US dollars. They are read
whether or not the organisation has a budget, and `0` turns setup by conversation off. While it is
off, or paused at a limit, the console is as it is without it: sign-in leads to **Agents**, **New
agent** opens the form, and a new installer gets no message about it. A conversation already begun
still opens and says why it is paused:

| Variable | Default | Limit |
|---|---|---|
| `AGENTOS_SETUP_ORG_LIMIT_USD` | 5 | One organisation, everybody together |
| `AGENTOS_SETUP_PERSON_LIMIT_USD` | 2 | One person in an organisation |

**Give the worker and the console the same values** of these two: both processes check them. At a
limit the person reads which limit it is and when or how setup comes back, and the agent's page
keeps working. A model call that timed out, or whose reply was lost, may have been billed: it is
recorded at the most it can have cost, so these rows can be higher than the provider's bill. A
person has one running turn at a time in an organisation; one that never ended stops counting
after five minutes. A model call without a known price pauses
setup for the organisation, because what was spent is then not known: add the price and
[price the month again](#usage-and-cost). Setup's rows on the usage records carry the agent ID
`builtin-setup`.

`AGENTOS_REQUIRE_GRANT_PICKER` has no effect on trying a draft. Only an admin can try a draft with
Notion, Google Drive, Google Forms or Google Calendar content that the published version does not have, and for a Notion page or
list it must be that admin's own pick. The flag still decides, on the console, whether a version can
be submitted, or its test cases run, with Notion pages or lists nobody picked.

The logs name the tenant, the agent, the turn's workflow and the tool, never what was written:
`setup turn failed` (the workflow's error type), `setup turn did not start` (Temporal was not
reached; the page offers to try again), `setup paused` (which limit), `turn on failed` (an admin's
**Turn on** met an unexpected error; the person is told that the agent is not on) and `not a draft
again` (after that, the version still waits for approval; its page still turns it on).

## Systems a customer connects itself

Off unless `AGENTOS_CUSTOM_CONNECTORS=1` is set for the console and the worker; any value but `1`
or `0` stops them from starting. Off, none of its routes exists and no page mentions it. So far an admin can connect,
rename and disconnect a system and decide which of its tools agents get, a creator can tick those,
an agent reads with the ones marked as only reading, and asks the person before it uses any other. Migration `058_custom_connectors.sql`
adds its tables; apply it as the owner role before starting the new release. It needs Slack sign-in and
`AGENTOS_CONSOLE_URL`.

An admin opens **Settings**, **Connect another system**, and pastes the address the system gives for
AI assistants. A page shows the system's host and the host where they sign in; they go there, sign
in, and are back on the system's page. A system without a sign-in is connected at once; one that
shows anybody its tools but describes a sign-in is signed in to. Nobody registers an app or
copies a key: the system's sign-in reads the console's own description at
`<console URL>/auth/systems/client.json`, which must be reachable from the internet, or lets the
console register itself.

- **Refused:** an address that is not public `https` on port 443; one that has moved (the page names
  the new address); a system that only accepts a key; a sign-in that is described for neither the pasted
  address nor one above it on the same host, doesn't protect its codes (PKCE with S256), or doesn't
  let the console in as a client. The console logs the host and a short code, never the address, which can hold a secret.
- **The sign-in** is one encrypted row of `tenant_credentials`, kind `connector:<id>`. It is renewed
  when a call needs it, by one process at a time. When the system refuses to renew it, the
  connection is marked broken, the admins are told once, and **Sign in again** on the system's page repairs it.
  Connecting the same address again does the same: name and tools stay.
- **Tools.** Connecting ends on the list of the system's tools, each with all the system says about it.
  Every tool starts off, and as one that changes something: a person approves each use. An admin turns
  on the ones agents may be given, and can mark one as running without asking. A tool can't be turned on
  while its text holds characters nobody can see, or while its input is not a plain set of named fields
  of at most 32 KB written out. A tool with a name over 128 characters is not listed.
- **A changed tool.** What an admin allowed is one exact definition, kept with its hash. The system's
  live list is compared with it before a use and once a night (`<tenant>:system-check-schedule`, between 02:00
  and 03:00 UTC). A tool that is on and was changed, is gone or is offered twice is paused: agents can't
  use it, the admins are told once, and the system's page shows the old and the new text with **Allow the
  new version** and **Turn it off**. It stays paused until an admin decides, also when the system changes it back.
  A tool that is off just follows the system. A system that doesn't answer pauses nothing: the log has
  `not looked at tonight` with its ID and the reason.
- **A read** first compares the live list, then sends one call and waits at most 30 seconds for its
  answer. It is never sent twice, also when a worker stops halfway: the agent then says it isn't known what
  the call did, and the person can ask again. A system that refuses the sign-in at the call is marked broken as
  above. The agent gets at most 30,000 characters of an answer, as text; a picture, recording or file in it is
  named, not shown. Test runs and **Try** read the same way, so they reach the real system too.
- **A change** always has a card: the system, its host, the tool and every value, whole. It has no **Edit**
  button; one with more than 10,000 characters or 40 blocks of values, or with characters nobody can see, is not
  drafted. No setting takes the card away; a second approver works as for other changes. After the approval the
  live list, the switches and the agent's published version are looked at again, and the call is sent once, with
  a 45-second wait. The thread then says one of: it was sent, with what the system answered (1,500 characters
  at most); the system reported an error; it turned the request down (400, 401, 403, 404, 429); nothing was
  sent, and why; or it can't be told, please check there. A change that may have been sent is never sent or
  offered again. When the worker stops halfway, the line comes up to about five minutes later, once no
  sender can be left. A sign-in lost before sending is offered again after the reconnect, as for other changes.
  Test runs and **Try** note the change and send nothing.
- **Did it go out?** The change's row in `external_writes` has the key `<task>:call`. `result_ref` is `done`,
  `tool_error`, `refused`, `unknown`, or `unsent:<why>`. Never delete the row or set it back: it is what stops a
  second request.
- **Disconnect** deletes the row, the sign-in and what was decided about the tools, then asks the system's sign-in
  server to end the sign-in, once and only if it offers that. `a sign-in was not ended at <host>` in the log means
  it did not answer; the customer can remove the access in that system.
- **An uninstall** disconnects all of them, also while the setting is off.
- A sign-in under way is kept in the console process for ten minutes; after a restart the admin
  starts again. Run one console process, as for the other sign-ins.

## Work agents do by themselves

An agent's definition can hold up to ten triggers: a schedule (days, a time and a time zone), what
to do, and the channel to post in (or a direct message to its owner). Off unless
`AGENTOS_TRIGGERS=1` is set for the console and the worker; any value but `1` or `0` stops them from
starting.

At its time a trigger starts one run (`TriggerRunWorkflow`). The agent reads with its own access and
posts one message, or nothing when it has nothing worth saying. It can't use a list that is
somebody's own, or hand off, because nobody asked. A reply in the thread under the message is an
ordinary conversation with that agent.

A run may propose a change where an admin named who approves that action ("Who else must approve"),
and that is not only the person who set the work up. With nobody named it can only post.

- **What happens:** the run posts its message, which ends with who must approve. Then one
  `TaskWorkflow` per change starts and sends the approvers their card. Nothing is changed without
  their yes; the low-risk setting that turns approval off doesn't count here, and a reply in the
  thread approves nothing. A run that posts nothing proposes nothing.
- **How many:** at most three per run, no more than the agent may make in a turn, and at most three
  per trigger that wait at once. The same change isn't proposed again while it waits.
- **What stops one that waits:** the setting, the workspace, the agent's switch or health, the
  trigger paused or removed, the action taken away, or its owner no longer let in at the trigger's
  place. It is asked at the approver's click, at the reminder, once a day and right before the write.
- **How it ends:** in the thread under the message: done, declined, expired, stopped, waiting for a
  connection, or not known. An end without the change mentions the owner. When Slack doesn't show
  where the message is, these lines go to the owner's direct messages.

- **Schedules:** each trigger has its own Temporal schedule, `<tenant>:trigger-schedule:...`. The
  worker makes, moves and deletes them within a minute of a publish, and deletes them when a
  workspace uninstalls or the setting is turned off. Nobody edits them by hand. A run that is more
  than 60 minutes late is skipped, and so is one whose trigger was changed since.
- **What stops a run without counting as a failure:** the setting, the agent's switch or health, a
  pause, a changed or removed trigger, a limit. It is asked at the start and again before each send.
- **What pauses a trigger:** three failed runs in a row, or a channel or direct message the agent may
  no longer post in (its owner is told); an owner who left, is a guest or is from another workspace
  (the admins are told). Each is told once, with a link to that work on the agent's page. A person can
  pause it there too.
- **Setting one up:** on the page of a draft, under "Runs by itself". The time zone is the person's
  from Slack (`users:read`). While the setting is off the form is away and what is there can only be
  removed.
- **Seeing and resuming it:** the agent's page shows each with its state, its next run and its last
  ten runs with the reason a run was skipped or failed. Whoever set it up, while they may edit the
  agent, and any admin can pause and resume it. A resume is refused while the owner or the place is
  still not allowed: remove the work and add it again. Both are in Activity.
- **Runs at once:** five per organisation. A sixth waits. What is not posted 60 minutes after its
  time is skipped, also after a wait.
- **Posting twice:** never on purpose. When Slack may have the message and does not show the
  channel's history (no history scope, or the app is not in the channel), it is not sent again and
  the run counts as posted; replies under it then go to the channel's own agent.
- **Alerts:** the check for a nightly run that is missing leaves these schedules out, because they
  don't fire every day.

### Work that starts when something happens

Off unless `AGENTOS_EVENT_TRIGGERS=1` is set as well, for the console and the worker. A trigger then
holds a `when` in place of a schedule, `{"kind": <kind>, "source": <ID>}`, where the source is a
list, form or Drive folder the agent is granted. A file or a shared drive granted as such is no
folder. The form under "Runs by itself" and the setup assistant offer it, for what the agent uses
now only. Off, neither offers it, it can't be added or changed, only paused and removed, and nothing
is read for it.

| Kind | Starts each time |
|---|---|
| `notion_new` | a new item comes into the Notion list |
| `notion_changed` | an item of the Notion list changes |
| `form_answer` | someone answers the Google Form, or edits an answer |
| `drive_file` | a file comes into the Drive folder |

- **What counts:** what happened after the publish that first had the trigger watch this source.
  Times are compared by the minute, so what happened in the publish's own minute may count. Another
  source, or work that was away for a publish, begins again.
- **New items:** an item that an agent made does not count, also when it was filed for a person, and
  neither does an older one that is moved into the list.
- **Changed items:** a change counts once nobody has changed the item again for 5 minutes, so many in
  a row are one. A person's change of an item an agent made counts; a change an agent made doesn't. Notion
  names only the last person who changed an item, so a person's change that an agent's follows before
  it counted is not seen. An item last changed in the minute it was made is only a new item.
- **Answers:** each is read by its ID, with the form's questions. An edited answer counts again.
- **Files:** only those directly in the folder: sub-folders aren't watched, and the bin isn't. A file
  made from a template by an agent does not count. Drive says when a file was made, not when it came
  into the folder, so at the first look a file made before the publish counts as there already, also
  one that was moved in between the publish and that look (longer than usual when the look fails or
  may not run). After it, every file not seen before counts, and one that leaves and comes back
  starts nothing: what was seen is kept for as long as the folder is watched. A Doc or a deck is read
  (4,000 characters at most); of any other file the agent gets the name, type and link.
- **How soon:** the worker looks at each source every 5 minutes (`trigger_watches`), and each time 10
  minutes further back than it must, for what Notion or Google shows late. One run
  takes up to 20 items that wait (`trigger_events`), the oldest first, and no more than the changes it
  may still propose. The rest waits for the next run. Both tables hold IDs and times, never what an
  item says.
- **When it can't start:** the items wait while the work is paused, turned off or at a limit. After
  half of the day's runs the others are spread over what is left of the UTC day.
  What waited 7 days is dropped, and the owner is told, once a day at most.
- **What the agent's page says:** how much waits for the next run, and why it starts nothing now: a
  limit, no free place, proposed changes that wait for approval, a paused channel or a system that is
  turned off. After three looks in a row that failed it says that nothing new is found; what came in
  before still starts a run.
- **When a look fails:** nothing is lost, the next one looks from the same time. After three in a
  row the owner is told once; check the Notion or Google Drive connection and that the list, form or
  folder is still shared.
- **When a run fails or is skipped:** its items go back and wait for the next run, unless its message
  may have been sent. A run whose workflow is gone is ended by the worker within minutes.

**Sooner with Notion's webhook (optional).** Everything works without it, within the 5 minutes
above. With the [Notion webhook](#notion-webhook-optional) set up, and `AGENTOS_TRIGGERS=1` and
`AGENTOS_EVENT_TRIGGERS=1` set for the gateway too, an event about an item of a list brings the next
look at that list forward. In the Notion integration's webhook subscription, tick the page events
**created**, **properties updated**, **content updated**, **moved** and **undeleted**. A new item is
then looked for at the worker's next pass (30 seconds at most apart), a changed one once it has been
quiet. The event is only a hint: nothing of it is kept, what is new is read from Notion, and one that
names no list, or gets lost, changes nothing. However many events come, one list gets at most one
early look in 30 seconds, and none while its looks fail.

Order of the release: migrations `061_trigger_events.sql` and `062_trigger_look_again.sql` as the
owner role, then the new release everywhere, then the setting. The release before can't read a
definition with `when`: before
going back, remove such work from every draft and waiting version, and publish the agents that had it
without it.

### Owners, limits and releases

Whoever adds or changes one is its owner, whatever the definition says, and an admin's publish
approves it like any other change that gives an agent more access. The publish asks Slack whether
the owner may use the agent at that place, so it needs the Slack connection. The agents file can't
hold triggers.

| Setting | Default | What it limits |
|---|---|---|
| `AGENTOS_TRIGGER_RUNS_A_DAY` | 24 | Runs of one trigger, a UTC day |
| `AGENTOS_TRIGGER_LIMIT_USD` | 2 | What one trigger's runs may cost, a UTC month |
| `AGENTOS_TRIGGER_ORG_LIMIT_USD` | 10 | What all runs of an organisation may cost, a UTC month |

The limits are read before each model call, so one can be passed by one call per run under way: at
most five calls. When one of the two in USD is reached the owner is told, once a month; of the
day's limit too, by a message of its own.

A call whose price is not known counts as a reached limit until it is priced (`agentos.usage
reprice`), and one that could not be recorded at all until the month ends.

Leave `AGENTOS_TRIGGERS` off until the release in which a run can propose changes, with the review
of what it may propose on the publish page, runs everywhere. No published trigger then starts to
propose without an admin having seen that it may.

Order of the release: apply migrations `059_triggers.sql` and `060_trigger_pauses.sql` as the
owner role, then start the new release everywhere, and only then set `AGENTOS_TRIGGERS=1`. The
release before can't read a definition that holds a trigger, so none may be saved while a process
still runs it.

Going back to that release: remove every trigger from every draft and every waiting version, publish
the agents that had one without it, and only then start the old release. Setting `AGENTOS_TRIGGERS=0`
is not enough: it stops new and changed triggers and leaves the ones that are there. An
older version that held one stays as it is, and can't be opened or copied in that release. The two
tables may stay.

## Agents that ask other agents

Off unless `AGENTOS_PARTNERS=1` is set for the console and the worker. On, people choose which other
agents an agent may ask, an admin approves it, and the agent can ask them in the middle of its work:
in a turn, and in work it does by itself on a schedule. Work that an event starts asks nobody, since
what a stranger wrote would steer two agents. A test question and a question on the setup page don't
ask either: the draft is told that it was only a test.

A definition then holds `partners`, at most five agent IDs. Not to be mixed up with `specialists`: a
front door gives a specialist the whole thread; an agent that asks another one keeps it. The
form "Agents it may ask" and the setup assistant set it, and an admin approves each new one as more
access. The agents file can't hold it.

- **Which agents can be asked:** one that is on, says what it is for, and has an audience of its own
  with `dm: everyone`; with `guests: true` too when the agent that asks lets guests in. One limited
  to some people can't be asked, nor one that never got an audience.
- **Who is offered what:** a creator their own agents and those open to everybody, an admin all.
- **When that changes later:** an asked agent that is closed to some people, or is no longer on,
  can't be asked from then on. It stays in the definitions that name it, with the reason on their
  pages, and stops none of them from loading or being published. A version is refused only for what it
  breaks itself: an agent it adds that can't be asked, or guests it lets in that an asked agent doesn't
  answer.
- **Off again:** nothing can be added, and no agent asks another one. What is there can be seen and
  removed.

What the asked agent does:

- **Its own access:** it sees the request and nothing else of the thread. It only looks things up,
  with its own grants: it changes nothing, asks nobody, and calls no system the tenant connected
  itself. That it may be asked, that both agents are on, and both budgets are checked again before
  each of its steps and before its answer is handed over.
- **Limits:** three asks in a turn or run, one after the other; six steps for each; five minutes for
  all of them together. After that, and when it finds nothing or is stopped, the agent that asked is
  told that there is no answer, and goes on.
- **What people see:** "Asking HR helper…" while they wait and "Asked HR helper." under the reply.
  Activity shows it from both sides, without the request or the answer. The request is no question of
  a person, so it is not in the feedback or the weekly message.
- **After an answer:** for the rest of that turn or run every change waits for approval, also one
  whose approval an admin turned off, its card says who was asked, and nothing is sent to a system the
  tenant connected itself. A later turn of the thread is not held to this, though the answer is still
  part of what its agent reads.
- **Whose budget:** each call is paid by the agent that made it. For work an agent does by itself the
  asked agent's calls also count for the limits of that work
  (`usage_events.root_conversation_id`), and one whose cost is not known stops it.

Order of the release: migration `063_asked_usage.sql` (as the owner role), then the new release
everywhere, console, worker and gateway, and only then the setting. The release before works with the
migration in place.

Going back: set `AGENTOS_PARTNERS=0` first and let the running turns and runs end. The release before
doesn't know the steps of an ask, so a thread whose open history holds one can't be continued by it:
its next message gets no answer until this release runs again or the thread's workflow is ended and a new
one starts. A thread closes by itself after seven quiet days. The column may stay.

The release before also can't read a definition with `partners`. One published version that
has it stops all agents of its tenant there, since they are read together. Setting
`AGENTOS_PARTNERS=0` is not enough. Find what holds it, as the owner role:

    SELECT tenant_id, agent_id, version, status FROM agent_versions
     WHERE definition ? 'partners' ORDER BY 1, 2, 3;

Remove it from every draft and waiting version, publish the agents that have it without it, and run
the query again: only `superseded` versions may be left. Then start the old release. A superseded
version that holds it stays as it is, and can't be opened or copied there.

## What a decision affects

Off unless `AGENTOS_DECISIONS=1` is set for the console and the worker. On, a creator may tick "List
what a decision affects" for an agent, and an admin approves it as more access. People who decide
something in a Slack thread then tag that agent and ask what it affects. The agent reads the thread,
looks through what it may read in Notion and Google Drive, and posts the list of places that seem
wrong now in the thread. It changes nothing.

- **Who can start it:** a person who tags the agent in Slack. Not an agent that works by itself, one
  that another agent asked, a test question, or a person's own assistant. On the setup page "Try the
  draft" says that there is no thread to read. A draft is tried on its own page instead (see
  [Decisions to check](#decisions-to-check)).
- **What counts as decided:** what people wrote who may use the agent, up to the message with the
  tag. The list says how many people were left out. A thread of more than 500 messages or 100,000
  characters, one that Slack takes more than 15 minutes to give out, or one Slack doesn't show is not
  used at all.
- **Its question:** when it isn't clear what changes from what to what, the agent asks once, with a
  button that opens a form. Only the person who tagged can answer, within 24 hours. The question loses
  its button when it is answered, replaced or too late, and when the agent, the tick or the person's
  access is gone; an hour may pass before it says so.
- **Two tags in one thread:** a question that waits makes way for a new tag. A run that works makes
  way for the same person only; anybody else reads that the list is on its way. A run that took no step
  for 35 minutes counts as dead and blocks nobody.
- **Limits:** a search takes 30 minutes at most and stops asking the model at 0.20 USD. The list
  shows 50 places at most and says how many there are. What was not looked through is in the list.
- **Slack's history scopes** are needed (see [Slack posts land once](#slack-posts-land-once)).
  Without them the agent asks each time, and a message it can't look up is not posted again, so one may
  be missing. The log says `post may be missing`.
- **What stays:** the words of the thread and of the documents are deleted when a run ends, and a
  week after the last step of one that died. The decision, the places and what was checked stay as
  long as messages do ([Retention](#retention)).

Order of the release: migrations `064_index_gaps.sql` and `065_rollouts.sql` (as the owner role),
then the new release everywhere, console, worker and gateway, and only then the setting. The release
before works with both migrations in place.

Going back: set `AGENTOS_DECISIONS=0` on the console and the worker first. A run ends at its next step
and says so in its thread, a question within the hour. Wait until this query, as the owner role, finds
nothing (two hours at most):

    SELECT tenant_id, rollout_id, state, last_step_at FROM rollouts
     WHERE state IN ('reading', 'waiting', 'finding', 'found', 'posting')
     ORDER BY last_step_at;

A row whose last step is more than 35 minutes old and that is not `waiting` belongs to a run that
died; it doesn't count.

The release before doesn't know the action. It leaves it out of a version it reads, but refuses to
save a draft that holds it. Find the agents that have it:

    SELECT tenant_id, agent_id, version, status FROM agent_versions
     WHERE definition->'actions' ? 'find_affected_places' ORDER BY 1, 2, 3;

Take the tick from every draft and waiting version, publish the agents that have it without it, and
run the query again: only `superseded` versions may be left. Then start the old release. A thread
whose open history holds the start of such a run can't be continued by it: its next message gets no
answer until the thread's workflow is ended and a new one starts. A thread closes by itself after seven
quiet days. The tables may stay.

### Decisions to check

On the page of a draft with that tick, its creator and admins write down what was decided and link
the places they know are wrong now. **Run** searches with the draft and shows for each decision how
many places it found, why it missed the others, and what else it listed. It changes nothing, posts
nothing in a channel, and sends whoever started it one Slack message when it ends.

- **What a decision holds:** up to 2,000 characters and 1 to 20 links to Notion pages, items of a
  Notion list or Google files. A version has at most five. A new draft takes them over.
- **When it passes:** at least nine in ten of the places were listed, and at most one in five of
  those listed are others. **It belongs here** adds a listed document to the places, and the result
  counts again without a run.
- **Limits:** each decision takes 10 minutes and 0.20 USD at most, so five cost about 1 USD at most.
  The last call may go over by its own cost. It counts in the organisation's usage. A version has one
  run at a time.
- **Stop:** no new step starts, and what is being read ends first. Results that are there stay.
  Changing what the draft is told, reads or may do ends its run too.
- **Who runs it and sees what it found:** while the draft reads something that no admin has approved,
  only an admin, because a result tells what a document says. An admin who runs it must have chosen
  the Notion pages that are new, as for "Try". The creator sees that it ran, and when.
- **Publishing** never waits for it. Beside the button the admin reads what failed, did not finish or
  is older than the version, or that nobody has checked.
- **A run that died** is shown as not finished 85 minutes after its start, and the next one closes it.
- **What stays:** the decisions, and for each result codes and the IDs of documents, stay with the
  version. Titles go with the search's rows ([Retention](#retention)); the page then shows links.

Order of the release: migration `066_decision_checks.sql` (as the owner role), then every worker,
then the console. A worker of the release before doesn't know the run.

Going back: the console first, so that nobody starts one. Wait until this query, as the owner role,
finds nothing (75 minutes at most, or press **Stop**), then the workers:

    SELECT tenant_id, run_id, started_at FROM decision_runs WHERE status = 'running';

A row older than 85 minutes belongs to a run that died; it doesn't count. The tables may stay.

## A person's own assistant

Off unless `AGENTOS_OWN_ASSISTANT=1` is set for the console; off, none of its routes exists and no
page mentions it. On, a member may connect the AI assistant they already use (one that can call an
MCP server over HTTP) and prepare agents from it. Migration `052_own_assistant.sql` adds its tables;
apply it as the owner role before starting the new release. It needs Slack sign-in and
`AGENTOS_CONSOLE_URL`; without them the console logs that the setting does nothing.

A person gives their assistant one address, `<console URL>/connect`. An admin finds it under
**Settings**, **Use your own assistant**. A creator, who has no Settings, follows **use your own AI
assistant** below the form for a new agent, or on the page where they describe one. The assistant registers itself, their browser opens the Slack sign-in, and one
page asks them to connect it. Nobody configures anything.

- **What it can do:** list, start and change drafts of the agents that person may change, and give
  them links to the pages where they connect a service, choose what an agent reads, or turn it on. It
  cannot turn an agent on, approve, or change members, budgets, switches or routing. The person's
  role, their access to the agent and the switch for all agents are read on every call, and once more
  as a change is written.
- **What ends it:** the person's **Disconnect**, removing them as a member, disabling or uninstalling
  the workspace, 30 days without use, or a code or refresh token used twice (it was copied, or an
  answer was lost: they connect again). Two more end the access of somebody who left the company:
  - When an assistant asks for new tokens, about once an hour while it is used, Slack is asked about
    its person. If their Slack account is deactivated, all their connections end. When Slack does not
    answer within 5 seconds the assistant goes on, and the console logs `cannot ask Slack about an
    assistant's person` with the tenant ID.
  - 90 days after the person allowed it, whatever was renewed. They then connect again.

  Removing somebody as a member ends it at once; do that rather than wait. Turning the setting off closes the door for everybody; the
  connections work again if it is turned on before they run out.
- **Limits:** 60 calls a minute for a person, over all their assistants. We call no model for it, so
  the limits of setup by conversation do not count it.
- **Where a sign-in may return to:** a program on the person's own computer (`localhost`,
  `127.0.0.1`, `[::1]`, any port) and Claude's own address. Allow others, exact `https` addresses
  separated by commas, with `AGENTOS_OWN_ASSISTANT_CALLBACKS`. Allow only an address whose owner you
  trust with a sign-in.
- **Changing the Slack client secret** ends all registrations, which are signed with a key derived
  from it: every person connects their assistant again.

## Slack directory

A daily Temporal schedule (between 06:00 and 07:00 UTC) lists each tenant's people, channels and
user groups from Slack and stores their IDs and names in `slack_directory`, so the console finds
them by name (D-59). Migration `048_slack_directory.sql` adds the table: apply it as the owner role
before starting the new worker, gateway and console. There is no command to run: the worker
creates the schedule, and starts the first run at once for a tenant with no names stored. The
runs have their own task queue (`agentos-slack-directory`), polled by the same worker process,
four listings at a time.

It uses scopes the app already has (`users:read`, `channels:read`, `groups:read`,
`usergroups:read`). The worker logs each kind's counts, or `slack directory not refreshed` with
Slack's error code and the missing scope when Slack names one; that kind keeps the rows it had.

## Creator access

A nightly Temporal schedule (05:00 UTC, after indexing and retention) checks that each
published agent's creator can still read every Notion object they picked for it. The worker
creates or updates each served tenant's schedule automatically, at start-up and when a tenant
is admitted or reinstalled (D-42); `--schedule` is a manual repair. Without `--schedule` the
command starts one pass per tenant on the worker and prints its counts:

```bash
uv run python -m agentos.creator_access --schedule       # repair: every stored tenant
uv run python -m agentos.creator_access --tenant acme    # one pass now, through the worker
```

The check reads with the creator's own Notion sign-in, which exists only if they ticked
"Keep my Notion sign-in" before a Choose-from-Notion sign-in. The token is stored encrypted
per tenant and creator (`tenant_credentials`, kind `notion_creator:<Slack user ID>`); a
consented pick replaces it, and "Stop keeping it" on the version page deletes it (audited
`connector`, as `creator_consent` / `creator_consent_revoked`). The box is a per-pick
choice: completing a re-pick with it unticked revokes the sign-in a former pick kept.
Dropping a creator from the tenant deletes
their sign-in in the same unit of work as the member change (audited as the same revoke,
with the member as target). Without consent the picker works unchanged and the grant shows
"cannot verify (no consent)" — never a suspension.

The workflow lists the tenant's published agents and runs one activity per agent — one
cheap read per picked object, through the tenant's Notion rate limiter, heartbeating
between reads — then the combined health check. A disabled (uninstalled) or unknown
tenant's pass ends cleanly with zero counts, before any read. The verdict per object lives
in `creator_access`: `verified`, `lost` (Notion refused the creator: gone or unshared) or
`cannot_verify` (no consent, or a dead token — a 401). A transient failure (network, rate
limit, server error) changes nothing; the next pass tries again. A `lost` verdict is
sticky: only a successful read replaces it, and a `cannot_verify` never lifts it. The
health check combines both sources: an agent is available only when its grants pass and no
granted object is lost. A lost object suspends the agent with the reason "its creator can
no longer see '<grant>'" — the same fixed reply, refused Submit, audit and
once-per-transition DMs as a grant problem (D-35); the creator and admins are told. A later
pass where both sources pass recovers it; neither source can flap the other. Recovery from
a lost verdict waits for the next nightly pass — the worker's five-minute re-check
re-evaluates health from the stored verdicts but does not re-read the creator's access. The
version page shows each grant's last verdict and when it was checked.

## Run

`scripts/dev-up.sh` starts all of this, the tunnels and the console in one command: see [local-run.md](local-run.md). By hand:

```bash
docker compose up -d                                   # Postgres + Temporal
uv run python -m agentos.worker                        # terminal 1
uv run uvicorn agentos.gateway.app:app --port 8000     # terminal 2
```

Keep your tunnel pointed at port 8000. The Temporal web UI is at
<http://localhost:8233>. DM the bot, or @mention it in a channel it has been
invited to.

### What stops start-up, and what only disables an agent

Platform-wide problems stop the worker: no usable master key or tenant key, a
database behind the code's migrations, a chat or embedding model with no price
in effect today, an inconsistent tenants table, or routing that names an
unpublished agent or a channel its audience leaves out. The message names what
to fix; nothing is served until it is.

Ensuring the tenants' nightly schedules (D-42) is start-up work that never
stops start-up: one tenant's schedule failure is logged with its ID and retried
on the refresh, and every other tenant is ensured and served regardless.

A broken Notion grant disables **only its agent** (D-35). At start-up and on
the directory refresh the worker checks each published agent's grants with the
same read-only check a publish runs. An agent whose database or page is missing
or not shared, whose property mapping no longer matches, whose property IDs are
missing, or whose tenant has no Notion token is marked unavailable in
`agent_health` with the reason. A message to it gets one fixed reply —
"<name> is unavailable right now: an admin needs to fix its access. Nothing was
changed." — with no model call and no Notion call, and a write waiting for
approval is refused at Submit with the same reason. Every other agent and
tenant keeps running. The agent's creator and the tenant's admins get one Slack
DM per transition, and each transition is audited as `agent_health`. The DM is
best-effort: a crash or a Slack failure at the transition loses that one notice;
the health state and the audit row are unaffected. A watch on an unavailable
agent keeps polling and reports the status change once the agent recovers; a
write whose agent becomes unavailable between the pre-write check and the write
stops with the same fixed reply on the card — nothing changed, no failure line.

After a Notion reconnect (or a broken connector recovering) the worker checks that
tenant's agents once more, within about twenty seconds; if Notion cannot be read
just then, it tries again a minute later. A Drive reconnect checks nothing: agent
health reads only Notion grants. If the new connection cannot read a
granted database, for example because its page was not ticked, the agent becomes
unavailable: the admins get the DM and Settings shows the reason. Open watches go
on. A watched item that answers not-found while its database is unreadable is
treated as lost access, not as deleted.

Recovery needs no restart: an unavailable agent is re-checked at most once
every five minutes, a newly published version is checked at once, and a passing
check marks the agent available again (audited, and the creator is told). Fix
the grant in Notion, or publish a corrected version. A transient Notion failure
(a network error, rate limit or server error) changes no health; the next check
tries again. A check that cannot run never stops the worker: a permanent
connector problem (a granted database with no data source) marks its agent
unavailable; any other unexpected error is logged and changes no health; one
agent's or tenant's failed check never skips the rest. An admin's kill switch
is separate: it is checked first, and turning an agent off is not a health
transition.

A broken **connection** is tracked separately from a broken grant (D-55): the
tenant's own Notion token or Drive or Calendar account, not one agent's access. One
`connector_health` row per tenant and connector (`notion`, `drive`, `calendar`;
migration `057` also lets in `custom:<id>`) is `healthy`
or `broken` with a cause; no row means healthy. A real call that fails with a
lost sign-in (a revoked Notion token, a Drive sign-in Google cancelled, a deleted
Drive service account) marks the connector broken; the worker also re-checks
**broken** connectors only, at most once every five minutes, with one cheap
authenticated read (Notion's bot user, Drive's first shared-items page, one
free-time question about Calendar's own address), and a pass marks it healthy. A `custom:<id>` is not among those: the nightly look at its tools, **Look for changes now** on its page, a new sign-in, or an agent's read that gets as far as its list marks it healthy. A healthy connector is never polled. While broken, the
connector's writes are refused in plain words with the cause and the one fix —
at draft, at Submit and just before the write — and its reads still run, so a
recovery is noticed. A knowledge search leaves out the documents of a source that
refuses, answers from the other one, and adds a line under the reply naming the
source that could not be checked. An open request keeps being watched: its status checks
fail while Notion refuses the connection and work again after a reconnect. The
tenant's admins get one Slack DM per transition (to
broken: the cause and the fix; recovered: one line), and each transition is
audited as `connector_health`. The settings page's **Connections** section shows
each connector healthy, or broken with the cause text, the fix and since when.
An admin reconnects Notion, Drive or Calendar on Settings to fix a lost sign-in; the
reconnect marks the connector healthy at once. An approved write stopped
by the broken connection is offered again: its card says so, the request waits
(listed as awaiting approval), and once the connector is healthy a new card is
posted for the requester to approve. Nothing runs on the old approval. If the
connector is not healthy within the agent's approval expiry, counted from the
refusal, the request expires. A transient failure (rate limit,
server error, timeout) and a single missing or unshared page or file change no
connector health.

Two causes are the **operator's** to fix, not the customer admin's:
`deployment_setup` — the deployment's Google service-account key is not accepted
(`invalid_key`), the deployment's service account lacks a role on the project (an
IAM 403 when minting), the Google sign-in is not configured (`not_configured`), or
Google rejects the deployment's sign-in client (`invalid_client`,
`unauthorized_client`), or the Drive API is disabled on the deployment's Google
project (`SERVICE_DISABLED`, `accessNotConfigured`). The
customer admin sees "This deployment's Google setup is not working. Ask whoever
runs this deployment to fix its Google setup." and cannot fix it themselves. The
worker logs it at **error** level with the tenant ID, for example:

    connector health tenant_id=acme connector=drive cause=deployment_setup

Fix the deployment's `GOOGLE_SERVICE_ACCOUNT_KEY` / `GOOGLE_PROJECT_ID` (service
account) or `GOOGLE_OAUTH_CLIENT_ID` / `GOOGLE_OAUTH_CLIENT_SECRET` (agent-user
sign-in); the next re-check or real call marks the connector healthy again. A
connector switch an admin turns off is separate: it is the admin's intent,
checked first, and is not a health transition.

## Alerts

The gateway and the worker look for faults that somebody who runs this deployment must fix.
A fault is one message in one Slack channel. "This is over." comes in its thread when it has
been gone for 10 minutes, and "Back again." in the same thread when it returns within a day.
A message holds IDs and counts only. Customers see none of this.

To turn it on:

1. Invite the app to the channel, in the workspace whose people run the deployment.
2. Set `AGENTOS_ALERT_CHANNEL` to `<tenant ID>:<channel ID>` on the gateway and the worker,
   for example `t-t0123abcdef:C0123ABCDEF`. The tenant is that workspace's. A malformed value
   stops the start. Restart both.
3. Look in the gateway's log. `alerts can't be posted (AGENTOS_ALERT_CHANNEL)` means that the
   app is not in the channel, the channel is archived, or the tenant is gone. A post that
   fails later is logged as `alert not posted` and tried again every 2 minutes.

While it is unset, a fault is one log line (`alert tenant_id=None kind=...`) and nothing is
stored. To turn alerts off, unset it.

| Kind | What it means | What to do first |
|---|---|---|
| `temporal_unreachable` | No queue got an answer from Temporal in 3 looks, a minute apart. Slack messages are stored and wait | Look at the Temporal service and its log, then at `AGENTOS_TEMPORAL_ADDRESS` and `AGENTOS_TEMPORAL_NAMESPACE` |
| `worker_not_listening` | For 5 minutes no worker asked for work from this queue | Look at the worker's deployment and its log: it names what stopped its start |
| `queue_waiting` | The oldest work on this queue has waited for over 10 minutes | If `worker_not_listening` is open too, start there. If not, the worker is busy or stuck: read its log |
| `messages_waiting` | Slack messages were stored over 10 minutes ago and the gateway has not handed them to Temporal | Read the gateway's log for `delivery failed` |
| `connector_fault` | Our own setup of this connector is broken, for that many organisations. They can't fix it | Read the worker's log for `cause=deployment_setup`, then check the Google settings |
| `nightly_run_missing` | A nightly run failed, timed out, or did not start within 2 hours | Open the schedule by its ID in the Temporal web UI and read its last run |
| `spend_near_limit` | An organisation has used 80% of its own monthly limit or of ours, or is stopped | See [Monthly budgets](#monthly-budgets). A stop for an unknown cost needs a price (see [Usage and cost](#usage-and-cost)) |

Good to know:

- One look is never enough: a fault is raised when two looks in a row see it, so the hourly
  checks (nightly runs, spend) need up to two hours. A restart starts the count again.
- While delivery is paused, `worker_not_listening` and `messages_waiting` are not looked at.
- A schedule paused by hand and resumed without a restart of the worker counts as missing
  until its next run. A restart of the worker writes every schedule again, which avoids it.
  For the same reason, a missed run that was not reported yet stays unreported when its schedule
  is written again (a restart of the worker, a changed grant). An open alert stays open until the
  schedule runs.
- Postgres down can't be alerted from here, because an alert is a row in Postgres. The
  gateway's `/readyz` answers 503 then (within 2 seconds). Point an outside monitor at it.
  Railway's health check stays on `/healthz`, so a short database restart doesn't restart
  the gateway.
- Not seen: work that is picked up and fails every time, and a nightly run that finishes
  without having done anything.

Alerts need migration `053` (a new install gets the table from `scripts/init_db.sql`).

## Weekly message about what to fix

Once a week each person who made an agent gets one Slack message with what often went wrong in
its use over the last four weeks, and the agent's Feedback page lists the same. It holds counts
and field names, never a question or a value. When that person left Slack or lost their role,
the admins get it. Nothing is sent when there is nothing new to say.

- The worker creates one schedule per tenant (`<tenant>:findings-schedule`, daily between 07:00
  and 08:00 UTC, on the main task queue). The first run of an ISO week composes its messages; the
  others send what Slack could not take before. A message still waiting when the week ends is not
  sent, and what it named is said the next week.
- An admin turns it off under Settings, "Weekly message about what to fix". The page stays.
- A log line `findings refused by Slack` names the person and Slack's answer. The admins get what
  that person missed the next week.
- It needs migration `054` (a new install gets the tables from `scripts/init_db.sql`).

## Railway (hosted)

The whole project runs on Railway from code. One app image (the root
`Dockerfile`, uv-built, non-root, `.venv` baked in) starts as the worker, the
gateway or the console; four infrastructure images live under `deploy/`.
`.railway/railway.ts` declares all seven services, their volumes and their
non-secret variables. Apply it with the Railway CLI (`railway config plan`,
then `railway config apply`); a deploy does not read the file. Secrets are
never in the file: each is a project shared variable, set once, and a service
gets only the secrets it references as `${{shared.NAME}}`. The two optional
ones (`ANTHROPIC_API_KEY`, `NOTION_WEBHOOK_VERIFICATION_TOKEN`) are `preserve()`
entries in that one service's variables, unset unless needed.

**The hosted runbook** — the maintainer follows these steps once, from a checkout
of this repository. Every `railway` command is the Railway CLI's
([docs.railway.com/cli](https://docs.railway.com/cli)); each step names the page
that documents it.

1. **Install and sign in.** `brew install railway` (other installers:
   [CLI](https://docs.railway.com/cli)), then `railway login`
   ([login](https://docs.railway.com/cli/login)). The first `railway ssh` asks to
   register an SSH key ([ssh](https://docs.railway.com/cli/ssh)); the schema check
   in step 9 needs it. When the key is not the default one, add `-i <key file>` to
   each `railway ssh` below (`scripts/railway-status.sh` reads the key file's path
   from `RAILWAY_SSH_KEY`). The host key of `ssh.railway.com` rotates and Railway
   publishes none, so a changed-host-key warning from `railway ssh` is expected:
   remove the old line for that host from `~/.ssh/known_hosts` and retry.
2. **Create the project and apply the config.** `railway init --name
   agent-architecture` creates the project and links this directory
   ([init](https://docs.railway.com/cli/init)). Install the authoring SDK the CLI
   evaluates `.railway/railway.ts` with: `npm install railway`
   ([IaC](https://docs.railway.com/infrastructure-as-code)). Then `railway config
   plan`, read the changes (variable values are redacted), and `railway config
   apply` ([config](https://docs.railway.com/cli/config)). This creates the seven
   services and the three volumes, and each service starts its first deploy at
   once from the GitHub source, so set the shared variables (step 3) first:
   they can exist before any service. Volumes are at most 5000 MB on the
   current plan; a larger size fails the whole apply with no message naming it.
3. **Set the secret variables** the table below lists, once each, as project
   shared variables (dashboard: Project Settings → Shared Variables); the
   services already reference them. Payload keys need one variable,
   `AGENTOS_MASTER_KEY_V1`: a value from `openssl rand -base64 32` (or `python -m
   agentos.tenant_keys master-value`), made and pasted by the maintainer. Tenant
   keys are created in the database (step 6), never pasted. Database passwords
   go inside URLs, so make them URL-safe (`openssl rand -hex 24`). The Temporal
   server's database role has its own, `AGENTOS_TEMPORAL_DB_PASSWORD`, made the
   same way.
4. **Generate the public domains.** `railway domain --service gateway` and
   `railway domain --service console` each create a fixed `<name>.up.railway.app`
   domain ([domain](https://docs.railway.com/cli/domain)). The console's
   `AGENTOS_CONSOLE_URL` is declared as `https://${{RAILWAY_PUBLIC_DOMAIN}}` and
   resolves to its domain on its own; check it matches the console URL Slack will
   redirect to.
5. **Deploy in order:** postgres, temporal, temporal-server (its pre-deploy
   command needs postgres), ollama (its first start pulls
   `bge-m3`, which takes a few minutes), worker (its pre-deploy command migrates;
   on the empty database it builds the whole schema), gateway, console. Trigger
   each service's deploy from the dashboard, or with `railway up --service
   <name>` from the directory it builds from: the repository root for worker,
   gateway and console, `deploy/<name>` for the four infrastructure services
   ([up](https://docs.railway.com/cli/up)).
6. **Create the tenant's key, then import the tenants and agents, once**,
   inside the worker service ([ssh](https://docs.railway.com/cli/ssh)):

   ```bash
   railway ssh --service worker -- python -m agentos.tenant_keys create acme
   railway ssh --service worker -- python -m agentos.tenant_store import
   railway ssh --service worker -- python -m agentos.agent_store import
   ```

   `config/agents.yaml` ships in the image for these imports; afterwards the
   database is the source of truth.

   A host command that writes an audit event (`switches`, `tenant_keys`, `tenant_ops`,
   `notion_webhook`, `retention set`, `usage reprice`) prints a `request id` when it
   runs. If the connection drops before you see the result, run the same command with
   `--request-id <that id>`: the change is recorded once.
7. **Point the Slack app at the fixed URLs**, once: Event Subscriptions
   `https://<gateway domain>/slack/events`, Interactivity & Shortcuts
   `https://<gateway domain>/slack/interactivity`, OAuth redirect
   `https://<console domain>/auth/slack/callback`. Reinstall the app if its
   scopes changed. Step 9 prints all three.
8. **Notion webhook (optional).** Follow [Notion webhook](#notion-webhook-optional)
   against the fixed gateway URL, once. The `show` and `confirm` commands run
   where the tenant's payload key variables are set — inside the worker:
   `railway ssh --service worker -- python -m agentos.notion_webhook show --tenant
   <tenant_id>` (and `confirm`).
9. **Check.** `scripts/railway-status.sh` prints one line per check — the seven
   deployments, both `/healthz` endpoints, the schema version inside the worker —
   and the Slack URLs to compare. Exit 0 means every check passed; 2 means the
   CLI is missing or not logged in.

| Service | Built from | Start command | Port | Volume mount | Public domain |
|---|---|---|---|---|---|
| postgres | `deploy/postgres` (pgvector/pgvector:0.8.1-pg16) | image default | 5432 | `/var/lib/postgresql/data` | no |
| temporal | `deploy/temporal` (temporalio/temporal:1.9.1) | `temporal server start-dev --ip 0.0.0.0 --db-filename /data/temporal.db` | 7233 | `/data` | no |
| temporal-server | `deploy/temporal-server` (temporalio/server:1.32.4, tools from temporalio/admin-tools:1.32.4) | `/bin/sh /etc/temporal/start.sh` (pre-deploy: `/bin/sh /etc/temporal/prepare.sh`) | 7233; health check on 7243 (`PORT`) | none | no |
| ollama | `deploy/ollama` (ollama/ollama:0.40.16) | entrypoint: serve, then pull `bge-m3` on first start only | 11434 (`PORT`) | `/data` (models in `/data/models`) | no |
| worker | root `Dockerfile` | `python -m agentos.worker` | none | none | no |
| gateway | root `Dockerfile` | `uvicorn agentos.gateway.app:app --host 0.0.0.0 --port $PORT` | `$PORT` | none | yes |
| console | root `Dockerfile` | `python -m agentos.control_api --host 0.0.0.0 --port $PORT` | `$PORT` | none | yes |

Dockerfile start commands run in exec form, so the gateway's and console's
commands are wrapped in `/bin/sh -c "exec …"` for `$PORT` to expand. Services
reach each other at `<service>.railway.internal` over `http://` (the private
network is encrypted); postgres, temporal, temporal-server, ollama and the worker have
no public domain. Generate the gateway's and console's domains in the dashboard.

Variables, by service (names only; a secret is a project shared variable that
the service references as `${{shared.NAME}}`). `${{VAR}}` is Railway's
reference syntax; `POSTGRES_PASSWORD` references the shared
`AGENTOS_OWNER_DB_PASSWORD`.

| Variable | Services | Value shape |
|---|---|---|
| `AGENTOS_DATABASE_URL` | worker, gateway, console | `postgresql://agentos_app:${{AGENTOS_APP_DB_PASSWORD}}@postgres.railway.internal:5432/agentos` |
| `AGENTOS_APP_DB_PASSWORD` | worker, gateway, console | secret: the app role's password, the same in all three |
| `AGENTOS_OWNER_DATABASE_URL` | worker (pre-deploy only) | `postgresql://agentos:${{AGENTOS_OWNER_DB_PASSWORD}}@postgres.railway.internal:5432/agentos` |
| `AGENTOS_OWNER_DB_PASSWORD` | worker (pre-deploy only) | secret: the owner role's password |
| `OWNER_USER`, `OWNER_PWD` | temporal-server (pre-deploy only) | `agentos`, and the owner role's password, same as above |
| `AGENTOS_TEMPORAL_DB_PASSWORD` | temporal-server (as `POSTGRES_PWD`) | secret: the password of the `temporal` database role, which the pre-deploy command makes |
| `POSTGRES_USER`, `POSTGRES_SEEDS`, `DB_PORT`, `DB` | temporal-server | `temporal`, `postgres.railway.internal`, `5432`, `postgres12_pgx` |
| `NUM_HISTORY_SHARDS` | temporal-server | `512`: fixed for the life of the database, never change it |
| `BIND_ON_IP`, `PORT` | temporal-server | `0.0.0.0`; `7243`, the HTTP port that the health check uses |
| `SQL_MAX_CONNS`, `SQL_MAX_IDLE_CONNS`, `SQL_VIS_MAX_CONNS`, `SQL_VIS_MAX_IDLE_CONNS` | temporal-server | `10`, `5`, `5`, `2`: smaller connection pools than the image's defaults |
| `RAILWAY_DEPLOYMENT_DRAINING_SECONDS` | temporal-server | `30`: time for the old deployment to hand over |
| `POSTGRES_PASSWORD` | postgres | secret: the owner role's password, same as above |
| `POSTGRES_USER`, `POSTGRES_DB` | postgres | `agentos`, `agentos` |
| `PGDATA` | postgres | `/var/lib/postgresql/data/pgdata`: a subdirectory, because the volume's root holds `lost+found` and `initdb` refuses a non-empty directory |
| `AGENTOS_TEMPORAL_ADDRESS` | worker, gateway, console | `temporal.railway.internal:7233` |
| `AGENTOS_TEMPORAL_NAMESPACE` | worker, gateway, console | optional, default `default`: the Temporal namespace, which must already exist on the server; the same in all three. Set the same value for a command that you run by hand and that reaches Temporal (index, retention, creator access) |
| `AGENTOS_PAUSE_DELIVERY` | gateway | optional, off unless `1`: hold Slack messages back from the agents |
| `AGENTOS_ALERT_CHANNEL` | worker, gateway | optional, off when unset: `<tenant ID>:<channel ID>`, the Slack channel that is told about faults, the same in both (see [Alerts](#alerts)) |
| `AGENTOS_EMBED_BASE_URL` | worker | `http://ollama.railway.internal:11434/v1` |
| `AGENTOS_EMBED_MODEL` | worker | `bge-m3` |
| `AGENTOS_KEY_SOURCE` | worker, gateway | `db`: tenant payload keys live in the database, wrapped by the master key |
| `AGENTOS_MASTER_KEY_V1` | worker, gateway | secret: the master key that wraps the tenant payload keys when `AGENTOS_KEY_SOURCE=db`; one master variable instead of one per tenant, the same in both services |
| `SLACK_SIGNING_SECRET` | gateway | secret |
| `SLACK_BOT_TOKEN` | worker, gateway, console | secret (or the variable the tenant's `secrets` block names) |
| `NOTION_TOKEN` | worker, gateway, console | secret (or the tenant's own variable) |
| `NOTION_WEBHOOK_VERIFICATION_TOKEN` | gateway | secret, optional local override; leave unset so the token lives in the database |
| `ANTHROPIC_API_KEY` | worker | secret, for the Anthropic provider |
| `QWEN_API_KEY`, `QWEN_BASE_URL` | worker | secret and endpoint, for the Qwen provider |
| `AGENTOS_LLM_PROVIDER`, `AGENTOS_MODEL` | worker | `qwen`, `qwen3.7-plus`: the hosted chat model. The worker refuses to start when the model has no entry in `config/prices.yaml` (shipped prices: `qwen3.7-plus`, `bge-m3`) |
| `SLACK_CLIENT_ID`, `SLACK_CLIENT_SECRET` | console | secrets; sign-in needs both, plus `AGENTOS_CONSOLE_URL` |
| `AGENTOS_CONSOLE_URL` | console | `https://${{RAILWAY_PUBLIC_DOMAIN}}`: the exact public base URL; the Host and Origin allowlists are built from it |
| `AGENTOS_INSTALL_BLOCKED_TEAMS` | console | optional: Slack team IDs that may never install |
| `AGENTOS_OPEN_INSTALLS`, `AGENTOS_OPEN_INSTALL_CAP_USD`, `AGENTOS_OPEN_INSTALLS_PER_DAY`, `AGENTOS_OPEN_INSTALL_MAX_CHUNKS` | console | optional, off unless the first is `1`; then all four (see [Open installs](#open-installs)) |
| `AGENTOS_CUSTOM_CONNECTORS` | console, worker | optional, off unless `1`; the same value for both (see [Systems a customer connects itself](#systems-a-customer-connects-itself)) |
| `AGENTOS_TRIGGERS`, `AGENTOS_TRIGGER_RUNS_A_DAY`, `AGENTOS_TRIGGER_LIMIT_USD`, `AGENTOS_TRIGGER_ORG_LIMIT_USD` | console, worker ; gateway the first, for Notion's webhook, with `AGENTOS_EVENT_TRIGGERS` | optional, off unless the first is `1`; the same values for both (see [Work agents do by themselves](#work-agents-do-by-themselves)) |
| `AGENTOS_EVENT_TRIGGERS` | console, worker; gateway for Notion's webhook, with `AGENTOS_TRIGGERS` | optional, off unless `1`, and then only with `AGENTOS_TRIGGERS=1`; the same value for both (see [Work that starts when something happens](#work-that-starts-when-something-happens)) |
| `AGENTOS_PARTNERS` | console, worker | optional, off unless `1`; the same value for both (see [Agents that ask other agents](#agents-that-ask-other-agents)) |
| `AGENTOS_DECISIONS` | console, worker | optional, off unless `1`; the same value for both (see [What a decision affects](#what-a-decision-affects)) |
| `AGENTOS_OWN_ASSISTANT`, `AGENTOS_OWN_ASSISTANT_CALLBACKS` | console | optional, off unless the first is `1` (see [A person's own assistant](#a-persons-own-assistant)) |
| `NOTION_OAUTH_CLIENT_ID`, `NOTION_OAUTH_CLIENT_SECRET` | console | secrets, optional (the grant picker) |
| `GOOGLE_OAUTH_CLIENT_ID`, `GOOGLE_OAUTH_CLIENT_SECRET` | console, worker | secrets, optional, both or neither (sign in as the agent's Google account, D-53; the worker trades the stored sign-in with them) |
| `OLLAMA_MODELS` | ollama | `/data/models` |
| `RAILWAY_RUN_UID` | temporal | `0`: the only service that runs as root (see below) |

**Pausing delivery.** While `AGENTOS_PAUSE_DELIVERY` is on, the gateway stores
Slack messages in Postgres and nobody gets an answer. The gateway reads the
setting when it starts, so delivery resumes when you restart the gateway without
it. On Railway, removing the variable redeploys the service. The gateway then
delivers each stored message once, in order within its
thread. The pause does not hold back clicks, Notion page events, channel-sharing
events, or the nightly schedules.

**Payload keys** follow [Payload keys on a host without files](#payload-keys-on-a-host-without-files):
`AGENTOS_KEY_SOURCE=db` on the worker and the gateway and one shared
`AGENTOS_MASTER_KEY_V<n>` variable. Each tenant's key is a database row
wrapped by the master key, made by `python -m agentos.tenant_keys create
<tenant_id>` (or by the install, once it exists); rotation adds a row, and a
new master version is a new variable with the old one kept. There is no key
directory, no volume and no variable per tenant.

**The Notion webhook token** lives in the database, encrypted with the
tenant's payload key, so the gateway needs no token directory. Follow
[Notion webhook](#notion-webhook-optional): after the handshake, print and
confirm the pending token with `python -m agentos.notion_webhook show --tenant
<tenant_id>` and `python -m agentos.notion_webhook confirm --tenant
<tenant_id>`, run where the tenant's payload key variables are set. Leave
`NOTION_WEBHOOK_VERIFICATION_TOKEN` unset: while it is set the handshake is
refused and events are verified against the variable instead of the database.

Migrations run as the worker's pre-deploy command,
`python scripts/migrate.py --set-app-password`, before the worker starts; it
creates the app role with `AGENTOS_APP_DB_PASSWORD` and applies what the
database lacks. The first deploy needs nothing else: on an empty database the
script builds the whole schema from `scripts/init_db.sql` and records every
migration as applied, so one command brings a fresh Railway Postgres current.
A release can start all services at once. The gateway and console wait up to 210
seconds, checking every 2 seconds, for the migration to be applied (a database that does
not answer yet counts as not ready), and do not answer `/healthz` while they wait, so a
change that adds a migration needs no deploy order and no manual redeploy. If the schema
is still behind after the wait they exit, naming the missing migrations.

**Temporal server on Postgres.** `temporal-server` is a Temporal server that
keeps its data in the postgres service, in the databases `temporal` and
`temporal_visibility`. Nothing uses it until `AGENTOS_TEMPORAL_ADDRESS` points
at it (`temporal-server.railway.internal:7233`); the `temporal` service is the
one in use. Its pre-deploy command, `prepare.sh`, connects as the owner role and
makes the `temporal` role, sets that role's password, makes the two databases
and brings their schemas to the version of the image. It is safe to repeat, and
of two copies that run at once one waits for the other. It drops and remakes a
database that was left half made, but never once a server has written to
`temporal`. The server makes the namespace `default` (closed work kept 7 days)
when it starts. To raise the version, change both image tags in
`deploy/temporal-server/Dockerfile` together, one minor version at a time, right
after a backup of the `postgres-data` volume: a schema upgrade that is cut off
does not repair itself, so restore that backup. Do not change
`AGENTOS_TEMPORAL_DB_PASSWORD` while the server is in use: the pre-deploy
command sets the new password while the running server still has the old one.

Volumes are declared in `.railway/railway.ts`: `postgres-data`,
`temporal-data` and `ollama-models`. Railway mounts a volume root-owned. The
temporal image runs as the non-root `temporal` user, so that service alone
sets `RAILWAY_RUN_UID=0` to run as root and write its `/data` volume. The app
image stays non-root and mounts no volume: payload keys are variables and the
webhook token is in the database.

Health checks: the gateway and the console answer `/healthz`; the console's
`/healthz` bypasses its Host guard, so Railway's `healthcheck.railway.app`
probe passes. The console binds `0.0.0.0` only with sign-in configured, and
refuses a development-default database password off loopback. At the first
deploy, check the console's Host rule behind Railway's proxy: with sign-in
configured the Host and Origin allowlists come from `AGENTOS_CONSOLE_URL`, so
a request whose `Host` header is the public domain must be accepted and a
foreign one refused. No code change is planned for it.

The hosted services do not read the agent YAML at run time: tenants and agents
come from the database. `config/agents.yaml` ships in the image (the default of
`AGENTOS_CONFIG`) for the one-time imports, `python -m agentos.tenant_store
import` and `python -m agentos.agent_store import`.

### Releases

Every service deploys from the `deploy/prod` branch, never from `main`, so
merging work into `main` deploys nothing. Each release is a pull request from
`main` into `deploy/prod`, merged on GitHub;
every service then builds and deploys that commit. The local pre-push hook
allows only feature branches, so the branch is never pushed from a checkout.

A release that adds a migration needs no deploy order: the gateway and console wait
for the worker's pre-deploy command to apply it (see step 5).

### Logs

`railway logs --service <name> --lines 200` prints one service's recent runtime
logs without streaming; `--build` shows the build logs and `--latest` the latest
deployment even when it failed ([logs](https://docs.railway.com/cli/logs)).

### Backups

**Postgres, logical.** `pg_dump` runs inside the postgres container and streams
to a local file; no password is printed
([ssh](https://docs.railway.com/cli/ssh)):

```bash
railway ssh --service postgres -- pg_dump -U agentos -d agentos --no-owner --no-privileges > "agentos-$(date +%F).sql"
```

Restore into an empty `agentos` database (a fresh postgres service or volume):

```bash
railway ssh --service postgres -- psql -U agentos -d agentos -v ON_ERROR_STOP=1 < agentos-YYYY-MM-DD.sql
```

The dump holds tenant data: keep it access-controlled, and never commit it.
It does not contain the Temporal server's databases (`temporal` and
`temporal_visibility`); the volume backup of `postgres-data` does.

**Volumes.** Railway backs up mounted volumes: the service settings' Backups tab
schedules daily (kept 6 days), weekly (27) or monthly (89) backups and lists
manual ones ([backups](https://docs.railway.com/volumes/backups)). Enable daily
backups on `postgres-data` and `temporal-data`; `ollama-models` holds only
re-pullable models. Restore from the same tab: Restore stages a new volume
mounted at the same path, and Deploy completes it. A restore stays within the
same project and environment, and wiping a volume deletes its backups.

**Temporal, portable copy.** The dev server's state is the SQLite file
`/data/temporal.db`. The volume backups above cover it (the feature explicitly
includes SQLite files). For a local copy, stop the service first so the file is
not being written:

```bash
railway down --service temporal        # removes the latest deployment; the service stays
railway volume files --volume temporal-data download /temporal.db "./temporal-$(date +%F).db"
railway redeploy --service temporal
```

([down](https://docs.railway.com/cli/down),
[volume](https://docs.railway.com/cli/volume),
[redeploy](https://docs.railway.com/cli/redeploy)).

### Cost

`railway usage` shows the workspace's current and estimated bill; `railway usage
projects --project agent-architecture` breaks it down per service (CPU, memory,
egress, volume, backup) ([usage](https://docs.railway.com/cli/usage); the
dashboard view: [project usage](https://docs.railway.com/projects/project-usage)).
What dominates: Ollama's memory (the `bge-m3` model stays loaded), the Postgres
and Temporal volumes, and seven always-on services. A spend alert and a hard
limit: `railway usage limit set --target workspace --soft 75 --hard 125`.

### Local runs

The quick-tunnel steps stay only for local runs: see [Slack tunnel and live
checks](#slack-tunnel-and-live-checks) and [local-run.md](local-run.md). Hosted,
the gateway and console URLs are fixed, so the Slack settings are entered once.

## Tests

The tests use fakes only (a scripted LLM, a fake Slack, a fake Notion and
in-memory stores) plus Temporal's time-skipping test server, which downloads a
test-server binary on first use. They never call Claude, Slack or Notion.

```bash
uv run pytest tests/core/test_ids.py tests/core/test_config.py \
  tests/connectors/test_notion_connector.py tests/core/test_conversation_workflow.py \
  tests/core/test_task_workflow.py tests/core/test_gateway.py -v
uv run ruff check . && uv run ruff format --check .
```

The `pg` tier in `tests/pg/` runs the SQL (policies, grants, triggers, every store,
`init_db.sql` against the migrations, `scripts/migrate.py`) against the Postgres that
Compose publishes on 127.0.0.1:55432. It builds throwaway databases named
`agentos_test_<pid>_<n>`, drops them at the end, touches no other database and no
password, and skips itself when the server is down (`AGENTOS_PG_TESTS_REQUIRED=1` makes that
a failure). The owner connection is
`AGENTOS_PG_TEST_OWNER_URL` (default `postgresql://agentos:agentos@127.0.0.1:55432/postgres`).

```bash
uv run pytest tests/pg -v -m pg
```

Every pull request runs the same checks on GitHub (`.github/workflows/ci.yml`): lint, the
suite in six shares (`scripts/run_test_shard.py`), the `pg` tier and the replay fixtures. No job
uses a secret. **CI passed** is the one result to require on `main`.

## Knowledge: indexing and search

An agent with a Notion page grant (`grants.notion.pages`) can answer from every
page under that page; an agent with a Drive grant (`grants.drive`) can answer
from every file under the granted folder or shared drive, or from the one
granted file. Index them first, with the worker running (the worker does the
reading and embedding; the command only asks Temporal to start it):

```bash
uv run python -m agentos.index_knowledge             # one run per granted scope, now
uv run python -m agentos.index_knowledge --wait      # ... and print a summary per run
uv run python -m agentos.index_knowledge --schedule  # nightly runs at 03:00 UTC
uv run python -m agentos.index_knowledge --confirm-gone  # see "A page that cannot be read"
```

Indexing calls the embeddings endpoint, so it **spends embedding credit**;
pages and files whose content has not changed since the last run are not
embedded again. Two agents granted the same page or Drive folder share one run.
The worker ensures one nightly schedule (03:00 UTC) per wanted scope (D-56)
automatically, at start-up and on its refresh when a tenant's wanted scopes change
(D-42); `--schedule` is a manual repair that creates or updates one schedule per
wanted scope, Notion and Drive alike, and deletes the schedules and stored pages
of scopes that are no longer wanted. Pages removed from the tree or trashed are removed from
the index on the next run; the Drive walk's rules are in "Drive knowledge"
above.

What is indexed, how pages that cannot be read are treated, how a webhook refreshes a single page
and how a search is checked and cited are in [architecture.md §6](architecture.md#6-knowledge-retrieval).
A scope whose granted page is gone is reported to the agent's creator; to delete its index sooner
than three nightly runs, run `uv run python -m agentos.index_knowledge --confirm-gone` (add
`--tenant` for one tenant).

### Search log and the Searched line

Every completed `search_knowledge` call logs one line, `search_knowledge returned`, with the tenant
and agent IDs, the number of granted scopes (`scopes`), the candidate hits (`hits`), how
many the distance cut-off dropped (`dropped`), how many passages were kept (`kept`), and
each kept page's ID and best distance (`pages=<page id>:<distance>,…`). It carries no
titles or passage text. It tells a search that found nothing from one whose passages the
answer did not cite. `hits` can exceed `dropped + kept`: hits whose page fails the live
re-check, or beyond the per-page and per-search passage caps, are not counted in either.

An answer that cites its passages gets the Sources line. When a turn's searches returned
passages but the answer cites none of them (after one retry that asks the model to cite, for a turn whose text is stored), the reply instead shows a Searched line naming
up to three of those pages, nearest first, built from the same stored page metadata and
only scopes still granted to the agent. A turn whose searches returned nothing shows no
footer. The Searched line is behind the `searched-footer` patch marker, so histories
recorded before it replay unchanged.

When a search in a turn could not check a source, the runtime itself adds one line for that
source under the answer, "Notion could not be checked, so this answer does not use it."
(or "Google Drive ..."), whether or not the answer cites anything.

### Upgrading an existing index

Migration `021_knowledge_health.sql` adds what each page row records (embedding model,
last-edited time, parent, ancestors, sub-pages) and the scope-health table. Apply it as the
owner role like the others, then run `uv run python -m agentos.index_knowledge --wait` once:
until a page row is read again it has no recorded embedding model, so searches skip it. That
first run reads every page but embeds none, because the content has not changed.

```bash
docker compose exec -T postgres psql -U agentos -d agentos < scripts/migrations/021_knowledge_health.sql
```

### Keeping the index fresh

Migration `046_knowledge_reads.sql` adds when each agent version last changed and the
`knowledge_reads` table (content is read when chosen, D-56). Apply it as the owner role before
starting the new worker and console; it starts no reading of content already stored.

Migration `047_draft_changed_by.sql` adds who last changed each agent version (D-58). Apply it
as the owner role before starting the new console; it changes no existing row, and the previous
release keeps working beside it.

Migration `049_earlier_pickers.sql` keeps everyone who chose a Notion page or list for an agent,
not only the last (D-60). Apply it as the owner role before starting the new worker and console;
the previous release keeps working beside it.

Set up the Notion webhook (above) to refresh a page within about 30 seconds of an edit. The
nightly run (its schedule is ensured automatically, D-42) remains the backstop for anything
the webhook misses.

### Local embeddings with Ollama

To embed on your own machine instead of a hosted endpoint:

1. Install the Ollama app. The Homebrew build may lack the runner `bge-m3` needs.
2. Run `ollama pull bge-m3`.
3. Export `AGENTOS_EMBED_BASE_URL=http://localhost:11434/v1` and
   `AGENTOS_EMBED_MODEL=bge-m3`, then restart the worker. No key is needed, and
   the Qwen variables are not used for embeddings.
4. Changing the embedding model re-embeds every page on the next run, because
   the content hash includes the model name. Until a page is re-embedded its
   old chunks are never searched.

## Agents in the database

The lifecycle of agent versions (draft, pending, published, superseded), how a published version is read and how grants apply are in [architecture.md §5](architecture.md#agent-versions-roles-and-publishing).

A definition has the shape of one agent block in the YAML file and is parsed by the same code, so it is validated the same way. The front-door rules (a specialist exists, is not a front door itself, is listed once) hold for a tenant's published set: a publish or import that would break them is refused.

`max_writes_per_turn` in a definition (a whole number from 1 to 10, default 2) is how many writes one model reply may start; what happens to the rest is in [architecture.md §3](architecture.md#turn-loop-conversationworkflow).

```yaml
max_steps: 6
max_writes_per_turn: 2   # optional
```

A thread handed to a specialist is remembered in the `threads` table (migration `025`), which also adds `owner_pings`.

Tenant settings stay in the YAML file: `tenant_id`, `slack_team_id`,
`default_agent`, `channels`, `notion_workspace_id` and `secrets`. The worker and
the gateway refuse to start if `default_agent` or a channel names an agent with
no published version.

The import copies each YAML agent that has no row yet in as a published version
1 (`import:yaml` is the creator and approver). Running it again skips each
agent that exists and names it. **After the import, editing the `agents`
section of the YAML file changes nothing**: the database is the source.
`check_grants` reads the database, not the YAML file: run it with `--tenant` and
`--agent` on a draft to get a grant's property IDs before publishing (`--version`
picks another version).

A version published after the worker started that adds a Notion page grant
needs no restart for its schedule or its grant check: the worker's refresh
applies the index schedule on its next pass (about 5 seconds), and the health
refresh checks the new version at once. Known gap: a worker started with no
page grants has no embedder and does not run the indexing workflows until it
restarts, so restart it once when a deployment's first page grant is published.

## Members and roles

The roles, and what each may do, are in [architecture.md §5](architecture.md#agent-versions-roles-and-publishing).

The first admins come from the tenant YAML file:

```yaml
admins: [U0123ABCD]   # Slack user IDs
```

An admin listed there is always an admin, and nobody can remove or demote them
through the app. Other admins and the creators are added by an admin and stored
in `members`; the app role can delete rows there, and the audit log keeps the
record. **A tenant with no `admins` can publish nothing**, because only an admin
can publish.

A refused control-plane action is not audited; the refusals that are (`audience_refused`, and a refused write recorded as `approval` then `write` with an error) are listed in [audit-events.md](audit-events.md). Run `uv run python scripts/migrate.py` on an existing database.

## Audit log

What the audit log records, and how it is kept append-only, is in [architecture.md §10](architecture.md#10-data-and-storage). Audit rows are exempt from retention: they are kept until someone removes them outside the app.

Every event kind, what it records and how to read it: [audit-events.md](audit-events.md).

Print a tenant's events, newest first, as JSON lines:

```bash
uv run python -m agentos.audit --tenant acme --limit 50
```

## Control-plane API

A JSON API for agents, versions, members and the audit log, in a process of its
own. It is not part of the gateway, and it listens on this machine only:

```bash
AGENTOS_CONTROL_ACTOR=U0123ABCD uv run python -m agentos.control_api   # 127.0.0.1:8100
```

The API refuses browser cross-site requests (a foreign `Origin` or
`Sec-Fetch-Site`), any `Host` header but its own loopback address and port, and
any write that is not `application/json`.

**Without sign-in configured, never point a tunnel at this port**, and do not add
it to `docker-compose.yml` (a container binds `0.0.0.0`). The process then exits
unless the host is `127.0.0.1`, `::1` or `localhost`; no flag overrides that. It
also exits without `AGENTOS_CONTROL_ACTOR`, your Slack user ID: every request acts
as that user, and nothing in a request (header, query or body) can change it. The
grant check and publish read Notion with each tenant's own token: the encrypted
credential row once an admin has connected Notion in the console, else the variable
the tenant's `secrets.notion_token_env` names (`NOTION_TOKEN` by default). A tenant
with neither fails its own check or publish with a message naming the variable; the
process starts and serves the tenant Slack-only. With
[sign-in configured](#web-console) the process may bind more widely and every
request acts as the signed-in user instead. What the user may do comes from their role in the
tenant named in the path (`/tenants/<tenant id>/...`), decided by
`ControlPlane`: 403 when the role does not allow it, 404 for an unknown tenant,
agent, version or member, 409 for a wrong state (publishing a draft or a stale
version, adding an existing member), 422 for an invalid definition or request.

| Request | Does |
|---|---|
| `GET /healthz` | liveness, no identity |
| `GET /tenants/{t}/me` | your user ID and role |
| `GET`, `POST /tenants/{t}/agents` | list agents; create one as a draft (`{agent_id, definition}`) |
| `GET /tenants/{t}/agents/{a}/versions[/{v}]` | versions, newest first; one version |
| `POST /tenants/{t}/agents/{a}/drafts` | new draft (`{from_version?, replaces?}`): 201, or 200 with the version already open. `replaces` (`{version, base_sha256}` of that open version) makes a new draft in its place; 409 if it changed since |
| `PUT /tenants/{t}/agents/{a}/versions/{v}` | replace a draft (`{definition, base_sha256}`, the hash from the version you read); 409 with `changed_by` and `changed_at` if it changed since |
| `POST .../versions/{v}/submit` | submit a draft (`{base_sha256}`, the hash from the version you read); 409 as above if it changed since |
| `POST .../versions/{v}/withdraw`, `reject`, `publish` | lifecycle |
| `GET .../versions/{v}/review` | what the version changes about access, for its editor or an admin: `changes`, `widens`, `reach`, `access_sha256`, `published`, and for an admin the live grants |
| `POST .../versions/{v}/check-grants` | check the version's Notion database grants against Notion |
| `GET`, `POST /tenants/{t}/members`; `PATCH`, `DELETE .../members/{user}` | members |
| `GET /tenants/{t}/budgets` | budgets against this month's spend: the organisation line (admins) and the agents (a creator sees their own); `platform` (admins) only when the workspace has a platform limit |
| `GET /tenants/{t}/switches`, `PUT`, `DELETE /tenants/{t}/switches/{agents/a, all-agents, connectors/{c}, writes}` | kill switches; see [Kill switches](#kill-switches); changes are admins only |
| `PUT`, `DELETE /tenants/{t}/budget`; `PUT`, `DELETE /tenants/{t}/agents/{a}/budget` | set or raise (`{amount}` in dollars, at most two decimals) or remove the organisation or an agent budget; admins only |
| `GET /tenants/{t}/usage?month=YYYY-MM` | usage and cost by agent, team and model for a UTC month (default the current one); a creator sees only their agents |
| `GET /tenants/{t}/audit?limit=&before=` | audit log, newest first |

`publish` takes the hash of the version you read (`{"definition_sha256": "..."}`, the
`definition_sha256` of the version record) and is refused with 409 when the version carries
another, which a withdraw, an edit and a resubmit under the same number produces; a
publish without it is refused with 422. Read `GET .../versions/{v}/review` first and send
two more fields from it: `reviewed_published` (its `published`, required) and
`reviewed_access` (its `access_sha256`, which names what you were shown: what the version
widens, and `reach`, where it will answer). When `widens` is true, `acknowledge_widening: true`
is needed as well. If either is no longer what that review said, the answer is 409, also for a
version that widens nothing: read the review again. A caller that leaves `reviewed_access` out
is still accepted when both follow from the version and the published one alone. It is refused
with 409 when they also depend on other agents or the workspace's channels: when the version or
the published one has no `audience` of its own, or hands over to an agent that will then answer
in more places. A version withdrawn and submitted again while the publish runs is refused with
409, even unchanged. The publish runs the grant check next (with the tenant's
Notion token) and is refused with 409 and the problems while any database or page grant has one (a
page must be readable and not in the trash). If Notion cannot be read right now
(a network error, a rate limit, a server error) the answer is 502 and nothing is
published. A new page grant gets its index schedule on the worker's next refresh
pass (about 5 seconds), with no restart (D-42). The audit log is paged by `seq`: pass the previous page's
`next_before` as `before`; `limit` is capped at 200. A write may carry an
`Idempotency-Key` header: a retry with the same key, path and body records one
audit event (the change itself is refused the second time, with 409).

## Agent audiences

An agent version can say who may use it and where:

```yaml
audience:
  channels: [C0123ABCD]          # channels the agent may answer in
  dm: everyone                   # or: {user_groups: [S0123ABCD]}
  guests: false                  # true lets single and multi-channel guests in
```

Edit it in the console with the rest of the definition; a change is a new version that an admin publishes. A definition without `audience` keeps working. What counts as a person, what a refused user sees, how the publish confirmation works and the API form of it are in [architecture.md §5](architecture.md#deployment-and-audience).

A channel that the tenant file's `channels:` maps to an agent must be in that agent's audience. Publishing, and starting the worker, refuse it otherwise.

**In the Slack app** (api.slack.com/apps), before the first run with audiences:

1. OAuth & Permissions → Scopes → **Bot Token Scopes**: add `channels:read`, `groups:read`
   and `usergroups:read`. `users:read` is already there.
2. **Reinstall the app** to the workspace (adding a scope does not take effect until you do),
   then export the new bot token to the worker and to the console process.

The console process now also reads each tenant's Slack bot token (the variable
`secrets.slack_bot_token_env` names, `SLACK_BOT_TOKEN` by default) to count the people; a
tenant without it can't publish until it is set.

### Audience changes are watched

An agent is paused in a channel when the channel is shared with another organisation
(Slack Connect). What a paused channel shows, how pending approval cards are stopped and how an
owner resumes are in [architecture.md §5](architecture.md#audience-changes-are-watched).

> **Untested live.** This pause is covered by the automated tests only. It has not been
> run against a real Slack Connect channel, which needs a paid Slack plan on both sides.

The pauses need migration `013` (a new install gets the table from `scripts/init_db.sql`;
run it before the worker and the gateway restart, or the audit insert for a pause is
refused). It also keeps the audit kind `budget_set`, so run it after the budgets migration
when both are in use:

```bash
uv run python scripts/migrate.py
```

**In the Slack app** (api.slack.com/apps), Event Subscriptions → Subscribe to bot events,
add `channel_shared` (a channel was shared with another organisation), then save and
**reinstall the app**. (`app_mention` and `message.im` stay.) It needs the bot scopes
`channels:read` and `groups:read`, already added for audiences. The bot only hears about
channels it is a member of. `slack/app-manifest.yaml` lists the same events and
scopes.

## Slack posts land once

Slack has no idempotency key, so a retried post could appear twice. Each post carries a marker in its message metadata, and a retry that may have posted already looks the message up by that marker before posting again. The lookup reads the thread's replies, or the channel's history, from just before the first attempt on, so a long thread doesn't hide the post.

**In the Slack app** (api.slack.com/apps), before relying on it:

1. OAuth & Permissions → Scopes → **Bot Token Scopes**: add `channels:history`,
   `groups:history` and `mpim:history`. `im:history` is already there.
2. **Reinstall the app** to the workspace, then export the new bot token to the worker.

Without a scope the worker still posts: a retry that cannot look the message up posts it again
and logs `possible duplicate Slack post` with the tenant ID and key, and the log names the
missing scope once per tenant. A public channel the bot has not joined refuses the lookup the
same way. `slack/app-manifest.yaml` lists the same scopes. The weekly message about what to fix is
an exception: it is not posted again that week, and the log says `findings may have been sent`. So
are the messages of a run that lists [what a decision affects](#what-a-decision-affects).

## Where is my request? (my_tasks)

`my_tasks` answers "where is my request?" from the platform's own `tasks` table
(migration 035), with no Notion search. The task workflow records each state change
through an idempotent upsert by task ID, behind the `task-record` patch marker: a task
that was already running when the change deployed keeps its old shape and simply has
no row, so it is invisible to `my_tasks` until it ends and a new task records itself.
The row holds the item's title and link, its last known status, the listed state
(awaiting approval, filed, watching, done, failed, cancelled, untracked: the watch
ended without the item being done, so its status may be out of date), when the task last
reported, the thread it lives in, and who must still approve it (listed as
"waiting for Dana's approval") — short metadata, never conversation text.

The tool is offered only to an agent with a write grant (a Notion database or a Drive
scope) and a write action chosen (D-52), and both are checked again when the call runs:
a call the model invents for an agent without them is a tool error and lists nothing. It takes no input and lists the asker's
own tasks made through any agent in the workspace: the requester comes from the
runtime, open tasks first, then untracked ones, then newest, at most 10. A connector switch stops only that
connector's tools, so turning Notion off does not refuse `my_tasks` (the platform's
own read); an agent switch and agent health still stop it. A question asked in the
task's own thread refreshes the task at most once per turn: the first `my_tasks` call
pokes the watch through the webhook's `external_update` signal and waits for the fresh
report, and a second call in the same turn lists the store as it is. A task that
reported within 60 seconds (`POKE_GAP`) of the question is fresh already, so the poke
and wait are skipped; otherwise the watch answers the poke at most once per `POKE_GAP`,
so the question never forces a sooner poll, and the wait is bounded — a task that does
not report in time is listed as it was last recorded. A task that closed between the
lookup and the poke already recorded its final state, so the turn still answers from
the store. These two refresh rules sit behind the `my-tasks-once-per-turn` patch
marker; conversations recorded before it keep the original poke and wait on every
call. The thread link in the listing opens the channel the task's thread lives in
(Slack's universal link); a thread permalink would need the workspace's domain, which
the runtime does not store (D-37).

Nothing deletes a task row yet: retention does not cover `tasks`. The worker's start-up
wires the Postgres store (`tasks=PostgresTaskStore(pool)`); the row-level security and
grants are the same shape as the other tenant tables (SELECT, INSERT, UPDATE for the
app role).

## Approval policy (low-risk actions)

Every write asks the requester to approve before it runs, unless an admin turned
approval off for that low-risk action (D-43). The manifest's `low_risk` flag marks
which actions may be relaxed — today Notion's `add_comment` and Drive's `suggest_edit` (not `suggest_doc_edit` or `replace_slide_text`, which always ask);
loading refuses the flag on any create, append or replace. The policy is one row per tenant and
action in `approval_policies` (migration 040): `requester_approval` (the default,
also for an action with no row) or `none`. An admin changes it in the **Approvals**
section of the settings page, audited as `policy_change`; the worker reads it on
the next comment task, with no restart.

With the policy `none`, a comment runs without a card only when the item was filed
by the requester: the task reads the platform's own records — the created page's
link to the task that created it (`task_links`) and that task's requester — never
the model's word for it. The comment then runs as soon as its draft is resolved,
through the same agent-effect gate and the same exactly-once lease as an approved
comment, audited as `write` with outcome `policy`, no approver and no `approval`
row. The thread line reads "Commented on '<item>' (<link>) (no approval needed:
your admin's setting)." A switch that covers the write still stops it (the thread
says why, audited `write` with `error`). In every other case — the default policy, an
item the requester did not file, an item with no creating task, any create, the
nudge's comment — the card shows as before. The new workflow commands sit behind
the `approval-policy` patch marker; tasks recorded before it keep showing the card.

A suggested edit to a Doc section (`suggest_edit`, D-54) is the second low-risk action.
With its policy `none` the task puts the suggestion in the Doc at once, with no card and
no condition on who filed anything: the Doc grant, the shape checks, the
pending-suggestion refusal and the revision lock still apply, and the Doc's owner still
accepts or rejects it. The thread says it was suggested without an approval card, as the
admin set; the audit outcome is `policy`. The marker is `suggest-approval-policy`.

## Who else must approve

An admin can name a person or a Slack user group who must approve an agent's changes after the
person who asked, for every change or for one kind. It is part of the agent's definition
(`approval.approvers`), set on a draft under **Who else must approve**, reviewed and published like
the rest. A creator sees it and can't change it, by the page, an import or their own assistant.

- After the requester submits, that person, or each member of the group, gets a card in their
  direct messages with **Approve** and **Decline**. The first answer settles it. Decline asks for a
  reason, which the requester reads in the thread. The write runs only after both said yes, also
  for an action whose approval is turned off.
- An approver is an active, full member of the workspace: never a guest, a bot, somebody from
  another workspace or the requester. That is asked of Slack at each click and again before the
  write. A change that nobody else could approve is refused in the thread, without a card. A group
  may have at most 50 members besides the requester.
- Both approvals share one window, `expires_after_hours`. The requester's part ends 24 hours
  before it does, or halfway through a window shorter than 48 hours. The approver gets one
  reminder halfway through what is left.
- Naming another approver while a request waits closes the old cards and asks the new person;
  naming nobody lets the requester's yes count. After three changes the request ends.
- When Slack can't be asked, a click waits and is tried again until the window ends. After a lost
  connection both approve again.
- The reason is kept in `approval_reasons` and purged with `messages_days`. Tasks recorded before
  the `second-approver` patch marker never ask a second person; if one must approve now, their
  write is refused and the requester is told to ask again.
- It needs migration `055` (a new install gets it from `scripts/init_db.sql`).

**Going back to an earlier release.** The release before this one refuses to load an agent whose
definition names an approver, and with it that tenant's agents. So nothing is written without the
second approval, but the agents don't answer. Remove the approvers from every agent, and publish,
before going back.

## Nudge the assignee

A watched item that has not moved for `stale_after_days` posts its "No movement" line with a
**Nudge the assignee** button (D-41). One click by the requester — the button carries a nonce
only the watch accepts, from the requester alone — drafts a nudge and sends one approval card
previewing both effects exactly: the comment on the item, and a DM to the assignee
("<requester> asked me to check on '<item>'", the item link, the approved text; nothing else
from the conversation). Submit / Edit / Cancel work as on other cards; an edit changes the text
both effects carry. The nudge is never low-risk: it always shows a card. Nothing runs without
approval, and what was approved is what runs.

On approval the comment posts first, then the DM, each exactly once (the comment through the
reference-marker-and-lease path, the DM through the Slack post path with its metadata marker and
history lookup in the DM channel). A DM that fails after the comment is reported in the thread
("Commented on '<item>', but I couldn't DM the assignee." when Slack refused it or nothing was
sent; "..., but I couldn't confirm whether the DM was sent." when an answer was lost or
unreadable); the comment is never retried. Both
effects pass the agent-effect gate: an agent turned off, unavailable, a paused channel or a lost
audience before the write cancels both, as for other writes. A nudge that ran restarts the stale
clock from the nudge, so a later stale period can offer again. One offer per stale period; a
declined, expired or failed nudge spends it, and a spent offer (clicked, prepare failed, nudge
done) drops its button from the stale notice, best-effort. The watch keeps polling while the card
waits (the nudge is a child task), and the nudge records its own row in `tasks`.

**In the agent definition**, the assignee is an optional people property per database grant,
mapped like the other roles (first person only):

```yaml
grants:
  notion:
    databases:
      - id: <database id>
        name: IT requests
        properties:
          # ...title, status, done_values, requested_by, request_id...
          assignee: Assignee
        property_ids:
          # ...the other four IDs...
          assignee: <property id>   # agentos.check_grants prints it
follow_up:
  nudge: true        # default; false offers no nudge
  max_nudges: 2      # default; 0 to 10, nudges one task may run
```

The fallbacks are decided in the card text, never by the model: no assignee property or an empty
one → a comment without a mention; an assignee with no Slack match → a comment with a plain-name
mention and no DM; the assignee is the requester → no button at all. A configured assignee
mapping is checked like the other roles (a people property, an ID configured), but a broken one
disables only the nudge, never the agent: it is reported in the console's grant check and the
health log, and the nudge then treats the mapping as absent (a comment without a mention).
Adding the mapping is a widening the publish approver acknowledges.

**Maintainer steps:**

1. **Notion integration capability:** the DM match reads the assignee's email, which needs
   "Read user information including email addresses" on the integration (Notion → Settings →
   Connections → the integration → Capabilities). Without it the nudge still works as a
   plain-name comment with no DM — the fallback, not an error.
2. **Slack scopes:** `users:read.email` (the email lookup) and `im:history` (the DM's
   exactly-once lookup) are already in `slack/app-manifest.yaml`; an app installed from the
   current manifest needs no change. An older app missing them: add the scopes and reinstall.

Audited as one `approval` (tool `nudge`) plus one `write` per effect (`nudge_comment`,
`nudge_dm`); a decline or expiry as `approval_closed`. A DM Slack refuses for good (a gone
channel or user, an inactive account) records its `write` as `error` and is not retried. All new
workflow commands sit behind the `nudge` patch marker: a task already watching when this deployed
keeps its old shape (one plain stale line, no offer) until it ends.

## Answer feedback

Every final answer carries two small buttons, 👍 and 👎, under the text. Notices, approval
cards, the not-set-up reply and the fixed off / unavailable / budget replies carry none.

- One vote per person per answer, changeable: a second click replaces the voter's earlier vote
  and clears any reason it carried. Another person's vote is separate.
- The voter is the Slack user of the signed click, never a field of the button or the model.
  The button names the answer (its conversation ID and message ts) and the agent and version
  that answered; a click naming another tenant's conversation is refused.
- A 👎 opens a small modal for an optional one-line reason (at most 300 characters). Submitting
  or dismissing keeps the vote; a reason attaches only while the vote is still a 👎.
- The vote is acknowledged to the voter alone ("Thanks — noted."). In a direct message the
  answer itself is updated: the chosen button is highlighted and the line appears under the
  buttons, both of which stay usable. In a channel, where others see the answer, it is an
  ephemeral message, which is also the fallback when the update fails. Nothing is posted in
  the thread. Every click is audited as its own `feedback` event — the vote
  and the agent, never the reason text — and the vote and its event commit in one transaction, so
  a failed audit write leaves no vote behind and the clicker is told to try again.
- No model call and no connector call: the gateway records the vote in `answer_feedback`
  (migration 036) directly, without a workflow. Feedback is the user's action, not the agent's,
  so the kill-switch gate does not apply (D-38).
- An answer posted as a new message (after a dropped progress edit) is posted first and edited
  once more to add its buttons. That edit is best effort: if it fails, the answer stays as posted,
  without buttons, and is still recorded.

Votes follow the tenant's `tool_outputs_days` retention: the nightly purge deletes votes older
than the limit, the reason text with them. The reason is the only free text the feature stores.

## Web console

The same process serves web pages for agents, versions, members, usage, the audit log
and each agent's feedback, behind Sign in with Slack. The pages call the same
`ControlPlane` methods as the JSON API, so a user's role in the tenant decides what they
can do in both. The console is off unless sign-in is configured.

The pages call the same `ControlPlane` methods as the JSON API. Who sees what, the browser guard, the session cookie and the error pages are in [architecture.md §5](architecture.md#control-plane-and-console).

A publish or a resume refused for a missing audience confirmation shows a sentence a
person acts on — "Tick 'I confirm these people may see what this agent can access'
(4 people: 1 guests, 1 from other workspaces) and publish again" — rendered from the
refusal's counts, not the API's `confirm_audience` JSON wording. The JSON API keeps its
machine-readable message.

An `audience` block that omits `dm` closes direct messages to nobody. The version page
and the diff say so plainly — "Nobody can use it by direct message" — and the page lists it under what changes.

**In the Slack app** (api.slack.com/apps, the app the gateway uses):

1. OAuth & Permissions → Redirect URLs → add `<AGENTOS_CONSOLE_URL>/auth/slack/callback`
   and save.
2. Sign in with Slack uses the OpenID scopes `openid` and `profile`. Add them under
   OAuth & Permissions → Scopes → **User Token Scopes** (not Bot Token Scopes). The
   bot scopes for sign-in are unchanged; agent audiences need three more, see
   [Agent audiences](#agent-audiences).
3. Basic Information → App Credentials: the Client ID and Client Secret.

**In the shell that runs the process** (nothing is stored in a file):

```bash
export SLACK_CLIENT_ID=...                  # the Slack app's client ID
export SLACK_CLIENT_SECRET=...              # its client secret
export AGENTOS_CONSOLE_URL=https://console.example.com   # the public base URL
export NOTION_TOKEN='<paste here>'          # the tenant's Notion key (its variable, see below)
uv run python scripts/migrate.py
uv run python -m agentos.control_api --host 0.0.0.0 --port 8100
```

The grant check ("Check Notion grants", and inside every publish) reads Notion with
the tenant's own Notion token: the encrypted credential row once an admin has connected
Notion on the settings page (below), else the variable the tenant's
`secrets.notion_token_env` names (`NOTION_TOKEN` by default, `NOTION_TOKEN_GLOBEX` in the
example above); export one per tenant as the fallback. A tenant with neither is served
Slack-only: the console starts, and that tenant's grant check fails at publish time with
a message naming the variable, until Notion is connected. The console also serves the
public "Add to Slack" page when the install is configured — see
[Slack OAuth install](#slack-oauth-install-pilot).

**Choose from Notion (optional).** A creator may grant only what their own Notion
account can see. With the picker on, "Choose from Notion" on a draft signs the creator
in to Notion, lists what their token can search, records their picks (migrations `020` and
`049`; a new install gets the table from `scripts/init_db.sql`) and adds them to the draft. A
page is granted at once; a database is set up as a request list, with questions only
where its columns are unclear (D-60). Adding a missing column or creating a list uses
the workspace's connection, which needs the **Insert content** and **Update content**
capabilities. Submit then refuses a grant that is new since the published version and
was not picked. The creator's Notion token is used once to list and is never stored.

1. In Notion (notion.so/profile/integrations), create a **public** integration. Under
   OAuth Domain & URIs add the redirect URI `<AGENTOS_CONSOLE_URL>/auth/notion/callback`.
   Copy its OAuth client ID and secret.
2. Export, in the console's shell:

```bash
export NOTION_OAUTH_CLIENT_ID=...           # the public integration's OAuth client ID
export NOTION_OAUTH_CLIENT_SECRET=...       # its OAuth client secret
export AGENTOS_REQUIRE_GRANT_PICKER=1       # optional: refuse unpicked new grants at submit
```

Setting only one of the two OAuth variables, or `AGENTOS_REQUIRE_GRANT_PICKER` without
both, stops the process at start. Without them, behaviour is as before: the admin still
sees each grant's live title and parent, a warning when the creator's label and the live
title don't contain one another as whole words once normalised, and a diff against the published version,
and must tick a box to publish a version that widens
access. For a database with a single data source (Notion's 2025 model), the live title is
the data source's title — the name people see as the database name — not the container's
title, which can differ ("New database"); one extra Notion read, rate-limited like the
rest. Run `uv run python scripts/migrate.py` for migration `020` on an existing database.

**Tenant settings (admins).** `/ui/<tenant>/settings` (the **Settings** nav link) gathers
the organisation's setup on one page. Every change is audited and picked up by every
process on its next directory refresh, with no restart.

- **Default agent and channel routing** (**Who answers first**). Choose the default agent
  among the published agents, and fix channels — picked from the channels the app is in —
  to agents, one channel at a time; the other channels stay as they are. The same
  rules as the tenant file apply: the default and every mapped agent need a published
  version, and a mapped channel must be in its agent's audience. Audited as
  `tenant_settings`. The default may also be "Pass questions to the right agent
  automatically" (the built-in assistant, and the state of a new tenant). A tenant with
  no published agent sees a "not set up" banner with the steps left (create an agent,
  publish it).
- **Approvals.** Each low-risk action the manifests declare (today `add_comment`, a
  comment on an item the requester filed, and `suggest_edit`, a suggested edit to a
  Doc section) with a switch: requester approval (the default) or no approval. With no
  approval, the comment runs without a card on the requester's own item and the
  suggestion goes into the Doc at once; every other write still shows its card. Audited as
  `policy_change`; see [Approval policy](#approval-policy-low-risk-actions).
- **Agent health.** Each published agent's status (available / unavailable), the reason
  and when the worker last checked it, read from `agent_health`; an agent no check has
  recorded shows "Not checked yet". Read-only: fix the grant in Notion or the agent's
  definition, and the next check marks it available again (see
  [What stops start-up](#what-stops-start-up-and-what-only-disables-an-agent)). The
  agents list says "Not working" beside an unavailable agent that is on.
- **Connect Notion.** With the public integration configured (the same
  `NOTION_OAUTH_CLIENT_ID` / `NOTION_OAUTH_CLIENT_SECRET` as the picker), a Notion
  workspace admin signs in and authorizes the integration for the workspace. The callback
  validates the returned workspace bot token with one cheap API call and stores it
  encrypted as the tenant's `notion` credential (migration `034`), with the workspace ID
  and name on the tenant row. The page shows the workspace, who connected it and when.
  **Reconnect** replaces the token; **Disconnect** removes it and the workspace. Both are
  audited as `connector`; the token is never in the audit row. Processes resolve the
  Notion token from the credential row first, the tenant's `notion_token_env` variable as
  fallback — the same resolver shape as the Slack bot token. No new redirect URI: the flow
  reuses `<AGENTOS_CONSOLE_URL>/auth/notion/callback`. A workspace another tenant already
  uses is refused.
- **Notion webhook verification.** Reveal the pending token once (with a Copy button),
  paste it into the Notion integration, then **Confirm** or **Clear** — the same steps and
  audit kind (`webhook_token`) as the command line, as the signed-in user. See
  [Notion webhook](#notion-webhook-optional).

**Creator feedback page.** `/ui/<tenant>/agents/<agent>/feedback` (the **Feedback** link
on the agent page) shows what went wrong with one agent's answers, for the agent's
creator and admins; another creator's agent is refused the same as one that does not
exist. Sections, newest first, each with the count of every matching row in the window:
questions the agent could not answer (a knowledge search that found nothing within the
cut-off, or the fixed no-answer text — both detected from the hashes the audit row
holds, no model call), turns that failed or hit the step limit, refused tools and grants
(a tool call that errored, or a turn refused because the agent's grant check failed),
declined or expired approvals, writes that failed, and 👎 votes with their reasons beside
the 👍/👎 totals. The window is the last 30 days by default, with 90 and 365 offered.

The page never shows who asked or who voted: no user IDs, no names, no thread links.
A question's text is shown only while retention keeps the stored message, and only for
a row whose turn stored one; otherwise the row keeps its count, date and agent version.
Each stored question row carries the question's reference (conversation and message)
beside the version, and a **Make a test case** button: one click adds the question to
the agent's next draft — its open draft, or one made from the published version when
none exists (refused while a change waits for approval) — with the expected behaviour left for the creator to choose on the version
page. Only this agent's own stored user question qualifies: a question retention has
purged, another agent's conversation, or an assistant message cannot become a case.
The reads are one indexed
query per section over the rows the worker and the gateway already write
(`audit_events`, `answer_feedback`, `conversation_messages`; migration `039` adds the
per-agent indexes): no new data collection.

**Creator test sets.** (What a decision affects is tried another way, see
[Decisions to check](#decisions-to-check).) On a draft's version page, the agent's creator and admins write
test cases: a question and an expected behaviour — answers citing a granted page, Drive
file, folder or shared drive (or anything under it), drafts
a write to a granted database, refuses, or hands off to a listed specialist (the target
must be one the draft grants or lists). Cases are stored per version and copied forward
when a new draft is made. **Run tests** runs them against the **draft** definition, not
the published one: a dedicated workflow on its own task queue (`agentos-tests`) runs each
case as a turn through the same model and read path as a real turn, with the draft's
grants and the runner as the requester in a direct message. Writes never run: when the
model drafts a write, the run records the drafted action (tool and target database) and
stops that case — no approval card, no task, nothing written, and the questions post nothing to
Slack; the person who started the run gets one message when it ends. A hand-off is recorded and stops the case too. Every case needs an expectation
chosen before a run starts, and with the picker required every grant new since the
published version must have been chosen from the creator's Notion, the same rule as at
submit. One run of a version goes at a time — a second start while one is running is
refused — and a retried start with the same request ID returns the first run. A run's
workflow has a one-hour execution timeout; a running row older than that plus ten minutes
is shown as failed on the version page and closed as failed by the next run start, so a run whose workflow died
or whose final write could not land never blocks the version.

A run spends at most **$0.20**, counted in the tenant's usage like any model call; a
check after every model step and before every case stops the run at the cap (unknown
spend stops it too), and the cases not run are reported. One call may take the run past
the cap by its own cost, the same bound the monthly budgets keep; the aggregate bound is
the monthly budgets plus one run at a time per version. Each case comes back pass/fail
with a reason (expected source not cited, wrong action, did not refuse, wrong hand-off),
shown on the version page with the run's time and spend; a refusal is the provider's
`refusal` stop reason, or a plain reply that a short extra model call judges to have
declined what was asked ("I have no information" is not a refusal, and neither is a
reply that declines but still gives it). That call is made only for a "refuses" case
ending in a plain reply, counts in the run's spend and cap, and if it fails the case is
an error. A platform stop is an error, not a refusal: a case whose turn ended at the
agent's monthly budget comes back `stopped_by_budget`, by the platform's limit
on the workspace `stopped_by_platform`, one the admin switched off
`agent_off`, and one whose access needs fixing `agent_unavailable`, so a "refuses" case
never passes on a reply the agent never chose. The run's row always closes: an uninstall
mid-run or a failure that ends the run closes it as failed. The run's question and
answer text stays in Postgres (its conversations are purged by the normal retention);
the results are references and fixed codes.

The approving admin's view of a **pending** version shows the latest run (pass/fail
counts, failures expanded) and warns when there is no run or the draft or its test cases
changed after it ran — the run records the definition and case-set hashes it ran against
(a withdraw and resubmit alone changes neither, nor does what submit reads from Google
into the definition: a sheet's columns, a template's blanks, a section's marker). Cases and runs are audited
(`test_case`, `test_run`) with references and hashes only; a run's reads write no
`tool_call` rows, so a creator's tests stay out of the feedback page. Run
`uv run python scripts/migrate.py` for migration `041` on an existing database. The
console connects to Temporal on the first run; with Temporal down a run cannot start and
its row is closed as failed, while every other page keeps working.

Sign-in counts as configured only when all three variables are set and the URL is
`https://`. The one exception is a local trial at `http://127.0.0.1:<port>` or
`http://localhost:<port>`, where cookies are not `Secure` (a browser would not send
them over plain http). A partial configuration, or any other URL, stops the process
at start. A new install gets the `sessions` table from `scripts/init_db.sql`.

To run it locally, set `AGENTOS_CONSOLE_URL=http://127.0.0.1:8100`, add the same
address plus `/auth/slack/callback` as the Slack app's redirect URL (Slack may insist
on https there; then use a tunnel), start the process with the default host, and open
that URL.

A **public URL (a tunnel, a reverse proxy) is allowed only once sign-in is
configured.** Then the process may listen beyond loopback, the fixed operator
(`AGENTOS_CONTROL_ACTOR`) is not used and nothing acts without a session, and the
`Host` allowlist is the host of `AGENTOS_CONSOLE_URL` plus loopback. Point a tunnel
at this port only in that mode. It also refuses to listen beyond loopback while the
database password in `AGENTOS_DATABASE_URL` is empty or a development default.

## Slack tunnel and live checks

The gateway is reached through a tunnel (`cloudflared tunnel --url http://127.0.0.1:8000` or `ngrok`). A quick tunnel's URL changes on every restart and it can drop after a laptop sleep or a network change, after which Slack messages get no reply. Check it before a live run:

```bash
curl -s <tunnel URL>/healthz      # expect {"ok":true}
```

If it fails, restart the tunnel and update both Slack app settings with the new URL: Event Subscriptions to `<URL>/slack/events` and Interactivity & Shortcuts to `<URL>/slack/interactivity`. Messages sent while the tunnel was down are lost and must be sent again. A changed tunnel URL also means the Notion webhook subscription must be recreated (a verified subscription's URL can't be edited): follow [Notion webhook](#notion-webhook-optional).
