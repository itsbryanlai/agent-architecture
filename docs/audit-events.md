# Audit events

The single reference for every kind of event in the audit log (`audit_events`). The kinds are
`AUDIT_KINDS` in `src/agentos/models.py`, and the same set is seeded into the `audit_kinds`
table by `scripts/init_db.sql` and the migrations. A kind that is not in both cannot be written.

Contents: [Columns](#columns) · [Conversation and tools](#conversation-and-tools) ·
[Feedback](#feedback) ·
[Writes](#writes) · [Agent lifecycle](#agent-lifecycle) · [Test sets](#test-sets) · [What to fix](#what-to-fix) · [Members](#members) ·
[Audiences](#audiences) · [Budgets and usage](#budgets-and-usage) · [Switches](#switches) ·
[Agent health](#agent-health) · [Connector health](#connector-health) ·
[Retention](#retention) · [Webhook token](#webhook-token) · [Install](#install) ·
[Uninstall](#uninstall) · [Connector](#connector) · [Tenant settings](#tenant-settings) · [Access review](#access-review) · [What the log never holds](#what-the-log-never-holds) ·
[How to read it](#how-to-read-it) · [What you see in a live run](#what-you-see-in-a-live-run)

## Columns

Every row has `tenant_id`, `seq` (insertion order, may have gaps), `at`, `kind`, `event_key`
(unique per tenant) and `outcome` (`ok`, `error`, or `policy` — a write that ran under an
admin's no-approval policy, D-43). The tables below say what the other
columns hold for each kind:

- **requester**: `requester_user_id`. **identity**: whose access was used.
- Identity is one of `agent:<agent id>` (an agent's own access, for what an agent does in a
  conversation), `user:<Slack user ID>` (a person using the console or API),
  `operator:<OS login>` (a host command), or `system:audience-watch` (the shared-channel watch).
- **agent / version**: `agent_id` and `agent_version`. A version is always present when an agent is,
  except for a budget or switch on an agent, which belong to the agent and not to one of its versions,
  and an `audience_resume` for an agent that no longer has a published version.
- **tool / target / approver / in / out**: `tool`, `target`, `approver_user_id`,
  `input_sha256`, `output_sha256`. A dash means the column is empty.
- **read**: `read`, counts and document IDs as JSON. Only `find_places` fills it.

An event key is built in `src/agentos/ids.py`. A key built from the thing that happened means a
retried activity records once. A key ending in a random value is recorded again if the caller
retries without a request ID (noted per kind).

## Conversation and tools

Work an agent does by itself has no requester: `requester_user_id` is empty in its `answer` and
`tool_call` rows, and in the `approval`, `write` and `approval_closed` rows of a change it proposed.
In all of them `conversation_id` is the run's key (`<tenant>:trigger:...`), which leads to
its row in `trigger_runs` and so to who set it up.

An agent that another agent asked has no requester either. Its `conversation_id` begins with
`<tenant>:asked:`, and the target of its `tool_call` rows is the agent that asked. The rows in
`usage_events` with the same `conversation_id` name the conversation or run it was asked in.

Written by the worker's activities, as the agent: identity is always `agent:<agent id>`, requester
is the Slack user who asked, agent and version are the ones the turn is pinned to.

| Kind | Written when | tool | target | approver | in / out | Refused or failed | Event key |
|---|---|---|---|---|---|---|---|
| `answer` | The model's final reply has been shown in Slack (a Sources line included). The fixed stop texts the model call returns as the turn's reply (agent switched off, budget reached, spend unknown) and the no-answer text record as `answer` too. Hand-off announcements, step-limit, failure and empty-message notices are `notice`, not answers; audience refusals are `audience_refused`. | - | - | - | out: hash of the text shown; in: - | Not written if the reply was not shown; the activity retries | `<conversation>:audit:answer:<placeholder ts>` |
| `notice` | A final text that is not a model answer was shown: the hand-off announcement, the step-limit notice, the failure notice or the empty-message prompt. A failure notice posted before an agent could be loaded records version 0. | why: `step_limit`, `hand_off`, `failure`, `empty_message` | - | - | out: hash of the text shown; in: - | Not written if the text was not shown; the activity retries | `<conversation>:audit:notice:<reason>:<placeholder ts or reply idempotency key>` |
| `tool_call` | A read tool ran (`search_knowledge`, a Notion read, a tool of a system the tenant connected itself) and its output was stored. | tool name | - | - | in: hash of the tool input; out: hash of the output text | Written with `error` when the tool failed, when the agent may not use it, or when the agent or the connector was switched off (the model got the off message); nothing is read then | `<conversation>:audit:tool:<tool use id>`. A read made for a question put to the agent from the console (Try, D-61) names the person who asked, the version tried and no conversation, and its key starts with the setup turn's workflow ID |
| `tool_call`, tool `ask_agent` | An agent asked another one, and its answer was stored or there was none. | `ask_agent` | asked agent's ID | - | in: hash of the tool input; out: hash of what the agent that asked was given | Written with `error` when there was no answer | `<conversation>:audit:tool:<tool use id>` |
| `tool_call`, tool `find_places` | A search for the places a decision makes wrong has ended, or was stopped: one row for all it read. `read` holds the counts (`stored_documents`, `list_rows`, `opened`) and the IDs of at most 80 documents it opened, those it read only to learn what the decision is about included. The requester is who asked for the search. | `find_places` | - | - | in: hash of the decision; out: - | Written with `error` when the search was stopped or cancelled. Not written for a test run, or when no step had begun | `<tenant>:rollout:<uuid>:audit:tool:find_places`; `conversation_id` is the part before `:audit` |
| `hand_off` | A front door hands the thread to a specialist, before the announcement is shown. Agent and version are the front door's. | - | specialist's agent ID | - | - | A hand-off the specialist's audience refuses is `audience_refused`, not this | `<tenant>:audit:hand-off:<event id>` |

## Feedback

Written by the gateway when a person clicks 👍 or 👎 on an answer — the user's action, not the
agent's (D-38). The voter is the Slack user of the signed request; the agent and version are the
ones the answer's button names. The optional reason a 👎 may carry lives in `answer_feedback`
only, never here, and is purged with that row by retention. Every click records its own event,
because the key carries the vote's time: up → down → up records three events and an identical
double click records twice (Slack does not retry clicks). The vote and its event commit in one
transaction, so a failed audit insert leaves no vote behind. Submitting or dismissing the reason
form records nothing new.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `feedback` | A person's click on an answer is recorded: 👍 or 👎, a second click by the same person replacing it. Every click is its own event | the voter / `user:<voter>` | The agent and version that answered | `feedback` | the vote: `up` or `down` | `ok` | `<conversation>:audit:feedback:<answer ts>:<voter>:<vote>:<vote time>` |

## Writes

Written when an approved write is carried out, as the agent. Requester is the person who asked;
the approver is the same person, or the second person when an admin named one who must approve
too: the `write` row then names that person, and each of the two has an `approval` row. Tool is the write tool's name
(`add_comment` for a Notion comment, `comment_on_file` for a Drive comment (D-47), `suggest_doc_edit` for
suggested edits in a Doc (D-62), whose target is the Doc's file ID, `replace_slide_text` for a changed
text on a slide, whose target is the deck's file ID, otherwise the create tool the agent's connector declares). Target is the Notion database ID for a create, the
page ID for a Notion comment or the Drive file ID for a Drive comment (after a create, the new
page ID on success).
A comment that ran under the tenant's approval policy (D-43) is written here too: its `write`
row has outcome `policy` and an empty approver, and no `approval` row precedes it — the log
alone shows it ran without approval.
A nudge (D-41) records one `approval` with tool `nudge` and one `write` per effect: tool
`nudge_comment` (target the page ID) and, when the assignee matched a Slack user, `nudge_dm`
(target the assignee's Slack user ID, out the hash of `{ts}`). A nudge with no DM records no
`nudge_dm` row. A DM Slack refuses for good (a gone channel or user, an inactive account) records
`write` with `error` and is not retried; a DM that failed after the comment with a transient error
records no row (the thread line says so).
A change an agent proposed by itself has one `approval` row, the approver's, written when the write
starts. Nothing is recorded as its card goes out, and a `write` with `ok` always names an approver.
`approval_closed` is the exception: it is written when no approved write is carried out (a decline
or an expiry), with its own tool, target and approver as its row states.

| Kind | Written when | in / out | Refused or failed | Event key |
|---|---|---|---|---|
| `approval` | The approved write starts, before anything is sent. With a second approver, the requester's row is written when that person is asked, and theirs when the write starts, each under the nonce of the card it answered. Records the exact payload that was approved. | in: hash of the approved payload; out: - | Also written for a write refused later (switch, audience, idempotency method), because the approval did happen. A write offered again after a lost connection has one `approval` per card approved | `<task>:audit:approval:<approval nonce>` |
| `write` | The write finished (or a reconciliation found it done): `ok`, or `policy` when it ran under the admin's no-approval policy (D-43). Or it was refused or failed for good: `error`. | in: hash of the payload; out: hash of `{page_id}`, `{comment_id}`, `{event_id}` or `{ts}` (a nudge DM) on `ok` or `policy`, - on `error` | Written with `error` when a kill switch covers writes or the connector, the agent was turned off, the requester left the audience, the agent no longer has the grant, the connector rejected it, Slack refused the nudge DM for good, the calendar event was changed or deleted after the card or its start has passed, or no connector manifest declares the idempotency method. Nothing was changed. `error` is not written when an earlier attempt may have sent the write. A change in a system the tenant connected itself (`x_...`) has no output hash and no row at all when its outcome is not known: the `approval` row then stands alone. Its `error` covers a request that was not sent, one the system turned down, and one the tool answered with an error of its own, after which something there may have changed. A refused policy write has no `approval` row either. | `<task>:<create, comment, append, replace, event, call or dm>:audit:write:<outcome>`; an `error` of a write offered again adds `:<approval nonce>`. Such a write can record an `error` and later an `ok` |
| `approval_closed` | The approval closed without a write: the requester or the second approver declined it, or it expired. Recorded before the card is updated. Tool is `declined` or `expired`, or `declined_by_approver` or `expired_at_approver` once the requester had approved (not the write tool's name); target is the action that was asked for (`create_item`, `append_row`), empty on rows from before it was recorded; the approver is whoever declined, empty on an expiry. Why the second approver declined is in `approval_reasons`, never here. | in: hash of the proposed payload (the revision the card named); out: - | Not written if the audit store stayed down through the activity's retries, or if the named draft revision is missing (non-retryable); either way the card still closes | `<task>:audit:approval-closed:<approval nonce>` |

A write that is never approved (declined, expired) records one `approval_closed` event and no `approval` or `write`: nothing ran. One that ended at the second approver has the requester's `approval` before it. The one exception is a write offered again after a lost connection: its declined or expired card follows an earlier `approval` and `write` `error`.

## Agent lifecycle

Written by the control plane in the same transaction as the change, so a failed insert leaves no
change behind. Requester and identity: the person acting, as `user:<Slack ID>` (requester is the bare ID).
Each row names the agent and the version it concerns, and holds the hash of that version's definition
as `input_sha256`. Target and out are empty, and so is tool, except `own_assistant` for a change the
person made through their own AI assistant. Event key: `<tenant>:audit:control:<kind>:<request ID>`,
where the request ID is the caller's idempotency value (the API's `Idempotency-Key`); without one it is
random and a retry records again. A refused action (wrong role, bad state) writes nothing.

| Kind | Written when | Requester / approver | Notes |
|---|---|---|---|
| `agent_create` | An admin or creator creates an agent (its first draft) | actor / - | |
| `agent_draft` | A new draft is made from a version | actor / - | `target` is `replaces=<version>` when it took the place of an open version. A retried `new_draft` with the same request ID returns the draft the first attempt made |
| `agent_edit` | A draft's definition is replaced | actor / - | Hash is of the edited definition. A repeated save that changes nothing is not recorded |
| `agent_submit` | A draft is submitted for review | actor / - | Hash is the one the admin will be asked to review |
| `agent_withdraw` | A pending version is withdrawn by its editor | actor / - | |
| `agent_reject` | An admin rejects a pending version | actor / - | Admin only |
| `agent_publish` | An admin publishes a pending version | the submitter / the admin (may be the same person) | Admin only. Written first; `widening_confirm` and `audience_confirm` follow it in the same transaction when they apply |
| `agent_import` | The one-time YAML import inserts an agent as published version 1 | `import:yaml` / `import:yaml` | Identity `user:import:yaml`. Key `<tenant>:audit:import:<agent id>`: once per agent, ever |

## Test sets

Written by the control plane in the same transaction as the change (D-44). Requester and identity:
the person acting, as `user:<Slack ID>`. Each row names the agent and the draft version it concerns.
A refused action (wrong role, bad case, no expectations chosen) writes nothing.

| Kind | Written when | tool | target | in | Notes |
|---|---|---|---|---|---|
| `test_case` | A case is added to a draft, its expectation chosen, or it is removed | `add`, `expect` or `remove` | the case ID | hash of the case's question and expectation (`add`), of the expectation (`expect`), of the case ID (`remove`) — never the text | The feedback page's "Make a test case" records `add` on the draft the question landed on; a draft made for it records `agent_draft` first |
| `test_run` | A run of a draft's cases starts | - | the run ID | hash of the draft definition the run runs against | The run's results, spend and finish are the run row's, not the log's; a start that fails closes the row as failed. The run's own reads and drafted writes write no `tool_call` rows: a creator's tests stay out of the feedback page's reads |

Event key: the control key, `<tenant>:audit:control:<kind>:<request ID>`.

## What to fix

Written by the control plane in the same transaction, when someone who may read an agent's Feedback
page closes something listed there. Requester and identity: the person, as `user:<Slack ID>`. The row
names the agent, its live version (the newest one when none is live) and that version's hash. Closing
what is not listed any more records nothing.

| Kind | tool | target | Event key |
|---|---|---|---|
| `finding_close` | `fixed` or `not_a_problem` | the kind of problem and, where it has one, the action or notice: `card_edited:append_row`, `turn_failed:failure`. Never the name of a field | Control key: a retry with the same request ID records once |

The counts themselves are read from the rows above and the stored questions each time, and the
weekly message writes no row here.

## Work an agent does by itself

Written by the control plane in the same transaction as the change. Whoever set the work up may do
both while they may edit the agent, and so may an admin. Requester and identity: the person, as
`user:<Slack ID>`. The row names the agent, its published version and that version's hash. Pausing
what is paused, and resuming what is not, records nothing. A pause by the runtime (three failures, a
place or an owner that is gone) writes no row: it is on the agent's page and its people are told.

| Kind | tool | target | Event key |
|---|---|---|---|
| `work_pause`, `work_resume` | - | the ID of the work in the definition, `tr-...` | Control key: a retry with the same request ID records once and changes nothing |

## Members

Written by the control plane in the same transaction. Admin only. Agent and version are empty (a
membership belongs to the tenant). Identity `user:<Slack ID>`; requester is the admin. Target is the
member's Slack user ID. Key as for the agent lifecycle.

| Kind | Written when | tool | Notes |
|---|---|---|---|
| `member_add` | A member is added | `role:<admin or creator>` | |
| `member_role` | A member's role changes | `role:<new role>` | |
| `member_remove` | A member is removed | - | Admins listed in the tenant file can't be changed, and the last admin can't be demoted or removed: those refusals are not audited |

## Audiences

| Kind | Written when | Requester / identity | Agent / version | tool | target | approver | outcome | Event key |
|---|---|---|---|---|---|---|---|---|
| `audience_refused` | A turn is refused because the asker is not in the agent's audience, or a hand-off to a specialist is refused for the same reason. | Slack user who asked / `agent:<agent id>` | The agent that was asked (for a refused hand-off, the specialist, at its published version) | reason code: `channel`, `dm`, `guest`, `external`, `deactivated`, `unavailable`, `off`, `paused`, `health` | the front door's ID for a refused hand-off, else - | - | `error` when the lookup failed (`unavailable`), else `ok` | `<tenant>:audit:audience-refused:<event id>:<agent id>:<front door or empty>` |
| `audience_confirm` | An admin publishes a version after confirming the counted audience (total, guests, other workspaces). Written only when the plane counts audiences. | submitter / `user:<admin>` | Published version | - | `total=N guests=N external=N` | the admin | `ok` | Control key |
| `audience_pause` | The watch finds a channel an agent answers in has been shared with another organisation, and pauses the agent there. One row per agent paused. | `system:audience-watch` for both | The agent's published version | why: `channel_shared` | the channel ID | - | `ok` | `<tenant>:audit:audience-pause:<agent id>:<channel>:<paused at>` (once per pause) |
| `audience_resume` | An editor or admin ends a pause after confirming the channel's people. | actor / `user:<actor>` | The published version; the agent with an empty version when it has no published version | the pause's reason | `<channel> total=N guests=N external=N` | the actor | `ok` | Control key |

## Budgets and usage

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `budget_set` | An admin sets or lifts a monthly budget. | admin / `user:<admin>` | The agent, or empty for the tenant-wide budget; never a version | `set` or `remove` | The amount (`0` for `remove`) | `ok` | Control key. Records only on a real change: a remove with no budget and a set of an unchanged amount record nothing |
| `budget_set` | The operator changes one of the platform's limits on the workspace with `python -m agentos.tenant_ops`: `cap` (dollars a month) or `chunks` (stored pieces of content). | `operator:<OS login>` for both | none | `platform_cap` or `platform_max_chunks` | The amount or the number | `ok` | Control key, by the printed request ID. An unchanged amount records nothing |
| `usage_repriced` | An owner runs `python -m agentos.usage reprice --yes` and at least one row was priced. A dry run, or a run with nothing to price, writes nothing. | `operator:<OS login>` for both | none | `reprice` | `<YYYY-MM> rows=<count>` | `ok` | `<tenant>:audit:control:usage_repriced:<month>:<random>`: a repeat run records again |

## Switches

Written by the control plane, or by the host command that turns switches off and on
(`operator:<OS login>`, which names the requester too). Written only when the switch actually
changed: turning off what is off, or on what is on, records nothing.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `switch_off` | A switch is turned off | admin's Slack ID / `user:<admin>`, or `operator:<login>` for both | The agent for an `agent` switch, else empty; never a version | scope: `agent`, `all_agents`, `connector`, `writes` | the agent ID or connector name (`custom:<id>` for a system the tenant connected itself, `custom:*` for all of them); empty for `all_agents` and `writes` | `ok` | Control key |
| `switch_on` | A switch is turned back on | as above | as above | scope | as above | `ok` | Control key |

## Agent health

Written by the worker's health check, only on a transition: an agent becoming unavailable,
or available again. The check combines two sources — the grants themselves, and the nightly
creator-access pass (`creator_access`) — and an agent is available only when both pass. A
repeated check that finds the same status records nothing. The reason itself (the grant and
the problem, or the grant the creator can no longer see) lives in `agent_health`, never in
the audit row; the row carries its hash. A switch an admin turns off or on is not a health
transition (see Switches).

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `agent_health` | The worker's health check flips an agent's health: unavailable (a grant problem, or a granted object its creator can no longer see) or available again (both sources pass). | `system:agent-health` for both | The agent and the version checked | the new status: `unavailable` or `available` | - | `ok` | `<tenant>:audit:agent-health:<agent id>:<checked at>` (once per transition); `output_sha256` is the hash of the reason when unavailable |

## Connector health

Written by the worker's connector checks and the console's reconnect (D-55), only on a
transition: a connector becoming broken (its own access is gone — a lost sign-in or a
deployment fault), or healthy again (a passing re-check or a reconnect). A repeated check
that finds the same status records nothing. The cause itself (`sign_in_lost` or
`deployment_setup`) lives in `connector_health`, never in the audit row; the row carries its
hash. A connector switch an admin turns off or on is not a health transition (see Switches).

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `connector_health` | A connector's health flips: broken (a lost sign-in or a deployment fault) or healthy again (a passing re-check or a reconnect on Settings). | `system:connector-health` for both | none (a tenant-wide event) | the new status: `broken` or `healthy` | the connector name: `notion`, `drive`, `calendar`, or `custom:<id>` for a system the tenant connected itself | `ok` | `<tenant>:audit:connector-health:<connector>:<status>:<when the break began>` (once per transition); `output_sha256` is the hash of the cause when broken |

## Retention

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `retention_set` | An owner sets a tenant's retention limits from the command line. | `operator:<OS login>` for both | none | `retention` | `kind=days` pairs, sorted, comma-separated | `ok` | `<tenant>:audit:control:retention_set:<random>`: a repeat run records again |

Rows in `audit_events` are not subject to retention themselves.

## Webhook token

Written by the host command that manages a tenant's Notion webhook verification token
(`python -m agentos.notion_webhook`), as `operator:<OS login>` (which names the requester too),
or by the console's settings page (an admin), as `user:<Slack ID>`. The two surfaces share one
state machine and audit kind. Written only when the step did something: a show of an
already-confirmed token, or a confirm or clear with nothing to change, records nothing. The
token itself is never in the row.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `webhook_token` | The pending token is shown (revealed), confirmed, or cleared | `operator:<OS login>` for both from the command; the admin / `user:<admin>` from the console | none | `show`, `confirm` or `clear` | - | `ok` | `<tenant>:audit:control:webhook_token:<command>:<request ID or random>`: a retry with the same request ID records once |

## Payload key

Written by the host command that creates or rotates a tenant's payload key in the database
(`python -m agentos.tenant_keys create|rotate <tenant_id>` with `AGENTOS_KEY_SOURCE=db`),
as `operator:<OS login>` (which names the requester too). The key material is never in the row.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `payload_key` | The operator creates the tenant's key (idempotent) or adds its next version | `operator:<OS login>` for both | none | `create` or `rotate` | - | `ok` | `<tenant>:audit:control:payload_key:<command>:<random>`: a repeat run records again |

## Install

Written by the console's Slack OAuth install (`agentos.slack_install`), in the same
transaction as the tenant row, the payload key and the encrypted bot token. The installer
is the tenant's first admin. A refused install (state mismatch, a workspace off the pilot
allowlist, a blocked one, one over the day's number, a failed code exchange) writes nothing. The bot token is never in the row.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `install` | "Add to Slack" creates a tenant, or a reinstall replaces its bot token (and re-enables it after an uninstall) | the installer / `user:<installer>` | none | `install` or `reinstall` | the Slack team ID | `ok` | `<tenant>:audit:control:install:<random>`: each install attempt records again |

## Uninstall

Written by the gateway's Slack event handler (`app_uninstalled`, or `tokens_revoked`
naming bot tokens), in the same transaction as the tenant disable and the deletion of
its `slack_bot` credential. The Notion credential is kept. A retry of an event already
handled records and changes nothing, even after a reinstall (its audit key is checked
first); an out-of-order event records nothing: the tenant is already disabled with no
credential. An event for
an unknown workspace, or a `tokens_revoked` naming no bot token, records nothing. No
user acts: the event comes from Slack, so the requester and identity are the system
marker. The row never holds a token.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `uninstall` | The workspace uninstalls the app or its bot tokens are revoked: the tenant is disabled and its Slack credential deleted | `system:uninstall` for both | none | `app_uninstalled` or `tokens_revoked` | the Slack team ID | `ok` | `<tenant>:audit:control:uninstall:<Slack event ID>`: a Slack retry records nothing |

## Connector

Written by the console's Connect Notion and Disconnect (the control plane), in the same
transaction as the encrypted credential and the tenant's workspace. Admin only. A refused
connect (a state this session never began or already spent, a failed code exchange or
validation call, a workspace another tenant uses) writes nothing. The token is never in the row.

The same kind records a creator's consent to keep their own Notion sign-in for the nightly
access check (`creator_consent`, written with the encrypted per-creator credential when a
consented picker flow completes) and its revocation (`creator_consent_revoked`, written with
the credential's deletion). Any member with a role may consent or revoke for themselves; a
re-pick completed with the consent box unticked revokes the sign-in a former pick kept. An
admin dropping a member deletes the
sign-in in the same transaction as the member change and records the revoke with the member
as target. A revoke with nothing stored writes nothing. The token is never in these rows
either.

The same kind records the tenant's Google Drive connection (D-45, D-53): `drive_connect` when the
deployment's Google service account creates (or finds) the tenant's own service account, or when
an admin signs in as the agent's own Google user (the user's address in `target`; a new sign-in for
the same address records again, a repeat of the same sign-in does not), `drive_disconnect` when
Drive is disconnected: the account is deleted at Google unless Calendar runs as it, or the agent's Google
user is signed out. Written in the same transaction as
the connection row, after the Google call succeeds. A second click on an already-connected
tenant, a disconnect with nothing connected, or a refused connect (a non-admin, a deployment
without the Google settings, a failed Google call) writes nothing. No key is created or
stored per tenant; the account email in `target` is not a secret. An uninstall deletes the
connection row with the disable and the account best effort; it records `uninstall`, not a
connector event.

Google Calendar is recorded the same way: `calendar_connect` and `calendar_disconnect`. The built-in
address is one account for Drive and Calendar, so a disconnect deletes it at Google only when the
other one does not run as it. Signing in as the agent's own Google user records `calendar_connect` with
that user's address. No row ever holds an event's title or a guest's address.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `connector` | Notion is connected (or reconnected), or disconnected | the admin / `user:<admin>` | none | `connect` or `disconnect` | the Notion workspace ID on connect; empty on disconnect | `ok` | Control key |
| `connector` | A creator consents to keep their Notion sign-in (a consented pick replaces it), or the consent is revoked: by the creator, by an unticked re-pick, or by an admin's member change | the creator / `user:<creator>`, or the admin / `user:<admin>` for a member change | none | `creator_consent` or `creator_consent_revoked` | the creator's Slack ID on consent; the member's Slack ID when a member change deletes it; empty on a self-revoke | `ok` | Control key |
| `connector` | Google Drive is connected (or reconnected after an error), or disconnected (D-45, D-53) | the admin / `user:<admin>` | none | `drive_connect` or `drive_disconnect` | the tenant's service-account email, or the agent's Google user's address | `ok` | Control key |
| `connector` | Google Calendar is connected or disconnected | the admin / `user:<admin>` | none | `calendar_connect` or `calendar_disconnect` | the tenant's service-account email, or the agent's Google user's address | `ok` | Control key |
| `connector` | An admin connects a system by its address (or signs in to it again), renames it or disconnects it. Nothing for a connection that fails on the way, nor when an uninstall ends it | the admin / `user:<admin>` | none | `system_connect`, `system_rename` or `system_disconnect` | `custom:<id>` and the system's host, never its address, which can hold a secret | `ok` | Control key |
| `connector` | An admin decides about a tool of such a system: turns it on, on without asking, or off, or allows the version it was changed to | the admin / `user:<admin>` | none | `system_tool_on`, `system_tool_unasked`, `system_tool_off` or `system_tool_allow` | `custom:<id>`, the system's host and our name for the tool; `input_sha256` is the hash of the definition decided about, never the system's words | `ok` | Control key |
| `connector` | A tool that was on is no longer what an admin allowed (changed, gone, or offered twice) and is paused. Once until an admin decides | `system:custom-systems` | none | `system_tool_paused` | as above; `input_sha256` is the hash of the version that was allowed | `ok` | `ids.audit_tool_paused_key` |
| `connector` | An editor creates a request list in Notion, or adds missing columns to one (D-60). Once per list made, and once per set of columns added; nothing when no column was missing | the editor / `user:<editor>` | the agent and the version being edited | `create_request_list` or `add_list_columns` | the Notion database ID | `ok` | Control key |
| `connector` | A person connects their own AI assistant, or disconnects it. Nothing when it ends another way (the member is removed, the workspace is disabled or uninstalled, a copied token) | the person / `user:<person>` | none | `assistant_connect` or `assistant_disconnect` | the connection's ID, never the name the assistant gave itself | `ok` | Control key |

## Tenant settings

Written by the console's settings page (the control plane), in the same transaction as the
change. Admin only. Setting what is already in force changes nothing and records
nothing; a refused change (an unpublished agent, a channel outside its agent's audience,
an action that is not low-risk, such as a section replace, an unknown policy) records nothing.

| Kind | Written when | Requester / identity | Agent / version | tool | target | outcome | Event key |
|---|---|---|---|---|---|---|---|
| `tenant_settings` | The default agent changes, or one channel is fixed to an agent or freed | the admin / `user:<admin>` | none | `routing` | For the default agent `default=<agent or ->`, with `; reach_checked=<n>` after it when an admin turned the default agent off after confirming that this changes who reaches <n> agents; for a channel `<channel>-><agent or ->`. Cut at 300 characters. Older rows hold both together: `default=<agent or ->; <channel>-><agent>,...` | `ok` | Control key |
| `tenant_settings` | The operator stops serving the workspace, or serves it again, with `python -m agentos.tenant_ops`; its data stays | `operator:<OS login>` for both | none | `disable` or `enable` | the Slack team ID | `ok` | Control key, by the printed request ID. A workspace already in that state records nothing |
| `tenant_settings` | The weekly message about what to fix is switched on or off for everyone | the admin / `user:<admin>` | none | `weekly_findings` | `on` or `off` | `ok` | Control key |
| `policy_change` | The tenant's approval policy for a low-risk action changes (D-43) | the admin / `user:<admin>` | none | the action's name (`add_comment`, `suggest_edit`) | the new policy: `none` or `requester_approval` | `ok` | Control key |

## Access review

Written with the publish or the pick, by the control plane. Identity `user:<Slack ID>`.

| Kind | Written when | Requester / approver | Agent / version | target | Event key |
|---|---|---|---|---|---|
| `widening_confirm` | An admin publishes a version that widens access (new grant, other properties, new channel, wider direct messages, guests, a specialist that will answer in more places; a first publish always widens) and acknowledges it. Written with `agent_publish` in the same transaction. | the submitter / the admin | The published version | `<N> widening change(s)` | Control key |
| `grant_pick` | A creator chooses content from their own Notion in the console, or a request list is made for them (D-60). A page's grant is an `agent_edit` in the same transaction. | the creator / - | The version being edited | The picked object IDs, comma-separated, cut at 300 characters | Control key |

## What the log never holds

- No message text and no document text. Where something is proved, it is a SHA-256 of canonical
  JSON (sorted keys, no spaces): the answer or notice shown, a tool's input and output, an approved payload,
  an agent definition. The rest is IDs, scope names and small values (counts, amounts, role names).
- Rows are append-only: the database refuses UPDATE and DELETE for every role.
- Rows are exempt from retention and kept until someone removes them outside the app.
- A refused control-plane action (wrong role, last admin, stale review) is not audited. The refusals that
  are audited are the ones above: `audience_refused`, a refused write as `approval` + `write` with
  `error` (a refused policy write as `write` with `error` alone), and a decline as
  `approval_closed` with tool `declined` or `declined_by_approver`.

## How to read it

- Console: the **Audit** page at `/ui/<tenant>/audit` (admins only), newest first, with a link to older events.
- API: `GET /tenants/<tenant>/audit?limit=&before=` (admins only). `before` is the `seq` of the oldest event
  of the previous page; the response carries `next_before` when there may be more. `seq` has gaps, so page by it, not by count.
- Command line: `uv run python -m agentos.audit --tenant <id> --limit 50` prints JSON lines, newest first.

## What you see in a live run

- A DM question that searches the knowledge: `tool_call` (`search_knowledge`, `ok`), then `answer`.
- Someone clicks 👎 on an answer and types a reason: `feedback` (target `down`, the voter as
  requester); the reason stays in `answer_feedback`, not in the log.
- A request that files a Notion item: `approval`, then `write` (`ok`, target the new page ID). If the
  agent was switched off between approval and write: `approval`, then `write` with `error`.
- The same with a second approver: `approval` by the requester, `approval` by the approver, then
  `write`. When the approver declines: the requester's `approval`, then `approval_closed`
  (`declined_by_approver`).
- A change an agent proposed by itself: `answer`, then `approval` and `write` with an empty requester
  and the run's key in `conversation_id`. Declined: `answer`, then `approval_closed`
  (`declined_by_approver`).
- A comment on the requester's own item with the admin's approval policy off: `write` with `policy`
  and no `approval` row; an admin's switch change earlier: `policy_change` (target `none`).
- A front door that hands off: `hand_off` (front door as the agent, specialist as target), a `notice` (`hand_off`) for the announcement, then the specialist's own `tool_call` and `answer` rows.
- Someone outside an agent's audience asks it: `audience_refused` (the reason in `tool`).
- Publishing a version: `agent_publish`, then `widening_confirm` when it widens, then `audience_confirm`
  (all in one transaction, in that `seq` order).
- Turning writes off from the host: `switch_off` as `operator:<login>`, scope `writes`.
- Repricing a month: `usage_repriced` as `operator:<login>`, target `2026-11 rows=N`.
