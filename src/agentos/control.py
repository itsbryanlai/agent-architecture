"""The control plane: who may change agents and members, and the record of it.

Every method takes the tenant and the ``actor``, a Slack user ID that the caller
got from a verified identity and never from a request body. A method raises
``Forbidden`` when the actor's role does not allow the action, and otherwise
makes the change and writes one audit event for it. This is the only module
besides the stores themselves that calls their write methods. No test checks
that; it holds by construction: the route handlers in ``control_api`` and ``web_ui``
are handed the ``ControlPlane`` and no write store, so they can only change state
through it. Two things change state without passing through here,
each on purpose: the host operator's command ``python -m agentos.switches``, which must
work with the console down and has no tenant file or role to check (it calls the same
``switches.set_switch`` in its own audited transaction, as ``operator:<login>``), and the
one-time imports of the YAML file (``agent_store`` and ``tenant_store``), which run
before any admin exists. Opening a pause is the Slack event handler's (``audience_watch``).

Roles. A tenant has admins and creators.

- An admin approves every publish (which also covers a wider grant: a grant
  reaches users only by being published), rejects pending versions, manages
  members and reads the audit log.
- A creator reads agents, creates agents, and drafts, edits, submits and
  withdraws the versions of an agent they created. An admin may do the same for
  any agent.
- An admin reads usage and cost for every agent; a creator reads it for the agents
  they created. Usage is never broken down by requester.
- An admin reads any agent's feedback page; a creator reads the feedback of the agents
  they created. The page shows counts, outcomes and votes, and a question's text only
  while retention keeps it — never who asked or who voted.
- An admin sets, raises and removes monthly budgets (one for the tenant, one per agent). An
  admin reads all of them; a creator reads the budgets of the agents they created, and
  never sets one. Every change is audited as ``budget_set`` with the new amount in
  ``target`` (``0`` and ``tool=remove`` for a removal).
- A user listed in the tenant's ``admins`` setting is always an admin. Nobody can
  remove or demote that user here, because it is configuration. A user with a
  ``members`` row has that row's role. Anyone else has no role.

An admin may publish a version they submitted themselves, so a tenant with one
admin can publish. The ``agent_publish`` event records the submitter as the
requester and the approver, so a self-approval can be seen.

A publish also checks the version's Notion database grants against the live
databases, with the tenant's Notion client, and is refused when any grant has a
problem. The editors of an agent and admins can run the same check by itself.

A caller may pass a ``request_id`` to a write. It is used in place of a random
value to build the audit event key, so a retry with the same ``request_id``
records one event. The store's own state check refuses a retried change, except for a new
draft, which has no state to refuse it: a retried ``new_draft`` finds the event its first
attempt recorded and returns that draft instead of creating a second one.

An agent has one open version at a time: ``new_draft`` returns the one already open, whoever
started it, unless they choose to start again from another version (``Replaces``). An edit
or a submit names the definition it was made from (``base_sha256``) and is refused
with ``DraftChanged`` when the draft has moved on, so nobody overwrites anybody. Adding or
removing one Drive grant is applied to the draft as it is now instead.

Approving is approving a content. A version carries the SHA-256 of the definition it was
submitted with (``definition_sha256``). ``publish_version`` takes the hash the approver was
shown (``reviewed_sha256``) and refuses with ``VersionChanged`` when the version carries
another, which a withdraw, an edit and a resubmit under the same number produces. The
``agent_publish`` event records that reviewed hash as its ``input_sha256``.

A publish also checks the version's audience. A channel the tenant file routes to the
agent must be in the audience, or the publish is refused. When the plane has a Slack
people counter, the publish needs the approver's confirmation of the people who can
reach the agent: ``confirm_audience`` must equal a fresh count (total, guests,
external), and an ``audience_confirm`` event records it with the publish. A plane
built without a counter does not ask: only tests do that.

Audience changes are watched (see ``audience_watch.py``): an agent paused in a channel
stays paused until ``resume_channel``, which the agent's creator or an admin calls with
the fresh count of the people in that channel, like a publish. Reading the paused
channels (``paused_channels``) is for admins and the agent's editors. Resuming is audited
as ``audience_resume``.

Kill switches (see ``switches.py``): an admin turns an agent, every agent, a connector
or all writes off and on; each change is audited as ``switch_off`` or ``switch_on``. An
admin reads every switch. A creator reads the state of the agents they created and the
tenant-wide switches that stop them, and never changes one.

Tenant settings (the admin settings page, ``tenant_settings``): an admin sets the default
agent and the channel routing, validated like the YAML import (a published agent, channels
inside the agent's audience), audited as ``tenant_settings``; connects the tenant's Notion
workspace (the OAuth workspace bot token stored encrypted as the ``notion`` credential,
audited as ``connector``, never the token) and disconnects it; and reveals, confirms or
clears the Notion webhook verification token exactly as the host command does, audited as
``webhook_token`` as the user instead of the operator. An admin also turns requester
approval off or on per low-risk action (``policy_change``): a comment on an item the
requester filed may then run without a card (D-43). An admin connects the tenant's
Google Drive (``connect_drive``): the deployment's Google service account creates one
service account per tenant, and the connection row and its ``connector`` event commit
together (``drive_connect``); ``disconnect_drive`` deletes the account at Google and the
row (D-45). ``connect_calendar`` and ``disconnect_calendar`` do the same for Google Calendar
with the same account, which goes with the last of the two. No key is stored per tenant. Where the customer wants the agent to be a real
user in their Workspace, an admin signs in once as that user (``connect_drive_user``): the
refresh token is stored encrypted as the ``google_user`` credential with the connection row
(kind ``user``) and the same ``drive_connect`` event; switching back is ``connect_drive``,
which removes the token and keeps the service account (D-53). A token let go of is revoked
only when no tenant uses its address any more (``google_connections``).

Grants. The grant check (``check_version_grants``) gives an admin the full report: the live
title and parent of each granted object, the creator's label and any mismatch, and the
problems. A creator gets ok or a problem category per grant and nothing else (no property
names or types, no titles). The version review (``version_review``) adds the diff against
the published version. A version that widens access is published only with
``acknowledge_widening``; the acknowledgement is audited as ``widening_confirm``. With the
picker required (``require_grant_picker``), submit refuses a grant that is new since the
published version and was not chosen from the creator's own Notion (``record_grant_picks``,
audited as ``grant_pick``). A creator who consents keeps their Notion sign-in
(``store_creator_consent``, encrypted per tenant and creator, audited as ``connector``);
``revoke_creator_consent`` deletes it, and dropping a member or moving a creator to a role
that does not create deletes it in the same unit of work as the member change.
``creator_access_view`` reads the nightly verdicts the worker's check wrote
(``creator_access``).

Choosing is granting (D-60). ``choose_notion`` records the picks and adds the read grant of
each chosen page in one unit of work, on the draft as it is now; ``remove_notion_grant`` takes
a grant out and keeps the pick. A list any draft change takes out is set aside on its pick,
so nobody is asked about it until it is chosen again. A chosen database is a request list (``request_lists``):
``use_request_list`` grants it once its columns are clear, ``add_list_columns`` adds the ones
it lacks and ``create_request_list`` makes a new one. All three need the actor's own pick of
the list or the page, because they show or change it with the workspace's connection.

A refused action is not audited yet.

Every change and its audit event are one unit of work (``unit_of_work.py``): one tenant
transaction, taken under the tenant's lock, with the change and the event on the same
connection. If the audit insert fails, the change is rolled back and the error is raised,
so the retry is not refused as "already done" and records exactly one event. Reads that
decide a change (the count of admins before a demotion) are made inside the unit.
"""

from __future__ import annotations

import copy
import json
import logging
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from functools import partial
from typing import Any

from cryptography.exceptions import InvalidTag
from psycopg.errors import UniqueViolation

from agentos import ids
from agentos.access_diff import (
    AccessChanged,
    AccessDiff,
    WideningNotAcknowledged,
    diff_access,
    grants_beyond,
    handover_reach,
    partner_changes,
)
from agentos.agent_feedback import (
    FEEDBACK_DAYS,
    AgentFeedbackStore,
    AgentFeedbackView,
    empty_view,
)
from agentos.agent_health import AgentHealth, HealthStore
from agentos.agent_store import (
    DRAFT,
    PENDING,
    SUPERSEDED,
    AgentNotFound,
    AgentRecord,
    AgentStore,
    AgentStoreError,
    AgentSummary,
    AgentVersionRecord,
    Replaces,
    WaitingForApproval,
    check_pending,
    draft_changed,
    version_changed,
)
from agentos.approval_policy import (
    POLICIES,
    ApprovalPolicyStore,
    InMemoryApprovalPolicyStore,
)
from agentos.audience import (
    AudienceCheckUnavailable,
    AudienceInspector,
    AudienceNotConfirmed,
    AudienceSummary,
    ChannelOutsideAudience,
    EffectiveAudience,
    SlackDirectory,
    TriggerOutsideAudience,
    counted,
    dm_open_to,
    effective_audience,
    person_refusal,
    place_refusal,
)
from agentos.audience_pauses import InMemoryPauseStore, NotPaused, PauseRecord, PauseStore
from agentos.audit import AuditStore, canonical_sha256
from agentos.budgets import (
    AGENT_KINDS,
    Budget,
    BudgetLine,
    BudgetStops,
    BudgetStore,
    BudgetsView,
    InMemoryBudgetStore,
    month_spend,
    parse_amount,
    platform_line,
)
from agentos.config import (
    CHANNEL_ID,
    EVERY_CHANGE,
    MAX_BLANK_NAME,
    MAX_COLUMN_NAME,
    MAX_SHEET_COLUMNS,
    MAX_TEMPLATE_BLANKS,
    AgentsConfig,
    AgentVersion,
    ConfigError,
    NotionDatabaseGrant,
    NotionPageGrant,
    Settings,
    TenantsConfig,
    agent_definition,
    channel_audience_problems,
    effective_actions,
    read_secret,
)
from agentos.connector_health import (
    BROKEN as CONNECTOR_BROKEN,
)
from agentos.connector_health import (
    HEALTHY as CONNECTOR_HEALTHY,
)
from agentos.connector_health import (
    ConnectorHealth,
    ConnectorHealthChecker,
    cause_fix,
    cause_text,
)
from agentos.connectors import calendar_errors, drive_errors
from agentos.connectors.base import UnknownConnector
from agentos.connectors.drive import (
    SHARED_DRIVE_FOLDER_TEXT,
    DriveReader,
    heading_duplicated_text,
    heading_matches,
    heading_missing_text,
    marker_signature,
    section_plain_error,
    template_blank_names,
)
from agentos.connectors.google_calendar import CalendarError, CalendarInfo, calendar_id
from agentos.connectors.google_forms import GoogleForm, form_id, is_answer_link
from agentos.connectors.google_iam import (
    MIME_DOC,
    MIME_FOLDER,
    TEMPLATE_MIMES,
    DriveFile,
    DriveItem,
    DriveListing,
    GoogleAccounts,
    GoogleError,
    problem_text,
)
from agentos.connectors.manifest import (
    TOOLS,
    ToolSpec,
    low_risk_actions,
    request_list_actions,
    stopped_tools,
    tool_label,
)
from agentos.connectors.mcp_client import OutsideTool
from agentos.connectors.notion import normalize_id
from agentos.connectors.registry import entry as connector_entry
from agentos.creator_access import AccessRow, CreatorAccessStore, InMemoryCreatorAccessStore
from agentos.credentials import CREATOR_USER_ID_PATTERN, NOTION, TenantCredentials
from agentos.crypto_keys import TenantKeyError
from agentos.custom_connectors import (
    READ,
    WRITE,
    CustomConnector,
    CustomTool,
    NameTaken,
    clean_name,
    is_reserved,
)
from agentos.custom_systems import (
    Arrived,
    CustomSystems,
    Found,
    Leaving,
    SystemGone,
    SystemRefused,
)
from agentos.custom_tools import CustomCatalog, label_of, turned_off, why_unusable
from agentos.decision_checks import (
    CASES_MAX,
    PLACES_MAX,
    DecisionCase,
    DecisionCheckStore,
    DecisionRefused,
    DecisionReview,
    DecisionRun,
    ExpectedPlace,
    InMemoryDecisionCheckStore,
    Search,
    is_old,
    place_key,
    place_url,
    typed_decision,
    typed_places,
)
from agentos.decision_checks import FAILED as CHECK_FAILED
from agentos.decision_checks import RUN_LIMIT as CHECK_LIMIT
from agentos.decision_checks import RUNNING as CHECK_RUNNING
from agentos.drive_connections import (
    CONNECTED,
    ERROR,
    SERVICE_ACCOUNT,
    USER,
    DriveConnection,
    DriveConnectionStore,
)
from agentos.findings import CLOSED_WHY, WINDOW, FindingsStore, action_of, open_findings
from agentos.google_connections import (
    GoogleAddressStore,
    GoogleService,
    InMemoryGoogleAddressStore,
    google_services,
    keep_addresses_in_use,
    revoke_unless_held,
    stored_sign_in,
)
from agentos.google_signin import GoogleUserGrant
from agentos.grant_checker import (
    GrantChecker,
    GrantCheckUnavailable,
    GrantProblems,
    GrantReport,
)
from agentos.grant_picks import (
    GrantNotPicked,
    GrantPickStore,
    InMemoryGrantPickStore,
    PickedObject,
    PickRecord,
)
from agentos.hidden_text import read_as
from agentos.knowledge.reads import (
    InMemoryKnowledgeReadStore,
    KnowledgeReadStore,
    read_line,
)
from agentos.knowledge.store import InMemoryKnowledgeStore, KnowledgeStore
from agentos.knowledge.wanted import OPEN_VERSION_AGE
from agentos.members import (
    ADMIN,
    CREATOR,
    ROLES,
    InvalidMember,
    MemberError,
    MemberNotFound,
    MemberRecord,
    MemberStore,
    may_edit_agent,
    role_in,
)
from agentos.models import ROLLOUT_KIND, AuditEvent
from agentos.notion_picker import WorkspaceGrant
from agentos.notion_webhook import PENDING as WEBHOOK_PENDING
from agentos.notion_webhook import WebhookTokenError, WebhookTokens
from agentos.own_assistant_store import AssistantStore, InMemoryAssistantStore
from agentos.partners import nobody_to_ask, open_to_everybody, why_not
from agentos.proposals import WAITS_AT_MOST, free_changes, proposable
from agentos.request_lists import (
    Answers,
    ListPlan,
    RequestListRefused,
    RequestLists,
    clean_title,
)
from agentos.review_notices import ReviewNotices
from agentos.rollout_store import InMemoryRolloutStore, RolloutStore
from agentos.setup_errors import SetupRefused
from agentos.slack_client import SlackChannel, SlackLookupError, SlackPoster
from agentos.slack_directory import (
    InMemorySlackDirectoryStore,
    SlackDirectoryStore,
    SlackFinder,
    SlackMatches,
)
from agentos.slack_names import LOOKUP_SECONDS, PageNames, SlackNames
from agentos.switches import (
    CALENDAR,
    CONNECTORS,
    DRIVE,
    SWITCHED_OFF,
    InMemorySwitchStore,
    SwitchesView,
    SwitchStore,
    read_state,
    set_switch,
)
from agentos.tasks import InMemoryTaskStore, TaskStore
from agentos.tenant_store import TenantSource, TenantStore, as_source
from agentos.test_sets import (
    EXPECT_KINDS,
    FAILED,
    HAND_OFF,
    QUESTION_MAX,
    REFUSE,
    RUN_LIMIT,
    RUNNING,
    InMemoryTestSetStore,
    QuestionRefused,
    TestCase,
    TestRun,
    TestSetError,
    TestSetStore,
    case_set_sha256,
    case_targets,
    run_definition_sha256,
)
from agentos.tool_catalog import ManifestCatalog, ToolCatalog, may_use
from agentos.trigger_store import (
    BY_PERSON,
    NO_CHANGES,
    PLACE_PAUSED,
    InMemoryTriggerStore,
    TriggerLimits,
    TriggerRun,
    TriggerState,
    TriggerStore,
)
from agentos.trigger_watches import InMemoryWatchStore, Standing, WatchStore
from agentos.triggers import BadTrigger, Trigger, settle, settle_copy, trigger_entry
from agentos.unit_of_work import InMemoryUnitOfWork, UnitOfWork
from agentos.usage import (
    InMemoryUsageStore,
    UsageReport,
    UsageStore,
    build_report,
    month_bounds,
    utcnow,
)

log = logging.getLogger("agentos.control")


class _AddressTaken(Exception):
    """The agent user's address belongs to another tenant's connection."""


def _log_unread_doc(tenant_id: str, err: GoogleError) -> None:
    """One warning for a Doc that could not be read (an unreadable body, a lost
    connection), with the underlying error's type; a refusal Google named is not logged."""
    if err.code == "unavailable" and err.__cause__ is not None:
        log.warning(
            "tenant_id=%s google doc not read error_type=%s",
            tenant_id,
            type(err.__cause__).__name__,
        )


class Forbidden(Exception):
    """The actor's role does not allow the action."""


class RoleForbidden(Forbidden):
    """The actor's role is not one the action needs. The text names IDs for the API and the
    log; the console says it in its own words."""


class ApproversLocked(Forbidden):
    """Somebody who is no admin tried to change who else must approve an agent's changes."""

    def __init__(self) -> None:
        super().__init__(
            "Only an admin can change who else must approve this agent's changes. "
            "Leave the approvers as they are, or ask an admin."
        )


@dataclass(frozen=True)
class Principal:
    """Who is acting, resolved once per request by ``ControlPlane.principal``.

    ``role`` is None for a person with no role. ``owned_agent_ids`` holds the agents a creator
    made; an admin reads every agent, so it is empty for them. A plane call that takes an
    ``actor`` takes this in place of the user ID and then looks nothing up again.
    """

    tenant_id: str
    user_id: str
    role: str | None
    owned_agent_ids: frozenset[str] = frozenset()

    def sees(self, agent_id: str) -> bool:
        """Whether this person may read the agent: an admin any, a creator their own."""
        return self.role == ADMIN or agent_id in self.owned_agent_ids


Actor = str | Principal


@dataclass
class AudienceView:
    """What the console shows of a version's audience: the rules in force and who they reach.

    ``summary`` is None when the plane counts no people or Slack could not be read;
    ``problem`` then says why.
    """

    effective: EffectiveAudience
    summary: AudienceSummary | None = None
    problem: str | None = None


@dataclass
class PausedChannel:
    """A paused channel as the console shows it, with the people in the channel just now.

    ``summary`` is None when the plane counts no people or Slack could not be read;
    ``problem`` then says why.
    """

    pause: PauseRecord
    summary: AudienceSummary | None = None
    problem: str | None = None


@dataclass(frozen=True)
class WorkByItself:
    """One thing the published version does by itself, with its newest runs, newest first.
    ``may_pause`` is whether the reader may pause and resume it. For work that starts when
    something happens: ``watch``, and ``held_up``, the code of why no run may start now, or ""."""

    trigger: Trigger
    state: TriggerState
    runs: list[TriggerRun]
    may_pause: bool
    watch: Standing
    held_up: str


@dataclass(frozen=True)
class ApprovalEntry:
    """One low-risk action on the Approvals list: the manifest's label and the tenant's policy."""

    label: str
    policy: str


NOT_CONNECTED = "not_connected"


@dataclass(frozen=True)
class ConnectionStatus:
    """One connector on the Connections list (D-55): healthy, broken with the cause's
    plain words, the one fix and when it broke, or not connected at all. ``cause``,
    ``text``, ``fix`` and ``since`` are None unless broken."""

    connector: str
    status: str
    cause: str | None = None
    text: str | None = None
    fix: str | None = None
    since: datetime | None = None


def _connection_status(
    tenant_id: str, connector: str, row: ConnectorHealth | None, called: str = ""
) -> ConnectionStatus:
    """How a connected system is, from its health row. No row means nothing went wrong.
    ``called`` is the tenant's name for a system it connected itself."""
    if row is None or row.status != CONNECTOR_BROKEN:
        return ConnectionStatus(connector, CONNECTOR_HEALTHY)
    return ConnectionStatus(
        connector,
        row.status,
        row.cause,
        cause_text(tenant_id, connector, row.cause, called),
        cause_fix(tenant_id, connector, row.cause, called),
        row.since,
    )


@dataclass(frozen=True)
class ToolChoices:
    """What an admin ticked on a system's page, by action: the tools to have on, those of them
    that run without asking, and the hash of each tool they were ``seen`` as."""

    on: frozenset[str]
    unasked: frozenset[str]
    seen: Mapping[str, str]


_CHANGED_MEANWHILE = "This changed since you opened the page. Look at it again."


def _require_as_seen(tool: OutsideTool, sha256: str, seen: str) -> None:
    """An admin turns on exactly what they were shown, and only what an agent can use."""
    if sha256 != seen:
        raise SystemRefused(_CHANGED_MEANWHILE)
    if why := why_unusable(tool):
        raise SystemRefused(f"'{label_of(tool)}' can't be used: {why}.")


@dataclass(frozen=True)
class SystemView:
    """A system the tenant connected itself, and how its connection is."""

    system: CustomConnector
    connection: ConnectionStatus


def automatic_changes(published: dict[str, AgentVersion]) -> list[str]:
    """What turning a default agent off would change about who reaches which agent, in words."""
    changes = []
    for agent in sorted(published.values(), key=lambda a: a.agent_id):
        if agent.specialists:
            changes.append(f"{agent.name} will no longer be offered; its agents will be")
        elif agent.audience is None:
            changes.append(
                f"{agent.name} will answer everyone by direct message, and no longer in "
                "channels unless you choose them under who can use it"
            )
    return changes


@dataclass
class TenantSettingsView:
    """What the admin settings page shows: routing, the Notion connection, the webhook token.

    ``published`` are the agents a default or a channel may name. ``slack_channels`` is
    None when Slack could not be read (``slack_problem`` says why); the page still renders.
    ``notion_connected_by``/``at`` come from the tenant's newest ``connector`` connect
    event. ``notion_env_var`` names the environment variable in use when no credential
    is connected; None when Notion is connected or the tenant has no token at all.
    ``health`` holds the worker's last check of each published agent, by agent ID.
    ``approvals`` holds, for each low-risk action by name, its manifest label and the tenant's
    approval policy (D-43).
    ``drive_configured`` is False on a deployment without the Google settings; ``drive``
    is the tenant's connection row as stored (None when never connected), ``drive_items``
    what its account can see now (None when the live list failed or was not run),
    ``drive_more`` when more than the first 100 items are shared, and ``drive_problem``
    the plain words for the failed live check or the row's last error. ``connections``
    holds each connector's own health (D-55): healthy, or broken with the cause's words,
    the fix and when it broke. The GET writes nothing (D-45). ``automatic_changes`` is what
    passing questions on automatically would change, empty once that is the setting.
    """

    default_agent: str | None
    channels: dict[str, str]
    published: list[AgentVersion]
    slack_channels: list[SlackChannel] | None = None
    slack_problem: str | None = None
    notion_connected: bool = False
    notion_workspace_id: str | None = None
    notion_workspace_name: str | None = None
    notion_connected_by: str | None = None
    notion_connected_at: datetime | None = None
    notion_env_var: str | None = None
    webhook_state: str | None = None
    # The tenant's health rows by agent ID; an agent with no row was never checked.
    health: dict[str, AgentHealth] = field(default_factory=dict)
    # The approval policy of each low-risk action, by action name.
    approvals: dict[str, ApprovalEntry] = field(default_factory=dict)
    drive_configured: bool = False
    drive: DriveConnection | None = None
    drive_items: list[DriveItem] | None = None
    drive_more: bool = False
    drive_problem: str | None = None
    drive_reconnect: bool = False
    # The agent's own Google user must sign in to Calendar again.
    calendar_reconnect: bool = False
    # Google Calendar the same way: set up on this deployment, the row, and why it can't be read.
    calendar_configured: bool = False
    calendar: DriveConnection | None = None
    calendar_problem: str | None = None
    # Each connector's own health (D-55), by connector name: healthy, or broken with the
    # cause's words, the fix and when it broke. Empty when no checker is wired.
    connections: list[ConnectionStatus] = field(default_factory=list)
    # The systems the tenant connected itself; None while that is not on here.
    systems: list[SystemView] | None = None
    automatic_changes: list[str] = field(default_factory=list)
    weekly_findings: bool = True  # whether people get the weekly message about what to fix
    content_full: bool = False  # some content was left out: the workspace's limit is reached


def _calendar_fields(info: CalendarInfo) -> dict[str, Any]:
    """What a grant keeps of a calendar besides its ID."""
    return {"name": info.name, **({"time_zone": info.time_zone} if info.time_zone else {})}


def _slack_problem(err: Exception) -> str:
    """A reason fit to show: the Slack error code or the configuration message, no secrets."""
    if isinstance(err, SlackLookupError):
        scope = f" (needs {err.scope})" if err.scope else ""
        return f"Slack said '{err.code}'{scope}"
    return str(err)


def _check_access(diff: AccessDiff, acknowledged: bool, reviewed: str | None) -> None:
    """Refuse a publish whose widening the approver did not acknowledge, or whose widening or
    reach is not what they were shown."""
    if reviewed and reviewed != diff.access_sha256:
        raise AccessChanged(
            "what this agent can reach changed since the review this publish names. "
            "Read the review again and send its access_sha256 as reviewed_access."
        )
    if diff.widens and not acknowledged:
        lines = "; ".join(c.text() for c in diff.changes if c.widens)
        raise WideningNotAcknowledged(
            f"this version widens access: {lines}. "
            "Review it and publish again with acknowledge_widening."
        )
    if reviewed == "" and diff.depends_on_others:
        raise WideningNotAcknowledged(
            "what this version reaches depends on other agents or the workspace's "
            "channels, which may have changed since it was reviewed. Read the review and "
            "send its access_sha256 as reviewed_access."
        )


def _no_config(agent: AgentVersion) -> EffectiveAudience:
    """A tenant with no file section has no routing, so only an explicit audience is known."""
    a = agent.audience
    if a is None:
        return EffectiveAudience(False, (), True, (), False)
    return EffectiveAudience(
        True, tuple(a.channels), a.dm_everyone, tuple(a.dm_user_groups), a.guests
    )


def _channel_only(pause: PauseRecord) -> EffectiveAudience:
    """An audience of one channel and no direct messages, to count the people in it."""
    return EffectiveAudience(True, (pause.channel,), False, (), True)


@dataclass
class VersionReview:
    """What an approver (or the creator) is shown about a version's access.

    ``reports`` are the live grant reports, only for an admin and only while the version is a
    draft or pending; ``live_problem`` says why there are none when Notion could not be read.
    ``diff`` compares with the published version. ``asked_by`` are the names of the agents that
    ask this one, of those the reader may see. ``picks`` are the agent's picks by
    normalised Notion ID.
    """

    reports: list[GrantReport] | None = None
    live_problem: str | None = None
    diff: AccessDiff | None = None
    asked_by: list[str] = field(default_factory=list)
    picks: dict[str, PickRecord] = field(default_factory=dict)


@dataclass(frozen=True)
class OtherAgent:
    """An agent another one asks, or could ask. ``name`` and ``description`` are empty for a
    reader who may not know of it. ``why_not`` is why it can't be asked, or ""."""

    agent_id: str
    name: str = ""
    description: str = ""
    why_not: str = ""

    @property
    def called(self) -> str:
        return self.name or f"Agent '{self.agent_id}'"


@dataclass(frozen=True)
class AgentsToAsk:
    """The agents a version may ask (``chosen``), the others the reader may know of, and the
    names of those that may ask it, of the ones the reader may see."""

    chosen: list[OtherAgent]
    others: list[OtherAgent]
    asked_by: list[str]

    @property
    def choices(self) -> list[OtherAgent]:
        """The others that this version could be let ask."""
        return [a for a in self.others if not a.why_not]


def _told_apart(names: Mapping[str, str]) -> dict[str, str]:
    """The names by agent ID. Those that read the same carry their ID too, so none looks like
    another."""
    alike = Counter(read_as(n) for n in names.values())
    return {i: n if alike[read_as(n)] == 1 else f"{n} ({i})" for i, n in names.items()}


def _asking(agent_id: str, published: Mapping[str, AgentVersion]) -> dict[str, str]:
    """The name of each published agent that may ask ``agent_id``, by its ID."""
    return {i: a.name for i, a in published.items() if agent_id in a.partners}


@dataclass
class TestRunReview:
    """A version's latest test run, and whether what it ran against changed since.

    ``stale`` compares the two hashes the run recorded with the version now: its
    definition and its case set (ids and expectations). An edit of either after the
    run makes the results old; a withdraw and resubmit alone changes neither.
    ``total`` is how many questions the run has, None when the case set changed since.
    """

    run: TestRun | None
    stale: bool = False
    total: int | None = None


def _all_grant_ids(agent: AgentVersion) -> dict[str, str]:
    """Normalised ID -> label of every Notion grant of a version."""
    ids_: dict[str, str] = {}
    for grant in (*agent.grants.notion_databases, *agent.grants.notion_pages):
        ids_[normalize_id(grant.id)] = grant.name
    return ids_


def _with_triggers(definition: dict[str, Any], triggers: tuple[Trigger, ...]) -> dict[str, Any]:
    rest = {k: v for k, v in definition.items() if k != "triggers"}
    return {**rest, "triggers": [trigger_entry(t) for t in triggers]} if triggers else rest


def _posting_place(trigger: Trigger) -> str:
    return f"in {trigger.post_to}" if trigger.post_to else "by direct message"


def answers_by_itself(agent: AgentVersion, post_to: str) -> bool:
    """Whether the definition alone lets work post there; no ``post_to`` is a direct message.
    Without an audience of its own direct messages are open and no channel is."""
    return place_refusal(_no_config(agent), post_to or None) is None


def _require_trigger_places(agent: AgentVersion) -> None:
    """What the definition alone says: a place its own audience leaves out. Without an audience
    of its own the publish finds out (``_check_trigger_audience``)."""
    if agent.audience is None:
        return
    for trigger in agent.triggers:
        if not answers_by_itself(agent, trigger.post_to):
            raise ConfigError(
                f"This agent posts by itself {_posting_place(trigger)}, but its audience leaves "
                f"that out ({agent.starts_words(trigger, str)}). Add the place under who can use it, or "
                "take that work out."
            )


def _databases(record: AgentVersionRecord) -> set[str]:
    return {normalize_id(g.id) for g in record.agent().grants.notion_databases}


def _approvers(record: AgentVersionRecord) -> dict[str, str]:
    return record.agent().approval.approvers


def _named_actions(agent: AgentVersion) -> frozenset[str]:
    """Every action the definition names, to do it or to have somebody approve it."""
    return effective_actions(agent) | (agent.approval.approvers.keys() - {EVERY_CHANGE})


def _require_known_actions(
    agent: AgentVersion, tools: Mapping[str, ToolSpec], before: AgentVersion | None = None
) -> None:
    """An action the edit adds must exist for this tenant. One the draft had already may be
    gone: it is kept, so the rest of the draft can still be changed."""
    had = frozenset() if before is None else _named_actions(before)
    for name in sorted(_named_actions(agent) - had - tools.keys()):
        if stopped := stopped_tools(tools).get(name):
            raise ConfigError(f"'{stopped.label}' {stopped.why}, so it can't be added.")
        raise ConfigError(f"There is no action {name}.")
    asked = agent.approval.approvers.keys() - {EVERY_CHANGE}
    asked -= frozenset() if before is None else before.approval.approvers.keys()
    for name in sorted(asked & tools.keys()):
        if not tools[name].is_write:
            raise ConfigError(f"'{tool_label(tools, name)}' changes nothing somebody can approve.")


def _require_no_gone_action(agent: AgentVersion, tools: Mapping[str, ToolSpec]) -> None:
    """What is submitted or published may do only what exists now. A second person still set to
    approve an action that is gone stops nothing: only an admin can remove them, and nothing is
    left for them to approve."""
    if gone := sorted(effective_actions(agent) - tools.keys()):
        raise ConfigError(f"{tool_label(tools, gone[0])}. Untick it under 'What it may do'.")


def _require_list_actions(actions: Sequence[str], tools: Mapping[str, ToolSpec]) -> None:
    if not set(actions) <= set(request_list_actions(tools)):
        raise RequestListRefused("Choose only actions that work on a list.")


def _with_actions(agent: AgentVersion, actions: Sequence[str]) -> dict[str, Any]:
    """The agent's definition with ``actions`` added to those it has. A version with no list
    of its own (None) has the legacy actions, the ones for a request list included."""
    if agent.actions is not None:
        agent.actions = agent.actions | set(actions)
    return agent_definition(agent)


def _list_columns(grant: NotionDatabaseGrant) -> tuple:
    """What a list grant points at, whatever its columns are called today."""
    return (
        grant.title_prop_id,
        grant.status_prop_id,
        grant.requested_by_prop_id,
        grant.request_id_prop_id,
        grant.assignee_prop_id,
        sorted(grant.done_values),
    )


@dataclass(frozen=True)
class DriveLocation:
    """Where the Drive picker is: a file or folder, or a shared drive's root (a drive is
    read with ``drives.get``, so it carries no parents and no ``drive_id``)."""

    file: DriveFile
    shared_drive: bool

    @property
    def up(self) -> str:
        """The ID of the folder this one sits in (its first parent), empty at a shared
        drive's root: the picker's Up link, with no further walk."""
        return "" if self.shared_drive or not self.file.parents else self.file.parents[0]


# The longest instructions a question may be put to: about 10,000 tokens, paid at every step.
MAX_TRY_INSTRUCTIONS = 40_000
# Whether a creator may try a draft on Notion content that no admin has approved, when they
# chose it from their own Notion. A pick proves they could open the page then, not that they
# still can, nor that they can open every page below it, which a search reads.
CREATORS_TRY_THEIR_PICKS = False
# The console's page for a new agent is where the page of an agent with this ID would be.
NEW_AGENT_PATH = "new"
DECISIONS_OFF = "Listing what a decision affects isn't turned on here."
ASKING_OFF = "Asking other agents isn't turned on here, so none can be added."
TRY_CHANGED = "The agent was changed meanwhile. Ask again."
# The most admins a creator is told to ask.
MAX_ADMINS_NAMED = 5

# More work for one unit of work: it is given the unit's connection.
Within = Callable[[Any], Awaitable[None]]


def _known_names(who: Principal, published: Mapping[str, AgentVersion]) -> dict[str, str]:
    """The names of the published agents this person may know of: those they may see, and those
    open to everybody."""
    return _told_apart(
        {i: a.name for i, a in published.items() if who.sees(i) or open_to_everybody(a)}
    )


def _named_asking(who: Principal, asking: Mapping[str, str]) -> list[str]:
    """The names of the agents that ask one, of those this person may see. Told apart only among
    these, or an ID beside a name would give away that another agent has it too."""
    return sorted(_told_apart({i: n for i, n in asking.items() if who.sees(i)}).values())


def _no_decision(record: AgentVersionRecord) -> AgentNotFound:
    return AgentNotFound(f"agent '{record.agent_id}' version {record.version} has no such decision")


def _with_found(
    typed: tuple[ExpectedPlace, ...], old: tuple[ExpectedPlace, ...], sees: bool
) -> tuple[ExpectedPlace, ...]:
    """The typed places of a changed decision. Those an admin took over from a result stay
    marked, and stay at all when the person who types was not shown them."""
    found = {p.key: p for p in old if p.found}
    if sees:
        return tuple(found.get(p.key, p) for p in typed)
    mine = {p.key for p in typed}
    return (*typed, *(p for key, p in found.items() if key not in mine))


class ControlPlane:
    def __init__(
        self,
        agents: AgentStore,
        members: MemberStore,
        audit: AuditStore,
        tenants: TenantsConfig | TenantSource,
        grant_checker: GrantChecker,
        audience: AudienceInspector | None = None,
        usage: UsageStore | None = None,
        budgets: BudgetStore | None = None,
        clock: Callable[[], datetime] = utcnow,
        pauses: PauseStore | None = None,
        switches: SwitchStore | None = None,
        unit_of_work: UnitOfWork | None = None,
        grant_picks: GrantPickStore | None = None,
        require_grant_picker: bool = False,
        can_choose_from_notion: bool = False,
        credentials: TenantCredentials | None = None,
        tenant_store: TenantStore | None = None,
        webhook_tokens: WebhookTokens | None = None,
        slack_for: Callable[[str], Awaitable[SlackPoster]] | None = None,
        health: HealthStore | None = None,
        creator_access: CreatorAccessStore | None = None,
        feedback_reads: AgentFeedbackStore | None = None,
        policies: ApprovalPolicyStore | None = None,
        test_sets: TestSetStore | None = None,
        start_test_run: Callable[[str, str, str], Awaitable[None]] | None = None,
        drive: DriveConnectionStore | None = None,
        google: GoogleAccounts | None = None,
        calendar: DriveConnectionStore | None = None,
        google_addresses: GoogleAddressStore | None = None,
        connector_health: ConnectorHealthChecker | None = None,
        name_lookup_seconds: float = LOOKUP_SECONDS,
        knowledge: KnowledgeStore | None = None,
        knowledge_reads: KnowledgeReadStore | None = None,
        slack_directory: SlackDirectoryStore | None = None,
        request_lists: RequestLists | None = None,
        console_url: str | None = None,
        assistants: AssistantStore | None = None,
        findings: FindingsStore | None = None,
        catalog: ToolCatalog | None = None,
        systems: CustomSystems | None = None,
        triggers_on: bool = False,
        event_triggers_on: bool = False,
        partners_on: bool = False,
        decisions_on: bool = False,
        triggers: TriggerStore | None = None,
        watches: WatchStore | None = None,
        trigger_limits: TriggerLimits | None = None,
        tasks: TaskStore | None = None,
        decision_checks: DecisionCheckStore | None = None,
        start_decision_check: Callable[[str, str, str], Awaitable[None]] | None = None,
        rollouts: RolloutStore | None = None,
    ):
        # Which tools exist for an agent. A definition is checked against it when it is
        # saved, submitted and published; the pages list its actions.
        if catalog is None:
            catalog = (
                ManifestCatalog(decisions_on)
                if systems is None
                else CustomCatalog(systems.store, decisions_on)
            )
        self.catalog = catalog
        # Whether a draft may be given new work an agent does by itself.
        self.triggers_on = triggers_on
        self.event_triggers_on = event_triggers_on
        # Whether an agent may be let ask another one.
        self.partners_on = partners_on
        # Whether an agent may be let list what a decision affects, and a draft be checked on it.
        self.decisions_on = decisions_on
        self._decision_checks = (
            InMemoryDecisionCheckStore() if decision_checks is None else decision_checks
        )
        # As ``start_test_run``.
        self._start_decision_check = start_decision_check
        # The searches of those checks, which the worker writes.
        self._rollouts = InMemoryRolloutStore() if rollouts is None else rollouts
        # The runs of that work, which the worker writes, and its pauses.
        in_memory = InMemoryTriggerStore()
        self._triggers = in_memory if triggers is None else triggers
        # What such work waits for, and why no run may start now.
        self._watches = InMemoryWatchStore(in_memory) if watches is None else watches
        self._trigger_limits = trigger_limits or TriggerLimits.of(Settings())
        self._tasks = InMemoryTaskStore() if tasks is None else tasks
        # How a change came in, when not from this process's own pages (see ``through``).
        self._way_in: str | None = None
        # The connections of people's own AI assistants, which end with their role.
        self._assistants = InMemoryAssistantStore() if assistants is None else assistants
        self._knowledge = InMemoryKnowledgeStore() if knowledge is None else knowledge
        self._reads = InMemoryKnowledgeReadStore() if knowledge_reads is None else knowledge_reads
        self._picks = InMemoryGrantPickStore() if grant_picks is None else grant_picks
        self._policies = InMemoryApprovalPolicyStore() if policies is None else policies
        self._test_sets = InMemoryTestSetStore() if test_sets is None else test_sets
        # Starts one run's workflow (tenant, run ID); idempotent. None leaves runs unavailable.
        self._start_test_run = start_test_run
        self._creator_access = (
            InMemoryCreatorAccessStore() if creator_access is None else creator_access
        )
        self._require_picker = require_grant_picker
        # Whether the console has a 'Choose from Notion' button. Only for what a person is told.
        self._can_choose = can_choose_from_notion
        self._switches = InMemorySwitchStore() if switches is None else switches
        self._pauses = InMemoryPauseStore() if pauses is None else pauses
        self._audience = audience
        self._usage = InMemoryUsageStore() if usage is None else usage
        self._budgets = InMemoryBudgetStore() if budgets is None else budgets
        self._clock = clock
        self._agents = agents
        self._members = members
        self._audit = audit
        self._tenants = as_source(tenants)
        self._grant_checker = grant_checker
        # Request lists in Notion (D-60). None leaves them not set up on this console.
        self._lists = request_lists
        # Tenant settings: None leaves the settings page's writes unconfigured.
        self._credentials = credentials
        self._tenant_store = tenant_store
        self._webhook_tokens = webhook_tokens
        self._slack_for = slack_for
        # Names for the console's pages; without a Slack client they show IDs.
        directory = InMemorySlackDirectoryStore() if slack_directory is None else slack_directory
        self._names = SlackNames(slack_for, clock, name_lookup_seconds, directory)
        self._finder = SlackFinder(directory, slack_for, name_lookup_seconds, clock)
        # Tells admins a version waits for them, and its submitter what was decided.
        self.review_notices = ReviewNotices(slack_for, self._admin_ids, self.role_of, console_url)
        # Google Drive (D-45): either one None leaves Drive not set up on this console.
        self._drive = drive
        self._calendar = calendar
        self._google = google
        # The Google connections by connector name, and who holds a Google user's address.
        self._google_services = google_services(drive, calendar)
        self._google_addresses = (
            InMemoryGoogleAddressStore() if google_addresses is None else google_addresses
        )
        # Connector health (D-55): the settings page reads it; a reconnect marks a broken
        # connector healthy. None leaves the page without connection status.
        self._connector_health = connector_health
        # The systems a tenant connects itself. None leaves that off.
        self._systems = systems
        # Agent health is read-only here: the worker's checks write it. None leaves the
        # console without health to show.
        self._health = health
        # The feedback page's reads are read-only here too: the worker and the gateway
        # write the rows. None leaves the page with empty sections.
        self._feedback_reads = feedback_reads
        # What goes wrong in an agent's use. None leaves the page without that part.
        self._findings = findings
        # Stores in Postgres need a PostgresUnitOfWork; the default covers the in-memory ones.
        settings_stores = [
            s
            for s in (credentials, tenant_store, webhook_tokens, drive, calendar, findings)
            if s is not None
        ]
        self._uow = (
            InMemoryUnitOfWork(
                agents,
                members,
                audit,
                self._budgets,
                self._switches,
                self._pauses,
                self._picks,
                self._policies,
                self._test_sets,
                self._decision_checks,
                self._assistants,
                self._google_addresses,
                self._triggers,
                *([] if systems is None else [systems.store]),
                *settings_stores,
            )
            if unit_of_work is None
            else unit_of_work
        )

    def through(self, way_in: str) -> ControlPlane:
        """The same plane, whose events name ``way_in`` as the tool where they name none."""
        plane = copy.copy(self)
        plane._way_in = way_in
        return plane

    def now(self) -> datetime:
        return self._clock()

    def page_names(self, tenant_id: str) -> PageNames:
        """Slack names for one page of the console. Display only: it grants nothing, and
        the caller shows them only beside what the reader's role already let it read."""
        return self._names.page(tenant_id)

    async def find_in_slack(
        self, tenant_id: str, actor: Actor, kind: str, query: str = "", cursor: str | None = None
    ) -> SlackMatches:
        """People, channels or user groups whose name holds ``query``, ten at a time. Anyone
        with a role. A private channel is named only to someone Slack says is in it."""
        who = await self._require(tenant_id, actor, *ROLES)
        return await self._finder.find(tenant_id, who.user_id, kind, query, cursor)

    # --- roles ---------------------------------------------------------------

    async def _config_admins(self, tenant_id: str) -> tuple[str, ...]:
        config = await self._tenants.get(tenant_id)
        return () if config is None else config.admins

    async def _admin_ids(self, tenant_id: str) -> list[str]:
        members = await self._members.list_members(tenant_id)
        stored = [m.user_id for m in members if m.role == ADMIN]
        return [*await self._config_admins(tenant_id), *stored]

    async def admin_names(self, tenant_id: str, actor: Actor) -> list[str]:
        """The names of the admins somebody who builds an agent can ask; one without a known
        name is left out."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        admins = list(dict.fromkeys(await self._admin_ids(tenant_id)))
        names = self.page_names(tenant_id)
        await names.resolve(users=admins[: 2 * MAX_ADMINS_NAMED])
        return [names.users[a] for a in admins if a in names.users][:MAX_ADMINS_NAMED]

    async def role_of(self, tenant_id: str, user_id: str) -> str | None:
        """The user's role: a configured admin is an admin, else the members row, else None."""
        return await self._role(tenant_id, user_id, await self._config_admins(tenant_id))

    async def _role(
        self, tenant_id: str, user_id: str, config_admins: tuple[str, ...], conn: Any = None
    ) -> str | None:
        if user_id in config_admins:
            return ADMIN
        row = await self._members.get_member(tenant_id, user_id, conn=conn)
        return role_in(user_id, config_admins, row)

    async def principal(self, tenant_id: str, user_id: str) -> Principal:
        """The caller's role and, for a creator, their agents: the lookups a request needs, once."""
        role = await self.role_of(tenant_id, user_id)
        owned: frozenset[str] = frozenset()
        if role == CREATOR:
            owned = frozenset(
                a.agent_id
                for a in await self._agents.list_agents(tenant_id)
                if a.created_by == user_id
            )
        return Principal(tenant_id, user_id, role, owned)

    async def _principal(self, tenant_id: str, actor: Actor) -> Principal:
        if isinstance(actor, Principal):
            if actor.tenant_id != tenant_id:
                raise RoleForbidden(f"'{actor.user_id}' may not do this in tenant '{tenant_id}'")
            return actor
        return await self.principal(tenant_id, actor)

    async def _require(self, tenant_id: str, actor: Actor, *allowed: str) -> Principal:
        who = await self._principal(tenant_id, actor)
        if who.role not in allowed:
            raise RoleForbidden(f"'{who.user_id}' may not do this in tenant '{tenant_id}'")
        return who

    async def _require_role(self, tenant_id: str, actor: Actor, *allowed: str) -> str:
        who = await self._require(tenant_id, actor, *allowed)
        assert who.role is not None
        return who.role

    async def _require_editor(self, tenant_id: str, actor: Actor, agent_id: str) -> str:
        """An admin, or the creator of this agent. Returns the actor's role."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        assert who.role is not None
        await self._require_theirs(tenant_id, who.user_id, who.role, agent_id)
        return who.role

    async def _require_theirs(
        self, tenant_id: str, user_id: str, role: str, agent_id: str, conn: Any = None
    ) -> None:
        agent = await self._agents.get_agent(tenant_id, agent_id, conn=conn)
        if agent is None:
            raise AgentNotFound(f"agent '{agent_id}' does not exist")
        if not may_edit_agent(role, user_id, agent.created_by):
            raise Forbidden(f"'{user_id}' did not create agent '{agent_id}'")

    async def require_agent_editor(self, tenant_id: str, actor: Actor, agent_id: str) -> None:
        """Raise ``Forbidden`` unless the actor is an admin or created this agent."""
        await self._require_editor(tenant_id, actor, agent_id)

    async def require_agent_editor_in(
        self, conn: Any, tenant_id: str, user_id: str, agent_id: str
    ) -> str:
        """``require_agent_editor`` inside a unit of work: read again on its connection, under
        the lock a change of role takes too. Returns the role."""
        config = await self._fresh_config(tenant_id, conn=conn)
        role = None if config is None else await self._role(tenant_id, user_id, config.admins, conn)
        if role not in (ADMIN, CREATOR):
            raise RoleForbidden(f"'{user_id}' may not do this in tenant '{tenant_id}'")
        await self._require_theirs(tenant_id, user_id, role, agent_id, conn)
        return role

    async def _admin_count(
        self, tenant_id: str, config_admins: tuple[str, ...], conn: Any = None
    ) -> int:
        rows = await self._members.list_members(tenant_id, conn=conn)
        admins = set(config_admins)
        admins.update(m.user_id for m in rows if m.role == ADMIN)
        return len(admins)

    # --- audit ---------------------------------------------------------------

    async def _record(
        self,
        kind: str,
        tenant_id: str,
        actor: str,
        *,
        version: AgentVersionRecord | None = None,
        agent_id: str | None = None,
        requester: str | None = None,
        approver: str | None = None,
        target: str | None = None,
        tool: str | None = None,
        request_id: str | None = None,
        conn: Any = None,
        input_sha256: str | None = None,
    ) -> None:
        """One event, on the unit of work's connection. A definition is hashed, never stored.

        ``input_sha256`` is the hash the version was submitted (and so reviewed) with, or the
        canonical hash of the definition while it is still a draft. A caller may name its
        own hash instead (a test case's content, never the text).
        """
        digest = input_sha256
        if digest is None and version is not None:
            digest = version.definition_sha256 or canonical_sha256(version.definition)
        await self._audit.record(
            AuditEvent(
                tenant_id=tenant_id,
                event_key=self._event_key(tenant_id, kind, request_id),
                kind=kind,
                agent_id=agent_id if version is None else version.agent_id,
                agent_version=None if version is None else version.version,
                requester_user_id=requester or actor,
                identity=f"user:{actor}",
                tool=tool or self._way_in,
                target=target,
                input_sha256=digest,
                approver_user_id=approver,
            ),
            conn=conn,
        )

    @staticmethod
    def _event_key(tenant_id: str, kind: str, request_id: str | None) -> str:
        return ids.audit_control_key(tenant_id, kind, request_id or uuid.uuid4().hex)

    # --- reads ---------------------------------------------------------------

    async def list_agents(self, tenant_id: str, actor: Actor) -> list[AgentRecord]:
        """Every agent for an admin; the agents they created for a creator."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        return [a for a in await self._agents.list_agents(tenant_id) if who.sees(a.agent_id)]

    async def agent_summaries(self, tenant_id: str, actor: Actor) -> list[AgentSummary]:
        """The agents of ``list_agents`` with what is on and what waits, for a list."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        return [a for a in await self._agents.summaries(tenant_id) if who.sees(a.agent_id)]

    async def agent_names(self, tenant_id: str, actor: Actor) -> dict[str, str]:
        """The name of each agent this person may see, on or not, by agent ID.

        Two agents may share a name; those carry their ID too, so a page never makes one
        look like the other.
        """
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        return _told_apart(
            {
                a.agent_id: a.name
                for a in await self._agents.summaries(tenant_id)
                if who.sees(a.agent_id)
            }
        )

    async def specialist_names(
        self, tenant_id: str, actor: Actor, agent: AgentVersion
    ) -> dict[str, str]:
        """The name of each published agent ``agent`` may hand over to, by agent ID."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        if not agent.specialists:
            return {}
        return {
            a.agent_id: a.name
            for a in await self._agents.summaries(tenant_id)
            if a.live_version is not None and a.agent_id in agent.specialists
        }

    async def agent_health(self, tenant_id: str, actor: Actor) -> dict[str, AgentHealth]:
        """The health rows of the agents this person may read, by agent ID.

        An admin reads every agent's, a creator their own. The status is what the
        agents list badges; the reason is shown only on the admin settings page.
        A plane built without a health store has no rows.
        """
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._health is None:
            return {}
        return {h.agent_id: h for h in await self._health.list(tenant_id) if who.sees(h.agent_id)}

    async def agent_feedback(
        self, tenant_id: str, actor: Actor, agent_id: str, days: int = FEEDBACK_DAYS[0]
    ) -> AgentFeedbackView:
        """The agent's feedback page: outcomes, votes and questions of the last ``days``.

        An admin reads any agent's, a creator their own; another creator's agent is
        refused the same as one that does not exist. The view never names who asked
        or who voted, and shows a question's text only while retention keeps it.
        A plane built without a feedback store has empty sections. ``findings`` is what went
        wrong often enough to fix, over its own window, without what was closed.
        """
        await self._require_sees(tenant_id, actor, agent_id)
        now = self._clock()
        since = now - timedelta(days=days)
        if self._feedback_reads is None:
            view = empty_view(agent_id, since)
        else:
            view = await self._feedback_reads.read(tenant_id, agent_id, since)
        if self._findings is None:
            return view
        signals = await self._findings.signals(tenant_id, agent_id, now - WINDOW)
        marks = await self._findings.marks(tenant_id, agent_id)
        return replace(view, findings=tuple(open_findings(signals, marks)))

    async def _require_sees(self, tenant_id: str, actor: Actor, agent_id: str) -> Principal:
        """An admin, or the agent's creator. For anyone else the agent does not exist."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        agent = await self._agents.get_agent(tenant_id, agent_id)
        if agent is None or not who.sees(agent_id):
            raise AgentNotFound(f"agent '{agent_id}' does not exist")
        return who

    async def close_finding(
        self,
        tenant_id: str,
        actor: Actor,
        agent_id: str,
        kind: str,
        subject: str,
        why: str,
        request_id: str | None = None,
    ) -> None:
        """Take a finding off the agent's feedback page, as fixed or as not a problem. Whoever
        may read the page may close.

        The count it has now is stored, which decides when it is back (``findings``). One that
        is not listed any more changes nothing and records nothing, and so does a repeated
        ``request_id``. The event names the kind and the action, never a field's name.
        """
        who = await self._require_sees(tenant_id, actor, agent_id)
        if why not in CLOSED_WHY:
            raise ConfigError("choose whether it is fixed or not a problem")
        if self._findings is None:
            raise ConfigError("findings cannot be closed on this console")
        now = self._clock()
        signals = await self._findings.signals(tenant_id, agent_id, now - WINDOW)
        async with self._uow.begin(tenant_id) as conn:
            if await self._already_done(tenant_id, "finding_close", request_id, conn):
                return
            marks = await self._findings.marks(tenant_id, agent_id, conn=conn)
            found = next(
                (f for f in open_findings(signals, marks) if f.key == (kind, subject)), None
            )
            if found is None:
                return
            version = await self._live_or_newest(tenant_id, agent_id, conn)
            await self._findings.close(
                tenant_id, agent_id, found.key, why, found.count, who.user_id, now, conn=conn
            )
            await self._record(
                "finding_close",
                tenant_id,
                who.user_id,
                version=version,
                tool=why,
                target=":".join(part for part in (kind, action_of(subject)) if part),
                request_id=request_id,
                conn=conn,
            )

    async def _already_done(
        self, tenant_id: str, kind: str, request_id: str | None, conn: Any
    ) -> bool:
        """Whether this request was carried out before, so a repeat changes nothing."""
        if request_id is None:
            return False
        key = self._event_key(tenant_id, kind, request_id)
        return await self._audit.get(tenant_id, key, conn=conn) is not None

    async def _live_or_newest(
        self, tenant_id: str, agent_id: str, conn: Any
    ) -> AgentVersionRecord | None:
        """The version that is on, or the newest one of an agent with none on."""
        live = await self._agents.published(tenant_id, agent_id, conn=conn)
        if live is None:
            return next(iter(await self._agents.versions(tenant_id, agent_id)), None)
        return await self._agents.get_version(tenant_id, agent_id, live.version, conn=conn)

    async def versions(
        self, tenant_id: str, actor: Actor, agent_id: str
    ) -> list[AgentVersionRecord]:
        """An agent's versions. A creator gets none for an agent that is not theirs, the same
        as for one that does not exist."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        if not who.sees(agent_id):
            return []
        return await self._agents.versions(tenant_id, agent_id)

    async def get_version(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> AgentVersionRecord | None:
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        if not who.sees(agent_id):
            return None
        return await self._agents.get_version(tenant_id, agent_id, version)

    async def list_members(self, tenant_id: str, actor: str) -> list[MemberRecord]:
        """The member rows. A configured admin has no row; see ``role_of``."""
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._members.list_members(tenant_id)

    async def audit_log(
        self,
        tenant_id: str,
        actor: str,
        limit: int = 50,
        before: datetime | None = None,
        before_seq: int | None = None,
        agent_id: str | None = None,
        since: datetime | None = None,
    ) -> list[AuditEvent]:
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._audit.list(tenant_id, limit, before, before_seq, agent_id, since)

    async def run_owners(self, tenant_id: str, events: list[AuditEvent]) -> dict[str, str]:
        """Who set up the work behind the events that nobody asked for, by conversation."""
        runs = {e.conversation_id for e in events if e.conversation_id and not e.requester_user_id}
        return await self._triggers.owners(tenant_id, sorted(runs)) if runs else {}

    async def usage_report(
        self, tenant_id: str, actor: Actor, month: str | None = None
    ) -> UsageReport:
        """Usage and cost for a UTC calendar month (``YYYY-MM``; default the current one).

        An admin sees every agent and the tenant's embedding usage. A creator sees
        only the agents they created, which is the agents they may edit. There is no
        per-person view: no row or total here is grouped by who asked.
        """
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        start, end, label = month_bounds(month, self._clock())
        groups = await self._usage.totals(tenant_id, start, end)
        if who.role != ADMIN:
            groups = [g for g in groups if g.agent_id in who.owned_agent_ids]
        teams: dict[tuple[str, int], str | None] = {}
        for agent_id, version in {(g.agent_id, g.agent_version) for g in groups if g.agent_id}:
            record = await self._agents.get_version(tenant_id, agent_id, version)
            teams[(agent_id, version)] = None if record is None else (record.agent().team or None)
        return build_report(label, groups, teams)

    async def budgets(self, tenant_id: str, actor: Actor) -> BudgetsView:
        """Each agent's budget against the spend of the current UTC month.

        An admin gets the tenant-wide line and every agent; a creator the agents they
        created and no tenant line. An agent with no budget is listed with no limit.
        """
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        start, end, label = month_bounds(None, self._clock())
        spend = month_spend(await self._usage.totals(tenant_id, start, end))
        rows = {b.agent_id: b for b in await self._budgets.list(tenant_id)}
        agents = [a for a in await self._agents.list_agents(tenant_id) if who.sees(a.agent_id)]
        lines = [
            BudgetLine.of(a.agent_id, rows.get(a.agent_id), spend.of(a.agent_id), AGENT_KINDS)
            for a in sorted(agents, key=lambda a: a.agent_id)
        ]
        tenant = BudgetLine.of(None, rows.get(None), spend.tenant) if who.role == ADMIN else None
        cap = await self._budgets.platform_cap(tenant_id) if who.role == ADMIN else None
        return BudgetsView(label, tenant, lines, platform_line(tenant_id, cap, spend.tenant))

    async def budget_stops(self, tenant_id: str, actor: Actor) -> BudgetStops:
        """The budgets that stop agents now, for saying why one is not answering.

        A creator gets their own agents, and whether the tenant's budget or the platform's cap
        stops all of them, never its amount. It reads the month's rollup, so a list of agents
        may ask for it.
        """
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        rows = await self._budgets.list(tenant_id)
        cap = await self._budgets.platform_cap(tenant_id)
        if not rows and cap is None:
            return BudgetStops()
        start, _, _ = month_bounds(None, self._clock())
        spend = month_spend(await self._usage.month_totals(tenant_id, start))
        stops = BudgetStops()
        if (platform := platform_line(tenant_id, cap, spend.tenant)) is not None:
            stops.platform = platform.stop_reason
        for row in rows:
            if row.agent_id is None:
                stops.tenant = BudgetLine.of(None, row, spend.tenant).stop_reason
            elif who.sees(row.agent_id) and (
                reason := BudgetLine.of(row.agent_id, row, spend.of(row.agent_id)).stop_reason
            ):
                stops.agents[row.agent_id] = reason
        return stops

    async def switches(self, tenant_id: str, actor: Actor) -> SwitchesView:
        """Every switch and its state. An admin sees every agent; a creator their own."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        agents = [a for a in await self._agents.list_agents(tenant_id) if who.sees(a.agent_id)]
        state = await read_state(self._switches, tenant_id)
        state = replace(state, names=await self.catalog.system_names(tenant_id))
        return SwitchesView.build(state, sorted(a.agent_id for a in agents))

    async def check_version_grants(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> list[GrantReport]:
        """Check a version's Notion grants. Read-only; editors and admins.

        An admin gets the full report. Anyone else gets ok or a problem category per grant
        and nothing about the objects (schema, property names, titles).
        """
        role = await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        reports = await self._grant_checker.check(tenant_id, record.agent())
        return reports if role == ADMIN else [r.without_detail() for r in reports]

    async def version_review(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> VersionReview:
        """The access review of a version for an editor or admin (see ``VersionReview``)."""
        role = await self._require_editor(tenant_id, actor, agent_id)
        who = await self._principal(tenant_id, actor)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        review = VersionReview(picks=await self._picks.for_agent(tenant_id, agent_id))
        if record.status not in ("draft", PENDING):
            return review
        review.diff = await self._access_diff(tenant_id, agent_id, record.agent(), reader=who)
        review.asked_by = _named_asking(who, review.diff.asked_by)
        if role == ADMIN:
            try:
                review.reports = await self._grant_checker.check(tenant_id, record.agent())
            except GrantCheckUnavailable:
                review.live_problem = "Notion could not be read just now"
        return review

    async def _access_diff(
        self,
        tenant_id: str,
        agent_id: str,
        new: AgentVersion,
        conn: Any = None,
        reader: Principal | None = None,
    ) -> AccessDiff:
        """Read from the stores, not the tenant cache: what the approver is shown and what a
        publish compares it with (on the unit of work's ``conn``) must be the same facts.
        Other agents are named only as far as ``reader`` may know of them."""
        config = await self._fresh_config(tenant_id, conn=conn)
        agents = await self._agents.published_all(tenant_id, conn=conn)

        def reach(agent: AgentVersion) -> EffectiveAudience:
            return effective_audience(agent, config, agents) if config else _no_config(agent)

        published = agents.get(agent_id)
        diff = diff_access(
            published,
            new,
            None if published is None else reach(published),
            reach(new),
            await self.catalog.tools(tenant_id, new),
        )
        diff.reach = reach(new)
        diff.published = "none" if published is None else str(published.version)
        handed_over = handover_reach(new, config, agents) if config else []
        diff.changes += handed_over
        names = {} if reader is None else _known_names(reader, agents)
        was = None if published is None else reach(published)
        diff.changes += partner_changes(published, new, agents, was, diff.reach, names)
        diff.asked_by = _asking(agent_id, agents)
        diff.depends_on_others = bool(handed_over or new.partners or diff.asked_by) or any(
            agent is not None and agent.audience is None for agent in (published, new)
        )
        return diff

    async def agents_to_ask(self, tenant_id: str, actor: Actor, agent: AgentVersion) -> AgentsToAsk:
        """The agents ``agent`` may ask, the others, and those that may ask it. Somebody who
        makes agents knows of their own and of those open to everybody."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        config = await self._fresh_config(tenant_id)
        assert config is not None  # nobody has a role in a tenant without one
        published = await self._agents.published_all(tenant_id)
        names = _known_names(who, published)

        def shown(agent_id: str) -> OtherAgent:
            if agent_id not in names:
                return OtherAgent(agent_id, why_not=nobody_to_ask(agent_id))
            return OtherAgent(
                agent_id,
                names[agent_id],
                published[agent_id].description,
                why_not(agent, agent_id, config, published),
            )

        known = [shown(i) for i in names if i not in (agent.agent_id, *agent.partners)]
        return AgentsToAsk(
            [shown(i) for i in agent.partners],
            sorted(known, key=lambda a: a.name.casefold()),
            _named_asking(who, _asking(agent.agent_id, published)),
        )

    async def _require_may_ask(
        self,
        tenant_id: str,
        actor: Actor,
        new: AgentVersion,
        before: AgentVersion | None,
        conn: Any = None,
    ) -> None:
        """Refuse a version for each agent it can't ask because of this change: one it adds, or
        one that ``before`` could still ask. An agent that went away or closed meanwhile stops
        no change of another one; it is just not asked."""
        had = () if before is None else before.partners
        added = [p for p in new.partners if p not in had]
        if added and not self.partners_on:
            raise ConfigError(ASKING_OFF)
        if not new.partners:
            return
        config = await self._fresh_config(tenant_id, conn=conn)
        assert config is not None
        published = await self._agents.published_all(tenant_id, conn=conn)
        for partner in new.partners:
            refused = why_not(new, partner, config, published)
            if not refused:
                continue
            if (
                before is not None
                and partner in had
                and why_not(before, partner, config, published)
            ):
                continue
            known = _known_names(await self._principal(tenant_id, actor), published)
            raise ConfigError(refused if partner in known else nobody_to_ask(partner))

    async def audience_view(
        self,
        tenant_id: str,
        actor: Actor,
        agent_id: str,
        version: int,
        count: bool = True,
        reach: EffectiveAudience | None = None,
    ) -> AudienceView:
        """The audience in force for a version and, when ``count``, the people it reaches.
        ``reach`` is the one its review found, so a page shows what its publish form names.

        Any role that reads versions. Slack is read live; a failure is reported in ``problem`` and
        does not fail the page.
        """
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        record = (
            await self._agents.get_version(tenant_id, agent_id, version)
            if who.sees(agent_id)
            else None
        )
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        effective = reach or await self._effective(tenant_id, record.agent())
        if not count or self._audience is None:
            return AudienceView(effective)
        try:
            return AudienceView(
                effective, await self._audience.summary(tenant_id, effective, False)
            )
        except (SlackLookupError, ConfigError) as err:
            return AudienceView(effective, problem=_slack_problem(err))

    async def paused_channels(
        self, tenant_id: str, actor: Actor, agent_id: str | None = None, count: bool = True
    ) -> list[PausedChannel]:
        """The channels where agents are paused, each with the people in it just now.

        An admin reads every agent's; a creator reads the agents they created. With
        ``agent_id`` the actor must be an admin or that agent's creator. Slack is read
        live (the workspace list may be a few minutes old); a failure is reported in
        ``problem`` and does not fail the read.
        """
        if agent_id is not None:
            await self._require_editor(tenant_id, actor, agent_id)
            pauses = await self._pauses.list_active(tenant_id, agent_id)
        else:
            who = await self._require(tenant_id, actor, ADMIN, CREATOR)
            pauses = [p for p in await self._pauses.list_active(tenant_id) if who.sees(p.agent_id)]
        views = []
        for pause in pauses:
            if not count or self._audience is None:
                views.append(PausedChannel(pause))
                continue
            try:
                summary = await self._audience.summary(tenant_id, _channel_only(pause), False)
            except (SlackLookupError, ConfigError) as err:
                views.append(PausedChannel(pause, problem=_slack_problem(err)))
            else:
                views.append(PausedChannel(pause, summary))
        return views

    async def resume_channel(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        channel: str,
        confirm_audience: dict[str, int] | None = None,
        request_id: str | None = None,
    ) -> PauseRecord:
        """End a pause. The agent's creator or an admin, who confirms who is in the channel.

        ``confirm_audience`` must equal a fresh count of the channel's people (total,
        guests, external), as a publish asks. A plane built without a counter does not
        ask: only tests do that.
        """
        await self._require_editor(tenant_id, actor, agent_id)
        pause = await self._pauses.get_active(tenant_id, agent_id, channel)
        if pause is None:
            raise NotPaused(f"agent '{agent_id}' is not paused in channel '{channel}'")
        counts = ""
        if self._audience is not None:
            summary = await self._confirmed_channel(tenant_id, pause, confirm_audience)
            c = summary.confirmation()
            counts = f" total={c['total']} guests={c['guests']} external={c['external']}"
        published = await self._agents.published(tenant_id, agent_id)
        version = (
            None
            if published is None
            else await self._agents.get_version(tenant_id, agent_id, published.version)
        )
        async with self._uow.begin(tenant_id) as conn:
            closed = await self._pauses.close_pause(
                tenant_id, agent_id, channel, actor, self._clock(), conn=conn
            )
            if closed is None:
                raise NotPaused(f"agent '{agent_id}' is not paused in channel '{channel}'")
            await self._record(
                "audience_resume",
                tenant_id,
                actor,
                version=version,
                agent_id=agent_id,
                approver=actor,
                target=f"{channel}{counts}",
                tool=pause.reason,
                request_id=request_id,
                conn=conn,
            )
        return closed

    # --- work an agent does by itself ------------------------------------------

    async def work_by_itself(
        self, tenant_id: str, actor: Actor, agent_id: str
    ) -> list[WorkByItself]:
        """What the published version does by itself, for whoever may see the agent."""
        who = await self._require_sees(tenant_id, actor, agent_id)
        published = await self._agents.published(tenant_id, agent_id)
        if published is None or not published.triggers:
            return []
        states = await self._triggers.states(tenant_id, agent_id)
        runs = await self._triggers.runs(
            tenant_id, agent_id, [t.trigger_id for t in published.triggers]
        )
        by_event = any(t.when for t in published.triggers)
        watches = (
            await self._watches.standing(tenant_id, agent_id, self._clock()) if by_event else {}
        )
        waited_for = {trigger_id for trigger_id, w in watches.items() if w.waits}
        return [
            WorkByItself(
                t,
                states.get(t.trigger_id, TriggerState()),
                runs.get(t.trigger_id, []),
                who.role == ADMIN or t.owner == who.user_id,
                watches.get(t.trigger_id, Standing()),
                await self._held_up(tenant_id, published, t, t.trigger_id in waited_for),
            )
            for t in published.triggers
        ]

    async def _held_up(
        self, tenant_id: str, agent: AgentVersion, trigger: Trigger, waited_for: bool
    ) -> str:
        """Why nothing that came in may start this work now, as the worker finds it
        (``TriggerRunActivities.event_refusal``), beside what stops the whole agent. A system
        that is turned off isn't looked at either, so that is told also when nothing waits."""
        if trigger.when is None:
            return ""
        switches = await read_state(self._switches, tenant_id)
        if switches.connector_off(trigger.when.event.connector):
            return SWITCHED_OFF
        if not waited_for:
            return ""
        if trigger.post_to and await self._pauses.get_active(
            tenant_id, agent.agent_id, trigger.post_to
        ):
            return PLACE_PAUSED
        now = self._clock()
        if proposable(agent, await self.catalog.tools(tenant_id, agent), trigger.owner):
            waiting = await self._tasks.waiting_proposals(
                tenant_id,
                ids.proposed_tasks_prefix(tenant_id, trigger.trigger_id),
                now - WAITS_AT_MOST,
            )
            if free_changes(agent, len(waiting)) == 0:
                return NO_CHANGES
        refused = await self._triggers.refusal(
            tenant_id, agent.agent_id, trigger.trigger_id, self._trigger_limits, now
        )
        return refused or ""

    async def pause_work(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        trigger_id: str,
        request_id: str | None = None,
    ) -> None:
        """Stop work the agent does by itself until somebody resumes it: whoever set it up,
        while they may edit the agent, or an admin. A run under way posts nothing any more.
        One that is paused already keeps its reason, and records nothing."""

        async def pause(conn: Any) -> bool:
            return await self._triggers.pause(
                tenant_id, agent_id, trigger_id, BY_PERSON, self._clock(), by=actor, conn=conn
            )

        await self._change_work(
            "work_pause", tenant_id, actor, agent_id, trigger_id, request_id, pause
        )

    async def resume_work(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        trigger_id: str,
        request_id: str | None = None,
    ) -> None:
        """End a pause, by whoever may pause. ``TriggerOutsideAudience`` while whoever set it
        up may not use the agent there: the next run would only pause it again."""
        live, trigger = await self._their_work(tenant_id, actor, agent_id, trigger_id)
        await self._check_trigger_audience(
            tenant_id, replace(live.agent(), triggers=(trigger,)), "Nothing was resumed"
        )

        async def resume(conn: Any) -> bool:
            return await self._triggers.resume(tenant_id, agent_id, trigger_id, conn=conn)

        await self._change_work(
            "work_resume", tenant_id, actor, agent_id, trigger_id, request_id, resume
        )

    async def _change_work(
        self,
        kind: str,
        tenant_id: str,
        actor: str,
        agent_id: str,
        trigger_id: str,
        request_id: str | None,
        change: Callable[[Any], Awaitable[bool]],
    ) -> None:
        async with self._uow.begin(tenant_id) as conn:
            live, _ = await self._their_work(tenant_id, actor, agent_id, trigger_id, conn)
            if await self._already_done(tenant_id, kind, request_id, conn):
                return
            if await change(conn):
                await self._record(
                    kind,
                    tenant_id,
                    actor,
                    version=live,
                    target=trigger_id,
                    request_id=request_id,
                    conn=conn,
                )

    async def _their_work(
        self, tenant_id: str, actor: str, agent_id: str, trigger_id: str, conn: Any = None
    ) -> tuple[AgentVersionRecord, Trigger]:
        """The published version and the work in it that the actor may pause and resume."""
        role = await self.require_agent_editor_in(conn, tenant_id, actor, agent_id)
        published = await self._agents.published(tenant_id, agent_id, conn=conn)
        triggers = () if published is None else published.triggers
        trigger = next((t for t in triggers if t.trigger_id == trigger_id), None)
        live = (
            None
            if published is None or trigger is None
            else await self._agents.get_version(tenant_id, agent_id, published.version, conn=conn)
        )
        if live is None or trigger is None:
            raise AgentStoreError("The agent doesn't do this work any more. Nothing was changed.")
        if role != ADMIN and trigger.owner != actor:
            raise Forbidden("Only whoever set this up, or an admin, can pause or resume it.")
        return live, trigger

    async def _confirmed_channel(
        self, tenant_id: str, pause: PauseRecord, confirm: dict[str, int] | None
    ) -> AudienceSummary:
        """The fresh count of the paused channel, once the confirmation matches it."""
        assert self._audience is not None
        try:
            summary = await self._audience.summary(tenant_id, _channel_only(pause), True)
        except (SlackLookupError, ConfigError) as err:
            raise AudienceCheckUnavailable(
                f"could not count the people in this channel: {_slack_problem(err)}. "
                "Nothing was resumed; try again."
            ) from err
        now = summary.confirmation()
        said = (
            f"{counted(now['total'], 'person is', 'people are')} in this channel "
            f"({counted(now['guests'], 'guest', 'guests')}, "
            f"{now['external']} from other workspaces)"
        )
        if confirm is None:
            raise AudienceNotConfirmed(
                f"{said}. Confirm that they may see what this agent says here: send "
                f"confirm_audience {json.dumps(now)}.",
                counts=now,
                place="channel",
            )
        if confirm != now:
            raise AudienceNotConfirmed(
                f"The people in this channel changed since they were counted: {said}. "
                "Review them and confirm again.",
                counts=now,
                place="channel",
                changed=True,
            )
        return summary

    async def _effective(self, tenant_id: str, agent: AgentVersion) -> EffectiveAudience:
        config = await self._fresh_config(tenant_id)
        if config is None or agent.audience is not None:
            published: dict[str, AgentVersion] = {}
        else:
            published = await self._agents.published_all(tenant_id)
        return effective_audience(agent, config, published) if config else _no_config(agent)

    async def _check_mapped_channels(self, tenant_id: str, agent: AgentVersion) -> None:
        config = await self._fresh_config(tenant_id)
        if config is None:
            return
        if problems := channel_audience_problems(config.channels, {agent.agent_id: agent}):
            raise ChannelOutsideAudience(
                f"cannot publish agent '{agent.agent_id}': {problems[0]}. Add the channel to "
                "the audience, or take it out of the tenant file's channels."
            )

    async def _check_trigger_audience(
        self, tenant_id: str, agent: AgentVersion, undone: str = "Nothing was published"
    ) -> None:
        """Every trigger posts where the audience in force lets its owner in. ``undone`` is what
        a refusal says did not happen when Slack can't be asked."""
        if not agent.triggers:
            return
        audience = await self._effective(tenant_id, agent)
        for trigger in agent.triggers:
            if place_refusal(audience, trigger.post_to or None):
                raise TriggerOutsideAudience(
                    f"This agent posts by itself {_posting_place(trigger)}, where it answers "
                    f"nobody ({agent.starts_words(trigger, str)}). Let it answer there, or remove that "
                    "work and add it again for another place.",
                    (trigger.post_to,),
                )
        config = await self._fresh_config(tenant_id)
        if config is None or self._slack_for is None:
            raise AudienceCheckUnavailable(
                f"could not ask Slack about the people this agent works for by itself. {undone}."
            )
        try:
            directory = SlackDirectory(await self._slack_for(tenant_id))
            for trigger in agent.triggers:
                owner = await directory.user(trigger.owner)
                let_in = person_refusal(owner, config.slack_team_id, audience.guests) is None and (
                    bool(trigger.post_to) or await dm_open_to(audience, trigger.owner, directory)
                )
                if not let_in:
                    raise TriggerOutsideAudience(
                        f"This agent posts by itself {_posting_place(trigger)} for "
                        f"{trigger.owner}, who may not use it there "
                        f"({agent.starts_words(trigger, str)}). "
                        "To keep that work, remove it from the agent and add it again: it is "
                        "then set up by you.",
                        (trigger.owner, trigger.post_to),
                    )
        except (SlackLookupError, ConfigError) as err:
            raise AudienceCheckUnavailable(
                "could not check the people this agent works for by itself: "
                f"{_slack_problem(err)}. {undone}; try again."
            ) from err

    async def _confirmed_audience(
        self, tenant_id: str, agent: AgentVersion, confirm: dict[str, int] | None
    ) -> AudienceSummary:
        """The fresh count, once the approver's confirmation matches it."""
        assert self._audience is not None
        effective = await self._effective(tenant_id, agent)
        try:
            summary = await self._audience.summary(tenant_id, effective, True)
        except (SlackLookupError, ConfigError) as err:
            raise AudienceCheckUnavailable(
                f"could not count the people who can reach this agent: {_slack_problem(err)}. "
                "Nothing was published; try again."
            ) from err
        now = summary.confirmation()
        said = (
            f"{counted(now['total'], 'person', 'people')} can reach this agent "
            f"({counted(now['guests'], 'guest', 'guests')}, "
            f"{now['external']} from other workspaces)"
        )
        if confirm is None:
            raise AudienceNotConfirmed(
                f"{said}. Confirm that they may see what this agent can access: send "
                f"confirm_audience {json.dumps(now)}.",
                counts=now,
                place="agent",
            )
        if confirm != now:
            raise AudienceNotConfirmed(
                f"The people who can reach this agent changed since they were counted: {said}. "
                "Review them and confirm again.",
                counts=now,
                place="agent",
                changed=True,
            )
        return summary

    # --- agents --------------------------------------------------------------

    def _settled(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        definition: dict[str, Any],
        before: tuple[Trigger, ...] = (),
        base_sha256: str = "",
    ) -> dict[str, Any]:
        """The definition ``actor`` saves, with the owner of each trigger written by the runtime
        (``triggers.settle``). ``before`` are those of the draft it replaces."""
        if "triggers" not in definition:
            return definition
        try:
            triggers = settle(
                definition["triggers"],
                before,
                actor,
                partial(ids.trigger_id, tenant_id, agent_id, version, base_sha256),
            )
        except BadTrigger as err:
            raise ConfigError(f"agent '{agent_id}' triggers: {err}") from err
        self._require_triggers_on(triggers, before)
        return _with_triggers(definition, triggers)

    def _require_triggers_on(
        self, triggers: tuple[Trigger, ...], before: tuple[Trigger, ...]
    ) -> None:
        """The release before triggers can't read a definition that holds one, so none is added
        while they are off. What is there already may stay or go."""
        added = set(triggers) - set(before)
        if not self.triggers_on and added:
            raise ConfigError(
                "Work an agent does by itself isn't turned on here, so it can't be added or "
                "changed."
            )
        if not self.event_triggers_on and any(t.when for t in added):
            raise ConfigError(
                "Work that starts when something happens isn't turned on here, so it can't be "
                "added or changed."
            )

    async def add_agent(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        definition: dict[str, Any],
        request_id: str | None = None,
        *,
        within: Within | None = None,
    ) -> AgentVersionRecord:
        """Create an agent as version 1, a draft, with the actor as its creator.

        A definition with no ``actions``, or a null one, starts with none: nothing is on until
        the creator chooses it (D-52). ``within`` joins the unit of work, so what it stores is
        kept with the agent or not at all.
        """
        role = await self._require_role(tenant_id, actor, ADMIN, CREATOR)
        if agent_id == NEW_AGENT_PATH:
            raise ConfigError(f"The console uses the agent ID '{agent_id}' itself. Choose another.")
        if definition.get("actions") is None:
            definition = {**definition, "actions": []}
        definition = self._settled(tenant_id, actor, agent_id, 1, definition)
        async with self._uow.begin(tenant_id) as conn:
            record = await self._agents.create_agent(
                tenant_id, agent_id, definition, actor, conn=conn
            )
            if role != ADMIN and record.agent().approval.approvers:
                raise ApproversLocked()
            _require_trigger_places(record.agent())
            _require_known_actions(
                record.agent(), await self.catalog.tools(tenant_id, record.agent())
            )
            await self._require_may_ask(tenant_id, actor, record.agent(), None, conn)
            await self._record(
                "agent_create", tenant_id, actor, version=record, request_id=request_id, conn=conn
            )
            if within is not None:
                await within(conn)
        return record

    async def new_draft(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        from_version: int | None = None,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """The agent's open version, or a new draft (see ``open_draft``)."""
        record, _ = await self.open_draft(tenant_id, actor, agent_id, from_version, request_id)
        return record

    async def open_draft(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        from_version: int | None = None,
        request_id: str | None = None,
        replaces: Replaces | None = None,
        *,
        within: Within | None = None,
        live_sha256: str | None = None,
    ) -> tuple[AgentVersionRecord, bool]:
        """The version to work on, and whether this request made it. ``within`` is
        ``edit_draft``'s. ``live_sha256`` is the hash of the published version the caller was
        shown: ``DraftChanged`` instead of a new draft when another one is on by now.

        When the agent has an open version (draft or pending) that one is returned, nothing
        is made and nothing is audited. Otherwise it is a new draft copied from
        ``from_version``, or from the published version.

        ``replaces`` names the open version the person was shown and chose to start again
        without: a new draft is made and takes its place as the open one, and the event
        records which it replaced. ``DraftChanged`` when that version moved on.

        With a ``request_id`` the call is idempotent: a retry finds the event the first
        attempt recorded and returns that draft, so it never makes a second one.

        A creator's copy of an older version keeps the approvers that are on now: copying is no
        way around the admin who set them. A trigger that is not on now, exactly as copied,
        becomes the actor's.
        """
        role = await self._require_editor(tenant_id, actor, agent_id)
        async with self._uow.begin(tenant_id) as conn:
            if within is not None:
                await within(conn)
            if request_id is not None:
                key = self._event_key(tenant_id, "agent_draft", request_id)
                seen = await self._audit.get(tenant_id, key, conn=conn)
                if seen is not None:
                    first = (
                        None
                        if seen.agent_id != agent_id or seen.agent_version is None
                        else await self._agents.get_version(
                            tenant_id, agent_id, seen.agent_version, conn=conn
                        )
                    )
                    if first is None:
                        raise AgentStoreError("this request ID was used for another change")
                    return first, True
            record, created = await self._agents.open_draft(
                tenant_id, agent_id, actor, from_version, conn=conn, replaces=replaces
            )
            if not created:
                return record, False
            # The new draft carries the source version's test cases, as it carries its
            # definition. open_draft found a source, so there is one to copy from.
            source = from_version
            published = await self._agents.published(tenant_id, agent_id, conn=conn)
            if source is None:
                source = None if published is None else published.version
            if source is not None and live_sha256 is not None:
                live = await self._agents.get_version(tenant_id, agent_id, source, conn=conn)
                if live is not None and live.base_sha256 != live_sha256:
                    raise draft_changed(live)
            if source is not None:
                for cases in (self._test_sets, self._decision_checks):
                    await cases.copy_cases(tenant_id, agent_id, source, record.version, conn=conn)
            definition = dict(record.definition)
            if record.agent().actions is None:
                # A copy of a version that predates actions: it gets the explicit list of what
                # that version offers, so editing never drops an ability silently (D-52).
                definition["actions"] = sorted(effective_actions(record.agent()))
            on_now = _approvers(record) if published is None else published.approval.approvers
            if role != ADMIN and on_now != _approvers(record):
                definition["approval"] = {
                    **(definition.get("approval") or {}),
                    "approvers": on_now,
                }
            copied = record.agent().triggers
            live = () if published is None else published.triggers
            self._require_triggers_on(copied, live)
            had = () if published is None else published.partners
            if not self.partners_on and set(record.agent().partners) - set(had):
                raise ConfigError(ASKING_OFF)
            if (triggers := settle_copy(copied, live, actor)) != copied:
                definition = _with_triggers(definition, triggers)
            if definition != record.definition:
                record = await self._agents.replace_draft(
                    tenant_id,
                    agent_id,
                    record.version,
                    definition,
                    conn=conn,
                    changed_by=actor,
                )
            await self._record(
                "agent_draft",
                tenant_id,
                actor,
                version=record,
                target=None if replaces is None else f"replaces={replaces.version}",
                request_id=request_id,
                conn=conn,
            )
        return record, True

    async def edit_draft(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        definition: dict[str, Any],
        request_id: str | None = None,
        *,
        base_sha256: str,
        within: Within | None = None,
    ) -> AgentVersionRecord:
        """Replace a draft's definition. ``base_sha256`` is the hash of the definition the
        actor was looking at; ``DraftChanged`` when the draft holds another.
        ``within`` runs first in the unit of work, and stops the edit by raising."""
        await self._require_editor(tenant_id, actor, agent_id)
        if definition.get("actions") is None:
            # Only the YAML tenant file and stored versions may leave it out (D-52): an edit
            # that drops the line would turn a chosen list into "everything the grants allow".
            raise ConfigError(
                "Keep the actions line: list what this agent may do, or [] for nothing."
            )
        return await self._change_draft(
            tenant_id,
            actor,
            agent_id,
            version,
            lambda _: definition,
            request_id,
            base_sha256,
            within,
        )

    async def set_draft_actions(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        actions: list[str],
        request_id: str | None = None,
        *,
        base_sha256: str,
    ) -> AgentVersionRecord:
        """Set which actions a draft may use, leaving the rest of its definition as it is.

        The list replaces the whole list, so it is refused with ``DraftChanged`` when the
        draft is not the one the actor ticked from (``base_sha256``)."""
        await self._require_editor(tenant_id, actor, agent_id)
        return await self._change_draft(
            tenant_id,
            actor,
            agent_id,
            version,
            lambda current: {**current.definition, "actions": sorted(set(actions))},
            request_id,
            base_sha256,
        )

    async def set_draft_approvers(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        approvers: dict[str, str],
        request_id: str | None = None,
        *,
        base_sha256: str,
    ) -> AgentVersionRecord:
        """Set who else must approve what a draft changes: the whole map of an action, or
        ``EVERY_CHANGE``, to a Slack user or group ID. Only an admin."""
        await self._require_role(tenant_id, actor, ADMIN)

        def named(current: AgentVersionRecord) -> dict[str, Any]:
            approval = {**(current.definition.get("approval") or {}), "approvers": approvers}
            return {**current.definition, "approval": approval}

        return await self._change_draft(
            tenant_id, actor, agent_id, version, named, request_id, base_sha256
        )

    async def _change_draft(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        change: Callable[[AgentVersionRecord], dict[str, Any]],
        request_id: str | None,
        base_sha256: str | None = None,
        within: Within | None = None,
    ) -> AgentVersionRecord:
        """``_change_draft_in`` as a unit of work of its own."""
        async with self._uow.begin(tenant_id) as conn:
            if within is not None:
                await within(conn)
            return await self._change_draft_in(
                conn, tenant_id, actor, agent_id, version, change, request_id, base_sha256
            )

    async def _change_draft_in(
        self,
        conn: Any,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        change: Callable[[AgentVersionRecord], dict[str, Any]],
        request_id: str | None,
        base_sha256: str | None = None,
    ) -> AgentVersionRecord:
        """One change to the draft as it is under the store's lock, with its event. A repeat
        of a save that already landed writes nothing, so it records nothing. Every way to
        change a draft comes through here, so only an admin gets past with other approvers."""
        before: list[AgentVersionRecord] = []

        def changed(current: AgentVersionRecord) -> dict[str, Any]:
            before.append(current)
            base = base_sha256 or current.base_sha256
            try:
                return self._settled(
                    tenant_id,
                    actor,
                    agent_id,
                    version,
                    change(current),
                    current.agent().triggers,
                    base,
                )
            except ConfigError as err:
                if base != current.base_sha256:
                    # Compared with a draft the actor never saw, the refusal would mislead.
                    raise draft_changed(current) from err
                raise

        record = await self._agents.update_draft(
            tenant_id,
            agent_id,
            version,
            changed,
            conn=conn,
            changed_by=actor,
            base_sha256=base_sha256,
        )
        if before and _approvers(before[0]) != _approvers(record):
            config = await self._fresh_config(tenant_id, conn=conn)
            role = await self._role(tenant_id, actor, config.admins if config else (), conn)
            if role != ADMIN:
                raise ApproversLocked()
        if before:
            agent = record.agent()
            _require_trigger_places(agent)
            _require_known_actions(
                agent, await self.catalog.tools(tenant_id, agent), before[0].agent()
            )
            await self._require_may_ask(tenant_id, actor, agent, before[0].agent(), conn)
        if record not in before:
            if before and (gone := _databases(before[0]) - _databases(record)):
                await self._picks.set_aside(tenant_id, agent_id, gone, conn=conn)
            await self._record(
                "agent_edit",
                tenant_id,
                actor,
                version=record,
                request_id=request_id,
                conn=conn,
            )
        return record

    async def submit_version(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
        *,
        base_sha256: str | None = None,
        tell_admins: bool = True,
    ) -> AgentVersionRecord:
        """Submit a draft for approval. ``base_sha256`` is the hash of the definition the
        actor was looking at; ``DraftChanged`` when the draft holds another. Without it the
        draft is submitted as it is now (a caller that showed nobody a page). ``tell_admins``
        is False for an admin who publishes it in the same step, so nobody is asked."""
        await self._require_editor(tenant_id, actor, agent_id)
        read = await self._agents.get_version(tenant_id, agent_id, version)
        if read is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if read.status == DRAFT and base_sha256 not in (None, read.base_sha256):
            raise draft_changed(read)
        _require_no_gone_action(read.agent(), await self.catalog.tools(tenant_id, read.agent()))
        await self._require_picked(tenant_id, agent_id, version)
        live = await self._agents.published(tenant_id, agent_id)
        await self._require_may_ask(tenant_id, actor, read.agent(), live)
        # A sheet grant's header row and a template grant's blanks and destination drive are
        # read once here, as the definition is frozen for the admin's review, and stored as
        # its columns / blanks / drive_id (D-48, D-49): the creator names none of them, and
        # the admin approves what the agent will write. The Google reads run outside the unit
        # of work, so inside it the draft must still be the one they were made for: columns
        # read from one tab are never submitted for another. The merged definition and the
        # submit commit together, so the hash the admin reviews covers them.
        columns = await self._sheet_columns(tenant_id, read)
        template_reads = await self._template_reads(tenant_id, read)
        markers = await self._section_reads(tenant_id, read)
        calendars = await self._calendar_reads(tenant_id, read)
        forms = await self._form_reads(tenant_id, read)
        reads = (columns, template_reads, markers, calendars, forms)
        looked_up = any(r is not None for r in reads)

        def with_reads(current: AgentVersionRecord) -> dict[str, Any]:
            if current.base_sha256 != read.base_sha256:
                raise draft_changed(current)
            definition = agent_definition(current.agent())
            drive_block = definition.get("grants", {}).get("drive", {})
            for entry in drive_block.get("sheets", []):
                if columns is not None and entry["id"] in columns:
                    entry.update(columns[entry["id"]])
            for entry in drive_block.get("templates", []):
                if template_reads is not None and entry["id"] in template_reads:
                    entry.pop("file_type", None)
                    entry.update(template_reads[entry["id"]])
            for entry in drive_block.get("sections", []):
                if markers is not None and entry["id"] in markers:
                    entry["marker"] = markers[entry["id"]]
            for entry in definition.get("grants", {}).get("calendar", {}).get("calendars", []):
                if calendars is not None and entry["id"] in calendars:
                    entry.update(calendars[entry["id"]])
            for entry in definition.get("grants", {}).get("forms", []):
                if forms is not None and entry["id"] in forms:
                    entry["name"] = forms[entry["id"]]
            return definition

        async with self._uow.begin(tenant_id) as conn:
            if looked_up:
                await self._agents.update_draft(
                    tenant_id, agent_id, version, with_reads, conn=conn, changed_by=actor
                )
            record = await self._agents.submit(
                tenant_id,
                agent_id,
                version,
                actor,
                conn=conn,
                base_sha256=None if looked_up else read.base_sha256,
            )
            await self._record(
                "agent_submit", tenant_id, actor, version=record, request_id=request_id, conn=conn
            )
        if tell_admins:
            self.review_notices.submitted(record, actor)
        return record

    async def _sheet_columns(
        self, tenant_id: str, record: AgentVersionRecord
    ) -> dict[str, dict[str, Any]] | None:
        """Each granted sheet's live header by sheet ID — its columns and where they start
        (``header_row``, ``first_column``) — or None when there is nothing to read (no sheet
        grant, or not a draft). The header is the first row in the tab's first 20 rows with
        two or more non-empty cells, wherever it starts (D-48).

        Refuses when Drive is not set up or connected, or a sheet's header cannot be read,
        does not fit the card and the Edit form, or repeats a column name (D-48). The write
        reads the header again just before appending, so a column changed after this still
        refuses the append.
        """
        if record.status != DRAFT:
            return None
        sheets = [g for g in record.agent().grants.drive if g.kind == "sheet"]
        if not sheets:
            return None
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        reader = DriveReader(self._google, row.service_account_email)
        columns: dict[str, dict[str, Any]] = {}
        for grant in sheets:
            try:
                tab = await reader.read_sheet(grant.id, grant.tab, header_only=True)
            except GoogleError as err:
                raise ConfigError(
                    f"could not read the header row of sheet '{grant.name}': {err}"
                ) from err
            header = list(tab.header)
            if not header:
                raise ConfigError(
                    f"the tab '{grant.tab}' of sheet '{grant.name}' has no header row"
                )
            if any(not name.strip() for name in header):
                raise ConfigError(
                    f"The header row of '{grant.tab}' in '{grant.name}' has an empty column; "
                    "give every column a name"
                )
            duplicates = [name for i, name in enumerate(header) if name in header[:i]]
            if duplicates:
                raise ConfigError(
                    f"the header row of sheet '{grant.name}' has a duplicate column name "
                    f"('{duplicates[0]}'); each column needs its own name"
                )
            if len(header) > MAX_SHEET_COLUMNS:
                raise ConfigError(f"sheet '{grant.name}' has more than {MAX_SHEET_COLUMNS} columns")
            if any(len(name) > MAX_COLUMN_NAME for name in header):
                raise ConfigError(
                    f"a column name of sheet '{grant.name}' is longer than "
                    f"{MAX_COLUMN_NAME} characters"
                )
            columns[grant.id] = {
                "columns": header,
                "header_row": tab.header_row,
                "first_column": tab.first_column,
            }
        return columns

    async def _template_reads(
        self, tenant_id: str, record: AgentVersionRecord
    ) -> dict[str, dict[str, Any]] | None:
        """Each granted template's ``{{field name}}`` blanks, its file type when it is a deck
        and its destination folder's shared drive by template ID, or None when there is nothing to read (no template grant, or
        not a draft).

        Refuses when Drive is not set up or connected, a template is not an untrashed Google
        Doc or Google Slides deck, its text cannot be read or its blanks do not fit the card and the Edit form
        (D-49). The reads are the template's metadata and text and the folder's metadata
        only, never the whole Drive; duplicate blank names collapse to one. The write fills
        the blanks the definition froze here and refuses a folder whose live shared drive is
        not the one recorded here.
        """
        if record.status != DRAFT:
            return None
        templates = [g for g in record.agent().grants.drive if g.kind == "template"]
        if not templates:
            return None
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        reader = DriveReader(self._google, row.service_account_email)
        reads: dict[str, dict[str, Any]] = {}
        for grant in templates:
            try:
                file = await reader.get_file(grant.id)
            except GoogleError as err:
                raise ConfigError(f"could not read the template '{grant.name}': {err}") from err
            if file.mime_type not in TEMPLATE_MIMES or file.trashed:
                raise ConfigError(
                    f"template '{grant.name}' must be a Google Doc or a Google Slides deck"
                )
            file_type = TEMPLATE_MIMES[file.mime_type]
            try:
                text = await reader.read_template_text(grant.id, file_type)
            except GoogleError as err:
                raise ConfigError(f"could not read the template '{grant.name}': {err}") from err
            names = list(template_blank_names(text))
            if len(names) > MAX_TEMPLATE_BLANKS:
                raise ConfigError(
                    f"template '{grant.name}' has more than {MAX_TEMPLATE_BLANKS} blanks"
                )
            if any(len(name) > MAX_BLANK_NAME for name in names):
                raise ConfigError(
                    f"a blank name of template '{grant.name}' is longer than "
                    f"{MAX_BLANK_NAME} characters"
                )
            try:
                folder = await reader.get_file(grant.folder_id)
            except GoogleError as err:
                raise ConfigError(
                    f"could not read the destination folder of template '{grant.name}': {err}"
                ) from err
            reads[grant.id] = {"blanks": names, "drive_id": folder.drive_id}
            if file_type:
                reads[grant.id]["file_type"] = file_type
        return reads

    async def _section_reads(
        self, tenant_id: str, record: AgentVersionRecord
    ) -> dict[str, str] | None:
        """Check each granted section's heading exists exactly once in its Doc and the section
        holds only text, horizontal lines and tables (D-50), reading the Doc's metadata
        (``files.get``) and its body (``documents.get``). The creator names the heading; submit
        verifies it so the admin reviews a section the agent can actually replace, and records
        the style signature of the line that carries it (a heading style, or a normal line
        wholly bold, underlined or in capitals) by section ID, so a line that later changes
        style no longer marks the section. Refuses when Drive is not set up or connected, the
        Doc is not an untrashed Google Doc, the heading is missing or appears more than once, or
        the section holds an image. The heading is the creator's, frozen as typed (stripped of
        surrounding whitespace at parse). None when there is nothing to read."""
        if record.status != DRAFT:
            return None
        sections = [g for g in record.agent().grants.drive if g.kind == "section"]
        if not sections:
            return None
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        reader = DriveReader(self._google, row.service_account_email)
        markers: dict[str, str] = {}
        for grant in sections:
            try:
                file = await reader.get_file(grant.doc_id)
            except GoogleError as err:
                raise ConfigError(f"could not read the Doc '{grant.name}': {err}") from err
            if file.mime_type != MIME_DOC or file.trashed:
                raise ConfigError(f"section '{grant.name}' must be a Google Doc")
            try:
                doc = await reader.read_doc(grant.doc_id)
            except GoogleError as err:
                _log_unread_doc(tenant_id, err)
                raise ConfigError(f"could not read the Doc '{grant.name}': {err}") from err
            matches = heading_matches(doc.paragraphs, grant.heading)
            if not matches:
                raise ConfigError(heading_missing_text(grant.heading, grant.name))
            if len(matches) > 1:
                raise ConfigError(heading_duplicated_text(grant.heading, grant.name))
            if error := section_plain_error(doc, grant.heading, matches[0]):
                raise ConfigError(error)
            markers[grant.id] = marker_signature(doc.paragraphs[matches[0]]) or ""
        return markers

    async def _check_template_folders(self, tenant_id: str, agent: AgentVersion) -> None:
        """Refuse a publish whose template destination folder is not in a shared drive (D-49).

        The pilot's service account cannot own files, so a new Doc can only be created inside
        a shared drive: the folder's ``driveId`` must be set, and the grant must record the
        shared drive the submit read (the admin reviewed it). A folder outside a shared drive
        is refused with plain words; a folder that cannot be read refuses the publish too.
        """
        templates = [g for g in agent.grants.drive if g.kind == "template"]
        if not templates:
            return
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        reader = DriveReader(self._google, row.service_account_email)
        for grant in templates:
            try:
                folder = await reader.get_file(grant.folder_id)
            except GoogleError as err:
                raise ConfigError(
                    f"could not read the destination folder of template '{grant.name}': {err}"
                ) from err
            if folder.mime_type != MIME_FOLDER or folder.trashed:
                raise ConfigError(f"the destination of template '{grant.name}' is not a folder")
            if not folder.drive_id:
                raise ConfigError(SHARED_DRIVE_FOLDER_TEXT)
            if not grant.drive_id:
                raise ConfigError(
                    f"the destination of template '{grant.name}' has no shared drive recorded; "
                    "submit the version again so it is read"
                )

    async def _require_picked(
        self, tenant_id: str, agent_id: str, version: int, action: str = "submit again"
    ) -> None:
        """With the picker required, a grant new since the published version must have been
        chosen from the creator's own Notion. Grants an admin already approved are kept.

        Checked at submit and again at a test run: a grant picked after the last submit
        still needs its pick before a run reads with it. ``action`` names what to retry.
        """
        if not self._require_picker:
            return
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            return  # the store refuses it with its own message
        published = await self._agents.published(tenant_id, agent_id)
        approved = set() if published is None else set(_all_grant_ids(published))
        picked = await self._picks.for_agent(tenant_id, agent_id)
        missing = {
            nid: label
            for nid, label in _all_grant_ids(record.agent()).items()
            if nid not in approved and nid not in picked
        }
        if missing:
            names = ", ".join(f"'{label}' ({nid})" for nid, label in missing.items())
            raise GrantNotPicked(
                f"not chosen from your Notion: {names}. Use 'Choose from Notion' on the "
                f"version page, then {action}."
            )

    async def lists_to_set_up(
        self,
        tenant_id: str,
        actor: Actor,
        record: AgentVersionRecord,
        draft_only: bool = True,
    ) -> list[str]:
        """The Notion lists this person chose for a draft that it does not use, such as one
        whose columns are not clear. Not one taken out of a draft since it was chosen.
        ``draft_only=False`` answers for a version that is no longer a draft too."""
        await self._require_editor(tenant_id, actor, record.agent_id)
        if draft_only and record.status != DRAFT:
            return []
        who = actor.user_id if isinstance(actor, Principal) else actor
        held = {normalize_id(g.id) for g in record.agent().grants.notion_databases}
        picks = await self._picks.for_agent(tenant_id, record.agent_id)
        return [
            pick.notion_id
            for pick in picks.values()
            if pick.kind == "database"
            and pick.chosen_by(who)
            and not pick.set_aside
            and pick.notion_id not in held
        ]

    async def record_grant_picks(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        objects: list[PickedObject],
        request_id: str | None = None,
    ) -> None:
        """Remember that the actor chose these objects from their own Notion for this agent,
        and grant nothing: ``choose_notion`` grants.

        ``objects`` must come from a listing made with the actor's own Notion token
        (``notion_picker``); the plane trusts its caller for that, as for the actor.
        """
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if not objects:
            return
        async with self._uow.begin(tenant_id) as conn:
            await self._pick_in(conn, tenant_id, actor, record, objects, request_id)

    async def _pick_in(
        self,
        conn: Any,
        tenant_id: str,
        actor: str,
        record: AgentVersionRecord,
        objects: list[PickedObject],
        request_id: str | None,
    ) -> None:
        agent_id = record.agent_id
        await self._picks.record(tenant_id, agent_id, objects, actor, self._clock(), conn=conn)
        # A version that had gone stale is read again once one of its pages is chosen.
        await self._agents.touch_open_versions(
            tenant_id,
            agent_id,
            {normalize_id(o.id) for o in objects},
            conn=conn,
            changed_by=actor,
        )
        await self._record(
            "grant_pick",
            tenant_id,
            actor,
            version=record,
            target=",".join(normalize_id(o.id) for o in objects)[:300],
            request_id=request_id,
            conn=conn,
        )

    async def _draft_to_change(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> AgentVersionRecord:
        """The draft, for an editor; refused before anything outside is read or written when
        the version can no longer be changed."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if record.status == PENDING:
            raise WaitingForApproval()
        if record.status != DRAFT:
            raise AgentStoreError("This version can't be changed. Start a new draft.")
        return record

    async def choose_notion(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        objects: list[PickedObject],
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Record the actor's picks and let the draft read each chosen page, together or not
        at all. The grants are added to the draft as it is now, so two people choosing
        different pages both succeed. A database is only picked here: ``use_request_list``
        grants it. ``objects`` must come from the actor's own listing, as for
        ``record_grant_picks``."""
        record = await self._draft_to_change(tenant_id, actor, agent_id, version)
        if not objects:
            return record

        def with_pages(current: AgentVersionRecord) -> dict[str, Any]:
            agent = current.agent()
            granted = _all_grant_ids(agent)
            for obj in objects:
                if obj.kind == "page" and normalize_id(obj.id) not in granted:
                    name = obj.title.strip() or "Untitled page"
                    agent.grants.notion_pages.append(NotionPageGrant(obj.id, name))
                    granted[normalize_id(obj.id)] = name
            return agent_definition(agent)

        async with self._uow.begin(tenant_id) as conn:
            await self._pick_in(conn, tenant_id, actor, record, objects, request_id)
            if not any(obj.kind == "page" for obj in objects):
                return record
            return await self._change_draft_in(
                conn, tenant_id, actor, agent_id, version, with_pages, request_id
            )

    async def remove_notion_grant(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        notion_id: str,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Take one Notion page or list out of the draft as it is now. The pick stays, so
        it is known who chose it. Removing what is not granted changes nothing."""
        await self._require_editor(tenant_id, actor, agent_id)
        gone = normalize_id(notion_id)

        def without(current: AgentVersionRecord) -> dict[str, Any]:
            agent = current.agent()
            grants = agent.grants
            grants.notion_pages = [g for g in grants.notion_pages if normalize_id(g.id) != gone]
            grants.notion_databases = [
                g for g in grants.notion_databases if normalize_id(g.id) != gone
            ]
            return agent_definition(agent)

        return await self._change_draft(tenant_id, actor, agent_id, version, without, request_id)

    # --- request lists -------------------------------------------------------

    def _request_lists(self) -> RequestLists:
        if self._lists is None:
            raise ConfigError("Notion lists cannot be set up on this console")
        return self._lists

    async def _require_own_pick(
        self, tenant_id: str, actor: Actor, agent_id: str, notion_id: str, kind: str
    ) -> None:
        """The actor chose this object from their own Notion for this agent. The workspace's
        connection may see more than they do, so nothing is shown or changed without it."""
        who = await self._principal(tenant_id, actor)
        pick = (await self._picks.for_agent(tenant_id, agent_id)).get(normalize_id(notion_id))
        if pick is None or not pick.chosen_by(who.user_id) or pick.kind != kind:
            noun = "list" if kind == "database" else "page"
            raise GrantNotPicked(
                f"Choose this {noun} from your own Notion first: use 'Choose from Notion' on "
                "the version page."
            )

    async def plan_request_list(
        self,
        tenant_id: str,
        actor: Actor,
        agent_id: str,
        version: int,
        database: str,
        answers: Answers | None = None,
    ) -> ListPlan:
        """What each column of a chosen list would be used for, what is missing and what has
        to be asked. Reads only."""
        lists = self._request_lists()
        record = await self._draft_to_change(tenant_id, actor, agent_id, version)
        await self._require_own_pick(tenant_id, actor, agent_id, database, "database")
        plan, _ = await lists.plan(tenant_id, database, answers)
        return replace(plan, in_use=normalize_id(database) in _all_grant_ids(record.agent()))

    async def use_request_list(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        database: str,
        answers: Answers | None = None,
        request_id: str | None = None,
        actions: Sequence[str] = (),
        made: bool = False,
        *,
        within: Within | None = None,
        base_sha256: str | None = None,
    ) -> ListPlan:
        """Let the draft use a chosen list, when its columns are clear, and add ``actions``
        (only ones that work on a list) to those it has, in the same change. Otherwise nothing
        is written and the plan says what is missing or has to be asked.

        A list the draft already uses keeps its columns: someone set it so. Without
        ``answers`` it only gets the actions; answers that say otherwise are refused.
        ``within`` and ``base_sha256`` are ``edit_draft``'s."""
        lists = self._request_lists()
        record = await self._draft_to_change(tenant_id, actor, agent_id, version)
        _require_list_actions(actions, await self.catalog.tools(tenant_id, record.agent()))
        await self._require_own_pick(tenant_id, actor, agent_id, database, "database")
        # One form can choose several things: each list is an edit, and an event, of its own.
        nonce = None if request_id is None else ids.list_use_nonce(request_id, database)
        in_use = _all_grant_ids(record.agent()).get(normalize_id(database))
        if in_use is not None and not answers and not made:

            def with_actions(current: AgentVersionRecord) -> dict[str, Any]:
                agent = current.agent()
                if normalize_id(database) not in _all_grant_ids(agent):
                    raise RequestListRefused(
                        "This list was just removed from the draft. Choose it again."
                    )
                return _with_actions(agent, actions)

            await self._change_draft(
                tenant_id, actor, agent_id, version, with_actions, nonce, base_sha256, within
            )
            return ListPlan(database, in_use, in_use=True)
        plan, grant = await lists.plan(tenant_id, database, answers, made)
        if grant is None:
            return plan

        def with_list(current: AgentVersionRecord) -> dict[str, Any]:
            agent = current.agent()
            for held in agent.grants.notion_databases:
                if normalize_id(held.id) == normalize_id(grant.id):
                    if _list_columns(held) != _list_columns(grant):
                        raise RequestListRefused(
                            "This agent already uses this list with other columns. Remove it "
                            "from the draft first, then choose it again."
                        )
                    break
            else:
                agent.grants.notion_databases.append(grant)
            return _with_actions(agent, actions)

        await self._change_draft(
            tenant_id, actor, agent_id, version, with_list, nonce, base_sha256, within
        )
        return replace(plan, in_use=True)

    async def add_list_columns(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        database: str,
        columns: list[str],
        answers: Answers | None = None,
    ) -> Answers:
        """Add the columns a chosen list lacks. ``columns`` are the names the person said yes
        to; without them it is refused and nothing is added. Safe to repeat. Returns the
        answers to go on with: a new column answers what it was added for."""
        lists = self._request_lists()
        record = await self._draft_to_change(tenant_id, actor, agent_id, version)
        await self._require_own_pick(tenant_id, actor, agent_id, database, "database")
        settled, added = await lists.add_columns(tenant_id, database, columns, answers)
        if not added:
            return settled
        async with self._uow.begin(tenant_id) as conn:
            await self._record(
                "connector",
                tenant_id,
                actor,
                version=record,
                tool="add_list_columns",
                target=normalize_id(database),
                request_id=ids.list_columns_nonce(normalize_id(database), list(added)),
                conn=conn,
            )
        return settled

    async def create_request_list(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        page: str,
        title: str,
        request_id: str | None = None,
        actions: Sequence[str] = (),
    ) -> ListPlan:
        """Make a request list under a page the actor chose, and let the draft use it. A
        repeat, or a retry after a crash, finds the list already made and finishes with it."""
        lists = self._request_lists()
        title = clean_title(title)
        record = await self._draft_to_change(tenant_id, actor, agent_id, version)
        _require_list_actions(actions, await self.catalog.tools(tenant_id, record.agent()))
        await self._require_own_pick(tenant_id, actor, agent_id, page, "page")
        database = await lists.create(tenant_id, agent_id, normalize_id(page), title)
        async with self._uow.begin(tenant_id) as conn:
            # The new list sits under a page the actor chose, so it is their pick too.
            nonce = ids.request_list_nonce(normalize_id(database))
            picked = [PickedObject(database, "database", title)]
            await self._pick_in(conn, tenant_id, actor, record, picked, nonce)
            await self._record(
                "connector",
                tenant_id,
                actor,
                version=record,
                tool="create_request_list",
                target=normalize_id(database),
                request_id=nonce,
                conn=conn,
            )
        return await self.use_request_list(
            tenant_id,
            actor,
            agent_id,
            version,
            database,
            request_id=request_id,
            actions=actions,
            made=True,
        )

    async def withdraw_version(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        await self._require_editor(tenant_id, actor, agent_id)
        async with self._uow.begin(tenant_id) as conn:
            record = await self._agents.withdraw(
                tenant_id, agent_id, version, conn=conn, changed_by=actor
            )
            await self._record(
                "agent_withdraw",
                tenant_id,
                actor,
                version=record,
                request_id=request_id,
                conn=conn,
            )
        return record

    async def reject_version(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Send a pending version back to draft. Only an admin."""
        await self._require_role(tenant_id, actor, ADMIN)
        async with self._uow.begin(tenant_id) as conn:
            record = await self._agents.withdraw(
                tenant_id, agent_id, version, conn=conn, changed_by=actor
            )
            await self._record(
                "agent_reject", tenant_id, actor, version=record, request_id=request_id, conn=conn
            )
        self.review_notices.decided(record, actor, approved=False)
        return record

    async def publish_version(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
        confirm_audience: dict[str, int] | None = None,
        reviewed_sha256: str | None = None,
        acknowledge_widening: bool = False,
        reviewed_published: str | None = None,
        reviewed_access: str | None = None,
    ) -> AgentVersionRecord:
        """Publish a pending version. Only an admin, who may be its submitter.

        ``reviewed_sha256`` is the hash of the definition the admin was shown (the
        version's ``definition_sha256`` on the page or in the API record). It is refused
        with ``VersionChanged`` when the version carries another. The console and the API
        always pass it; without one, the version pending when the checks begin is the one
        published. Either way it must still be that submission when the change is made: one
        withdrawn and submitted again meanwhile, even unchanged, is refused as changed.

        A version that widens access compared with the published one (see ``access_diff``)
        is refused with ``WideningNotAcknowledged`` unless ``acknowledge_widening`` is true.
        ``reviewed_published`` is the published version number (or ``"none"``) the approver's
        diff was computed against; another one is refused with ``VersionChanged``. The console
        and the API always pass it; without one the current published version is used.

        ``reviewed_access`` is the ``access_sha256`` of the diff the approver was shown;
        it covers the widening lines and where the version will answer, and another one is
        refused with ``AccessChanged``, widening or not. The diff is computed under the tenant
        lock the publish commits under, so no other publish or channel change comes between.
        An empty one is a caller who names none: it is refused when either also depends on
        other agents or the tenant's channels. None (in-process callers) skips the check.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        pending = check_pending(
            await self._agents.get_version(tenant_id, agent_id, version), agent_id, version
        )
        if reviewed_sha256 is None:
            reviewed_sha256 = pending.definition_sha256
        elif pending.definition_sha256 != reviewed_sha256:
            raise version_changed(agent_id, version)
        _require_no_gone_action(
            pending.agent(), await self.catalog.tools(tenant_id, pending.agent())
        )
        await self._check_mapped_channels(tenant_id, pending.agent())
        await self._check_trigger_audience(tenant_id, pending.agent())
        reports = await self._grant_checker.check(tenant_id, pending.agent())
        if not all(report.ok for report in reports):
            raise GrantProblems(reports)
        await self._check_template_folders(tenant_id, pending.agent())
        confirmed: AudienceSummary | None = None
        if self._audience is not None:
            confirmed = await self._confirmed_audience(tenant_id, pending.agent(), confirm_audience)
        async with self._uow.begin(tenant_id) as conn:
            now = check_pending(
                await self._agents.get_version(tenant_id, agent_id, version, conn=conn),
                agent_id,
                version,
            )
            if (now.submitted_at, now.submitted_by) != (pending.submitted_at, pending.submitted_by):
                raise version_changed(agent_id, version)
            live = await self._agents.published(tenant_id, agent_id, conn=conn)
            await self._require_may_ask(tenant_id, actor, now.agent(), live, conn)
            diff = await self._access_diff(tenant_id, agent_id, now.agent(), conn=conn)
            if reviewed_published is not None and reviewed_published != diff.published:
                raise version_changed(agent_id, version)
            _check_access(diff, acknowledge_widening, reviewed_access)
            record = await self._agents.publish(
                tenant_id, agent_id, version, actor, reviewed_sha256=reviewed_sha256, conn=conn
            )
            await self._record(
                "agent_publish",
                tenant_id,
                actor,
                version=record,
                requester=record.submitted_by,
                approver=actor,
                request_id=request_id,
                conn=conn,
            )
            if diff.widens:
                await self._record(
                    "widening_confirm",
                    tenant_id,
                    actor,
                    version=record,
                    requester=record.submitted_by,
                    approver=actor,
                    target=f"{sum(c.widens for c in diff.changes)} widening change(s)",
                    request_id=request_id,
                    conn=conn,
                )
            if confirmed is not None:
                counts = confirmed.confirmation()
                await self._record(
                    "audience_confirm",
                    tenant_id,
                    actor,
                    version=record,
                    requester=record.submitted_by,
                    approver=actor,
                    target=f"total={counts['total']} guests={counts['guests']} "
                    f"external={counts['external']}",
                    request_id=request_id,
                    conn=conn,
                )
        self.review_notices.decided(record, actor, approved=True)
        return record

    # --- test sets -------------------------------------------------------------

    async def test_cases(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> list[TestCase]:
        """The version's test cases, in the order they were added. Editors and admins."""
        await self._require_editor(tenant_id, actor, agent_id)
        return await self._test_sets.cases(tenant_id, agent_id, version)

    async def add_test_case(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        question: str,
        expect: str = "",
        target: str = "",
        request_id: str | None = None,
    ) -> TestCase:
        """Add one case to a draft. The expectation may be left unset (the feedback
        page's "Make a test case" does), for the creator to choose on the version page."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._draft_for_cases(tenant_id, agent_id, version)
        text = question.strip()
        if not text:
            raise QuestionRefused("Write a question first.")
        if len(text) > QUESTION_MAX:
            raise QuestionRefused(f"A question can have at most {QUESTION_MAX} characters.")
        expect, target = self._validated_expectation(expect, target, record.agent())
        case = TestCase(
            tenant_id,
            agent_id,
            version,
            ids.test_case_id(tenant_id, uuid.uuid4().hex),
            text,
            expect,
            target,
            created_by=actor,
        )
        async with self._uow.begin(tenant_id) as conn:
            await self._test_sets.add_case(tenant_id, case, conn=conn)
            await self._record(
                "test_case",
                tenant_id,
                actor,
                version=record,
                tool="add",
                target=case.case_id,
                request_id=request_id,
                conn=conn,
                input_sha256=canonical_sha256(
                    {"question": text, "expect": expect, "target": target}
                ),
            )
        return case

    async def set_case_expect(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        case_id: str,
        expect: str,
        target: str,
        request_id: str | None = None,
    ) -> None:
        """Choose one case's expected behaviour: a kind and the object it names."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._draft_for_cases(tenant_id, agent_id, version)
        expect, target = self._validated_expectation(expect, target, record.agent())
        if not expect:
            raise TestSetError("Choose what the agent should do with this question.")
        async with self._uow.begin(tenant_id) as conn:
            found = await self._test_sets.set_expect(
                tenant_id, agent_id, version, case_id, expect, target, conn=conn
            )
            if not found:
                raise AgentNotFound(f"agent '{agent_id}' version {version} has no such test case")
            await self._record(
                "test_case",
                tenant_id,
                actor,
                version=record,
                tool="expect",
                target=case_id,
                request_id=request_id,
                conn=conn,
                input_sha256=canonical_sha256({"expect": expect, "target": target}),
            )

    async def remove_test_case(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        case_id: str,
        request_id: str | None = None,
    ) -> None:
        """Remove one case from a draft."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._draft_for_cases(tenant_id, agent_id, version)
        async with self._uow.begin(tenant_id) as conn:
            found = await self._test_sets.remove_case(
                tenant_id, agent_id, version, case_id, conn=conn
            )
            if not found:
                raise AgentNotFound(f"agent '{agent_id}' version {version} has no such test case")
            await self._record(
                "test_case",
                tenant_id,
                actor,
                version=record,
                tool="remove",
                target=case_id,
                request_id=request_id,
                conn=conn,
                input_sha256=canonical_sha256({"case_id": case_id}),
            )

    async def run_tests(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
    ) -> TestRun:
        """Run a draft's cases against the draft definition. The agent's creator or an admin.

        Every case needs an expectation first, and a grant new since the published version
        must have been picked, as at submit. One run of a version at a time: a second start
        while one is running is refused, unless that run outlived the run limit, in which
        case its row is closed as failed first so a dead run never blocks the version. With
        a ``request_id`` the call is idempotent: a retry finds the event the first attempt
        recorded and returns that run. The checks and the row's insert share the unit of
        work's tenant lock, so two starts never interleave. The row and its audit event
        commit before the workflow starts on its own task queue; a start that fails closes
        the row as failed, so the console never shows a run that is not coming.
        """
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._draft_for_cases(tenant_id, agent_id, version)
        async with self._uow.begin(tenant_id) as conn:
            if request_id is not None:
                key = self._event_key(tenant_id, "test_run", request_id)
                seen = await self._audit.get(tenant_id, key, conn=conn)
                if seen is not None:
                    first = (
                        None
                        if not seen.target
                        else await self._test_sets.get_run(tenant_id, seen.target)
                    )
                    if first is None or first.agent_id != agent_id or first.version != version:
                        raise TestSetError("this request ID was used for another change")
                    return first
            cases = await self._test_sets.cases(tenant_id, agent_id, version)
            if not cases:
                raise TestSetError("Add a test question first.")
            unset = sum(not c.expect for c in cases)
            if unset:
                raise TestSetError(
                    "Choose what the agent should do with each question before running the "
                    f"tests. Still open: {unset}."
                )
            await self._require_picked(tenant_id, agent_id, version, "run the tests again")
            if self._start_test_run is None:
                raise TestSetError("test runs are not available in this console")
            latest = await self._test_sets.latest_run(tenant_id, agent_id, version)
            if latest is not None and latest.status == RUNNING:
                if not self._run_outlived_limit(latest):
                    raise TestSetError("A test run is already going on this version")
                # The run outlived its limit and can never finish on its own; close it as
                # failed so this version can run again.
                await self._test_sets.fail_run(tenant_id, latest.run_id, conn=conn)
            run = TestRun(
                tenant_id,
                ids.test_run_id(tenant_id, uuid.uuid4().hex),
                agent_id,
                version,
                RUNNING,
                actor,
                run_definition_sha256(record.agent()),
                case_set_sha256(cases),
            )
            await self._test_sets.start_run(tenant_id, run, conn=conn)
            await self._record(
                "test_run",
                tenant_id,
                actor,
                version=record,
                target=run.run_id,
                request_id=request_id,
                conn=conn,
            )
        try:
            page = self.review_notices.page_url(record)
            await self._start_test_run(tenant_id, run.run_id, page and f"{page}#tests")
        except Exception as err:  # any start failure closes the row and is shown
            await self._test_sets.fail_run(tenant_id, run.run_id)
            log.warning(
                "tenant_id=%s test run did not start error_type=%s", tenant_id, type(err).__name__
            )
            raise TestSetError(
                f"the test run could not start ({type(err).__name__}); try again"
            ) from err
        return run

    async def test_run_review(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> TestRunReview:
        """The version's latest run for the version page and the approving admin's view:
        the run itself, and whether the definition or the case set changed since it ran."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        run = await self._test_sets.latest_run(tenant_id, agent_id, version)
        if run is not None and run.status == RUNNING and self._run_outlived_limit(run):
            # Shown as failed; the page only reads, the next run start closes the row.
            run = replace(run, status=FAILED)
        if run is None:
            return TestRunReview(None)
        cases = await self._test_sets.cases(tenant_id, agent_id, version)
        same_cases = run.cases_sha256 == case_set_sha256(cases)
        same_definition = run.definition_sha256 == run_definition_sha256(record.agent())
        return TestRunReview(
            run, not (same_cases and same_definition), len(cases) if same_cases else None
        )

    def _run_outlived_limit(self, run: TestRun) -> bool:
        """Whether a running row is too old to ever finish on its own.

        Temporal ends the workflow at ``RUN_LIMIT``; the extra grace covers clock skew
        and the run's final write, so a row still running past it is dead, not slow.
        """
        return (
            run.started_at is not None
            and self._clock() - run.started_at > RUN_LIMIT + timedelta(minutes=10)
        )

    async def make_test_case_from_feedback(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        conversation_id: str,
        question_seq: int,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Add a stored feedback question to the agent's next draft, expectation unset.

        The next draft is the agent's open one; with none open, a draft is made from the
        published version, carrying its cases forward. A change waiting for approval is the
        agent's one open version and cannot be edited, so it is refused. The question is read from stored
        history: a user message of a conversation an audit row ties to this agent. One
        retention has purged, another agent's conversation, or a message that is not the
        asker's is refused. Returns the draft the case landed on.
        """
        await self._require_editor(tenant_id, actor, agent_id)
        question = (
            None
            if self._feedback_reads is None
            else await self._feedback_reads.question_text(
                tenant_id, agent_id, conversation_id, question_seq
            )
        )
        if not question:
            raise TestSetError("that question is no longer stored, so it cannot become a test case")
        draft = await self.new_draft(tenant_id, actor, agent_id, request_id=request_id)
        if draft.status == PENDING:
            raise TestSetError(
                "This agent has a change waiting for approval. Withdraw it, then make the "
                "test case."
            )
        await self.add_test_case(
            tenant_id, actor, agent_id, draft.version, question, request_id=request_id
        )
        return draft

    async def version_to_try(
        self, tenant_id: str, actor: str, agent_id: str, version: int
    ) -> AgentVersionRecord:
        """The version a person puts a question to from the console: the agent's creator or an
        admin. The question reads with this version's grants, so what no admin has approved,
        a grant the version published now does not have or has pointed elsewhere, is tried by
        an admin only, and a Notion page or list only by one who chose it from their own
        Notion. ``AGENTOS_REQUIRE_GRANT_PICKER`` does not change this. The caller reads with
        the returned record, which is the one that was checked."""
        role = await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        agent = record.agent()
        for_admins, not_chosen = await self._unapproved_reads(role, actor, record)
        if for_admins:
            raise GrantNotPicked(
                "You can't try this agent yet, because it reads something that no admin has "
                f"approved: {', '.join(for_admins)}. {self._until_approved(record)}"
            )
        if not_chosen:
            raise GrantNotPicked(
                "You can't try this agent yet, because it reads something in Notion that you "
                f"have not chosen from your own Notion: {', '.join(not_chosen)}. "
                f"{self._until_chosen(record)}"
            )
        if len(agent.system_prompt) > MAX_TRY_INSTRUCTIONS:
            raise SetupRefused(
                f"The agent's instructions are too long to try: {len(agent.system_prompt):,} "
                f"characters, and at most {MAX_TRY_INSTRUCTIONS:,} can be tried. "
                f"{self._to_shorten(record)}"
            )
        return record

    async def _unapproved_reads(
        self, role: str, actor: str, record: AgentVersionRecord
    ) -> tuple[list[str], list[str]]:
        """What keeps this person from working with what the version reads: the grants no admin
        has approved, which only an admin may, and those they have not chosen themselves."""
        tenant_id, agent_id, agent = record.tenant_id, record.agent_id, record.agent()
        published = await self._agents.published(tenant_id, agent_id)
        picks = await self._picks.for_agent(tenant_id, agent_id)
        tools = await self.catalog.tools(tenant_id, agent)
        for_admins, not_chosen = [], []
        for (kind, object_id), label in grants_beyond(published, agent, tools).items():
            in_notion = kind in ("database", "page")
            pick = picks.get(object_id)
            if role != ADMIN and not (in_notion and CREATORS_TRY_THEIR_PICKS):
                for_admins.append(f"'{label}'")
            elif in_notion and (pick is None or pick.kind != kind or not pick.chosen_by(actor)):
                not_chosen.append(f"'{label}'")
        return for_admins, not_chosen

    # What a person can do about a version they may not try. The buttons are on the version's
    # own page: a draft can be edited and sent, a waiting one withdrawn or published.

    @staticmethod
    def _until_approved(record: AgentVersionRecord) -> str:
        """For a creator."""
        if record.status == DRAFT:
            return (
                "You can try it when an admin has turned it on. When it is ready, say so in the "
                "conversation and ask an admin with the button you get."
            )
        if record.status == PENDING:
            return (
                f"Version {record.version} is waiting for an admin. You can try it when an admin "
                "has turned it on."
            )
        return TRY_CHANGED

    def _until_chosen(self, record: AgentVersionRecord) -> str:
        """For an admin."""
        page = f"version {record.version} on the agent's page"
        if record.status == DRAFT:
            return (
                f"Open {page}, press 'Choose from Notion', then ask again."
                if self._can_choose
                else "Choosing from Notion is not set up here, so you can try the agent when "
                f"version {record.version} is turned on."
            )
        if record.status == PENDING:
            return f"Version {record.version} is waiting for approval. " + (
                f"Turn it on, or open {page}, press 'Withdraw' and then 'Choose from Notion'."
                if self._can_choose
                else "You can try the agent when it is turned on."
            )
        return TRY_CHANGED

    @staticmethod
    def _to_shorten(record: AgentVersionRecord) -> str:
        if record.status == DRAFT:
            first = f"Open version {record.version} on the agent's page"
        elif record.status == PENDING:
            first = f"Open version {record.version} on the agent's page and press 'Withdraw'"
        else:
            first = "Make a new draft on the agent's page"
        return f"{first}, shorten them under 'Definition', then ask again."

    async def _draft_for_cases(
        self, tenant_id: str, agent_id: str, version: int
    ) -> AgentVersionRecord:
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if record.status != DRAFT:
            raise AgentStoreError(
                f"agent '{agent_id}' version {version} is {record.status}; "
                "test cases are written on a draft"
            )
        return record

    @staticmethod
    def _validated_expectation(expect: str, target: str, agent: AgentVersion) -> tuple[str, str]:
        """The case's expectation as stored: a known kind, and one of its ``case_targets``."""
        expect, target = expect.strip(), target.strip()
        if expect and expect not in EXPECT_KINDS:
            raise TestSetError(f"unknown expected behaviour '{expect}'")
        if not expect or expect == REFUSE:
            return expect, ""
        targets = case_targets(agent)[expect]
        if target not in targets and expect != HAND_OFF:
            target = normalize_id(target)
        if target not in targets:
            raise TestSetError(
                "This draft no longer has what you chose. Choose again what the agent should do."
            )
        return expect, target

    # --- decisions to check ----------------------------------------------------

    async def _ticks_decisions(self, record: AgentVersionRecord) -> bool:
        """Whether the version may list what a decision affects."""
        agent = record.agent()
        tools = await self.catalog.tools(record.tenant_id, agent)
        return any(s.kind == ROLLOUT_KIND and may_use(tools, agent, n) for n, s in tools.items())

    async def _to_check(
        self, tenant_id: str, actor: str, agent_id: str, version: int
    ) -> tuple[str, AgentVersionRecord]:
        """The person's role and the draft, for a change to its decisions or a run of them."""
        role = await self._require_editor(tenant_id, actor, agent_id)
        if not self.decisions_on:
            raise TestSetError(DECISIONS_OFF)
        return role, await self._draft_for_cases(tenant_id, agent_id, version)

    async def _why_not_check(self, role: str, actor: str, record: AgentVersionRecord) -> str:
        """Why this person may not start a check of the version, or "". It reads with the
        version's grants and names what it finds, as trying the version does."""
        if not await self._ticks_decisions(record):
            return "Tick 'List what a decision affects' to run these."
        for_admins, not_chosen = await self._unapproved_reads(role, actor, record)
        if for_admins:
            return (
                "Only an admin can run this now, because this version reads something that no "
                f"admin has approved: {', '.join(for_admins)}."
            )
        if not_chosen:
            return (
                "You can't run this yet, because this version reads something in Notion that you "
                f"have not chosen from your own Notion: {', '.join(not_chosen)}."
            )
        return ""

    async def _sees_results(
        self, role: str, actor: str, record: AgentVersionRecord, run: DecisionRun | None
    ) -> bool:
        """Whether this person is shown what a run found. For who is not an admin, nothing the
        version reads may be unapproved, now and in the version the run was made with: else
        taking an unapproved source out again would show what was in it."""
        if role == ADMIN:
            return True
        if any(await self._unapproved_reads(role, actor, record)):
            return False
        same = run is not None and run.definition_sha256 == run_definition_sha256(record.agent())
        return run is None or run.approved_reads or same

    async def decision_review(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int
    ) -> DecisionReview | None:
        """The version's decisions and their latest run, or None while this is turned off."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        role = await self._require_editor(tenant_id, who, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if not self.decisions_on:
            return None
        cases = await self._decision_checks.cases(tenant_id, agent_id, version)
        run = await self._decision_checks.latest_run(tenant_id, agent_id, version)
        if run is not None and self._check_is_dead(run):
            run = replace(run, status=CHECK_FAILED)  # the next start closes the row
        sees = await self._sees_results(role, who.user_id, record, run)
        hidden = {}
        if not sees:
            hidden = {c.case_id: sum(p.found for p in c.places) for c in cases}
            cases = [replace(c, places=tuple(p for p in c.places if not p.found)) for c in cases]
        now = run_definition_sha256(record.agent())
        shown = run if sees else None
        return DecisionReview(
            cases,
            await self._ticks_decisions(record),
            sees,
            await self._why_not_check(role, who.user_id, record),
            run if run is None or sees else replace(run, results={}),
            frozenset(c.case_id for c in cases if shown and is_old(c, shown, now)),
            {} if shown is None else await self._searches(shown),
            hidden,
        )

    async def _searches(self, run: DecisionRun) -> dict[str, Search]:
        searches = {}
        for case_id, result in run.results.items():
            rollout_id = ids.decision_check_rollout_id(run.tenant_id, run.run_id, case_id)
            search = await self._rollouts.get(run.tenant_id, rollout_id)
            listed = [key.partition(":") for key in result.listed]
            found = await self._rollouts.documents(
                run.tenant_id, rollout_id, [page_id for _, _, page_id in listed]
            )
            kept = {place_key(p.connector, p.page_id): p for p in found}
            pages = {}
            for connector, _, page_id in listed:
                key = place_key(connector, page_id)
                page = kept.get(key)
                title, url = ("", "") if page is None else (page.title, page.url)
                pages[key] = (title, place_url(connector, page_id, url))
            searches[case_id] = Search(None if search is None else search.decision, pages)
        return searches

    async def save_decision(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        decision: str,
        links: str,
        case_id: str = "",
        request_id: str | None = None,
    ) -> None:
        """Add a decision to a draft, or change the one with ``case_id``. Whether its documents
        can be read is not said here: a run says it."""
        role, record = await self._to_check(tenant_id, actor, agent_id, version)
        case = DecisionCase(
            tenant_id,
            agent_id,
            version,
            case_id or ids.decision_case_id(tenant_id, uuid.uuid4().hex),
            typed_decision(decision),
            typed_places(links),
            created_by=actor,
        )
        store = self._decision_checks
        async with self._uow.begin(tenant_id) as conn:
            cases = await store.cases(tenant_id, agent_id, version)
            old = next((c for c in cases if c.case_id == case_id), None)
            if case_id and old is None:
                raise _no_decision(record)
            if old is not None:
                run = await store.latest_run(tenant_id, agent_id, version)
                sees = await self._sees_results(role, actor, record, run)
                case = replace(case, places=_with_found(case.places, old.places, sees))
                if len(case.places) > PLACES_MAX:
                    raise DecisionRefused(
                        f"A decision can have at most {PLACES_MAX} places, those an admin added "
                        "included."
                    )
                await store.change_case(tenant_id, case, conn=conn)
            elif not await self._ticks_decisions(record):
                raise TestSetError("Tick 'List what a decision affects' first.")
            elif len(cases) >= CASES_MAX:
                raise TestSetError(
                    f"A version can have at most {CASES_MAX} decisions. Remove one first."
                )
            else:
                await store.add_case(tenant_id, case, conn=conn)
            tool = "decision_add" if old is None else "decision_change"
            await self._record_decision(actor, record, case, tool, request_id, conn)

    async def _record_decision(
        self,
        actor: str,
        record: AgentVersionRecord,
        case: DecisionCase,
        tool: str,
        request_id: str | None,
        conn: Any,
    ) -> None:
        await self._record(
            "test_case",
            record.tenant_id,
            actor,
            version=record,
            tool=tool,
            target=case.case_id,
            request_id=request_id,
            conn=conn,
            input_sha256=canonical_sha256(
                {"decision": case.decision, "places": [p.key for p in case.places]}
            ),
        )

    async def remove_decision(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        case_id: str,
        request_id: str | None = None,
    ) -> None:
        _, record = await self._to_check(tenant_id, actor, agent_id, version)
        async with self._uow.begin(tenant_id) as conn:
            cases = await self._decision_checks.cases(tenant_id, agent_id, version)
            case = next((c for c in cases if c.case_id == case_id), None)
            if case is None:
                raise _no_decision(record)
            await self._decision_checks.remove_case(
                tenant_id, agent_id, version, case_id, conn=conn
            )
            await self._record_decision(actor, record, case, "decision_remove", request_id, conn)

    async def place_belongs(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        case_id: str,
        key: str,
        request_id: str | None = None,
    ) -> None:
        """Take a document the last run listed into the places a decision should find."""
        role, record = await self._to_check(tenant_id, actor, agent_id, version)
        store = self._decision_checks
        async with self._uow.begin(tenant_id) as conn:
            cases = await store.cases(tenant_id, agent_id, version)
            case = next((c for c in cases if c.case_id == case_id), None)
            run = await store.latest_run(tenant_id, agent_id, version)
            if case is None:
                raise _no_decision(record)
            result = None if run is None else run.results.get(case_id)
            if (
                run is None
                or result is None
                or key not in result.listed
                or not await self._sees_results(role, actor, record, run)
            ):
                raise TestSetError("That document is not among those the last run listed.")
            if any(p.key == key for p in case.places):
                return
            if len(case.places) >= PLACES_MAX:
                raise TestSetError(f"A decision can have at most {PLACES_MAX} places.")
            _, url = (await self._searches(run))[case_id].pages[key]
            connector, _, page_id = key.partition(":")
            place = ExpectedPlace(connector, page_id, url, found=True)
            case = replace(case, places=(*case.places, place))
            await store.change_case(tenant_id, case, conn=conn)
            await self._record_decision(actor, record, case, "decision_change", request_id, conn)

    async def check_decisions(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
    ) -> DecisionRun:
        """Check a draft on its decisions, as ``run_tests`` runs its questions: one run at a
        time, a retry returns the first, and a run past its time is closed first."""
        role, record = await self._to_check(tenant_id, actor, agent_id, version)
        store = self._decision_checks
        async with self._uow.begin(tenant_id) as conn:
            if request_id is not None:
                key = self._event_key(tenant_id, "test_run", request_id)
                seen = await self._audit.get(tenant_id, key, conn=conn)
                if seen is not None:
                    first = await store.get_run(tenant_id, seen.target or "")
                    if first is None or (first.agent_id, first.version) != (agent_id, version):
                        raise TestSetError("this request ID was used for another change")
                    return first
            why_not = await self._why_not_check(role, actor, record)
            if why_not:
                raise GrantNotPicked(why_not)
            cases = await store.cases(tenant_id, agent_id, version)
            if not cases:
                raise TestSetError("Add a decision first.")
            if self._start_decision_check is None:
                raise TestSetError("Checks are not available in this console.")
            latest = await store.latest_run(tenant_id, agent_id, version)
            if latest is not None and self._check_is_dead(latest):
                await self._close_check(latest, conn)
            published = await self._agents.published(tenant_id, agent_id, conn=conn)
            tools = await self.catalog.tools(tenant_id, record.agent())
            run = DecisionRun(
                tenant_id,
                ids.decision_check_id(tenant_id, uuid.uuid4().hex),
                agent_id,
                version,
                actor,
                run_definition_sha256(record.agent()),
                tuple(c.case_id for c in cases),
                approved_reads=not grants_beyond(published, record.agent(), tools),
            )
            if not await store.start_run(tenant_id, run, conn=conn):
                raise TestSetError("These decisions are being checked already.")
            await self._record(
                "test_run",
                tenant_id,
                actor,
                version=record,
                tool="decision_check",
                target=run.run_id,
                request_id=request_id,
                conn=conn,
            )
        try:
            page = self.review_notices.page_url(record)
            await self._start_decision_check(tenant_id, run.run_id, page and f"{page}#decisions")
        except Exception as err:  # any start failure closes the row and is shown
            await self._close_check(run)
            log.warning(
                "tenant_id=%s decision check did not start error_type=%s",
                tenant_id,
                type(err).__name__,
            )
            raise TestSetError("The check could not start. Try again.") from err
        return run

    async def stop_decision_check(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        request_id: str | None = None,
    ) -> None:
        """Ask the running check of a version to stop. Its workflow closes it."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        run = await self._decision_checks.latest_run(tenant_id, agent_id, version)
        if record is None or run is None or run.status != CHECK_RUNNING:
            raise TestSetError("No check is running.")
        async with self._uow.begin(tenant_id) as conn:
            if await self._decision_checks.ask_stop(tenant_id, run.run_id, conn=conn):
                await self._record(
                    "test_run",
                    tenant_id,
                    actor,
                    version=record,
                    tool="decision_stop",
                    target=run.run_id,
                    request_id=request_id,
                    conn=conn,
                )

    def _check_is_dead(self, run: DecisionRun) -> bool:
        """Whether a running check is past the time in which Temporal ends it."""
        return (
            run.status == CHECK_RUNNING
            and run.started_at is not None
            and self._clock() - run.started_at > CHECK_LIMIT + timedelta(minutes=10)
        )

    async def _close_check(self, run: DecisionRun, conn: Any = None) -> None:
        """Close a check that no workflow will close, and delete the words of its searches."""
        for case_id in run.case_ids:
            rollout_id = ids.decision_check_rollout_id(run.tenant_id, run.run_id, case_id)
            await self._rollouts.stop(run.tenant_id, rollout_id)
        await self._decision_checks.close_run(run.tenant_id, run.run_id, CHECK_FAILED, conn=conn)

    # --- budgets -------------------------------------------------------------

    async def set_budget(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str | None,
        amount: Any,
        request_id: str | None = None,
    ) -> Budget:
        """Set or raise the monthly budget of an agent, or of the tenant when ``agent_id`` is None.

        Only an admin. The amount is dollars and cents, refused rather than rounded.
        Setting the amount already in force changes nothing and records nothing.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        amount = parse_amount(amount)
        if agent_id is not None and await self._agents.get_agent(tenant_id, agent_id) is None:
            raise AgentNotFound(f"agent '{agent_id}' does not exist")
        async with self._uow.begin(tenant_id) as conn:
            existing = next(
                (b for b in await self._budgets.list(tenant_id) if b.agent_id == agent_id), None
            )
            if existing is not None and existing.amount == amount:
                return existing
            budget = await self._budgets.set_budget(tenant_id, agent_id, amount, actor, conn=conn)
            await self._record(
                "budget_set",
                tenant_id,
                actor,
                agent_id=agent_id,
                target=format(budget.amount, "f"),
                tool="set",
                request_id=request_id,
                conn=conn,
            )
        return budget

    async def remove_budget(
        self, tenant_id: str, actor: str, agent_id: str | None, request_id: str | None = None
    ) -> None:
        """Lift a budget, so the scope has no limit. Only an admin."""
        await self._require_role(tenant_id, actor, ADMIN)
        async with self._uow.begin(tenant_id) as conn:
            await self._budgets.remove_budget(tenant_id, agent_id, conn=conn)
            await self._record(
                "budget_set",
                tenant_id,
                actor,
                agent_id=agent_id,
                target="0",
                tool="remove",
                request_id=request_id,
                conn=conn,
            )

    # --- kill switches -------------------------------------------------------

    async def turn_off(
        self,
        tenant_id: str,
        actor: str,
        scope: str,
        target: str | None = None,
        request_id: str | None = None,
    ) -> bool:
        """Turn a switch off. Only an admin. True when it was on; off already changes nothing.

        It takes effect on the next step of every worker, with no restart.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._change_switch(tenant_id, actor, scope, target, True, request_id)

    async def turn_on(
        self,
        tenant_id: str,
        actor: str,
        scope: str,
        target: str | None = None,
        request_id: str | None = None,
    ) -> bool:
        """Turn a switch back on. Only an admin. True when it was off."""
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._change_switch(tenant_id, actor, scope, target, False, request_id)

    async def _change_switch(
        self,
        tenant_id: str,
        actor: str,
        scope: str,
        target: str | None,
        off: bool,
        request_id: str | None,
    ) -> bool:
        return await set_switch(
            self._switches,
            self._audit,
            self._agents,
            tenant_id,
            scope,
            target,
            off=off,
            actor=actor,
            identity=f"user:{actor}",
            at=self._clock(),
            request_id=request_id,
            uow=self._uow,
        )

    # --- tenant settings -----------------------------------------------------

    async def require_settings_admin(self, tenant_id: str, actor: Actor) -> None:
        """Raise ``Forbidden`` unless the actor is an admin of the tenant."""
        await self._require_role(tenant_id, actor, ADMIN)

    async def tenant_settings(self, tenant_id: str, actor: Actor) -> TenantSettingsView:
        """The settings page's reads, for an admin. A Slack read failure is reported, not fatal.

        The tenant row is read fresh from the store, not from the directory cache: a
        routing change shows on the page at once, even inside the cache's TTL.
        """
        await self._require(tenant_id, actor, ADMIN)
        config = await self._fresh_config(tenant_id)
        if config is None:
            raise ConfigError(f"tenant '{tenant_id}' is not available")
        published = sorted(
            (await self._agents.published_all(tenant_id)).values(), key=lambda a: a.agent_id
        )
        slack_channels: list[SlackChannel] | None = None
        slack_problem: str | None = None
        slack = None
        if self._slack_for is not None:
            try:
                slack = await self._slack_for(tenant_id)
                slack_channels = await slack.list_channels()
            except (SlackLookupError, ConfigError) as err:
                slack_problem = _slack_problem(err)
        connected = False
        connected_by: str | None = None
        connected_at: datetime | None = None
        if self._credentials is not None:
            connected = await self._credentials.notion_connected(tenant_id)
            if connected:
                event = await self._audit.latest(tenant_id, "connector", "connect")
                if event is not None:
                    connected_by, connected_at = event.requester_user_id, event.at
        env_var = config.secrets.notion_token_env
        notion_env_var = None if connected or not read_secret(env_var) else env_var
        webhook_state = (
            None if self._webhook_tokens is None else await self._webhook_tokens.state(tenant_id)
        )
        health = (
            {}
            if self._health is None
            else {h.agent_id: h for h in await self._health.list(tenant_id)}
        )
        approvals = {
            action: ApprovalEntry(
                TOOLS[action].label or action, await self._policies.get(tenant_id, action)
            )
            for action in low_risk_actions()
        }
        drive_configured = self._drive is not None and self._google is not None
        drive_row = None if self._drive is None else await self._drive.get(tenant_id)
        drive_items: list[DriveItem] | None = None
        drive_more = False
        drive_problem: str | None = None
        drive_reconnect = False
        if drive_row is not None and self._google is not None:
            # A read of Google for this view only: its outcome is shown, never stored.
            # The row's status is written by connect and disconnect; a later check
            # polls it.
            try:
                listing = await self._google.list_shared(drive_row.service_account_email)
            except GoogleError as err:
                drive_problem = str(err)
                drive_reconnect = err.code == "reconnect_needed"
            else:
                drive_items = listing.items
                drive_more = listing.more
        elif drive_row is not None and drive_row.status == ERROR:
            drive_problem = problem_text(drive_row.last_error)
        calendar_row = None if self._calendar is None else await self._calendar.get(tenant_id)
        calendar_problem: str | None = None
        calendar_reconnect = False
        if calendar_row is not None and self._google is not None:
            try:
                await self._google.check_calendar_access(calendar_row.service_account_email)
            except CalendarError as err:
                calendar_problem = str(err)
                calendar_reconnect = err.code == "reconnect_needed"
        connections: list[ConnectionStatus] = []
        if self._connector_health is not None:
            # A tenant running on its Notion variable is connected too.
            is_connected = {
                NOTION: connected or notion_env_var is not None,
                DRIVE: drive_row is not None,
                CALENDAR: calendar_row is not None,
            }
            for connector in CONNECTORS:
                row = await self._connector_health.store.get(tenant_id, connector)
                if connector not in is_connected:
                    raise UnknownConnector(f"no connection of '{connector}' is read here")
                if not is_connected[connector]:
                    connections.append(ConnectionStatus(connector, NOT_CONNECTED))
                else:
                    connections.append(_connection_status(tenant_id, connector, row))
        stored = None if self._tenant_store is None else await self._tenant_store.load(tenant_id)
        return TenantSettingsView(
            default_agent=config.default_agent,
            channels=dict(config.channels),
            published=published,
            automatic_changes=(
                []
                if config.default_agent is None
                else automatic_changes({a.agent_id: a for a in published})
            ),
            slack_channels=slack_channels,
            slack_problem=slack_problem,
            notion_connected=connected,
            notion_workspace_id=config.notion_workspace_id,
            notion_workspace_name=config.notion_workspace_name,
            notion_connected_by=connected_by,
            notion_connected_at=connected_at,
            notion_env_var=notion_env_var,
            webhook_state=webhook_state,
            health=health,
            approvals=approvals,
            drive_configured=drive_configured,
            drive=drive_row,
            drive_items=drive_items,
            drive_more=drive_more,
            drive_problem=drive_problem,
            drive_reconnect=drive_reconnect,
            calendar_configured=self._calendar is not None and self._google is not None,
            calendar=calendar_row,
            calendar_problem=calendar_problem,
            calendar_reconnect=calendar_reconnect,
            connections=connections,
            systems=None if self._systems is None else await self._system_views(tenant_id),
            weekly_findings=stored is None or stored.weekly_findings,
            content_full=any(
                r.full_at is not None for r in (await self._reads.all(tenant_id)).values()
            ),
        )

    async def _fresh_config(self, tenant_id: str, conn: Any = None) -> AgentsConfig | None:
        """The tenant's stored settings as they are now, or None when unknown or disabled.

        With a store, the row is read directly, bypassing the directory's cache; a plane
        without one (a fixed tenant set) answers from its source, which holds no cache.
        """
        if self._tenant_store is None:
            return await self._tenants.get(tenant_id)
        row = await self._tenant_store.load(tenant_id, conn=conn)
        return row.config if row is not None and row.enabled else None

    async def set_default_agent(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str | None,
        request_id: str | None = None,
        acknowledge_automatic: bool = False,
    ) -> None:
        """Choose who answers first, or None to pass questions on automatically. Only an admin.

        The agent must have a published version. Setting what is already in force changes
        nothing and records nothing. The directory refresh picks the change up without a
        restart.

        Turning a default agent off is refused with ``WideningNotAcknowledged`` when it
        changes who reaches an agent (see ``automatic_changes``) unless
        ``acknowledge_automatic`` is true; the event's target then says how many changes
        were acknowledged.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        published = await self._agents.published_all(tenant_id)
        if agent_id is not None and agent_id not in published:
            raise ConfigError(f"default agent '{agent_id}' has no published version")
        async with self._routing(tenant_id) as (config, conn):
            if agent_id == config.default_agent:
                return
            changes = automatic_changes(published) if agent_id is None else []
            if changes and not acknowledge_automatic:
                raise WideningNotAcknowledged(
                    "Passing questions on automatically changes who reaches your agents: "
                    + "; ".join(changes)
                    + ". Tick 'I have checked who can reach each agent' and save again."
                )
            checked = f"; reach_checked={len(changes)}" if changes else ""
            await self._save_routing(
                config,
                agent_id,
                config.channels,
                actor,
                f"default={agent_id or '-'}{checked}",
                request_id,
                conn,
            )

    async def set_channel_agent(
        self,
        tenant_id: str,
        actor: str,
        channel: str,
        agent_id: str | None,
        request_id: str | None = None,
    ) -> None:
        """Fix one channel to an agent, or None to end that. Only an admin.

        Validated like the YAML import: the agent must have a published version and its
        audience must hold the channel. The other channels stay as they are, whatever a
        page opened earlier showed. No change records nothing.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        if not CHANNEL_ID.fullmatch(channel):
            raise ConfigError(f"'{channel}' is not a Slack channel ID")
        if agent_id is not None:
            published = await self._agents.published_all(tenant_id)
            if agent_id not in published:
                raise ConfigError(
                    f"channel '{channel}': agent '{agent_id}' has no published version"
                )
            if problems := channel_audience_problems({channel: agent_id}, published):
                raise ConfigError(problems[0])
        async with self._routing(tenant_id) as (config, conn):
            if config.channels.get(channel) == agent_id:
                return
            channels = {c: a for c, a in config.channels.items() if c != channel}
            if agent_id is not None:
                channels[channel] = agent_id
            await self._save_routing(
                config,
                config.default_agent,
                channels,
                actor,
                f"{channel}->{agent_id or '-'}",
                request_id,
                conn,
            )

    @asynccontextmanager
    async def _routing(self, tenant_id: str) -> AsyncIterator[tuple[AgentsConfig, Any]]:
        """The tenant's stored settings, read and changed under its lock: two admins saving
        at once both keep their change. Read from the store, not the directory's cache."""
        if self._tenant_store is None:
            raise ConfigError("tenant settings cannot be changed on this console")
        async with self._uow.begin(tenant_id) as conn:
            row = await self._tenant_store.load(tenant_id, conn=conn)
            if row is None or not row.enabled:
                raise ConfigError(f"tenant '{tenant_id}' is not available")
            yield row.config, conn

    async def _save_routing(
        self,
        config: AgentsConfig,
        default_agent: str | None,
        channels: dict[str, str],
        actor: str,
        target: str,
        request_id: str | None,
        conn: Any,
    ) -> None:
        await self._tenant_store.set_routing(config.tenant_id, default_agent, channels, conn=conn)
        await self._record(
            "tenant_settings",
            config.tenant_id,
            actor,
            tool="routing",
            target=target,
            request_id=request_id,
            conn=conn,
        )

    async def set_weekly_findings(
        self, tenant_id: str, actor: str, on: bool, request_id: str | None = None
    ) -> None:
        """Turn the weekly message about what to fix on or off for everyone. Only an admin.

        Setting what is already in force, or repeating a ``request_id``, changes nothing and
        records nothing. The pages show the findings either way.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        if self._tenant_store is None:
            raise ConfigError("tenant settings cannot be changed on this console")
        async with self._uow.begin(tenant_id) as conn:
            row = await self._tenant_store.load(tenant_id, conn=conn)
            if row is None or not row.enabled:
                raise ConfigError(f"tenant '{tenant_id}' is not available")
            repeated = await self._already_done(tenant_id, "tenant_settings", request_id, conn)
            if repeated or row.weekly_findings == on:
                return
            await self._tenant_store.set_weekly_findings(tenant_id, on, conn=conn)
            await self._record(
                "tenant_settings",
                tenant_id,
                actor,
                tool="weekly_findings",
                target="on" if on else "off",
                request_id=request_id,
                conn=conn,
            )

    async def set_approval_policy(
        self,
        tenant_id: str,
        actor: str,
        action: str,
        policy: str,
        request_id: str | None = None,
    ) -> None:
        """Set the tenant's approval policy for one low-risk action. Only an admin.

        The action must be one the manifests mark low-risk (a comment or a suggested edit), and
        the policy one of the two the store holds. Setting what is already in force
        changes nothing and records nothing; a real change and its ``policy_change``
        event commit in one unit of work, with the admin's identity.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        if action not in low_risk_actions():
            raise ConfigError(f"'{action}' is not a low-risk action")
        if policy not in POLICIES:
            raise ConfigError(f"'{policy}' is not an approval policy")
        if await self._policies.get(tenant_id, action) == policy:
            return
        async with self._uow.begin(tenant_id) as conn:
            await self._policies.set(tenant_id, action, policy, conn=conn)
            await self._record(
                "policy_change",
                tenant_id,
                actor,
                tool=action,
                target=policy,
                request_id=request_id,
                conn=conn,
            )

    async def connect_notion(
        self,
        tenant_id: str,
        actor: str,
        grant: WorkspaceGrant,
        request_id: str | None = None,
    ) -> None:
        """Store the workspace bot token ``grant`` carries, encrypted. Only an admin.

        The token, the workspace on the tenant row and the ``connector`` event commit in
        one unit of work; a workspace another tenant already uses refuses the whole
        change. A reconnect replaces the credential and the workspace, and records again.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        if self._credentials is None or self._tenant_store is None:
            raise ConfigError("Notion cannot be connected on this console")
        async with self._uow.begin(tenant_id) as conn:
            await self._credentials.store_with_current_key(
                tenant_id, NOTION, grant.token, conn=conn
            )
            await self._tenant_store.set_notion_workspace(
                tenant_id, grant.workspace_id, grant.workspace_name, conn=conn
            )
            await self._record(
                "connector",
                tenant_id,
                actor,
                tool="connect",
                target=grant.workspace_id,
                request_id=request_id,
                conn=conn,
            )
        # A reconnect fixes a broken connection: mark it healthy at once (D-55).
        if self._connector_health is not None:
            await self._connector_health.mark_healthy(tenant_id, NOTION)

    async def disconnect_notion(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> bool:
        """Remove the tenant's Notion credential and workspace. Only an admin.

        False, and nothing changes or is recorded, when Notion is not connected.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        if self._credentials is None or self._tenant_store is None:
            raise ConfigError("Notion cannot be connected on this console")
        async with self._uow.begin(tenant_id) as conn:
            deleted = await self._credentials.delete(tenant_id, NOTION, conn=conn)
            if not deleted:
                return False
            await self._tenant_store.set_notion_workspace(tenant_id, None, None, conn=conn)
            await self._record(
                "connector",
                tenant_id,
                actor,
                tool="disconnect",
                request_id=request_id,
                conn=conn,
            )
        # The connection is gone, so its health goes with it (D-55).
        if self._connector_health is not None:
            await self._connector_health.forget(tenant_id, NOTION)
        return True

    # --- systems a tenant connects itself -----------------------------------------------

    def _custom_systems(self) -> CustomSystems:
        if self._systems is None:
            raise ConfigError("Connecting other systems is not on here")
        return self._systems

    async def _system_views(self, tenant_id: str) -> list[SystemView]:
        rows = {}
        if self._connector_health is not None:
            rows = {h.connector: h for h in await self._connector_health.store.list(tenant_id)}
        return [
            SystemView(s, _connection_status(tenant_id, s.connector, rows.get(s.connector), s.name))
            for s in await self._custom_systems().store.all(tenant_id)
        ]

    async def system(self, tenant_id: str, actor: Actor, connector: str) -> SystemView:
        """One system the tenant connected itself. Only an admin; ``SystemGone`` when none."""
        await self._require_role(tenant_id, actor, ADMIN)
        for view in await self._system_views(tenant_id):
            if view.system.connector == connector:
                return view
        raise SystemGone

    async def find_system(self, tenant_id: str, actor: Actor, address: str) -> Found:
        """What is at ``address`` and where one signs in. Only an admin; stores nothing."""
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._custom_systems().find(tenant_id, address)

    async def leave_for_system(
        self, tenant_id: str, actor: Actor, found: Found, callback: str, document: str
    ) -> Leaving:
        """Prepare an admin's trip to the sign-in of the system found."""
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._custom_systems().leave(tenant_id, found, callback, document)

    async def arrive_from_system(
        self, tenant_id: str, actor: str, trip: Leaving, code: str
    ) -> CustomConnector:
        """Trade the code an admin came back with, and connect the system."""
        await self._require_role(tenant_id, actor, ADMIN)
        arrived = await self._custom_systems().arrive(tenant_id, trip, code)
        return await self._keep_system(tenant_id, actor, arrived, None)

    async def connect_open_system(
        self, tenant_id: str, actor: str, found: Found, request_id: str | None = None
    ) -> CustomConnector:
        """Connect a system that asks for no sign-in."""
        await self._require_role(tenant_id, actor, ADMIN)
        if found.sign_in is not None:
            raise SystemRefused("That system asks for a sign-in. Connect it again.")
        return await self._keep_system(tenant_id, actor, Arrived(found), request_id)

    async def _keep_system(
        self, tenant_id: str, actor: str, arrived: Arrived, request_id: str | None
    ) -> CustomConnector:
        """The rows, the sign-in and the ``connector`` event commit in one unit of work. A
        sign-in that is not stored after all is ended at its server."""
        systems = self._custom_systems()
        try:
            async with self._uow.begin(tenant_id) as conn:
                saved = await systems.save(tenant_id, actor, arrived, conn)
                system = saved.system
                await self._record_system("system_connect", system, actor, request_id, conn)
        except Exception:
            await systems.end(tenant_id, arrived)
            raise
        await systems.tell(system, saved.paused)
        if self._connector_health is not None:
            await self._connector_health.mark_healthy(tenant_id, system.connector)
        return system

    async def system_tools(self, tenant_id: str, actor: Actor, connector: str) -> list[CustomTool]:
        """The tools of a system as last read from it, for review. Only an admin."""
        await self._require_role(tenant_id, actor, ADMIN)
        return await self._custom_systems().store.tools(tenant_id, connector)

    async def look_at_system(self, tenant_id: str, actor: Actor, connector: str) -> None:
        """Read the system's tools again now. Only an admin; ``SystemRefused`` says why not."""
        await self._require_role(tenant_id, actor, ADMIN)
        await self._custom_systems().look_for_admin(tenant_id, connector)

    async def choose_system_tools(
        self,
        tenant_id: str,
        actor: str,
        connector: str,
        chosen: ToolChoices,
        request_id: str | None = None,
    ) -> None:
        """Turn tools on and off, and say which run without asking. Only an admin.

        ``chosen.seen`` holds the hash of each tool the admin was shown. One that is to be on
        must still be that; a tool the admin wasn't shown, or that is paused, stays as it is.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        store = self._custom_systems().store
        async with self._uow.begin(tenant_id) as conn:
            system = await store.get(tenant_id, connector, conn=conn)
            if system is None:
                raise SystemGone
            for tool in await store.tools(tenant_id, connector, conn=conn):
                seen = chosen.seen.get(tool.action)
                if seen is None or tool.paused is not None:
                    continue
                is_on = tool.action in chosen.on
                effect = READ if is_on and tool.action in chosen.unasked else WRITE
                if (is_on, effect) == (tool.is_on, tool.effect):
                    continue
                if is_on:
                    _require_as_seen(tool.reviewed, tool.sha256, seen)
                await store.save_tool(replace(tool, is_on=is_on, effect=effect), conn=conn)
                did = "system_tool_off"
                if is_on:
                    did = "system_tool_on" if effect == WRITE else "system_tool_unasked"
                await self._record_tool(did, system, tool, tool.sha256, actor, request_id, conn)

    async def decide_paused_tool(
        self,
        tenant_id: str,
        actor: str,
        connector: str,
        action: str,
        allow_sha256: str | None,
        unasked: bool = False,
        request_id: str | None = None,
    ) -> None:
        """Allow the new version of a paused tool, the one with the hash the admin was shown;
        or, with none, turn the tool off. Only an admin."""
        await self._require_role(tenant_id, actor, ADMIN)
        store = self._custom_systems().store
        async with self._uow.begin(tenant_id) as conn:
            system = await store.get(tenant_id, connector, conn=conn)
            if system is None:
                raise SystemGone
            rows = await store.tools(tenant_id, connector, conn=conn)
            tool = next((t for t in rows if t.action == action), None)
            if tool is None or not tool.is_on or tool.paused is None:
                raise SystemRefused("That was decided already. This is how it is now.")
            if allow_sha256 is None:
                new = turned_off(tool)
                did = "system_tool_off"
            else:
                now, live = tool.paused.now, tool.paused.sha256
                if now is None or live is None:
                    raise SystemRefused(_CHANGED_MEANWHILE)
                _require_as_seen(now, live, allow_sha256)
                effect = READ if unasked else WRITE
                new = replace(tool, reviewed=now, sha256=live, effect=effect, paused=None)
                did = "system_tool_allow"
            if new is None:
                await store.delete_tool(tool, conn=conn)
            else:
                await store.save_tool(new, conn=conn)
            sha256 = tool.sha256 if new is None else new.sha256
            await self._record_tool(did, system, tool, sha256, actor, request_id, conn)

    async def _record_tool(
        self,
        did: str,
        system: CustomConnector,
        tool: CustomTool,
        sha256: str,
        actor: str,
        request_id: str | None,
        conn: Any,
    ) -> None:
        """The event names the tool by our name for it and what was decided about by its hash:
        the system's own words stay out."""
        await self._record(
            "connector",
            system.tenant_id,
            actor,
            tool=did,
            target=f"{system.connector} {system.host} {tool.action}",
            request_id=None if request_id is None else f"{request_id}:{tool.action}",
            conn=conn,
            input_sha256=sha256,
        )

    async def rename_system(
        self,
        tenant_id: str,
        actor: str,
        connector: str,
        name: str,
        request_id: str | None = None,
    ) -> None:
        """Change what people see a system called. Only an admin."""
        await self._require_role(tenant_id, actor, ADMIN)
        name = clean_name(name)
        if not name:
            raise SystemRefused("Give the system a name.")
        if is_reserved(name):
            raise SystemRefused("That is the name of another kind of connection. Choose another.")
        systems = self._custom_systems()
        async with self._uow.begin(tenant_id) as conn:
            system = await systems.store.get(tenant_id, connector, conn=conn)
            if system is None:
                raise SystemGone
            if system.name == name:
                return
            try:
                await systems.store.save(replace(system, name=name), conn=conn)
            except NameTaken:
                raise SystemRefused(
                    "Another system here has a name that reads the same. Choose another."
                ) from None
            await self._record_system("system_rename", system, actor, request_id, conn)

    async def disconnect_system(
        self, tenant_id: str, actor: str, connector: str, request_id: str | None = None
    ) -> bool:
        """Remove a system, its tools and its sign-in, then end that sign-in at its server when
        it can be. Only an admin. False, and nothing is recorded, when it is not connected."""
        await self._require_role(tenant_id, actor, ADMIN)
        systems = self._custom_systems()
        async with self._uow.begin(tenant_id) as conn:
            system = await systems.store.get(tenant_id, connector, conn=conn)
            if system is None:
                return False
            ended = await systems.remove(system, conn)
            await self._record_system("system_disconnect", system, actor, request_id, conn)
        if self._connector_health is not None:
            await self._connector_health.forget(tenant_id, connector)
        if ended is not None:
            await systems.end(tenant_id, ended)
        return True

    async def _record_system(
        self, tool: str, system: CustomConnector, actor: str, request_id: str | None, conn: Any
    ) -> None:
        """The event names the host, so it still says which system once that is gone."""
        await self._record(
            "connector",
            system.tenant_id,
            actor,
            tool=tool,
            target=f"{system.connector} {system.host}",
            request_id=request_id,
            conn=conn,
        )

    # --- Google connections -------------------------------------------------------------
    # Drive and Calendar connect the same way, each with its own row. The tenant's lock is
    # held across the Google call and the row write, so a connect and a disconnect never
    # interleave. A sign-in let go of is revoked after the commit, and only by
    # ``revoke_unless_held``.

    def _google_service(self, connector: str) -> tuple[GoogleService, GoogleAccounts]:
        service = self._google_services.get(connector)
        if service is None or self._google is None:
            raise ConfigError(
                f"{connector_entry(connector).label} is not set up on this deployment"
            )
        return service, self._google

    async def _release_sign_in(
        self, tenant_id: str, service: GoogleService, row: DriveConnection | None, conn: Any
    ) -> GoogleUserGrant | None:
        """Delete the stored sign-in of a connection to the agent's own Google user, and
        return it for ``_end_sign_in`` once the change has committed."""
        if row is None or row.kind != USER or self._credentials is None:
            return None
        token = await stored_sign_in(self._credentials, tenant_id, service)
        await self._credentials.delete(tenant_id, service.credential, conn=conn)
        return None if token is None else GoogleUserGrant(row.service_account_email, token)

    async def _end_sign_in(self, released: GoogleUserGrant | None) -> None:
        if released is not None and self._google is not None:
            await revoke_unless_held(
                self._google_addresses, self._google, released.email, released.refresh_token
            )

    async def refuse_google_sign_in(self, refused: GoogleUserGrant | None) -> None:
        """End a sign-in Google issued and the console refused, unless its address is in use."""
        await self._end_sign_in(refused)

    async def _connect_built_in(
        self, tenant_id: str, actor: str, connector: str, request_id: str | None
    ) -> None:
        """Create (or find) the tenant's Google service account and store the connection.
        Only an admin.

        The account ID is deterministic from the tenant (``ids.drive_account_id``), so a
        second click, a retry after a lost create response and an overlapping attempt all
        find the same account, and Drive and Calendar share it. The row and its ``connector``
        event (the account email as target) commit in one unit of work after the call
        succeeds. A tenant already connected to the same account changes nothing and records
        nothing; a reconnect after an error records again. No key is created or stored for
        the tenant.

        Switching back from the agent's own Google user replaces the row and deletes the
        stored sign-in; the service account was kept at Google, so it is found, not created
        anew (D-53).
        """
        await self._require_role(tenant_id, actor, ADMIN)
        service, google = self._google_service(connector)
        released = None
        async with self._uow.begin(tenant_id) as conn:
            email = await google.ensure_account(ids.drive_account_id(tenant_id))
            # Under the tenant lock: an overlapping attempt that committed first makes
            # this one a no-op, so two clicks record one event.
            existing = await service.connections.get(tenant_id, conn=conn)
            already = (
                existing is not None
                and existing.status == CONNECTED
                and existing.kind == SERVICE_ACCOUNT
                and existing.service_account_email == email
            )
            if not already:
                released = await self._release_sign_in(tenant_id, service, existing, conn)
                await service.connections.connect(tenant_id, email, self._clock(), conn=conn)
                await keep_addresses_in_use(
                    self._google_addresses, self._google_services, tenant_id, conn
                )
                await self._record(
                    "connector",
                    tenant_id,
                    actor,
                    tool=f"{connector}_connect",
                    target=email,
                    request_id=request_id,
                    conn=conn,
                )
        await self._end_sign_in(released)
        # A reconnect fixes a broken connection: mark it healthy at once (D-55).
        if self._connector_health is not None:
            await self._connector_health.mark_healthy(tenant_id, connector)

    async def _disconnect_google(
        self, tenant_id: str, actor: str, connector: str, request_id: str | None
    ) -> bool:
        """Remove a Google connection and, unless the other one runs as it, the tenant's service
        account at Google. Only an admin.

        False, and nothing is recorded, when it is not connected; an account no connection
        uses is still deleted at Google, so one left by a connect whose row write failed
        does not stay. The delete targets the row's stored email, so a project move does not
        orphan the old account, and a 404 (already gone, as after a lost delete response)
        still clears the row. The row's deletion and the ``connector`` event commit in one
        unit of work.

        A connection to the agent's own Google user (D-53) also loses its stored sign-in. The
        account to delete is then the one kept from before: the row's address is the user's.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        service, google = self._google_service(connector)
        async with self._uow.begin(tenant_id) as conn:
            row = await service.connections.get(tenant_id, conn=conn)
            others = [s for s in self._google_services.values() if s is not service]
            rows = [await s.connections.get(tenant_id, conn=conn) for s in others]
            # A connection that runs as the agent's own Google user does not use the account.
            if not any(r is not None and r.kind == SERVICE_ACCOUNT for r in rows):
                await google.delete_account(
                    row.service_account_email
                    if row is not None and row.kind == SERVICE_ACCOUNT
                    else google.account_email(ids.drive_account_id(tenant_id))
                )
            if row is None:
                return False
            released = await self._release_sign_in(tenant_id, service, row, conn)
            await service.connections.delete(tenant_id, conn=conn)
            await keep_addresses_in_use(
                self._google_addresses, self._google_services, tenant_id, conn
            )
            await self._record(
                "connector",
                tenant_id,
                actor,
                tool=f"{connector}_disconnect",
                target=row.service_account_email,
                request_id=request_id,
                conn=conn,
            )
        await self._end_sign_in(released)
        # The connection is gone, so its health goes with it (D-55).
        if self._connector_health is not None:
            await self._connector_health.forget(tenant_id, connector)
        return True

    async def connect_drive(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> None:
        """Connect Google Drive as the tenant's built-in address."""
        await self._connect_built_in(tenant_id, actor, DRIVE, request_id)

    async def connect_calendar(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> None:
        """Connect Google Calendar as the tenant's built-in address, the same as Drive's."""
        await self._connect_built_in(tenant_id, actor, CALENDAR, request_id)

    async def disconnect_drive(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> bool:
        return await self._disconnect_google(tenant_id, actor, DRIVE, request_id)

    async def disconnect_calendar(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> bool:
        return await self._disconnect_google(tenant_id, actor, CALENDAR, request_id)

    async def connect_drive_user(
        self,
        tenant_id: str,
        actor: str,
        grant: GoogleUserGrant,
        request_id: str | None = None,
    ) -> None:
        """Connect Drive as the agent's own Google user (D-53)."""
        await self._connect_user(tenant_id, actor, DRIVE, grant, request_id)

    async def connect_calendar_user(
        self,
        tenant_id: str,
        actor: str,
        grant: GoogleUserGrant,
        request_id: str | None = None,
    ) -> None:
        """Connect Google Calendar as the agent's own Google user, which can invite people."""
        await self._connect_user(tenant_id, actor, CALENDAR, grant, request_id)

    async def _connect_user(
        self,
        tenant_id: str,
        actor: str,
        connector: str,
        grant: GoogleUserGrant,
        request_id: str | None,
    ) -> None:
        """Connect a Google service as the agent's own Google user. Only an admin.

        The refresh token (stored encrypted as the service's own credential), the
        connection row (kind ``user``, the user's address), the address and the ``connector``
        event (``<connector>_connect``, the address as target) commit in one unit of work. The same
        sign-in again (a retry after a lost response, or an overlapping callback) leaves one
        credential and one row and records nothing again; a new sign-in for the same address
        replaces the token and records again (it is a credential change), as does a
        reconnect after an error. The service account, if one was connected, is kept at
        Google.

        An address another tenant holds is refused. The address is known only from Google's
        answer, so it is locked here, and the new refresh token is traded once under that lock:
        a revoke that ran since the sign-in ended it, and then nothing is stored.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        service = self._google_services.get(connector)
        if service is None or self._google is None or self._credentials is None:
            raise ConfigError("Signing in as the agent's Google account is not set up")
        released = None
        addresses = self._google_addresses
        try:
            async with (
                self._uow.begin(tenant_id) as conn,
                addresses.hold(grant.email, conn),
            ):
                if await addresses.tenant_for(grant.email, conn) not in (None, tenant_id):
                    raise _AddressTaken
                await self._google.check_sign_in(connector, grant.email, grant.refresh_token)
                existing = await service.connections.get(tenant_id, conn=conn)
                old = (
                    await stored_sign_in(self._credentials, tenant_id, service)
                    if existing is not None and existing.kind == USER
                    else None
                )
                same = (
                    existing is not None
                    and existing.kind == USER
                    and existing.service_account_email.lower() == grant.email.lower()
                )
                # The same sign-in again (a retry or an overlapping callback) stores one
                # credential and records nothing again.
                if not (same and existing.status == CONNECTED and old == grant.refresh_token):
                    if old is not None:
                        released = GoogleUserGrant(existing.service_account_email, old)
                    await self._credentials.store_with_current_key(
                        tenant_id, service.credential, grant.refresh_token, conn=conn
                    )
                    await service.connections.connect(
                        tenant_id, grant.email, self._clock(), conn=conn, kind=USER
                    )
                    await keep_addresses_in_use(addresses, self._google_services, tenant_id, conn)
                    await self._record(
                        "connector",
                        tenant_id,
                        actor,
                        tool=f"{connector}_connect",
                        target=grant.email,
                        request_id=request_id,
                        conn=conn,
                    )
        except Exception as err:
            # Nothing was stored, so the sign-in just obtained is not left valid at Google
            # when nobody uses its address.
            await self._end_sign_in(grant)
            if isinstance(err, _AddressTaken | UniqueViolation):
                raise ConfigError(
                    "That Google account is already the agent's account of another organisation."
                ) from None
            if isinstance(err, GoogleError) and err.code == "reconnect_needed":
                raise ConfigError(
                    "Google ended this sign-in before it was saved. Please sign in again."
                ) from err
            raise
        await self._end_sign_in(released)
        # A new sign-in fixes a broken connection: mark it healthy at once (D-55).
        if self._connector_health is not None:
            await self._connector_health.mark_healthy(tenant_id, connector)

    # --- Drive grants (the picker) ----------------------------------------------------
    # A creator picks any folder or file shared with the workspace's Drive address; the
    # admin's approval at publish is the check, so there is no per-creator sign-in and no
    # pick gate (the Notion ``_require_picked`` does not apply to Drive grants).

    async def drive_connection_state(
        self, tenant_id: str, actor: Actor
    ) -> tuple[bool, DriveConnection | None]:
        """Whether Drive is set up on this deployment (it has a Google client), and the
        organisation's connection."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        configured = self._drive is not None and self._google is not None
        row = None if self._drive is None else await self._drive.get(tenant_id)
        return configured, row

    async def drive_connection_kind(self, tenant_id: str, actor: Actor) -> str | None:
        """The tenant's Drive connection kind (``service_account`` or ``user``), or None
        when not connected. Only an admin: Settings words a disconnect by it."""
        await self._require_role(tenant_id, actor, ADMIN)
        row = None if self._drive is None else await self._drive.get(tenant_id)
        return None if row is None else row.kind

    async def _drive_account(self, tenant_id: str, actor: Actor) -> str:
        """The tenant's Drive account email, for a picker read."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        return row.service_account_email

    async def drive_picker_listing(
        self, tenant_id: str, actor: Actor, folder: str = ""
    ) -> DriveListing:
        """What the workspace's Drive account can see, for the grant picker (the capped D-2
        list): the top level, or one level of ``folder`` (a folder or a shared drive's
        root). Google refuses a folder the account cannot see. A read of Google; nothing is
        stored. Refused when Drive is not set up or not connected."""
        email = await self._drive_account(tenant_id, actor)
        assert self._google is not None
        if folder:
            return await self._google.list_folder(email, folder)
        return await self._google.list_shared(email)

    async def drive_share_address(self, tenant_id: str, actor: Actor) -> str | None:
        """The address to share Drive files with, while Drive is connected and nothing is
        shared with it yet; None once something is."""
        email = await self._drive_account(tenant_id, actor)
        assert self._google is not None
        return None if (await self._google.list_shared(email)).items else email

    async def drive_picker_location(
        self, tenant_id: str, actor: Actor, folder: str
    ) -> DriveLocation:
        """One file, folder or shared drive the account can see, by ID: the picker's
        current location, and a template re-read before its grant is added. The same two
        reads the indexer makes: ``drives.get`` first, and a 404 means a file or folder
        (``files.get``)."""
        email = await self._drive_account(tenant_id, actor)
        assert self._google is not None
        try:
            return DriveLocation(await self._google.get_drive(email, folder), shared_drive=True)
        except GoogleError as err:
            if err.status != 404:
                raise
        return DriveLocation(await self._google.get_file(email, folder), shared_drive=False)

    async def drive_sheet_tabs(self, tenant_id: str, actor: Actor, file_id: str) -> list[str]:
        """The tab titles of a Sheet shared with the workspace's account, for the picker's
        tab step (one ``spreadsheets.get`` of the titles only). Refused when Drive is not
        set up or not connected."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        return await self._google.list_sheet_tabs(row.service_account_email, file_id)

    async def drive_doc_headings(self, tenant_id: str, actor: Actor, file_id: str) -> list[str]:
        """The heading names of a Doc shared with the workspace's account, for the picker's
        heading step (one ``documents.get`` of the body, the heading paragraphs' text). The
        names are distinct, in first-seen order; the creator picks one or types it. Refused
        when Drive is not set up or connected (D-50)."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        try:
            doc = await self._google.read_doc(row.service_account_email, file_id)
        except GoogleError as err:
            _log_unread_doc(tenant_id, err)
            raise
        names: list[str] = []
        for p in doc.paragraphs:
            if marker_signature(p) is not None:
                name = p.text.strip()
                if name and name not in names:
                    names.append(name)
        return names

    async def add_drive_grants(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        items: list[DriveItem],
        request_id: str | None = None,
        base_sha256: str | None = None,
        actions: Sequence[str] = (),
    ) -> AgentVersionRecord:
        """Add the picked folders/files/shared drives/sheets/templates to the draft's Drive
        grants. ``items`` come from a listing of the workspace's account (the picker matches
        them), so only what is shared with the address is granted. A sheet carries the tab its
        picker step chose; a template carries the destination folder its picker step chose;
        their columns / blanks are read at submit. An item already granted is not added twice.
        ``actions`` are added to those the draft has, in the same change.

        The grants are added to the draft as it is now, so two people adding different items
        both succeed. ``base_sha256`` is the hash of the draft when the picking began: if it
        changed since, and an item is now granted another way (another tab, folder or
        heading), the pick is refused with ``DraftChanged`` rather than dropped."""
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if not items:
            return record
        keys = {
            "folder": "folders",
            "file": "files",
            "shared_drive": "shared_drives",
            "sheet": "sheets",
            "template": "templates",
            "section": "sections",
        }

        def added(current: AgentVersionRecord) -> dict[str, Any]:
            agent = current.agent()
            definition = agent_definition(agent)
            drive_block = definition["grants"].setdefault("drive", {})
            existing = {g.id: (g.kind, g.tab, g.folder_id, g.heading) for g in agent.grants.drive}
            moved_on = base_sha256 is not None and current.base_sha256 != base_sha256
            for item in items:
                wanted = (item.kind, item.tab, item.folder_id, item.heading)
                if item.id in existing:
                    if moved_on and existing[item.id] != wanted:
                        raise draft_changed(current)
                    continue
                entry = {"id": item.id, "name": item.name}
                if item.kind == "sheet":
                    entry["tab"] = item.tab
                if item.kind == "template":
                    entry["folder_id"] = item.folder_id
                    if file_type := TEMPLATE_MIMES.get(item.mime_type):
                        entry["file_type"] = file_type
                if item.kind == "section":
                    entry["doc_id"] = item.id
                    entry["heading"] = item.heading
                drive_block.setdefault(keys[item.kind], []).append(entry)
                existing[item.id] = wanted
            if actions:
                definition["actions"] = sorted({*effective_actions(agent), *actions})
            return definition

        return await self._change_draft(tenant_id, actor, agent_id, version, added, request_id)

    async def remove_drive_grant(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        grant_id: str,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Remove one Drive grant from the draft as it is now, keeping every other change.
        Removing what is not granted changes nothing."""
        await self._require_editor(tenant_id, actor, agent_id)

        def without(current: AgentVersionRecord) -> dict[str, Any]:
            definition = agent_definition(current.agent())
            drive_block = definition.get("grants", {}).get("drive")
            if drive_block is not None:
                for key in ("folders", "files", "shared_drives", "sheets", "templates", "sections"):
                    drive_block[key] = [g for g in drive_block.get(key, []) if g["id"] != grant_id]
                if not any(drive_block.values()):
                    del definition["grants"]["drive"]
            return definition

        return await self._change_draft(tenant_id, actor, agent_id, version, without, request_id)

    # --- calendars ---------------------------------------------------------------------
    # Google does not list a calendar that somebody shared, so a creator pastes its address or
    # link. It is read once with the organisation's own address, which gives its real name.

    async def calendar_connection(
        self, tenant_id: str, actor: Actor
    ) -> tuple[bool, DriveConnection | None]:
        """Whether Calendar is set up on this deployment, and the organisation's connection."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._calendar is None or self._google is None:
            return False, None
        return True, await self._calendar.get(tenant_id)

    async def _read_calendar(self, tenant_id: str, calendar: str, label: str) -> CalendarInfo:
        """One calendar as the organisation's address sees it. Refused in plain words, with the
        address to share it with, when Google does not show it."""
        if self._calendar is None or self._google is None:
            raise ConfigError("Google Calendar is not set up on this deployment")
        row = await self._calendar.get(tenant_id)
        if row is None:
            raise ConfigError("Google Calendar is not connected for this organisation")
        try:
            return await self._google.read_calendar(row.service_account_email, calendar)
        except CalendarError as err:
            if not calendar_errors.is_gone(err):
                raise
            raise ConfigError(
                f"Google does not show {label} to the agent. In Google Calendar, share it with "
                f"{row.service_account_email} and choose 'See all event details', then try again."
            ) from err

    async def add_calendar(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        ref: str,
        actions: Sequence[str] = (),
        request_id: str | None = None,
    ) -> CalendarInfo:
        """Give the draft the calendar a pasted address or link names, with ``actions`` added
        to those it has. One it already has only gets the actions."""
        await self._require_editor(tenant_id, actor, agent_id)
        calendar = calendar_id(ref)
        if calendar is None:
            raise ConfigError(
                "That is not a calendar's address or link. In Google Calendar, open the "
                "calendar's settings: the address is under 'Integrate calendar', as Calendar ID."
            )
        info = await self._read_calendar(tenant_id, calendar, "that calendar")

        def added(current: AgentVersionRecord) -> dict[str, Any]:
            agent = current.agent()
            definition = agent_definition(agent)
            definition["actions"] = sorted({*effective_actions(agent), *actions})
            if all(g.id != info.id for g in agent.grants.calendars):
                block = definition["grants"].setdefault("calendar", {"calendars": []})
                block["calendars"].append({"id": info.id, **_calendar_fields(info)})
            return definition

        await self._change_draft(tenant_id, actor, agent_id, version, added, request_id)
        return info

    async def remove_calendar_grant(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        grant_id: str,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Take one calendar out of the draft as it is now, keeping every other change."""
        await self._require_editor(tenant_id, actor, agent_id)

        def without(current: AgentVersionRecord) -> dict[str, Any]:
            definition = agent_definition(current.agent())
            kept = [
                g
                for g in definition["grants"].pop("calendar", {}).get("calendars", [])
                if g["id"] != grant_id
            ]
            if kept:
                definition["grants"]["calendar"] = {"calendars": kept}
            return definition

        return await self._change_draft(tenant_id, actor, agent_id, version, without, request_id)

    async def _calendar_reads(
        self, tenant_id: str, record: AgentVersionRecord
    ) -> dict[str, dict[str, Any]] | None:
        """Each granted calendar's real name and time zone by its ID, read as the definition is
        frozen for review: a definition may be written or imported by hand, and the admin
        approves the calendar Google shows. None when there is nothing to read."""
        calendars = record.agent().grants.calendars
        if record.status != DRAFT or not calendars:
            return None
        return {
            g.id: _calendar_fields(
                await self._read_calendar(tenant_id, g.id, f"the calendar '{g.name}' ({g.id})")
            )
            for g in calendars
        }

    # --- forms -------------------------------------------------------------------------
    # A form comes in by its pasted link, like a calendar: a pick from the Drive list gives an
    # agent what is in a file, and this gives it what people answered. The Drive connection's
    # account reads it.

    async def _read_form(self, tenant_id: str, form: str, label: str) -> GoogleForm:
        """One form as the organisation's Drive address sees it. Refused in plain words, with
        the address to share it with, when Google does not show it."""
        if self._drive is None or self._google is None:
            raise ConfigError("Google Drive is not set up on this deployment")
        row = await self._drive.get(tenant_id)
        if row is None:
            raise ConfigError("Google Drive is not connected for this organisation")
        try:
            found = await self._google.read_form(row.service_account_email, form)
        except GoogleError as err:
            if drive_errors.is_gone(err):
                raise ConfigError(
                    f"Google does not show {label} to the agent. In Google Forms, share it with "
                    f"{row.service_account_email} as Editor, then try again."
                ) from err
            raise ConfigError(f"could not read {label}: {err}") from err
        # A grant needs a name, and Google lets a form go without a title.
        return found if found.title.strip() else replace(found, title="Form without a title")

    async def add_form(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        ref: str,
        actions: Sequence[str] = (),
        request_id: str | None = None,
    ) -> GoogleForm:
        """Give the draft the form a pasted link names, with ``actions`` added to those it has.
        One it already has only gets the actions."""
        await self._require_editor(tenant_id, actor, agent_id)
        if is_answer_link(ref):
            raise ConfigError(
                "That is the link people answer with. Open the form for editing and copy that "
                "address."
            )
        form = form_id(ref)
        if form is None:
            raise ConfigError(
                "That is not a Google Form's link. Open the form for editing and copy its address."
            )
        found = await self._read_form(tenant_id, form, "that form")

        def added(current: AgentVersionRecord) -> dict[str, Any]:
            agent = current.agent()
            definition = agent_definition(agent)
            definition["actions"] = sorted({*effective_actions(agent), *actions})
            if all(g.id != form for g in agent.grants.forms):
                forms = definition["grants"].setdefault("forms", [])
                forms.append({"id": form, "name": found.title})
            return definition

        await self._change_draft(tenant_id, actor, agent_id, version, added, request_id)
        return found

    async def remove_form_grant(
        self,
        tenant_id: str,
        actor: str,
        agent_id: str,
        version: int,
        grant_id: str,
        request_id: str | None = None,
    ) -> AgentVersionRecord:
        """Take one form out of the draft as it is now, keeping every other change."""
        await self._require_editor(tenant_id, actor, agent_id)

        def without(current: AgentVersionRecord) -> dict[str, Any]:
            definition = agent_definition(current.agent())
            kept = [g for g in definition["grants"].pop("forms", []) if g["id"] != grant_id]
            if kept:
                definition["grants"]["forms"] = kept
            return definition

        return await self._change_draft(tenant_id, actor, agent_id, version, without, request_id)

    async def _form_reads(
        self, tenant_id: str, record: AgentVersionRecord
    ) -> dict[str, str] | None:
        """Each granted form's real title by its ID, read as the definition is frozen for
        review, as ``_calendar_reads`` does. None when there is nothing to read."""
        forms = record.agent().grants.forms
        if record.status != DRAFT or not forms:
            return None
        return {
            g.id: (await self._read_form(tenant_id, g.id, f"the form '{g.name}' ({g.id})")).title
            for g in forms
        }

    async def notion_connected(self, tenant_id: str, actor: Actor) -> bool:
        """Whether the organisation's Notion is connected, for anyone who may build an agent."""
        await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._credentials is not None and await self._credentials.notion_connected(tenant_id):
            return True
        config = await self._tenants.get(tenant_id)
        return config is not None and bool(read_secret(config.secrets.notion_token_env))

    async def creator_consent(self, tenant_id: str, actor: Actor) -> bool:
        """Whether the actor's Notion sign-in is kept for the nightly check. Reads no token."""
        who = await self._require(tenant_id, actor, ADMIN, CREATOR)
        if self._credentials is None:
            return False
        return await self._credentials.creator_consent(tenant_id, who.user_id)

    async def store_creator_consent(
        self, tenant_id: str, actor: str, token: str, request_id: str | None = None
    ) -> None:
        """Store the actor's own Notion sign-in encrypted, with the consent they gave.

        A consented pick replaces any sign-in already stored for them. The token and the
        ``connector`` event commit in one unit of work; the token is never logged or audited.
        A user ID outside the credential kind's class is refused before anything is stored.
        """
        await self._require_role(tenant_id, actor, ADMIN, CREATOR)
        if not CREATOR_USER_ID_PATTERN.fullmatch(actor):
            raise InvalidMember(f"'{actor}' is not a Slack user ID a sign-in can be kept for")
        if self._credentials is None:
            raise ConfigError("the Notion sign-in cannot be kept on this console")
        async with self._uow.begin(tenant_id) as conn:
            await self._credentials.store_with_current_key(
                tenant_id, ids.notion_creator_kind(actor), token, conn=conn
            )
            await self._record(
                "connector",
                tenant_id,
                actor,
                tool="creator_consent",
                target=actor,
                request_id=request_id,
                conn=conn,
            )

    async def revoke_creator_consent(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> bool:
        """Delete the actor's kept Notion sign-in. False, and nothing recorded, when none is."""
        await self._require_role(tenant_id, actor, ADMIN, CREATOR)
        if self._credentials is None:
            raise ConfigError("the Notion sign-in cannot be kept on this console")
        async with self._uow.begin(tenant_id) as conn:
            deleted = await self._credentials.delete(
                tenant_id, ids.notion_creator_kind(actor), conn=conn
            )
            if not deleted:
                return False
            await self._record(
                "connector",
                tenant_id,
                actor,
                tool="creator_consent_revoked",
                request_id=request_id,
                conn=conn,
            )
        return True

    async def _revoke_creator_signin(
        self, tenant_id: str, actor: str, user_id: str, conn: Any, request_id: str | None = None
    ) -> None:
        """Delete a member's kept Notion sign-in in the caller's unit of work, audited as a
        consent revoke with the member as the target. A member who never consented leaves
        nothing to delete and nothing to record."""
        if self._credentials is None:
            return
        deleted = await self._credentials.delete(
            tenant_id, ids.notion_creator_kind(user_id), conn=conn
        )
        if deleted:
            await self._record(
                "connector",
                tenant_id,
                actor,
                tool="creator_consent_revoked",
                target=user_id,
                request_id=request_id,
                conn=conn,
            )

    async def creator_access_view(
        self, tenant_id: str, actor: Actor, agent_id: str
    ) -> dict[str, AccessRow]:
        """The nightly creator-access verdicts for an agent's grants. An editor or an admin."""
        await self._require_editor(tenant_id, actor, agent_id)
        return await self._creator_access.for_agent(tenant_id, agent_id)

    async def content_left_out(self, tenant_id: str, actor: Actor, agent_id: str) -> bool:
        """Whether some of what the published agent may read is not stored, or out of date,
        because the workspace's content limit is reached. An editor or an admin."""
        await self._require_editor(tenant_id, actor, agent_id)
        agent = await self._agents.published(tenant_id, agent_id)
        if agent is None:
            return False
        scopes = {ids.knowledge_scope(g.id) for g in agent.grants.notion_pages}
        scopes |= {ids.drive_scope(g.id) for g in agent.grants.drive}
        rows = await self._reads.all(tenant_id)
        return any(r.full_at is not None for scope, r in rows.items() if scope in scopes)

    async def read_progress(
        self, tenant_id: str, actor: Actor, agent_id: str, version: int, can_pick: bool = True
    ) -> list[tuple[str, str]]:
        """How far each page, folder or file a version grants has been read, as (label,
        line). An editor or an admin. A superseded version has none.

        A Notion page of an open version that was not chosen from Notion, and that no
        published version grants, says only that: nothing about it is read for this agent,
        so nothing another agent's read holds is shown either. ``can_pick`` is False where
        this console has no Notion picker, so the line does not ask for one.
        """
        await self._require_editor(tenant_id, actor, agent_id)
        record = await self._agents.get_version(tenant_id, agent_id, version)
        if record is None:
            raise AgentNotFound(f"agent '{agent_id}' has no version {version}")
        if record.status == SUPERSEDED:
            return []
        is_open = record.status in (DRAFT, PENDING)
        published = await self._agents.published(tenant_id, agent_id)
        approved = set() if published is None else set(_all_grant_ids(published))
        approved_drive = (
            set() if published is None else {ids.drive_scope(g.id) for g in published.grants.drive}
        )
        picked = await self._picks.for_agent(tenant_id, agent_id)
        rows = await self._reads.all(tenant_id)
        stale = (
            is_open
            and record.changed_at is not None
            and record.changed_at < self._clock() - OPEN_VERSION_AGE
        )

        async def line(scope: str, is_approved: bool, noun: str) -> str:
            if scope not in rows and stale and not is_approved:
                return "Not read: this version has not changed for 7 days."
            stored = len(await self._knowledge.page_hashes(tenant_id, scope))
            return read_line(rows.get(scope), stored, noun)

        lines = []
        agent = record.agent()
        for grant in agent.grants.notion_pages:
            nid = normalize_id(grant.id)
            if is_open and nid not in approved and nid not in picked:
                unread = (
                    "Not read yet. Choose it from Notion first."
                    if can_pick
                    else "Read once an admin publishes it"
                )
                lines.append((grant.name, unread))
            else:
                scope = ids.knowledge_scope(grant.id)
                lines.append((grant.name, await line(scope, nid in approved, "page")))
        for grant in agent.grants.drive:
            if grant.kind != "template":
                scope = ids.drive_scope(grant.id)
                lines.append((grant.name, await line(scope, scope in approved_drive, "file")))
        return lines

    def _require_webhook_tokens(self) -> WebhookTokens:
        if self._webhook_tokens is None:
            raise ConfigError("the webhook token cannot be managed on this console")
        return self._webhook_tokens

    @staticmethod
    def _webhook_nonce(command: str, request_id: str | None) -> str:
        # The host command's key shape, so a console step and a command step read alike.
        return f"{command}:{request_id or uuid.uuid4().hex}"

    async def reveal_webhook_token(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> str:
        """The pending webhook token, shown once to an admin, audited as the CLI's ``show``.

        Refused when there is no pending token or it cannot be decrypted; a refusal
        records nothing. The token goes to the page only, never to a log or the audit.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        tokens = self._require_webhook_tokens()
        state = await tokens.state(tenant_id)
        if state is None:
            raise WebhookTokenError(
                f"no webhook token for tenant '{tenant_id}'; a handshake stores one"
            )
        if state != WEBHOOK_PENDING:
            raise WebhookTokenError(
                f"the webhook token of tenant '{tenant_id}' is already confirmed; "
                "clear it and re-subscribe for a new one"
            )
        try:
            token = await tokens.pending(tenant_id)
        except InvalidTag:
            raise WebhookTokenError(
                f"the webhook token of tenant '{tenant_id}' cannot be decrypted; "
                "clear it and re-subscribe"
            ) from None
        except TenantKeyError as err:
            raise WebhookTokenError(str(err)) from None
        if token is None:
            raise WebhookTokenError(
                f"no webhook token for tenant '{tenant_id}'; a handshake stores one"
            )
        async with self._uow.begin(tenant_id) as conn:
            await self._record(
                "webhook_token",
                tenant_id,
                actor,
                tool="show",
                request_id=self._webhook_nonce("show", request_id),
                conn=conn,
            )
        return token

    async def confirm_webhook_token(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> None:
        """Make the pending webhook token active, audited as the CLI's ``confirm``.

        Refused, and nothing recorded, when there is no pending token.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        tokens = self._require_webhook_tokens()
        async with self._uow.begin(tenant_id) as conn:
            changed = await tokens.confirm(tenant_id, self._clock(), conn=conn)
            if changed:
                await self._record(
                    "webhook_token",
                    tenant_id,
                    actor,
                    tool="confirm",
                    request_id=self._webhook_nonce("confirm", request_id),
                    conn=conn,
                )
        if not changed:
            raise WebhookTokenError(f"nothing to confirm for tenant '{tenant_id}'")

    async def clear_webhook_token(
        self, tenant_id: str, actor: str, request_id: str | None = None
    ) -> None:
        """Remove the webhook token so a new handshake is accepted, audited as ``clear``.

        Refused, and nothing recorded, when there is no token.
        """
        await self._require_role(tenant_id, actor, ADMIN)
        tokens = self._require_webhook_tokens()
        async with self._uow.begin(tenant_id) as conn:
            changed = await tokens.clear(tenant_id, conn=conn)
            if changed:
                await self._record(
                    "webhook_token",
                    tenant_id,
                    actor,
                    tool="clear",
                    request_id=self._webhook_nonce("clear", request_id),
                    conn=conn,
                )
        if not changed:
            raise WebhookTokenError(f"nothing to clear for tenant '{tenant_id}'")

    # --- members -------------------------------------------------------------

    async def invite_member(
        self, tenant_id: str, actor: str, user_id: str, role: str, request_id: str | None = None
    ) -> None:
        await self._require_role(tenant_id, actor, ADMIN)
        if user_id in await self._config_admins(tenant_id):
            raise MemberError(f"'{user_id}' is an admin set in the tenant file")
        async with self._uow.begin(tenant_id) as conn:
            await self._members.add_member(tenant_id, user_id, role, actor, conn=conn)
            await self._record(
                "member_add",
                tenant_id,
                actor,
                target=user_id,
                tool=f"role:{role}",
                request_id=request_id,
                conn=conn,
            )

    async def change_role(
        self, tenant_id: str, actor: str, user_id: str, role: str, request_id: str | None = None
    ) -> None:
        await self._require_role(tenant_id, actor, ADMIN)
        if role not in ROLES:
            raise InvalidMember(f"role must be one of {', '.join(ROLES)}")
        configured = await self._config_admins(tenant_id)
        async with self._uow.begin(tenant_id) as conn:
            # Under the tenant's lock: who may act, the count and the change are one decision.
            if await self._role(tenant_id, actor, configured, conn) != ADMIN:
                raise RoleForbidden(f"'{actor}' may not do this in tenant '{tenant_id}'")
            current = await self._protected_member(tenant_id, user_id, configured, conn)
            if current.role == role:
                raise MemberError(f"'{user_id}' already has the role {role}")
            if current.role == ADMIN and await self._admin_count(tenant_id, configured, conn) <= 1:
                raise Forbidden("the tenant's last admin cannot be demoted")
            await self._members.set_member_role(tenant_id, user_id, role, conn=conn)
            await self._record(
                "member_role",
                tenant_id,
                actor,
                target=user_id,
                tool=f"role:{role}",
                request_id=request_id,
                conn=conn,
            )

    async def drop_member(
        self, tenant_id: str, actor: str, user_id: str, request_id: str | None = None
    ) -> None:
        """Delete a stored role. A configured admin's can go too: they stay an admin."""
        await self._require_role(tenant_id, actor, ADMIN)
        configured = await self._config_admins(tenant_id)
        async with self._uow.begin(tenant_id) as conn:
            if await self._role(tenant_id, actor, configured, conn) != ADMIN:
                raise RoleForbidden(f"'{actor}' may not do this in tenant '{tenant_id}'")
            stays = user_id in configured
            current = await self._members.get_member(tenant_id, user_id, conn=conn)
            if current is None or not stays:
                current = await self._protected_member(tenant_id, user_id, configured, conn)
                last = await self._admin_count(tenant_id, configured, conn) <= 1
                if current.role == ADMIN and last:
                    raise Forbidden("the tenant's last admin cannot be removed")
            await self._members.remove_member(tenant_id, user_id, conn=conn)
            await self._record(
                "member_remove", tenant_id, actor, target=user_id, request_id=request_id, conn=conn
            )
            if not stays:
                await self._revoke_creator_signin(tenant_id, actor, user_id, conn, request_id)
                await self._assistants.end_person(tenant_id, user_id, conn=conn)

    async def _protected_member(
        self, tenant_id: str, user_id: str, configured: tuple[str, ...], conn: Any = None
    ) -> MemberRecord:
        """The member's row, after refusing a configured admin, who is configuration."""
        if user_id in configured:
            raise Forbidden(f"'{user_id}' is an admin set in the tenant file")
        row = await self._members.get_member(tenant_id, user_id, conn=conn)
        if row is None:
            raise MemberNotFound(f"'{user_id}' is not a member")
        return row
