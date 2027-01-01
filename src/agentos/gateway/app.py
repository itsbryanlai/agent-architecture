"""The ingress gateway.

It acknowledges every request quickly and hands the work to Temporal, without putting what
people wrote into Temporal history:

* ``POST /slack/events``: a DM or an @mention is stored in Postgres (``inbound_events``) and
  acknowledged at once, whether or not Temporal is reachable. A relay loop in this process
  (``agentos.gateway.relay``) then signal-with-starts the thread's ConversationWorkflow with
  the event ID, retrying with a growing delay until Temporal takes it; the workflow reads
  the text from Postgres. Slack retries are harmless: an event ID stores one row, and the
  workflow drops an event ID it has seen. If the event cannot be stored, the gateway answers
  with an error so that Slack sends it again.
  A channel shared with another organisation (``channel_shared``) starts an
  ``AudienceWatchWorkflow`` (one per Slack event ID, never reused), which pauses the
  agents that answer in that channel. People joining a channel start nothing.
  An uninstall (``app_uninstalled``, or ``tokens_revoked`` naming bot tokens) disables
  the workspace's tenant and deletes its Slack credential in one unit of work, audited
  ``uninstall``; the Notion credential is kept, and a repeat event changes nothing more.
  The gateway starts without Temporal and connects at the first call that needs it.
* ``GET /healthz`` says that the process runs; ``GET /readyz`` asks Postgres too, and answers
  503 when it does not answer.
* ``POST /slack/interactivity``: Submit / Cancel clicks become a ``decision``
  signal to the task named on the card. The gateway passes on who clicked; the
  task workflow decides whether that person may approve. An Edit click opens a
  form prefilled from the task's current draft (only for the requester, only
  while the draft is editable); saving the form stores the values in Postgres and
  becomes an ``edit`` signal that names them. A 👍/👎 click on an answer records the
  signed clicker's vote in Postgres (``answer_feedback``) and audits it as ``feedback``;
  a 👎 also opens a form for an optional one-line reason. No workflow hears of a vote:
  feedback is the user's action, not the agent's. Slack does not retry a click, so a click is
  handled before the reply, within ``CLICK_TIMEOUT_SECONDS``; when Temporal or the
  database does not answer in time, the person is told to try again (an ephemeral
  message, or an error on the form) and nothing is half done.
* ``POST /notion/webhook/{tenant_id}``: a page update becomes an
  ``external_update`` signal to the task watching that page. Polling covers
  anything the webhook misses. With ``AGENTOS_EVENT_TRIGGERS``, an event about an item
  of a list also brings forward the next look of the work that watches that list. Events must carry a valid ``X-Notion-Signature``,
  made with that tenant's own verification token; the subscription handshake's
  token is stored encrypted in the database as pending, confirmed by a host
  command, and never logged. ``POST /notion/webhook``
  is an alias that works only while exactly one tenant is configured.

Every Slack request must carry a valid Slack signature. The gateway decides the
tenant from the request itself: the Slack ``team_id``, or the Notion webhook
path. It never takes the tenant from text a user wrote, and it drops (with a
log line holding IDs only) what it cannot map to a configured tenant. The
tenant is part of every workflow ID and log line.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs

from fastapi import FastAPI, Request, Response
from starlette.background import BackgroundTask
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from agentos import ids
from agentos.access_log import hide_query_strings
from agentos.agent_store import AgentStore, startup_agent_failure
from agentos.audit import AuditStore, canonical_sha256
from agentos.config import (
    ASSISTANT_ID,
    TASK_QUEUE,
    TENANT_ID_PATTERN,
    Settings,
    TenantsConfig,
    event_triggers_on,
    read_secret,
)
from agentos.connectors.calendar_drafts import (
    OPTIONAL_FIELDS,
    DraftProblem,
    edited_event,
    event_fields,
)
from agentos.connectors.drive import doc_edits_form_error, fill_markup_error, slide_text_error
from agentos.connectors.google_iam import GoogleAccounts
from agentos.connectors.notion import normalize_id
from agentos.content_store import ContentStore, InMemoryContentStore
from agentos.credentials import SLACK_BOT, TenantCredentials
from agentos.crypto_keys import TenantKeyError
from agentos.custom_systems import CustomSystems, Ended
from agentos.decision_activities import RolloutStart
from agentos.decision_thread import form_problems
from agentos.decision_words import (
    ANSWER_ACTION,
    ANSWER_CALLBACK,
    LOOKING,
    START_ACTION,
    started_blocks,
)
from agentos.decision_words import form as decision_form
from agentos.drive_connections import USER, DriveConnectionStore
from agentos.feedback import (
    FEEDBACK_ACTIONS,
    FEEDBACK_CALLBACK,
    REASON_MAX,
    THANKS,
    AnswerFeedback,
    FeedbackStore,
    voted_blocks,
)
from agentos.finding import storable
from agentos.gateway.notion_signature import verify_notion_signature
from agentos.google_connections import (
    GoogleAddressStore,
    google_services,
    revoke_unless_held,
    stored_sign_in,
)
from agentos.models import (
    DECLINE_REASON_MAX,
    DOC_EDIT_TEXT_MAX,
    EDITABLE_FIELDS,
    EVENT_KINDS,
    REPLACE_SLIDE_TEXT,
    ApprovalDecision,
    ApproverDecision,
    AudienceEvent,
    AuditEvent,
    DraftView,
    EditRequest,
    ExternalUpdate,
    NudgeRequest,
    TurnContext,
    blank_limits,
    doc_edit_fields,
    field_error,
    row_limits,
    with_doc_edit_fields,
)
from agentos.notion_webhook import WebhookTokens
from agentos.own_assistant_store import AssistantStore
from agentos.rollout_store import WAITING, Rollout, RolloutStore
from agentos.setup_store import SetupStore
from agentos.slack_directory import SlackDirectoryStore
from agentos.slack_format import from_slack_text
from agentos.stores import TaskLinkStore
from agentos.switches import WRITES_OFF_TEXT, SwitchStore, read_state
from agentos.tenant_store import TenantSource, TenantStore, as_source
from agentos.trigger_sources import looks_wanted
from agentos.trigger_watches import WatchStore
from agentos.unit_of_work import InMemoryUnitOfWork, UnitOfWork

log = logging.getLogger("agentos.gateway")

LEADING_MENTION = re.compile(r"^\s*<@[A-Z0-9]+>\s*")
APPROVAL_ACTIONS = {"task_approve": True, "task_cancel": False}
# The second person's buttons. They are never signalled as ``decision``, which is the requester's.
APPROVER_APPROVE = "approver_approve"
APPROVER_DECLINE = "approver_decline"
DECLINE_CALLBACK = "approver_decline"
NOT_WAITING_FOR_APPROVER = "This request no longer waits for your answer, so nothing was sent. Your card says how it ended."
QUESTION_CLOSED = "This question is closed, so nothing was sent. Tag the agent again in the thread."
NOT_YOUR_TAG = (
    "Only the person who asked can use this button. Tag the agent yourself in the thread."
)
TAG_AGAIN = "This is too old to use. Tag the agent again in the thread."
NOT_YOUR_QUESTION = "Only the person who asked can answer this."
# The Slack events that end a tenant: the app was uninstalled, or its bot token was
# revoked. Both disable the tenant and delete its Slack credential; Notion is kept.
UNINSTALL_EVENTS = {"app_uninstalled", "tokens_revoked"}
UNINSTALL_IDENTITY = "system:uninstall"
# Page events that can change what a task or the knowledge index should see.
# Locking and unlocking a page change neither.
NOTION_PAGE_EVENTS = {
    "page.properties_updated",
    "page.content_updated",
    "page.created",
    "page.deleted",
    "page.undeleted",
    "page.moved",
}
EDIT_ACTION = "task_edit"
EDIT_CALLBACK = "task_edit"
NUDGE_ACTION = "task_nudge"
STALE_EDIT = "This request changed after you opened the form. Close it and click Edit again."
# Fixed-field labels. "text" is the section replace's new text only: a dynamic form's column
# or blank named "text" keeps its own name (the label is chosen per tool in ``_edit_view``).
FIELD_LABELS = {
    "title": "Title",
    "details": "Details",
    "comment": "Comment",
    "text": "New text",
    "start": "Start, like 2027-01-31 14:30",
    "end": "End, like 2027-01-31 15:00",
    "place": "Where",
    "description": "Description",
    "guests": "Guests, one email address on each line",
}
MULTILINE_FIELDS = {"details", "comment", "text", "description", "guests"}
# Slack wants an answer to a click within 3 seconds and does not repeat it. The click's work
# gets this long, and the "try again" notice a little less than what is left.
CLICK_TIMEOUT_SECONDS = 2.0
NOTICE_TIMEOUT_SECONDS = 0.7
READY_TIMEOUT_SECONDS = 2.0
ASK_TIMEOUT_SECONDS = 2.0
TRY_AGAIN = "That didn't go through. Please try again in a moment."


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass
class GatewayDeps:
    settings: Settings
    tenants: TenantSource
    temporal_client: Any
    links: TaskLinkStore
    verifier: Any  # slack_sdk.signature.SignatureVerifier or compatible
    # A tenant's own SlackPoster, used to open the Edit form in that tenant's
    # workspace and to answer a tenant that is not set up yet. Unset in tests that
    # never post. Async: the token is resolved from the tenant's credential row.
    slack_for: Callable[[str], Awaitable[Any]] | None = None
    # The published agents. A Notion page event is acted on only when some
    # published agent of the tenant is granted pages. Unset in tests that never
    # send a page event.
    agents: AgentStore | None = None
    # The kill switches, read afresh at every Submit. None means none is ever off.
    switches: SwitchStore | None = None
    # Where inbound events and saved edits are kept, and the draft revisions an Edit form shows.
    content: ContentStore | None = None
    # Called after an event was stored, so the relay delivers it without waiting for its next pass.
    on_inbound: Callable[[], None] | None = None
    # The Notion webhook verification tokens, encrypted per tenant. None keeps the
    # local file flow for a gateway built without a database.
    webhook_tokens: WebhookTokens | None = None
    # The uninstall flow's stores: the tenants table (a disabled row is still found by
    # its Slack team), the credentials, the audit log and the unit of work that commits
    # the disable, the token deletion and the audit together. None (a gateway built
    # without a database) ignores uninstall events with a log line.
    tenant_store: TenantStore | None = None
    credentials: TenantCredentials | None = None
    audit: AuditStore | None = None
    uow: UnitOfWork | None = None
    # The app's name from the manifest, for the not-set-up reply; "This app" without one.
    app_name: str = "This app"
    # Where answer votes and their reasons are kept. A vote records into ``audit`` in the
    # same ``uow`` transaction (both above, shared with the uninstall flow); create_app
    # defaults ``uow`` for the in-memory stores. None in tests that never click a button.
    feedback: FeedbackStore | None = None
    # When a vote is recorded; tests inject a fixed clock.
    clock: Callable[[], datetime] = _utcnow
    # The uninstall flow's Google stores (D-45): the connection rows are deleted with the
    # disable, the tenant's Google account best effort under the same tenant lock, row
    # or no row. None (a gateway without Google configured) leaves uninstall as it was.
    drive: DriveConnectionStore | None = None
    google: GoogleAccounts | None = None
    calendar: DriveConnectionStore | None = None
    google_addresses: GoogleAddressStore | None = None
    # The runs that list what a decision affects: who may answer a run's question, and whether
    # it still waits.
    rollouts: RolloutStore | None = None
    # The workspace's names, deleted with the disable. None leaves them to the worker's run.
    slack_directory: SlackDirectoryStore | None = None
    setup: SetupStore | None = None
    # People's own AI assistants, disconnected with the disable.
    assistants: AssistantStore | None = None
    # The systems tenants connected themselves, disconnected with the disable.
    systems: CustomSystems | None = None
    # Whether the database answers, for ``/readyz``. None: there is no database to ask.
    database_answers: Callable[[], Awaitable[bool]] | None = None
    # What live work looks at, for a Notion event to bring a look forward. None: nothing is done.
    watches: WatchStore | None = None
    # The (tenant, list) pairs whose look is being brought forward now.
    asking: set[tuple[str, str]] = field(default_factory=set)


class DatabaseProbe:
    """Asks Postgres one question for ``/readyz``, and waits ``seconds`` for it at most.

    Requests that come while a question is out wait for that one, so however often the public
    route is called it holds one connection. Giving up on a silent server can itself take
    seconds, which is why the caller never waits for the question to be withdrawn.
    """

    def __init__(self, pool: Any, seconds: float = READY_TIMEOUT_SECONDS):
        self._pool = pool
        self._seconds = seconds
        self._asked: asyncio.Task[bool] | None = None

    async def answers(self) -> bool:
        if self._asked is None or self._asked.done():
            self._asked = asyncio.create_task(self._ask())
        asked = self._asked
        done, _ = await asyncio.wait({asked}, timeout=self._seconds)
        return asked in done and asked.result()

    async def _ask(self) -> bool:
        try:
            async with asyncio.timeout(self._seconds), self._pool.connection() as conn:
                await conn.execute("SELECT 1")
        except Exception as err:  # noqa: BLE001 - whatever failed, the database gave no answer
            log.warning("the database does not answer error_type=%s", type(err).__name__)
            return False
        return True


def create_app(
    settings: Settings | None,
    tenants: TenantsConfig | TenantSource | None,
    temporal_client: Any,
    links: TaskLinkStore | None,
    verifier: Any,
    lifespan: Any = None,
    slack_for: Callable[[str], Awaitable[Any]] | None = None,
    agents: AgentStore | None = None,
    switches: SwitchStore | None = None,
    content: ContentStore | None = None,
    webhook_tokens: WebhookTokens | None = None,
    app_name: str = "This app",
    feedback: FeedbackStore | None = None,
    audit: AuditStore | None = None,
    uow: UnitOfWork | None = None,
    clock: Callable[[], datetime] = _utcnow,
    tenant_store: TenantStore | None = None,
    credentials: TenantCredentials | None = None,
    drive: DriveConnectionStore | None = None,
    google: GoogleAccounts | None = None,
    calendar: DriveConnectionStore | None = None,
    google_addresses: GoogleAddressStore | None = None,
    rollouts: RolloutStore | None = None,
    slack_directory: SlackDirectoryStore | None = None,
    setup: SetupStore | None = None,
    assistants: AssistantStore | None = None,
    systems: CustomSystems | None = None,
    database_answers: Callable[[], Awaitable[bool]] | None = None,
    watches: WatchStore | None = None,
) -> FastAPI:
    """Build the gateway. Tests pass fakes; production fills deps on startup."""
    hide_query_strings()
    app = FastAPI(lifespan=lifespan)
    if settings is not None:
        # A vote and its audit event commit together; the in-memory stores roll back as one
        # unit. Stores in Postgres need a PostgresUnitOfWork, passed by the real lifespan.
        if uow is None and feedback is not None:
            uow = InMemoryUnitOfWork(*[s for s in (feedback, audit) if s is not None])
        app.state.deps = GatewayDeps(
            settings,
            as_source(tenants),
            temporal_client,
            links,
            verifier,
            slack_for,
            agents,
            switches,
            content or InMemoryContentStore(),
            webhook_tokens=webhook_tokens,
            app_name=app_name,
            feedback=feedback,
            audit=audit,
            uow=uow,
            clock=clock,
            tenant_store=tenant_store,
            credentials=credentials,
            drive=drive,
            google=google,
            calendar=calendar,
            google_addresses=google_addresses,
            rollouts=rollouts,
            slack_directory=slack_directory,
            setup=setup,
            assistants=assistants,
            systems=systems,
            database_answers=database_answers,
            watches=watches,
        )

    def deps(request: Request) -> GatewayDeps:
        return request.app.state.deps

    async def verified_body(request: Request) -> bytes | Response:
        """The body of a correctly signed request, else the refusing response."""
        body = await _read_limited_body(request)
        if body is None:
            return Response(status_code=413)
        ok = deps(request).verifier.is_valid(
            body=body,
            timestamp=request.headers.get("X-Slack-Request-Timestamp"),
            signature=request.headers.get("X-Slack-Signature"),
        )
        return body if ok else Response(status_code=401)

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True}

    @app.get("/readyz")
    async def readyz(request: Request) -> Response:
        ask = deps(request).database_answers
        ready = ask is not None and await ask()
        return Response(status_code=200 if ready else 503)

    @app.post("/slack/events")
    async def slack_events(request: Request) -> Response:
        body = await verified_body(request)
        if isinstance(body, Response):
            return body
        payload = json.loads(body or b"{}")
        if payload.get("type") == "url_verification":
            return Response(
                content=json.dumps({"challenge": payload.get("challenge")}),
                media_type="application/json",
            )
        d = deps(request)
        if payload.get("type") != "event_callback":
            return Response(status_code=200)
        team_id = payload.get("team_id")
        event = payload.get("event") or {}
        if event.get("type") in UNINSTALL_EVENTS:
            # Resolved through the store, not the directory: a repeat or out-of-order
            # event arrives after the tenant is disabled, and must change nothing more.
            await _uninstall(d, team_id, payload, event)
            return Response(status_code=200)
        tenant = await d.tenants.for_slack_team(team_id)
        if tenant is None:
            log.warning("ignored event from an unknown Slack workspace team_id=%s", team_id)
            return Response(status_code=200)

        watched = _audience_event(tenant, payload, event)
        if watched is not None:
            await _start_audience_watch(d, watched)
            return Response(status_code=200)
        if event.get("bot_id") or event.get("subtype"):
            return Response(status_code=200)
        if event.get("type") == "app_mention":
            channel_kind = "channel"
        elif event.get("type") == "message" and event.get("channel_type") == "im":
            channel_kind = "im"
        else:
            return Response(status_code=200)

        channel = event["channel"]
        thread_ts = event.get("thread_ts") or event["ts"]
        event_id = payload.get("event_id") or f"{channel}:{event['ts']}"
        config = await d.tenants.get(tenant)
        if config is None:
            return Response(status_code=200)
        # A running thread keeps its own agent: the agent named here is the start argument,
        # which is ignored when the workflow exists.
        agent_id = config.default_agent
        if channel_kind == "channel":
            agent_id = config.channels.get(channel, agent_id)
        if d.content is None:
            raise RuntimeError("the gateway has no content store to keep inbound events in")
        if agent_id is None:
            if d.agents is None:
                raise RuntimeError("the gateway has no agent store to see the published agents")
            # No default agent means the built-in assistant, once there is an agent to offer.
            if await d.agents.published_all(tenant):
                agent_id = ASSISTANT_ID
        inbound = {
            "kind": "message",
            "agent_id": agent_id,
            "user_id": event["user"],
            "text": from_slack_text(LEADING_MENTION.sub("", event.get("text") or "", count=1)),
            "channel": channel,
            "thread_ts": thread_ts,
            "ts": event["ts"],  # the message's own, which stays when the text is taken
            "channel_kind": channel_kind,
        }
        if agent_id is None:
            # A tenant installed but not set up yet: one fixed reply, no model call and
            # no Notion call. The event is stored already delivered, so a Slack retry
            # posts nothing and the relay never hands it to a workflow.
            stored = await d.content.put_inbound(tenant, event_id, inbound, delivered=True)
            if stored:
                await _tell_not_set_up(d, tenant, channel, thread_ts)
            log.info(
                "tenant_id=%s event_id=%s stored=%s not-set-up reply", tenant, event_id, stored
            )
            return Response(status_code=200)
        stored = await d.content.put_inbound(tenant, event_id, inbound)
        if d.on_inbound is not None:
            d.on_inbound()
        log.info(
            "tenant_id=%s agent_id=%s event_id=%s stored=%s inbound event",
            tenant,
            agent_id,
            event_id,
            stored,
        )
        return Response(status_code=200)

    @app.post("/slack/interactivity")
    async def slack_interactivity(request: Request) -> Response:
        body = await verified_body(request)
        if isinstance(body, Response):
            return body
        d = deps(request)
        form = parse_qs(body.decode("utf-8"))
        payload = json.loads((form.get("payload") or ["{}"])[0])
        team_id = (payload.get("team") or {}).get("id")
        tenant = await d.tenants.for_slack_team(team_id)
        if tenant is None:
            log.warning("ignored interaction from an unknown Slack workspace team_id=%s", team_id)
            return Response(status_code=200)
        if payload.get("type") == "view_submission":
            try:
                async with asyncio.timeout(CLICK_TIMEOUT_SECONDS):
                    if (payload.get("view") or {}).get("callback_id") == FEEDBACK_CALLBACK:
                        return await _feedback_reason_submitted(d, tenant, payload)
                    if (payload.get("view") or {}).get("callback_id") == DECLINE_CALLBACK:
                        return await _decline_submitted(d, tenant, payload)
                    if (payload.get("view") or {}).get("callback_id") == ANSWER_CALLBACK:
                        return await _decision_submitted(d, tenant, payload)
                    return await _edit_submitted(d, tenant, payload)
            except Exception as err:  # noqa: BLE001 - the form stays open with a message
                log.warning(
                    "tenant_id=%s edit form not saved error_type=%s", tenant, type(err).__name__
                )
                return _form_errors({_first_block(payload): TRY_AGAIN})
        if payload.get("type") != "block_actions":
            return Response(status_code=200)
        clicker = (payload.get("user") or {}).get("id", "")
        try:
            async with asyncio.timeout(CLICK_TIMEOUT_SECONDS):
                await _handle_actions(d, tenant, payload, clicker)
        except Exception as err:  # noqa: BLE001 - tell the person, the click is not repeated
            log.warning("tenant_id=%s click not handled error_type=%s", tenant, type(err).__name__)
            await _tell_try_again(d, tenant, payload, clicker)
        return Response(status_code=200)

    @app.post("/notion/webhook/{tenant_id}")
    async def notion_webhook(tenant_id: str, request: Request) -> Response:
        return await _notion_webhook(deps(request), tenant_id, request)

    @app.post("/notion/webhook")
    async def notion_webhook_single_tenant(request: Request) -> Response:
        # Kept so a subscription made before there were several tenants keeps
        # working: it is the only tenant's, while exactly one is configured.
        d = deps(request)
        tenant_id = await d.tenants.only_tenant()
        if tenant_id is None:
            return Response(status_code=404)
        return await _notion_webhook(d, tenant_id, request)

    return app


async def _handle_actions(d: GatewayDeps, tenant: str, payload: dict, clicker: str) -> None:
    """Act on the buttons of one click. A failure propagates: the click is told to try again."""
    for action in payload.get("actions") or []:
        if action.get("action_id") == EDIT_ACTION:
            await _open_edit_form(d, tenant, payload, action, clicker)
            continue
        if action.get("action_id") == NUDGE_ACTION:
            await _nudge_clicked(d, tenant, action, clicker)
            continue
        if action.get("action_id") in (APPROVER_APPROVE, APPROVER_DECLINE):
            await _approver_clicked(d, tenant, payload, action, clicker)
            continue
        if action.get("action_id") == ANSWER_ACTION:
            await _decision_clicked(d, tenant, payload, action, clicker)
            continue
        if action.get("action_id") == START_ACTION:
            await _start_clicked(d, tenant, payload, action, clicker)
            continue
        vote = FEEDBACK_ACTIONS.get(action.get("action_id"))
        if vote is not None:
            await _feedback_clicked(d, tenant, payload, action, clicker, vote)
            continue
        approved = APPROVAL_ACTIONS.get(action.get("action_id"))
        if approved is None:
            continue
        try:
            value = json.loads(action.get("value") or "{}")
            task_id, nonce = value["task_id"], value["nonce"]
        except (ValueError, KeyError, TypeError):
            log.warning("tenant_id=%s ignored approval click with a bad value", tenant)
            continue
        if not task_id.startswith(f"{tenant}:"):
            log.warning("tenant_id=%s ignored approval click for another tenant", tenant)
            continue
        if approved and await _writes_off(d, tenant):
            # Refused before the workflow hears of the click: the card stays as it
            # is, so the requester can Submit again once writes are back on.
            await _tell_writes_off(d, tenant, payload)
            continue
        await _signal(d, tenant, task_id, "decision", ApprovalDecision(nonce, clicker, approved))


def _form_errors(errors: dict[str, str]) -> Response:
    return Response(
        content=json.dumps({"response_action": "errors", "errors": errors}),
        media_type="application/json",
    )


def _first_block(payload: dict) -> str:
    values = ((payload.get("view") or {}).get("state") or {}).get("values") or {}
    return next(iter(values), "")


async def _tell_try_again(d: GatewayDeps, tenant: str, payload: dict, clicker: str) -> None:
    """Show the clicker, and only them, that their click did not go through."""
    channel = (payload.get("channel") or {}).get("id") or (payload.get("container") or {}).get(
        "channel_id"
    )
    thread_ts = (payload.get("message") or {}).get("thread_ts")
    if d.slack_for is None or not channel or not clicker:
        return
    try:
        async with asyncio.timeout(NOTICE_TIMEOUT_SECONDS):
            slack = await d.slack_for(tenant)
            await slack.post_ephemeral(channel, clicker, TRY_AGAIN, thread_ts)
    except Exception as err:  # noqa: BLE001 - nothing more can be done for this click
        log.warning(
            "tenant_id=%s try-again notice not shown error_type=%s", tenant, type(err).__name__
        )


def _audience_event(tenant: str, payload: dict, event: dict) -> AudienceEvent | None:
    """The audience event a Slack event is, or None.

    Only a channel being shared with another organisation (``channel_shared``) is one.
    Who joins a channel is the admins' responsibility, so ``member_joined_channel`` falls
    through to the ordinary handling, which ignores it.
    """
    channel = event.get("channel")
    if event.get("type") != "channel_shared" or not isinstance(channel, str) or not channel:
        return None
    event_id = payload.get("event_id") or f"shared:{channel}:{event.get('event_ts')}"
    return AudienceEvent(tenant, event_id, channel)


async def _start_audience_watch(d: GatewayDeps, event: AudienceEvent) -> None:
    """Start the workflow for one audience event; a repeat of the event starts nothing."""
    workflow_id = ids.audience_event_workflow_id(event.tenant_id, event.event_id)
    try:
        await d.temporal_client.start_workflow(
            "AudienceWatchWorkflow",
            event,
            id=workflow_id,
            task_queue=TASK_QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        log.info(
            "tenant_id=%s workflow_id=%s audience event already handled",
            event.tenant_id,
            workflow_id,
        )
        return
    log.info(
        "tenant_id=%s workflow_id=%s started audience watch",
        event.tenant_id,
        workflow_id,
    )


async def _uninstall(d: GatewayDeps, team_id: str | None, payload: dict, event: dict) -> None:
    """Disable the workspace's tenant and delete its Slack credential, once per event.

    In one unit of work: the tenant row disabled, its ``slack_bot`` credential deleted,
    its Google connections (Drive, D-45, and Calendar) with their stored sign-ins and
    addresses deleted, the systems it connected itself with their sign-ins deleted (and ended at
    their servers after the commit), the workspace's names and its
    conversations about setting agents up deleted and one ``uninstall`` audit event (the event
    type in ``tool``, the team ID in ``target``, never a token). The Notion credential is
    kept: a reinstall resumes the tenant with its data. A Google sign-in is revoked after the
    commit, unless another tenant holds its address. The tenant's Google service
    account is deleted at Google under the same tenant lock, best effort: a refusal is
    logged with the tenant ID and never blocks the uninstall (a reconnect finds the same
    account by its deterministic ID). The delete is tried whenever Google is configured,
    row or no row, targeting the row's stored email else the derived account. The event's
    audit key is authoritative: a retry of an event already processed changes nothing even
    after a reinstall re-enabled the tenant and stored a fresh token, while a new uninstall
    event (a new ``event_id``) still acts.
    An out-of-order event with a different ID finds the tenant already disabled with no
    credential and changes nothing more. Both checks sit inside the unit's tenant lock,
    so two events arriving together still record one uninstall. ``tokens_revoked`` acts
    only when bot tokens were revoked; an unknown team is ignored with a log line.
    """
    kind = event.get("type")
    if kind == "tokens_revoked" and not (event.get("tokens") or {}).get("bot"):
        log.info("team_id=%s tokens_revoked names no bot token; ignored", team_id)
        return
    if d.tenant_store is None or d.credentials is None or d.audit is None or d.uow is None:
        log.warning("team_id=%s uninstall event ignored: the gateway has no tenant store", team_id)
        return
    ref = await d.tenant_store.ref_for_slack_team(team_id or "")
    if ref is None:
        log.warning("ignored uninstall event from an unknown Slack workspace team_id=%s", team_id)
        return
    tenant = ref.tenant_id
    event_key = ids.audit_control_key(
        tenant, "uninstall", payload.get("event_id") or uuid.uuid4().hex
    )
    async with d.uow.begin(tenant) as conn:
        if await d.audit.get(tenant, event_key, conn=conn) is not None:
            log.info(
                "tenant_id=%s team_id=%s uninstall event already processed; %s changes nothing",
                tenant,
                team_id,
                kind,
            )
            return
        row = await d.tenant_store.load(tenant)
        if row is None:
            return
        deleted = await d.credentials.delete(tenant, SLACK_BOT, conn=conn)
        if not row.enabled and not deleted:
            log.info(
                "tenant_id=%s team_id=%s already uninstalled; %s changes nothing",
                tenant,
                team_id,
                kind,
            )
            return
        await d.tenant_store.set_enabled(tenant, False, conn=conn)
        if d.slack_directory is not None:
            await d.slack_directory.delete_tenant(tenant, conn=conn)
        if d.setup is not None:
            await d.setup.delete_tenant(tenant, conn=conn)
        if d.assistants is not None:
            await d.assistants.delete_tenant(tenant, conn=conn)
        ended: list[Ended] = []
        if d.systems is not None:
            for system in await d.systems.store.all(tenant, conn=conn):
                if (one := await d.systems.remove(system, conn)) is not None:
                    ended.append(one)
        accounts: set[str] = set()
        sign_ins: list[tuple[str, str]] = []
        for service in google_services(d.drive, d.calendar).values():
            google_row = await service.connections.get(tenant, conn=conn)
            if google_row is None:
                continue
            if google_row.kind == USER:
                # The agent's own Google user (D-53): its stored sign-in goes with the row.
                token = await stored_sign_in(d.credentials, tenant, service)
                if token is not None:
                    sign_ins.append((google_row.service_account_email, token))
                await d.credentials.delete(tenant, service.credential, conn=conn)
            else:
                accounts.add(google_row.service_account_email)
            await service.connections.delete(tenant, conn=conn)
        if d.google_addresses is not None:
            await d.google_addresses.keep(tenant, (), conn=conn)
        await d.audit.record(
            AuditEvent(
                tenant_id=tenant,
                event_key=event_key,
                kind="uninstall",
                agent_id=None,
                agent_version=None,
                requester_user_id=UNINSTALL_IDENTITY,
                identity=UNINSTALL_IDENTITY,
                tool=kind,
                target=team_id,
            ),
            conn=conn,
        )
        if d.google is not None:
            # A user connection's row names the user, never an account to delete: the
            # service account kept from before is the derived one.
            for email in accounts or {d.google.account_email(ids.drive_account_id(tenant))}:
                try:
                    await d.google.delete_account(email)
                except Exception as err:  # noqa: BLE001 - the uninstall stands without Google
                    log.warning(
                        "tenant_id=%s google account not deleted at Google error_type=%s",
                        tenant,
                        type(err).__name__,
                    )
                else:
                    log.info("tenant_id=%s google account deleted at Google", tenant)
    if d.google is not None and d.google_addresses is not None:
        # After the commit, so that the look sees that this tenant let go of the address.
        for address, token in sign_ins:
            await revoke_unless_held(d.google_addresses, d.google, address, token)
    if d.systems is not None:
        await d.systems.end_all(tenant, ended)
    log.info("tenant_id=%s team_id=%s uninstalled event=%s", tenant, team_id, kind)


# Slack events are a few KB and an interactivity payload (a form submission) well
# under 100 KB; Notion events are smaller still. 1 MiB leaves ample room and keeps
# an unauthenticated caller from making the gateway hold a large body.
MAX_WEBHOOK_BODY = 1024 * 1024

# A Notion verification token is a short opaque string.
MAX_VERIFICATION_TOKEN = 1024


async def _read_limited_body(request: Request) -> bytes | None:
    """The request body, or None when it is over ``MAX_WEBHOOK_BODY``.

    Read in chunks and abandoned at the limit, so an oversized body is never
    held whole; this runs before a signature check or any parsing.
    """
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > MAX_WEBHOOK_BODY:
        return None
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_WEBHOOK_BODY:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


async def _notion_webhook(d: GatewayDeps, tenant: str, request: Request) -> Response:
    """Handle one Notion webhook request for the tenant its URL names.

    The tenant comes from the path, never from the body. The signature is
    checked with that tenant's own verification token: the variable its config
    names when set, else the token confirmed in the database, so another
    tenant's token cannot pass.
    """
    if not TENANT_ID_PATTERN.fullmatch(tenant):
        # Never look up, or build a file name from, a path that is not a tenant ID.
        return Response(status_code=404)
    config = await d.tenants.get(tenant)
    if config is None:
        log.warning("Notion webhook for an unknown tenant tenant_id=%s", tenant)
        return Response(status_code=404)
    token_env = config.secrets.notion_webhook_token_env
    body = await _read_limited_body(request)
    if body is None:
        return Response(status_code=413)
    signature = request.headers.get("X-Notion-Signature")
    try:
        payload = json.loads(body)
    except ValueError:
        return Response(status_code=400)
    if not isinstance(payload, dict):
        return Response(status_code=400)
    token = read_secret(token_env)
    if isinstance(payload.get("verification_token"), str) and "type" not in payload:
        # One-time subscription handshake, recognised by its body (a token
        # and no event type), whatever its headers. Notion's handshake can
        # carry a signature header, but it cannot be verified: its key is
        # the very token being delivered. With a token store the token is
        # encrypted under the tenant's payload key and stored pending; the
        # operator prints it once with agentos.notion_webhook show, pastes it
        # into Notion and confirms it. Without one (a gateway built without a
        # database) it goes to an owner-only file as before. Either way it
        # never reaches a log. The handshake is closed once a token is
        # configured, and while a token is pending or active: the insert
        # cannot replace one, and the file is created exclusively and never
        # followed through a symlink. The operator clears the token to start
        # over.
        if set(payload) != {"verification_token"} or not (
            0 < len(payload["verification_token"]) <= MAX_VERIFICATION_TOKEN
        ):
            log.warning("tenant_id=%s Notion webhook handshake refused: malformed body", tenant)
            return Response(status_code=400)
        if token:
            log.warning(
                "tenant_id=%s Notion webhook handshake refused: a verification token is "
                "already configured; unset %s and restart the gateway to accept a new "
                "subscription",
                tenant,
                token_env,
            )
            return Response(status_code=409)
        if d.webhook_tokens is not None:
            try:
                stored = await d.webhook_tokens.accept_handshake(
                    tenant, payload["verification_token"]
                )
            except TenantKeyError:
                log.warning(
                    "tenant_id=%s Notion webhook handshake refused: the tenant has no usable "
                    "encryption key",
                    tenant,
                )
                return Response(status_code=503)
            if not stored:
                log.warning(
                    "tenant_id=%s Notion webhook handshake refused: a verification token is "
                    "already pending or active; clear it with: "
                    "uv run python -m agentos.notion_webhook clear --tenant %s",
                    tenant,
                    tenant,
                )
                return Response(status_code=409)
            log.warning(
                "tenant_id=%s Notion webhook verification token pending; print it once with: "
                "uv run python -m agentos.notion_webhook show --tenant %s",
                tenant,
                tenant,
            )
            return Response(status_code=200)
        try:
            path = _write_token_file(
                _token_file(d.settings.notion_token_dir, tenant), payload["verification_token"]
            )
        except FileExistsError:
            log.warning(
                "tenant_id=%s Notion webhook handshake refused: the token file already "
                "exists; delete it to accept a new subscription",
                tenant,
            )
            return Response(status_code=409)
        except OSError:
            # A symlink at the path (O_NOFOLLOW) or a path we cannot write.
            log.warning(
                "tenant_id=%s Notion webhook handshake refused: the token file cannot be "
                "created safely",
                tenant,
            )
            return Response(status_code=409)
        log.warning(
            "tenant_id=%s Notion webhook verification token written to %s; "
            "paste it into the Notion integration and export it as %s",
            tenant,
            path,
            token_env,
        )
        return Response(status_code=200)
    if not token and d.webhook_tokens is not None:
        token = await d.webhook_tokens.active(tenant)
    if not token:
        log.warning(
            "tenant_id=%s Notion webhook event refused: no active verification token "
            "(%s is not set)",
            tenant,
            token_env,
        )
        return Response(status_code=503)
    if not verify_notion_signature(body, signature, token):
        reason = "missing" if signature is None else "invalid"
        log.warning("tenant_id=%s Notion webhook event refused: %s signature", tenant, reason)
        return Response(status_code=401)
    if config.notion_workspace_id and payload.get("workspace_id") != config.notion_workspace_id:
        # A genuine event, but from a Notion workspace that is not this
        # tenant's (or that does not say which it is): never act on it.
        log.warning("tenant_id=%s Notion webhook event ignored: another workspace", tenant)
        return Response(status_code=200)
    if payload.get("type") in NOTION_PAGE_EVENTS:
        entity = payload.get("entity") or {}
        page_id = entity.get("id")
        if entity.get("type") == "page" and page_id:
            task_id = await d.links.task_for_page(tenant, normalize_id(page_id))
            if task_id:
                await _signal(
                    d,
                    tenant,
                    task_id,
                    "external_update",
                    ExternalUpdate(page_id=page_id, source="notion_webhook"),
                )
            if d.agents is None:
                raise RuntimeError("the gateway has no agent store to read page grants from")
            published = await d.agents.published_all(tenant)
            if any(a.grants.notion_pages for a in published.values()):
                # Signal-with-start: a burst of events for one page lands in
                # the one running refresh workflow.
                refresh_id = ids.page_refresh_id(tenant, page_id)
                await d.temporal_client.start_workflow(
                    "PageRefreshWorkflow",
                    args=[tenant, normalize_id(page_id)],
                    id=refresh_id,
                    task_queue=TASK_QUEUE,
                    start_signal="changed",
                )
                log.info(
                    "tenant_id=%s workflow_id=%s signalled changed event_type=%s",
                    tenant,
                    refresh_id,
                    payload.get("type"),
                )
    return Response(status_code=200, background=_look_sooner(d, tenant, payload))


def _look_sooner(d: GatewayDeps, tenant: str, payload: dict) -> BackgroundTask | None:
    """For an event about an item of a list: look at what watches that list sooner, after the
    answer to Notion is sent. The event is only a hint, so nothing of it is kept, and one that
    names no list does nothing: the next look comes anyway."""
    kind = payload.get("type")
    if d.watches is None or kind not in NOTION_PAGE_EVENTS or kind == "page.deleted":
        return None
    entity, data = payload.get("entity"), payload.get("data")
    parent = data.get("parent") if isinstance(data, dict) else None
    list_id = parent.get("id") if isinstance(parent, dict) else None
    if not isinstance(entity, dict) or entity.get("type") != "page":
        return None
    if not isinstance(list_id, str) or not list_id:
        return None
    return BackgroundTask(_ask_sooner, d, d.watches, tenant, list_id)


async def _ask_sooner(d: GatewayDeps, watches: WatchStore, tenant: str, list_id: str) -> None:
    key = (tenant, list_id)
    # A burst for one list asks once: the one under way asks for the same.
    if key in d.asking:
        return
    d.asking.add(key)
    try:
        if event_triggers_on(d.settings):
            async with asyncio.timeout(ASK_TIMEOUT_SECONDS):
                await watches.ask_sooner(tenant, looks_wanted(list_id, d.clock()))
    except Exception as err:  # noqa: BLE001 - the look comes anyway
        log.warning(
            "tenant_id=%s early look not asked for error_type=%s", tenant, type(err).__name__
        )
    finally:
        d.asking.discard(key)


def _token_file(directory: str, tenant: str) -> str:
    """The file that holds one tenant's Notion verification token."""
    return os.path.join(directory, f"notion-webhook-verification-token-{tenant}")


def _write_token_file(configured: str, token: str) -> str:
    """Create the owner-only token file and write the token; return its path.

    Raises ``FileExistsError`` when the path exists (a symlink counts, and is
    never followed) so an existing token is never replaced.
    """
    path = os.path.expanduser(configured)
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(token)
    return path


async def _nudge_clicked(d: GatewayDeps, tenant: str, action: dict, clicker: str) -> None:
    """Signal the task whose stale notice offered a nudge.

    Like an approval click, the gateway passes on who clicked and the button's nonce;
    the workflow accepts it only from the requester on the live offer. Nothing is
    written by the click itself: the nudge drafts an approval card first.
    """
    try:
        value = json.loads(action.get("value") or "{}")
        task_id, nonce = value["task_id"], value["nonce"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored nudge click with a bad value", tenant)
        return
    if not task_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored nudge click for another tenant", tenant)
        return
    await _signal(d, tenant, task_id, "nudge", NudgeRequest(nonce, clicker))


async def _approver_clicked(
    d: GatewayDeps, tenant: str, payload: dict, action: dict, clicker: str
) -> None:
    """Pass on an approver's Approve, or open the form that asks why for a Decline.

    Neither asks who clicked: the task asks Slack whether this person may decide."""
    try:
        value = json.loads(action.get("value") or "{}")
        task_id, nonce = value["task_id"], value["nonce"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored approver click with a bad value", tenant)
        return
    if not task_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored approver click for another tenant", tenant)
        return
    if action.get("action_id") == APPROVER_DECLINE:
        if d.slack_for is None:
            raise RuntimeError("the gateway has no Slack client to open the form with")
        slack = await d.slack_for(tenant)
        await slack.open_view(payload.get("trigger_id", ""), _decline_view(task_id, nonce))
        return
    if await _writes_off(d, tenant):
        await _tell_writes_off(d, tenant, payload)
        return
    await _signal(
        d, tenant, task_id, "approver_decision", ApproverDecision(nonce, clicker, approved=True)
    )


def _decline_view(task_id: str, nonce: str) -> dict:
    """The form that asks an approver why. Its row's ID is fixed as it opens, so a form sent
    twice is one reason. The submitter is the signed one, not metadata."""
    return {
        "type": "modal",
        "callback_id": DECLINE_CALLBACK,
        "private_metadata": json.dumps(
            {
                "task_id": task_id,
                "nonce": nonce,
                "reason_id": ids.decline_event_id(uuid.uuid4().hex),
            }
        ),
        "title": {"type": "plain_text", "text": "Decline"},
        "submit": {"type": "plain_text", "text": "Decline"},
        "close": {"type": "plain_text", "text": "Cancel"},
        "blocks": [
            {
                "type": "input",
                "block_id": "reason",
                "label": {"type": "plain_text", "text": "Why?"},
                "hint": {
                    "type": "plain_text",
                    "text": "Shown in the conversation where this was asked.",
                },
                "element": {
                    "type": "plain_text_input",
                    "action_id": "value",
                    "multiline": True,
                    "max_length": DECLINE_REASON_MAX,
                },
            }
        ],
    }


async def _decline_submitted(d: GatewayDeps, tenant: str, payload: dict) -> Response:
    """Keep the reason in Postgres and tell the task which row holds it, never the words.

    A signal that fails leaves the form open, and sending it again uses the same row."""
    view = payload.get("view") or {}
    try:
        meta = json.loads(view.get("private_metadata") or "{}")
        task_id, nonce, reason_id = meta["task_id"], meta["nonce"], meta["reason_id"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored decline form with bad metadata", tenant)
        return Response(status_code=200)
    if not task_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored decline form for another tenant", tenant)
        return Response(status_code=200)
    values = (view.get("state") or {}).get("values") or {}
    raw = ((values.get("reason") or {}).get("value") or {}).get("value")
    reason = raw.strip() if isinstance(raw, str) else ""
    if not reason:
        return _form_errors({"reason": "This can't be empty."})
    if len(reason) > DECLINE_REASON_MAX:
        return _form_errors({"reason": f"Keep it to {DECLINE_REASON_MAX} characters or fewer."})
    draft = await _query_draft(d, tenant, task_id)
    if draft is None or draft.approver_nonce != nonce:
        # Closing the form would read as declined, while the change may still be made.
        return _form_errors({"reason": NOT_WAITING_FOR_APPROVER})
    if d.content is None:
        raise RuntimeError("the gateway has no content store to keep a reason in")
    clicker = (payload.get("user") or {}).get("id", "")
    # Stored as delivered: the relay delivers messages only.
    await d.content.put_inbound(
        tenant,
        reason_id,
        {"kind": "decline", "task_id": task_id, "user_id": clicker, "text": reason},
        delivered=True,
    )
    await _signal(
        d, tenant, task_id, "approver_decision", ApproverDecision(nonce, clicker, False, reason_id)
    )
    return Response(status_code=200)


async def _open_question(d: GatewayDeps, tenant: str, rollout_id: object) -> Rollout | None:
    """The run whose question this is, while it waits for its answer."""
    if not isinstance(rollout_id, str) or not rollout_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored a decision form with a bad run", tenant)
        return None
    if d.rollouts is None:
        raise RuntimeError("the gateway has no store to read a run from")
    run = await d.rollouts.get(tenant, rollout_id)
    return run if run is not None and run.state == WAITING else None


async def _decision_clicked(
    d: GatewayDeps, tenant: str, payload: dict, action: dict, clicker: str
) -> None:
    """Open the form that asks what a decision changes, for the person who asked only."""
    try:
        rollout_id = json.loads(action.get("value") or "{}")["rollout_id"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored decision click with a bad value", tenant)
        return
    run = await _open_question(d, tenant, rollout_id)
    if d.slack_for is None:
        raise RuntimeError("the gateway has no Slack client to open the form with")
    slack = await d.slack_for(tenant)
    if run is None or run.requester_user_id != clicker:
        channel = (payload.get("channel") or {}).get("id")
        if channel and clicker:
            told = QUESTION_CLOSED if run is None else NOT_YOUR_QUESTION
            thread_ts = (payload.get("message") or {}).get("thread_ts")
            await slack.post_ephemeral(channel, clicker, told, thread_ts)
        return
    draft = None if run.thread is None else run.thread.draft
    view = decision_form(run.rollout_id, uuid.uuid4().hex, draft)
    await slack.open_view(payload.get("trigger_id", ""), view)


async def _start_clicked(
    d: GatewayDeps, tenant: str, payload: dict, action: dict, clicker: str
) -> None:
    """Start the list of what a decision affects for the message the agent answered, as if the
    agent had started it then. It acts for the person who wrote that message, so nobody else may
    click. The run itself checks the agent, its action and the person."""
    try:
        value = json.loads(action.get("value") or "{}")
        event_id, agent_id = str(value["event_id"]), str(value["agent_id"])
        version = int(value["agent_version"])
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored start click with a bad value", tenant)
        return
    channel = (payload.get("channel") or {}).get("id")
    message = payload.get("message") or {}
    if d.slack_for is None or d.content is None:
        raise RuntimeError("the gateway has no Slack client or content store to start a list with")
    if not channel or not clicker:
        return
    row = await d.content.get_inbound(tenant, event_id) or {}
    slack = await d.slack_for(tenant)
    if row.get("channel") != channel or row.get("user_id") != clicker:
        told = NOT_YOUR_TAG if row else TAG_AGAIN
        await slack.post_ephemeral(channel, clicker, told, message.get("thread_ts"))
        return
    ctx = TurnContext(
        tenant, agent_id, version, clicker, channel, row["thread_ts"], row["channel_kind"]
    )
    start = RolloutStart(ctx, ids.conversation_id(tenant, channel, row["thread_ts"]), event_id)
    workflow_id = ids.started_rollout_id(tenant, event_id)
    try:
        await d.temporal_client.start_workflow(
            "RolloutWorkflow",
            start,
            id=workflow_id,
            task_queue=TASK_QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        log.info("tenant_id=%s workflow_id=%s list already started", tenant, workflow_id)
    blocks = started_blocks(message.get("blocks"))
    try:
        async with asyncio.timeout(NOTICE_TIMEOUT_SECONDS):
            if blocks is not None and message.get("ts") and isinstance(message.get("text"), str):
                await slack.update_message(channel, message["ts"], message["text"], blocks=blocks)
            else:
                await slack.post_ephemeral(channel, clicker, LOOKING, message.get("thread_ts"))
    except Exception as err:  # noqa: BLE001 - the run has started, and says itself how it ends
        log.warning("tenant_id=%s start not shown error_type=%s", tenant, type(err).__name__)


async def _decision_submitted(d: GatewayDeps, tenant: str, payload: dict) -> Response:
    """Keep the values in Postgres and tell the run which row holds them, never the words.

    The form stays open with what is wrong. A signal that fails leaves it open too, and sending
    the same values again uses the same row."""
    view = payload.get("view") or {}
    try:
        meta = json.loads(view.get("private_metadata") or "{}")
        rollout_id, form_id = meta["rollout_id"], str(meta["form_id"])
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored decision form with bad metadata", tenant)
        return _form_errors({_first_block(payload): QUESTION_CLOSED})
    values = (view.get("state") or {}).get("values") or {}
    fields = {}
    for name in ("what", "old", "new"):
        raw = ((values.get(name) or {}).get("value") or {}).get("value")
        fields[name] = " ".join(storable(raw).split()) if isinstance(raw, str) else ""
    if problems := form_problems(**fields):
        return _form_errors(problems)
    run = await _open_question(d, tenant, rollout_id)
    if run is None:
        # Closing the form would read as if the list were coming.
        return _form_errors({"new": QUESTION_CLOSED})
    clicker = (payload.get("user") or {}).get("id", "")
    if clicker != run.requester_user_id:
        return _form_errors({"new": NOT_YOUR_QUESTION})
    if d.content is None:
        raise RuntimeError("the gateway has no content store to keep an answer in")
    # Stored as delivered: the relay delivers messages only.
    answer_id = ids.decision_event_id(form_id, canonical_sha256(fields))
    row = {"kind": "decision", "rollout_id": rollout_id, "user_id": clicker, "fields": fields}
    await d.content.put_inbound(tenant, answer_id, row, delivered=True)
    if not await _signal(d, tenant, rollout_id, "decision_given", answer_id):
        return _form_errors({"new": QUESTION_CLOSED})
    return Response(status_code=200)


async def _open_edit_form(
    d: GatewayDeps, tenant: str, payload: dict, action: dict, clicker: str
) -> None:
    """Open the Edit form for a click by the requester on the current card.

    Nothing opens when the clicker is not the requester, the nonce is not the
    draft's current one, or the draft can no longer be edited.
    """
    try:
        value = json.loads(action.get("value") or "{}")
        task_id, nonce = value["task_id"], value["nonce"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored edit click with a bad value", tenant)
        return
    if not task_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored edit click for another tenant", tenant)
        return
    draft = await _query_draft(d, tenant, task_id)
    if draft is None or clicker != draft.requester_user_id or nonce != draft.nonce:
        log.info("tenant_id=%s workflow_id=%s edit click ignored", tenant, task_id)
        return
    if not draft.editable:
        log.info("tenant_id=%s workflow_id=%s draft not editable", tenant, task_id)
        return
    if d.slack_for is None:
        log.warning("tenant_id=%s edit form not opened: no Slack client", tenant)
        return
    fields = draft.fields or await _stored_fields(d, tenant, task_id, draft)
    if not fields:
        log.warning("tenant_id=%s workflow_id=%s edit form not opened: no draft", tenant, task_id)
        return
    slack = await d.slack_for(tenant)
    await slack.open_view(payload.get("trigger_id", ""), _edit_view(task_id, draft, fields))


async def _stored_fields(d: GatewayDeps, tenant: str, task_id: str, draft: DraftView) -> dict:
    """The editable values of the draft revision a task with a stored payload names."""
    if not draft.revision or d.content is None:
        return {}
    stored = await d.content.get_draft(tenant, task_id, draft.revision) or {}
    if draft.tool_name == "append_row":
        # An append's editable fields are its draft's columns — one input each, empty for a
        # cell the row left out — the same set apply_edit checks against.
        row = stored.get("row", {})
        return {column: str(row.get(column, "")) for column in stored.get("columns", [])}
    if draft.tool_name == "suggest_doc_edit":
        return doc_edit_fields(stored.get("edits", []))
    if draft.tool_name in EVENT_KINDS and stored:
        return event_fields(draft.tool_name, stored)
    if draft.tool_name == "create_doc":
        # A create-from-template's editable fields are the title and its draft's blanks —
        # one input each, empty for a blank the values left out — the same set apply_edit
        # checks against. A blank named title shares the title's input (the Doc's name).
        values = stored.get("values", {})
        fields = {"title": str(stored.get("title", ""))}
        fields.update(
            {
                blank: str(values.get(blank, ""))
                for blank in stored.get("blanks", [])
                if blank != "title"
            }
        )
        return fields
    return {k: stored[k] for k in EDITABLE_FIELDS.get(draft.tool_name, {}) if k in stored}


async def _query_draft(d: GatewayDeps, tenant: str, task_id: str) -> DraftView | None:
    handle = d.temporal_client.get_workflow_handle(task_id)
    try:
        return await handle.query("draft", result_type=DraftView)
    except RPCError as err:
        if err.status == RPCStatusCode.NOT_FOUND:
            log.info("tenant_id=%s workflow_id=%s not running; edit dropped", tenant, task_id)
            return None
        raise


def _edit_view(task_id: str, draft: DraftView, fields: dict) -> dict:
    """The Edit form: one input per editable field, prefilled from the draft."""
    if draft.tool_name == "append_row":
        limits = row_limits(list(fields))
    elif draft.tool_name == "create_doc":
        limits = blank_limits(list(fields))
    elif draft.tool_name == "suggest_doc_edit":
        limits = dict.fromkeys(fields, DOC_EDIT_TEXT_MAX)
    else:
        limits = EDITABLE_FIELDS[draft.tool_name]
    blocks = []
    dynamic = draft.tool_name in ("append_row", "create_doc", "suggest_doc_edit")
    for name, current in fields.items():
        # A dynamic form's fields are the sheet's columns / the template's blanks: they keep
        # their own names (a blank named "text" is not the section replace's new text). Only
        # the create's title is a fixed field; the fixed tools use their field labels.
        if dynamic:
            label = "Title" if draft.tool_name == "create_doc" and name == "title" else name
        else:
            label = FIELD_LABELS.get(name, name)
        blocks.append(
            {
                "type": "input",
                "block_id": name,
                "label": {"type": "plain_text", "text": label},
                "element": {
                    "type": "plain_text_input",
                    "action_id": "value",
                    "initial_value": current,
                    "max_length": limits[name],
                    "multiline": name in MULTILINE_FIELDS
                    or draft.tool_name in ("append_row", "suggest_doc_edit")
                    or (draft.tool_name == "create_doc" and name != "title"),
                },
            }
        )
        if draft.tool_name in EVENT_KINDS:
            blocks[-1]["optional"] = name in OPTIONAL_FIELDS
        if draft.tool_name == "suggest_doc_edit":
            # An empty new text deletes the old one; Slack refuses an empty required input.
            blocks[-1]["optional"] = True
    return {
        "type": "modal",
        "callback_id": EDIT_CALLBACK,
        "private_metadata": json.dumps({"task_id": task_id, "nonce": draft.nonce}),
        "title": {"type": "plain_text", "text": "Edit request"},
        "submit": {"type": "plain_text", "text": "Save"},
        "close": {"type": "plain_text", "text": "Cancel"},
        "blocks": blocks,
    }


async def _edit_submitted(d: GatewayDeps, tenant: str, payload: dict) -> Response:
    """Handle the saved Edit form: keep the form open on a bad value, else signal ``edit``.

    A value is bad when it is empty (an append's cell excepted: empty clears it) or does
    not fit once escaped, and the whole form is stale when the draft has moved on. Only a
    valid edit reaches the workflow.
    """
    view = payload.get("view") or {}
    if view.get("callback_id") != EDIT_CALLBACK:
        return Response(status_code=200)
    try:
        meta = json.loads(view.get("private_metadata") or "{}")
        task_id, nonce = meta["task_id"], meta["nonce"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored edit form with bad metadata", tenant)
        return Response(status_code=200)
    if not task_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored edit form for another tenant", tenant)
        return Response(status_code=200)
    values = (view.get("state") or {}).get("values") or {}
    draft = await _query_draft(d, tenant, task_id)
    # Spaces and line breaks at the ends of a suggested change are part of it.
    exact = draft is not None and draft.tool_name in ("suggest_doc_edit", REPLACE_SLIDE_TEXT)
    fields: dict[str, str] = {}
    for block_id, actions in values.items():
        raw = (actions.get("value") or {}).get("value")
        fields[block_id] = (raw if exact else raw.strip()) if isinstance(raw, str) else ""
    errors: dict[str, str] = {}
    if draft is None:
        errors = {next(iter(fields), ""): "This request is no longer open."}
    elif nonce != draft.nonce:
        errors = {next(iter(fields), ""): STALE_EDIT}
    elif not draft.editable:
        errors = {next(iter(fields), ""): "This request can no longer be edited."}
    elif draft.tool_name in EVENT_KINDS:
        if d.content is None:
            raise RuntimeError("the gateway has no content store to read a draft from")
        stored = await d.content.get_draft(tenant, task_id, draft.revision)
        try:
            if stored is None:
                raise DraftProblem(next(iter(fields), ""), "This request is no longer open.")
            edited_event(draft.tool_name, stored, fields, d.clock())
        except DraftProblem as err:
            errors = {err.field: str(err)}
    else:
        # The workflow checks every field again; this is the same check, shown here.
        dynamic = draft.tool_name in ("append_row", "create_doc", "suggest_doc_edit")
        blanks: list[str] = []
        if draft.tool_name == "create_doc" and draft.revision and d.content is not None:
            stored = await d.content.get_draft(tenant, task_id, draft.revision) or {}
            blanks = list(stored.get("blanks", []))
        for name, value in fields.items():
            # An empty cell clears the column / blank; a create's title and every other
            # field needs a value.
            titled = draft.tool_name == "create_doc" and name == "title"
            if not value and (not dynamic or titled):
                errors[name] = "This can't be empty."
            known = dynamic or name in EDITABLE_FIELDS[draft.tool_name]
            if known and (message := field_error(draft.tool_name, name, value)):
                errors[name] = message
            if draft.tool_name == "create_doc" and (message := fill_markup_error(value, blanks)):
                errors[name] = message
        if exact and not errors and draft.revision and d.content is not None:
            stored = await d.content.get_draft(tenant, task_id, draft.revision) or {}
            if draft.tool_name == REPLACE_SLIDE_TEXT:
                if message := slide_text_error(stored.get("old_text"), fields.get("text")):
                    errors = {"text": message}
            elif problem := doc_edits_form_error(
                with_doc_edit_fields(stored.get("edits", []), fields)
            ):
                errors = {problem[0]: problem[1]}
    if errors:
        return _form_errors(errors)
    clicker = (payload.get("user") or {}).get("id", "")
    if draft is not None and draft.revision:
        # The values stay in Postgres; the workflow is told which row holds them.
        if d.content is None:
            raise RuntimeError("the gateway has no content store to keep an edit in")
        edit_id = ids.edit_event_id(uuid.uuid4().hex)
        await d.content.put_inbound(
            tenant, edit_id, {"kind": "edit", "task_id": task_id, "fields": fields}, delivered=True
        )
        await _signal(d, tenant, task_id, "edit", EditRequest(nonce, clicker, {}, edit_id))
    else:
        await _signal(d, tenant, task_id, "edit", EditRequest(nonce, clicker, fields))
    return Response(status_code=200)


def _feedback_ref(tenant: str, action: dict) -> tuple[str, str, str, int] | None:
    """The answer a feedback button names, or None when the value is bad or another tenant's.

    The value carries references only (the conversation ID, the answer's ts, the agent and
    version that answered). The voter is never read from it: that is the signed request's user.
    """
    try:
        value = json.loads(action.get("value") or "{}")
        conversation_id = value["conversation_id"]
        answer_ts = value["answer_ts"]
        agent_id = value["agent_id"]
        agent_version = value["agent_version"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored feedback click with a bad value", tenant)
        return None
    if not isinstance(conversation_id, str) or not conversation_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored feedback click for another tenant", tenant)
        return None
    if not (
        isinstance(answer_ts, str)
        and answer_ts
        and isinstance(agent_id, str)
        and agent_id
        and isinstance(agent_version, int)
        and not isinstance(agent_version, bool)
        and agent_version >= 1
    ):
        log.warning("tenant_id=%s ignored feedback click with a bad value", tenant)
        return None
    return conversation_id, answer_ts, agent_id, agent_version


async def _feedback_clicked(
    d: GatewayDeps, tenant: str, payload: dict, action: dict, clicker: str, vote: str
) -> None:
    """Record the signed clicker's vote on the answer the button names, and acknowledge it.

    A second click replaces the voter's earlier vote. Every click is audited as its own event
    (the key carries the vote's time), and the vote and its event commit in one transaction, so
    a failed audit insert leaves no vote behind. A 👎 also opens the reason form. The vote stands
    even when the form or the thanks cannot be shown; a failed store write propagates
    and the click is told to try again.
    """
    ref = _feedback_ref(tenant, action)
    if ref is None or not clicker:
        return
    conversation_id, answer_ts, agent_id, agent_version = ref
    if d.feedback is None:
        raise RuntimeError("the gateway has no feedback store to keep a vote in")
    if d.uow is None:
        raise RuntimeError("the gateway has no unit of work to commit a vote with its audit event")
    at = d.clock()
    async with d.uow.begin(tenant) as conn:
        await d.feedback.record_vote(
            AnswerFeedback(
                tenant,
                conversation_id,
                answer_ts,
                clicker,
                agent_id,
                agent_version,
                vote,
                None,
                at,
            ),
            conn=conn,
        )
        if d.audit is not None:
            await d.audit.record(
                AuditEvent(
                    tenant_id=tenant,
                    event_key=ids.audit_feedback_key(conversation_id, answer_ts, clicker, vote, at),
                    kind="feedback",
                    agent_id=agent_id,
                    agent_version=agent_version,
                    requester_user_id=clicker,
                    identity=f"user:{clicker}",
                    conversation_id=conversation_id,
                    tool="feedback",
                    target=vote,
                ),
                conn=conn,
            )
    if vote == "down":
        if d.slack_for is None:
            log.warning("tenant_id=%s feedback form not opened: no Slack client", tenant)
        else:
            try:
                slack = await d.slack_for(tenant)
                await slack.open_view(
                    payload.get("trigger_id", ""), _reason_view(conversation_id, answer_ts)
                )
            except Exception as err:  # noqa: BLE001 - the vote stands without the form
                log.warning(
                    "tenant_id=%s feedback form not opened error_type=%s",
                    tenant,
                    type(err).__name__,
                )
    await _thank_voter(d, tenant, payload, clicker, vote)


def _reason_view(conversation_id: str, answer_ts: str) -> dict:
    """The 👎 reason form: one optional line. The voter is the signed submitter, not metadata."""
    return {
        "type": "modal",
        "callback_id": FEEDBACK_CALLBACK,
        "private_metadata": json.dumps(
            {"conversation_id": conversation_id, "answer_ts": answer_ts}
        ),
        "title": {"type": "plain_text", "text": "Feedback"},
        "submit": {"type": "plain_text", "text": "Send"},
        "close": {"type": "plain_text", "text": "Cancel"},
        "blocks": [
            {
                "type": "input",
                "block_id": "reason",
                "optional": True,
                "label": {"type": "plain_text", "text": "What was wrong?"},
                "element": {
                    "type": "plain_text_input",
                    "action_id": "value",
                    "max_length": REASON_MAX,
                },
            }
        ],
    }


async def _feedback_reason_submitted(d: GatewayDeps, tenant: str, payload: dict) -> Response:
    """Store the optional reason on the submitter's 👎; the vote stands either way.

    An empty reason stores nothing; an over-long one keeps the form open with a message.
    A reason reaches only a vote that is still a 👎: one changed to a 👍 meanwhile keeps none.
    """
    view = payload.get("view") or {}
    try:
        meta = json.loads(view.get("private_metadata") or "{}")
        conversation_id, answer_ts = meta["conversation_id"], meta["answer_ts"]
    except (ValueError, KeyError, TypeError):
        log.warning("tenant_id=%s ignored feedback form with bad metadata", tenant)
        return Response(status_code=200)
    if not isinstance(conversation_id, str) or not conversation_id.startswith(f"{tenant}:"):
        log.warning("tenant_id=%s ignored feedback form for another tenant", tenant)
        return Response(status_code=200)
    if not isinstance(answer_ts, str) or not answer_ts:
        log.warning("tenant_id=%s ignored feedback form with bad metadata", tenant)
        return Response(status_code=200)
    values = (view.get("state") or {}).get("values") or {}
    raw = ((values.get("reason") or {}).get("value") or {}).get("value")
    reason = raw.strip() if isinstance(raw, str) else ""
    if len(reason) > REASON_MAX:
        return _form_errors({"reason": f"Keep it to {REASON_MAX} characters or fewer."})
    voter = (payload.get("user") or {}).get("id", "")
    if reason and voter:
        if d.feedback is None:
            raise RuntimeError("the gateway has no feedback store to keep a reason in")
        await d.feedback.set_reason(tenant, conversation_id, answer_ts, voter, reason)
    return Response(status_code=200)


async def _thank_voter(d: GatewayDeps, tenant: str, payload: dict, clicker: str, vote: str) -> None:
    """Acknowledge the vote to the voter alone; best effort, the vote is already stored.

    A DM is the voter's alone and Slack may not show an ephemeral message in a thread, so
    there the vote is shown on the answer; the ephemeral is the fallback, and the only way
    in a channel, where others see the answer.
    """
    channel = (payload.get("channel") or {}).get("id") or (payload.get("container") or {}).get(
        "channel_id"
    )
    message = payload.get("message") or {}
    thread_ts = message.get("thread_ts")
    if d.slack_for is None or not channel:
        return
    if channel.startswith("D") and await _show_vote(d, tenant, channel, message, vote):
        return
    try:
        async with asyncio.timeout(NOTICE_TIMEOUT_SECONDS):
            slack = await d.slack_for(tenant)
            await slack.post_ephemeral(channel, clicker, THANKS, thread_ts)
    except Exception as err:  # noqa: BLE001 - the vote stands even if the thanks fails
        log.warning(
            "tenant_id=%s feedback thanks not shown error_type=%s", tenant, type(err).__name__
        )


async def _show_vote(d: GatewayDeps, tenant: str, channel: str, message: dict, vote: str) -> bool:
    """Show the vote on the clicked answer. False when it could not be shown.

    The message's metadata is left out of the edit, which keeps it: the post's marker stays.
    """
    ts, text = message.get("ts"), message.get("text")
    blocks = voted_blocks(message.get("blocks"), vote)
    if d.slack_for is None or not ts or not isinstance(text, str) or blocks is None:
        return False
    try:
        async with asyncio.timeout(NOTICE_TIMEOUT_SECONDS):
            slack = await d.slack_for(tenant)
            await slack.update_message(channel, ts, text, blocks=blocks)
    except Exception as err:  # noqa: BLE001 - the vote stands; the ephemeral is tried instead
        log.warning(
            "tenant_id=%s feedback vote not shown on the answer error_type=%s",
            tenant,
            type(err).__name__,
        )
        return False
    return True


async def _writes_off(d: GatewayDeps, tenant: str) -> bool:
    """Has an admin turned writes off for the tenant? Read now; a failed read fails the click."""
    if d.switches is None:
        return False
    return (await read_state(d.switches, tenant)).writes_off


async def _tell_writes_off(d: GatewayDeps, tenant: str, payload: dict) -> None:
    """Answer a refused Submit in the card's conversation. IDs only in the log."""
    log.info("tenant_id=%s submit refused: writes are turned off", tenant)
    channel = (payload.get("channel") or {}).get("id") or (payload.get("container") or {}).get(
        "channel_id"
    )
    thread_ts = (payload.get("message") or {}).get("ts")
    if d.slack_for is None or not channel:
        return
    try:
        slack = await d.slack_for(tenant)
        await slack.post_message(channel, WRITES_OFF_TEXT, thread_ts=thread_ts)
    except Exception as err:  # noqa: BLE001 - the refusal stands even if the notice fails
        log.warning(
            "tenant_id=%s writes-off notice not posted error_type=%s", tenant, type(err).__name__
        )


def not_set_up_text(console_url: str | None, app_name: str = "This app") -> str:
    """The fixed reply of a tenant that is installed but has no agent yet."""
    if console_url:
        return (
            f"{app_name} is installed but not set up yet. "
            f"An admin can finish setup at {console_url}."
        )
    return (
        f"{app_name} is installed but not set up yet. An admin can finish setup in the web console."
    )


async def _tell_not_set_up(d: GatewayDeps, tenant: str, channel: str, thread_ts: str) -> None:
    """Post the fixed not-set-up reply once per event; best effort, like the other notices."""
    if d.slack_for is None:
        return
    try:
        slack = await d.slack_for(tenant)
        await slack.post_message(
            channel, not_set_up_text(d.settings.console_url, d.app_name), thread_ts=thread_ts
        )
    except Exception as err:  # noqa: BLE001 - the event is already answered; the notice may fail
        log.warning(
            "tenant_id=%s not-set-up reply not posted error_type=%s", tenant, type(err).__name__
        )


async def _signal(d: GatewayDeps, tenant: str, workflow_id: str, name: str, arg: Any) -> bool:
    """False when no such workflow runs any more."""
    handle = d.temporal_client.get_workflow_handle(workflow_id)
    try:
        await handle.signal(name, arg)
        log.info("tenant_id=%s workflow_id=%s signalled %s", tenant, workflow_id, name)
        return True
    except RPCError as err:
        if err.status == RPCStatusCode.NOT_FOUND:
            # A stale card or an item whose task has finished.
            log.info(
                "tenant_id=%s workflow_id=%s not running; %s dropped", tenant, workflow_id, name
            )
            return False
        raise


@asynccontextmanager
async def _real_lifespan(app: FastAPI):
    """Build the real dependencies when the server starts, not at import."""
    from psycopg_pool import AsyncConnectionPool
    from slack_sdk.signature import SignatureVerifier

    from agentos.agent_store import PostgresAgentStore
    from agentos.alert_checks import GATEWAY_LOOK_SECONDS, GatewayChecks, keep_looking
    from agentos.alerts import AlertPoster, Alerts, PostgresAlertStore
    from agentos.audit import PostgresAuditStore
    from agentos.config import load_settings
    from agentos.connectors.google_iam import GoogleError, accounts_from_settings
    from agentos.content_store import PostgresContentStore
    from agentos.credentials import PostgresCredentialStore, TenantCredentials
    from agentos.crypto_keys import (
        TenantKeyError,
        build_key_store,
        start_key_refresh,
        startup_key_failure,
    )
    from agentos.custom_connectors import PostgresCustomConnectorStore
    from agentos.drive_connections import PostgresDriveConnectionStore
    from agentos.feedback import PostgresFeedbackStore
    from agentos.gateway.relay import InboundRelay
    from agentos.google_connections import (
        PostgresCalendarConnectionStore,
        PostgresGoogleAddressStore,
    )
    from agentos.notion_webhook import PostgresWebhookTokenStore, WebhookTokens
    from agentos.own_assistant_store import PostgresAssistantStore
    from agentos.rollout_store import PostgresRolloutStore
    from agentos.schema_version import wait_for_current_schema
    from agentos.setup_store import PostgresSetupStore
    from agentos.slack_client import RealSlackPoster
    from agentos.slack_directory import PostgresSlackDirectoryStore
    from agentos.slack_install import DEFAULT_MANIFEST_PATH, app_name_from_manifest
    from agentos.stores import PostgresTaskLinkStore
    from agentos.switches import PostgresSwitchStore
    from agentos.temporal_client import build_temporal_client
    from agentos.tenant_store import PostgresTenantStore, TenantDirectory, startup_tenants
    from agentos.trigger_watches import PostgresWatchStore
    from agentos.unit_of_work import PostgresUnitOfWork

    logging.basicConfig(level=logging.INFO)
    settings = load_settings()
    verifier = SignatureVerifier(settings.require("slack_signing_secret"))
    await wait_for_current_schema(settings.require("database_url"))
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    agent_store = PostgresAgentStore(pool)
    relay_task: asyncio.Task | None = None
    key_refresh: asyncio.Task | None = None
    alert_tasks: list[asyncio.Task] = []
    try:
        tenant_store = PostgresTenantStore(pool)
        directory = TenantDirectory(tenant_store)
        tenants = await startup_tenants(directory)
        try:
            keys = await build_key_store(settings, pool)
        except TenantKeyError as err:
            raise SystemExit(str(err)) from err
        key_failure = startup_key_failure(keys, tenants.tenants)
        if key_failure:
            raise SystemExit(key_failure)
        agent_failure = await startup_agent_failure(agent_store, tenants)
        if agent_failure:
            raise SystemExit(agent_failure)
        # Not connected yet: with Temporal down the gateway still stores messages and says so.
        client = await build_temporal_client(settings, keys, lazy=True)
        credentials = TenantCredentials(PostgresCredentialStore(pool), keys)
        slack_clients: dict[str, tuple[str, RealSlackPoster]] = {}

        async def slack_for(tenant_id: str) -> RealSlackPoster:
            # Built on first use from the tenant's resolved token and rebuilt when the
            # credential changes, so a tenant added while the gateway runs gets its own
            # client; a tenant whose token is unavailable fails its own form, not the
            # gateway.
            config = directory.latest().get(tenant_id)
            if config is None:
                raise KeyError(tenant_id)
            token = await credentials.slack_bot_token(config)
            entry = slack_clients.get(tenant_id)
            if entry is None or entry[0] != token:
                entry = (token, RealSlackPoster(token, tenant_id=tenant_id))
                slack_clients[tenant_id] = entry
            return entry[1]

        # A tenant whose Slack token is unavailable is refused at start-up, as before.
        for config in tenants.tenants.values():
            await slack_for(config.tenant_id)
        # Drive (D-45): configured only with both deployment settings; a malformed key
        # stops start-up with a plain message, never at the first uninstall.
        try:
            google = accounts_from_settings(
                settings.google_project_id, settings.google_service_account_key
            )
        except GoogleError as err:
            raise SystemExit(str(err)) from err
        drive = None if google is None else PostgresDriveConnectionStore(pool)
        content = PostgresContentStore(pool)
        relay = InboundRelay(content, directory, client, paused=settings.pause_delivery)
        app.state.deps = GatewayDeps(
            settings,
            directory,
            client,
            PostgresTaskLinkStore(pool),
            verifier,
            slack_for,
            agent_store,
            switches=PostgresSwitchStore(pool),
            content=content,
            on_inbound=relay.wake,
            webhook_tokens=WebhookTokens(PostgresWebhookTokenStore(pool), keys),
            app_name=app_name_from_manifest(DEFAULT_MANIFEST_PATH),
            feedback=PostgresFeedbackStore(pool),
            tenant_store=tenant_store,
            credentials=credentials,
            audit=PostgresAuditStore(pool),
            uow=PostgresUnitOfWork(pool),
            drive=drive,
            google=google,
            calendar=None if google is None else PostgresCalendarConnectionStore(pool),
            google_addresses=None if google is None else PostgresGoogleAddressStore(pool),
            rollouts=PostgresRolloutStore(pool),
            slack_directory=PostgresSlackDirectoryStore(pool),
            setup=PostgresSetupStore(pool, keys),
            assistants=PostgresAssistantStore(pool),
            systems=CustomSystems(
                PostgresCustomConnectorStore(pool),
                credentials,
                audit=PostgresAuditStore(pool),
                uow=PostgresUnitOfWork(pool),
            ),
            database_answers=DatabaseProbe(pool).answers,
            watches=PostgresWatchStore(pool),
        )
        # Events stored while the gateway was down, or while Temporal was, are delivered now.
        relay_task = asyncio.create_task(relay.run(), name="inbound-relay")
        key_refresh = start_key_refresh(keys)
        alert_store = PostgresAlertStore(pool)
        checks = GatewayChecks(
            Alerts(alert_store, settings.alert_channel),
            client,
            directory,
            content,
            paused=settings.pause_delivery,
        )
        alert_tasks.append(asyncio.create_task(keep_looking(checks.look, GATEWAY_LOOK_SECONDS)))
        if settings.alert_channel is not None:
            poster = AlertPoster(alert_store, settings.alert_channel, slack_for)
            alert_tasks.append(asyncio.create_task(poster.run()))
        yield
    finally:
        for task in alert_tasks:
            task.cancel()
        await asyncio.gather(*alert_tasks, return_exceptions=True)
        if relay_task is not None:
            relay_task.cancel()
            await asyncio.gather(relay_task, return_exceptions=True)
        if key_refresh is not None:
            key_refresh.cancel()
            await asyncio.gather(key_refresh, return_exceptions=True)
        await pool.close()


app = create_app(None, None, None, None, None, lifespan=_real_lifespan)
