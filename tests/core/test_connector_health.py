"""Connector health: a broken connection pauses its writes and tells its admins once.

Fakes only: in-memory stores, fake Slack and Notion, injected clocks, and Temporal's
time-skipping test server for the Submit path.
"""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from notion_client.errors import APIResponseError
from temporalio.exceptions import ApplicationError

from agentos.activities import AgentActivities
from agentos.agent_store import seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.config import Settings, parse_agents_config
from agentos.connector_health import (
    BROKEN,
    DEPLOYMENT_SETUP,
    HEALTHY,
    ITEM,
    SIGN_IN_LOST,
    TRANSIENT,
    ConnectorHealth,
    ConnectorHealthChecker,
    InMemoryConnectorHealthStore,
    classify,
    refresh_connector_health_once,
)
from agentos.connectors.google_iam import GoogleError
from agentos.connectors.registry import Connections
from agentos.llm import ScriptedLLMClient
from agentos.members import InMemoryMemberStore
from agentos.models import ToolCall, ToolCallRef, TurnContext
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.switches import DRIVE, NOTION
from agentos.tenants import TenantRegistry, runtime_for
from tests.conftest import ALICE, DB_ID, TENANT, agents_dict, eventually, make_fake_notion
from tests.helpers.tasks import approve, spec, start_task

NOW = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)


def api_error(code: str, status: int) -> APIResponseError:
    return APIResponseError(code, status, f"notion said {code}", httpx.Headers(), "", None, None)


def ctx() -> TurnContext:
    return TurnContext(
        tenant_id=TENANT,
        agent_id="it-helper",
        agent_version=1,
        requester_user_id=ALICE,
        channel="C_GENERAL",
        thread_ts="1700000000.000100",
        channel_kind="channel",
    )


class Clock:
    def __init__(self, start: datetime):
        self.now = start

    def __call__(self) -> datetime:
        return self.now


class BotRaises:
    """bot_user_id raises a settable error; every other call goes to the real fake."""

    def __init__(self, inner, error):
        self._inner = inner
        self.error = error

    def __getattr__(self, name):
        return getattr(self._inner, name)

    async def bot_user_id(self):
        if self.error is not None:
            raise self.error
        return await self._inner.bot_user_id()


class World:
    """One tenant's connector-health checker over fakes, with the stores a test reads back."""

    def __init__(self, notion=None, cfg=None, clock=None):
        self.cfg = cfg if cfg is not None else parse_agents_config(agents_dict())
        self.notion = notion if notion is not None else make_fake_notion()
        self.slack = FakeSlack()
        self.store = InMemoryConnectorHealthStore()
        self.audit = InMemoryAuditStore()
        self.idem = InMemoryIdempotencyStore()
        self.members = InMemoryMemberStore()
        self.clock = clock if clock is not None else Clock(NOW)
        self.registry = TenantRegistry({TENANT: runtime_for(self.cfg, self.slack, self.notion)})

        async def slack_for(tenant_id):
            return self.slack

        async def admins_for(tenant_id):
            return self.cfg.admins

        self.checker = ConnectorHealthChecker(
            self.store,
            self.audit,
            self.idem,
            self.members,
            slack_for=slack_for,
            admins_for=admins_for,
            clock=self.clock,
        )

    def dms(self) -> list[str]:
        return [
            kw["text"]
            for name, kw in self.slack.calls
            if name == "post_message" and kw["channel"] == "D-U_ADMIN"
        ]


def admin_world(notion=None, clock=None) -> World:
    cfg = replace(parse_agents_config(agents_dict()), admins=("U_ADMIN",))
    return World(notion=notion, cfg=cfg, clock=clock)


# --- the classifier --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("connector", "error", "cause"),
    [
        (NOTION, api_error("unauthorized", 401), SIGN_IN_LOST),
        (NOTION, api_error("object_not_found", 404), ITEM),
        (NOTION, api_error("restricted_resource", 403), ITEM),
        (NOTION, api_error("validation_error", 400), ITEM),
        (NOTION, api_error("rate_limited", 429), TRANSIENT),
        (NOTION, api_error("internal_server_error", 500), TRANSIENT),
        (NOTION, httpx.ConnectError("refused"), TRANSIENT),
        (DRIVE, GoogleError("reconnect_needed", status=401), SIGN_IN_LOST),
        (DRIVE, GoogleError("not_found"), SIGN_IN_LOST),
        (DRIVE, GoogleError("permission_denied"), DEPLOYMENT_SETUP),
        (DRIVE, GoogleError("permission_denied", status=401), SIGN_IN_LOST),
        (DRIVE, GoogleError("oauth_client_rejected", status=401), DEPLOYMENT_SETUP),
        (DRIVE, GoogleError("invalid_key"), DEPLOYMENT_SETUP),
        (DRIVE, GoogleError("not_configured", status=401), DEPLOYMENT_SETUP),
        (DRIVE, GoogleError("rate_limited"), TRANSIENT),
        (DRIVE, GoogleError("unavailable"), TRANSIENT),
        (DRIVE, GoogleError("not_found", status=404), ITEM),
        (DRIVE, GoogleError("permission_denied", status=403), ITEM),
        (
            DRIVE,
            GoogleError("rate_limited", status=403, reason="userRateLimitExceeded"),
            TRANSIENT,
        ),
        (DRIVE, GoogleError("unavailable", status=500), TRANSIENT),
        (
            DRIVE,
            GoogleError("permission_denied", status=403, reason="accessNotConfigured"),
            DEPLOYMENT_SETUP,
        ),
    ],
    ids=[
        "notion-unauthorized",
        "notion-gone",
        "notion-restricted",
        "notion-bad-request",
        "notion-rate-limited",
        "notion-server-error",
        "notion-unreachable",
        "drive-reconnect",
        "drive-iam-not-found",
        "drive-iam-denied",
        "drive-token-rejected",
        "drive-oauth-client-rejected",
        "drive-invalid-key",
        "drive-not-configured",
        "drive-rate-limited",
        "drive-unavailable",
        "drive-file-gone",
        "drive-sharing-lost",
        "drive-quota",
        "drive-server-error",
        "drive-api-disabled",
    ],
)
def test_the_classifier_sorts_each_connector_error_into_its_cause(connector, error, cause):
    """Fails if a connector error is sorted into the wrong cause: a transient or item fault
    marking a connection broken, or a lost sign-in or deployment fault passing unnoticed."""
    assert classify(connector, error) == cause


# --- transitions: told once, audited once ----------------------------------------------


@pytest.mark.parametrize(
    "case", ["real_activity", "watch_poll", "nudge", "second_failure", "recovery", "transient"]
)
async def test_a_transition_records_once_audits_once_and_tells_the_admins_once(case):
    """Fails if a repeated failure or a transient error records a second transition, or a
    recovery is not audited and told, or a break tells the admins more than once."""
    w = admin_world()
    lost = api_error("unauthorized", 401)
    if case in ("real_activity", "watch_poll", "nudge"):
        # A real activity meets the lost token: the activity itself marks the break.
        agents = w.cfg
        acts = AgentActivities(
            settings=Settings(),
            registry=w.registry,
            history=InMemoryHistoryStore(),
            idem=w.idem,
            links=InMemoryTaskLinkStore(),
            llm=ScriptedLLMClient(),
            tool_outputs=InMemoryToolOutputStore(),
            audit=w.audit,
            agents=seeded_agent_store(agents),
            connector_health=w.store,
            connector_checker=w.checker,
        )
        if case == "real_activity":
            w.notion.fail_next_query(lost)
            await acts.run_read_tool(
                ctx(), "conv", ToolCall("call-1", "search_items", {"query": "monitor"}), 1
            )
        elif case == "nudge":  # the follow-up button meets the lost token first
            w.notion.fail_retrieves(lost)
            with pytest.raises(APIResponseError):
                await acts.prepare_nudge(spec(), "task-1", "a" * 32, "task-1-nudge")
        else:  # two polls of a watched item: each fails retryably, so the watch goes on
            w.notion.fail_retrieves(lost)
            for _ in range(2):
                with pytest.raises(ApplicationError) as raised:
                    await acts.get_notion_item(TENANT, "it-helper", "page-1")
                assert not raised.value.non_retryable
        assert (await w.store.get(TENANT, NOTION)).status == BROKEN
        w.clock.now = NOW + timedelta(minutes=1)
        await w.checker.mark_healthy(TENANT, NOTION)  # settle: a later observable transition
        expected_status, expected_audit, broken_dms, recovered_dms = (
            HEALTHY,
            ["broken", "healthy"],
            1,
            1,
        )
    elif case == "second_failure":
        await w.checker.note_error(TENANT, NOTION, lost)
        await w.checker.note_error(TENANT, NOTION, lost)  # records nothing new
        w.clock.now = NOW + timedelta(minutes=1)
        await w.checker.mark_healthy(TENANT, NOTION)  # settle: a later observable transition
        expected_status, expected_audit, broken_dms, recovered_dms = (
            HEALTHY,
            ["broken", "healthy"],
            1,
            1,
        )
    elif case == "recovery":
        await w.checker.note_error(TENANT, NOTION, lost)
        w.clock.now = NOW + timedelta(minutes=1)
        await w.checker.mark_healthy(TENANT, NOTION)
        expected_status, expected_audit, broken_dms, recovered_dms = (
            HEALTHY,
            ["broken", "healthy"],
            1,
            1,
        )
    else:  # transient
        await w.checker.note_error(TENANT, NOTION, api_error("rate_limited", 429))
        await w.checker.note_error(TENANT, NOTION, lost)  # settle: the only real transition
        expected_status, expected_audit, broken_dms, recovered_dms = BROKEN, ["broken"], 1, 0

    row = await w.store.get(TENANT, NOTION)
    assert row.status == expected_status
    assert [(e.kind, e.tool) for e in w.audit.events if e.kind == "connector_health"] == [
        ("connector_health", tool) for tool in expected_audit
    ]
    dms = w.dms()
    assert sum("no longer accepts" in text for text in dms) == broken_dms
    assert sum("connected again" in text for text in dms) == recovered_dms


# --- the background re-check ------------------------------------------------------------


async def test_the_background_recheck_recovers_a_broken_connector_and_never_polls_a_healthy_one():
    """Fails if the refresh polls a healthy connector, re-checks within the bound, leaves a
    broken connector broken after a passing read, or a failed re-check stops the recovery."""
    notion = BotRaises(make_fake_notion(), None)
    clock = Clock(NOW)
    w = admin_world(notion=notion, clock=clock)

    # No row means healthy: a refresh reads nothing.
    await refresh_connector_health_once(w.checker, w.registry, Connections(), clock.now)
    assert notion.count("bot_user_id") == 0

    await w.checker.note_error(TENANT, NOTION, api_error("unauthorized", 401))
    reads = notion.count("bot_user_id")

    # Within the bound: not re-checked.
    clock.now = NOW + timedelta(seconds=60)
    await refresh_connector_health_once(w.checker, w.registry, Connections(), clock.now)
    assert notion.count("bot_user_id") == reads
    assert (await w.store.get(TENANT, NOTION)).status == BROKEN

    # Past the bound, a transient failure keeps it broken and moves checked_at.
    notion.error = api_error("rate_limited", 429)
    clock.now = NOW + timedelta(seconds=301)
    await refresh_connector_health_once(w.checker, w.registry, Connections(), clock.now)
    row = await w.store.get(TENANT, NOTION)
    assert row.status == BROKEN and row.checked_at == clock.now

    # A passing read marks it healthy and tells the admin once.
    notion.error = None
    clock.now = NOW + timedelta(seconds=602)
    await refresh_connector_health_once(w.checker, w.registry, Connections(), clock.now)
    assert (await w.store.get(TENANT, NOTION)).status == HEALTHY
    assert notion.count("bot_user_id") > reads
    assert sum("connected again" in text for text in w.dms()) == 1


async def test_a_failed_recheck_does_not_undo_a_reconnect_that_landed_during_it():
    """Fails if a re-check that read the connector as broken writes it back as broken after
    an admin's reconnect marked it healthy, or tells the admins it broke a second time."""
    clock = Clock(NOW)
    w = admin_world(clock=clock)

    class ReconnectDuringRead(BotRaises):
        async def bot_user_id(self):
            await w.checker.mark_healthy(TENANT, NOTION)  # the admin reconnects mid-read
            raise api_error("rate_limited", 429)

    w.registry = TenantRegistry(
        {TENANT: runtime_for(w.cfg, w.slack, ReconnectDuringRead(w.notion, None))}
    )
    await w.checker.note_error(TENANT, NOTION, api_error("unauthorized", 401))

    clock.now = NOW + timedelta(seconds=301)
    await refresh_connector_health_once(w.checker, w.registry, Connections(), clock.now)

    assert (await w.store.get(TENANT, NOTION)).status == HEALTHY
    dms = w.dms()
    assert sum("no longer accepts" in text for text in dms) == 1
    assert sum("connected again" in text for text in dms) == 1


@pytest.mark.parametrize("found_by", ["real_call", "recheck"])
async def test_a_broken_connector_takes_the_cause_found_last_and_tells_nobody_again(found_by):
    """Fails if a fault of ours stays hidden behind the customer's lost sign-in that came first, a passing error replaces the cause, or the admins are told again."""
    ours = GoogleError("invalid_key")
    clock = Clock(NOW)
    w = admin_world(clock=clock)
    await w.checker.note_error(TENANT, DRIVE, GoogleError("reconnect_needed"))

    async def fail(err):
        class Google:
            async def list_shared(self, account):
                raise err

        class DriveRow:
            async def get(self, tenant_id):
                return SimpleNamespace(service_account_email="made-up")

        if found_by == "real_call":
            await w.checker.note_error(TENANT, DRIVE, err)
            return
        clock.now += timedelta(seconds=301)
        await refresh_connector_health_once(
            w.checker, w.registry, Connections(Google(), DriveRow()), clock.now
        )

    await fail(ours)
    await fail(GoogleError("unavailable"))

    row = await w.store.get(TENANT, DRIVE)
    assert (row.status, row.cause, row.since) == (BROKEN, DEPLOYMENT_SETUP, NOW)
    assert len(w.dms()) == 1


# --- writes refused while broken, reads still run ---------------------------------------


@pytest.mark.parametrize("point", ["draft", "submit", "before_write", "read"])
async def test_a_broken_connector_refuses_its_writes_but_not_its_reads(harness, point):
    """Fails if a broken connector's write runs at draft, Submit or the pre-write check, or
    its read is refused too, or the refusal is not the cause's plain words."""
    h = harness
    await h.acts.connector_health.record(
        ConnectorHealth(TENANT, NOTION, BROKEN, SIGN_IN_LOST, NOW, NOW)
    )
    line = (
        "Notion no longer accepts this organisation's connection. "
        "An admin can reconnect Notion on Settings. Nothing was changed."
    )
    if point == "draft":
        outcome = await h.acts.draft_task(
            ctx(), "conv", ToolCallRef("call-1", "create_item", "create_item"), "task-1"
        )
        assert outcome.error == line
    elif point == "submit":
        handle = await start_task(h)
        await approve(h, handle)
        # The task takes the buttons off and waits for the reconnect (test_reoffer.py).
        await eventually(lambda: h.slack.updates(), timeout=20)
        assert h.slack.updates()[-1]["text"] == f"{line} I'll offer it again once it is connected."
    elif point == "before_write":
        assert await h.acts.check_before_write(spec(), "task-1") == line
    else:  # read
        result = await h.acts.run_read_tool(
            ctx(), "conv", ToolCall("call-1", "search_items", {"query": "monitor"}), 1
        )
        assert result.is_error is False
        assert h.notion.count("query_database") > 0
    assert h.notion.count("create_page") == 0 and h.notion.all_pages(DB_ID) == []


# --- the DM is an external write: lost response and overlap -----------------------------


@pytest.mark.parametrize("case", ["lost_response", "overlap"])
async def test_a_health_dm_lands_once_when_its_response_is_lost_or_another_check_overlaps(case):
    """Fails if a lost DM response or an overlapping check tells the admins twice, or a lost
    response leaves the connector's health unrecorded."""
    w = admin_world()
    lost = api_error("unauthorized", 401)
    if case == "lost_response":
        w.slack.fail_after_post(1)
        await w.checker.note_error(TENANT, NOTION, lost)
        assert (await w.store.get(TENANT, NOTION)).status == BROKEN
    else:  # overlap
        hang = w.slack.hang_after_post()
        first = asyncio.create_task(w.checker.note_error(TENANT, NOTION, lost))
        await hang.reached.wait()
        # The row is already committed: an overlapping check records nothing new.
        await w.checker.note_error(TENANT, NOTION, lost)
        hang.release()
        await first

    w.clock.now = NOW + timedelta(minutes=1)
    await w.checker.mark_healthy(TENANT, NOTION)  # settle: a later observable transition
    dms = w.dms()
    assert sum("no longer accepts" in text for text in dms) == 1
    assert sum("connected again" in text for text in dms) == 1
