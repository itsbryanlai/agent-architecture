"""Connector health on the console: a reconnect marks healthy, Settings shows each state."""

from __future__ import annotations

import secrets as token_source
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from notion_client.errors import APIResponseError

from agentos.audit import InMemoryAuditStore
from agentos.config import parse_agents_config
from agentos.connector_health import (
    BROKEN,
    HEALTHY,
    SIGN_IN_LOST,
    ConnectorHealth,
    ConnectorHealthChecker,
    InMemoryConnectorHealthStore,
)
from agentos.connectors.google_iam import FakeGoogleAccounts, GoogleError
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.google_connections import InMemoryCalendarConnectionStore
from agentos.google_signin import GoogleUserGrant
from agentos.members import InMemoryMemberStore
from agentos.notion_picker import WorkspaceGrant
from agentos.slack_client import FakeSlack
from agentos.stores import InMemoryIdempotencyStore
from agentos.switches import CALENDAR, DRIVE, NOTION
from agentos.tenant_store import InMemoryTenantStore
from tests.conftest import TENANT, two_tenant_dicts
from tests.helpers.console_harness import ROOT, ConsoleHarness
from tests.helpers.keys import RefreshableKeyStore

NOW = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
AGENT_EMAIL = "it-helper@customer.com"


class Clock:
    def __init__(self, start: datetime):
        self.now = start

    def __call__(self) -> datetime:
        return self.now


def make_checker() -> tuple[ConnectorHealthChecker, InMemoryAuditStore, Clock]:
    async def slack_for(tenant_id):
        return FakeSlack()

    async def admins_for(tenant_id):
        return (ROOT,)

    audit = InMemoryAuditStore()
    clock = Clock(NOW)
    checker = ConnectorHealthChecker(
        InMemoryConnectorHealthStore(),
        audit,
        InMemoryIdempotencyStore(),
        InMemoryMemberStore(),
        slack_for=slack_for,
        admins_for=admins_for,
        clock=clock,
    )
    return checker, audit, clock


async def credentials_and_store():
    acme, globex = two_tenant_dicts()
    acme["admins"] = globex["admins"] = [ROOT]
    store = InMemoryTenantStore(parse_agents_config(acme), parse_agents_config(globex))
    keys = RefreshableKeyStore({(TENANT, 1): token_source.token_bytes(32)})
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)
    return store, credentials


@pytest.mark.parametrize("case", ["notion", "drive service account", "drive user"])
async def test_a_reconnect_marks_a_broken_connector_healthy(case):
    """Fails if a reconnect or sign-in on Settings leaves a broken connector broken, or
    records no recovery transition."""
    checker, audit, clock = make_checker()
    drive = InMemoryDriveConnectionStore()
    google = FakeGoogleAccounts()
    if case == "notion":
        store, credentials = await credentials_and_store()
        h = ConsoleHarness(tenant_store=store, credentials=credentials, connector_health=checker)
        connector = NOTION
    else:
        store, credentials = await credentials_and_store()
        h = ConsoleHarness(
            drive=drive, google=google, credentials=credentials, connector_health=checker
        )
        connector = DRIVE
    await h.seed_members()
    error = (
        APIResponseError(
            "unauthorized", 401, "notion said unauthorized", httpx.Headers(), "", None, None
        )
        if connector == NOTION
        else GoogleError("reconnect_needed", status=401)
    )
    await checker.note_error(TENANT, connector, error)
    assert (await checker.store.get(TENANT, connector)).status == BROKEN
    clock.now = NOW + timedelta(minutes=1)

    if case == "notion":
        await h.plane.connect_notion(TENANT, ROOT, WorkspaceGrant("ntn_token", "ws-1", "Acme HQ"))
    elif case == "drive service account":
        await h.plane.connect_drive(TENANT, ROOT)
    else:
        await h.plane.connect_drive_user(TENANT, ROOT, GoogleUserGrant(AGENT_EMAIL, "1//refresh"))

    row = await checker.store.get(TENANT, connector)
    assert row.status == HEALTHY and row.cause is None and row.since is None
    assert [(e.kind, e.tool, e.target) for e in audit.events] == [
        ("connector_health", "broken", connector),
        ("connector_health", "healthy", connector),
    ]


@pytest.mark.parametrize("case", ["never connected", "healthy", "broken", "on the variable"])
async def test_the_settings_view_shows_each_connection_state(case, monkeypatch):
    """Fails if the settings view shows a never-connected connector as healthy, hides a
    connected one's state (also a tenant running on its Notion variable), or a broken one
    shows no cause text, fix or since."""
    monkeypatch.delenv("NOTION_TOKEN_ACME", raising=False)
    if case == "on the variable":
        monkeypatch.setenv("NOTION_TOKEN_ACME", "ntn-env-fallback")
    checker, _, _ = make_checker()
    drive = InMemoryDriveConnectionStore()
    store, credentials = await credentials_and_store()
    h = ConsoleHarness(
        tenant_store=store,
        credentials=credentials,
        drive=drive,
        google=FakeGoogleAccounts(),
        calendar=InMemoryCalendarConnectionStore(),
        connector_health=checker,
    )
    await h.seed_members()
    if case in ("healthy", "broken"):
        await h.plane.connect_notion(TENANT, ROOT, WorkspaceGrant("ntn_token", "ws-1", "Acme HQ"))
        await h.plane.connect_drive(TENANT, ROOT)
        await h.plane.connect_calendar(TENANT, ROOT)
    if case in ("broken", "on the variable"):
        await checker.store.record(ConnectorHealth(TENANT, NOTION, BROKEN, SIGN_IN_LOST, NOW, NOW))

    view = await h.plane.tenant_settings(TENANT, ROOT)

    by_connector = {c.connector: c for c in view.connections}
    assert set(by_connector) == {NOTION, DRIVE, CALENDAR}
    notion = by_connector[NOTION]
    if case in ("broken", "on the variable"):
        assert notion.status == BROKEN
        assert notion.cause == SIGN_IN_LOST
        assert notion.text == "Notion no longer accepts this organisation's connection."
        assert notion.fix == "An admin can reconnect Notion on Settings."
        assert notion.since == NOW
    else:
        expected = "not_connected" if case == "never connected" else HEALTHY
        assert notion.status == expected
        assert notion.cause is None and notion.text is None and notion.since is None
        assert by_connector[DRIVE].status == expected
        assert by_connector[CALENDAR].status == expected


@pytest.mark.parametrize("connector", [NOTION, DRIVE])
async def test_a_disconnect_clears_the_connectors_broken_state(connector):
    """Fails if a disconnected connector still shows as broken on Settings, or a disconnect
    records a recovery transition for a connection that was removed."""
    checker, audit, _ = make_checker()
    store, credentials = await credentials_and_store()
    h = ConsoleHarness(
        tenant_store=store,
        credentials=credentials,
        drive=InMemoryDriveConnectionStore(),
        google=FakeGoogleAccounts(),
        connector_health=checker,
    )
    await h.seed_members()
    await h.plane.connect_notion(TENANT, ROOT, WorkspaceGrant("ntn_token", "ws-1", "Acme HQ"))
    await h.plane.connect_drive(TENANT, ROOT)
    await checker.store.record(ConnectorHealth(TENANT, connector, BROKEN, SIGN_IN_LOST, NOW, NOW))

    if connector == NOTION:
        assert await h.plane.disconnect_notion(TENANT, ROOT) is True
    else:
        assert await h.plane.disconnect_drive(TENANT, ROOT) is True

    view = await h.plane.tenant_settings(TENANT, ROOT)
    assert {c.connector: c.status for c in view.connections}[connector] == "not_connected"
    assert (await checker.store.get(TENANT, connector)).status == HEALTHY
    assert [e.kind for e in audit.events] == []
