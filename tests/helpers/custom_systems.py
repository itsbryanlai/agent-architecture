"""Systems a tenant connects itself, on fakes: the real service and control plane against a
server on this Mac."""

from __future__ import annotations

import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial

from agentos import ids
from agentos.audit import InMemoryAuditStore
from agentos.connector_health import ConnectorHealthChecker, InMemoryConnectorHealthStore
from agentos.connectors.mcp_client import OutsideTool
from agentos.control import ToolChoices
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.custom_connectors import (
    CustomConnector,
    CustomTool,
    InMemoryCustomConnectorStore,
    name_of,
)
from agentos.custom_systems import Checked, CustomSystems
from agentos.custom_tools import definition_sha256
from agentos.members import InMemoryMemberStore
from agentos.slack_client import FakeSlack
from agentos.stores import InMemoryIdempotencyStore
from tests.conftest import TENANT
from tests.helpers.console_harness import ROOT, Clock, ConsoleHarness, fake_slack_for
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.mcp_server import URL, McpServer
from tests.helpers.sign_in_site import OUR_DOCUMENT, SignInSite

CALLBACK = "https://console.example.com/auth/systems/callback"

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


@dataclass
class Desk:
    """One tenant's console with one system to connect."""

    site: McpServer
    h: ConsoleHarness
    systems: CustomSystems
    credentials: TenantCredentials
    clock: Clock
    naps: list[float]
    slack: FakeSlack
    health: InMemoryConnectorHealthStore

    async def connect(self, url: str = URL, tenant: str = TENANT) -> CustomConnector:
        """An admin goes all the way: finds it, signs in when it asks, and is back."""
        plane = self.h.plane
        found = await plane.find_system(tenant, ROOT, url)
        if found.sign_in is None:
            return await plane.connect_open_system(tenant, ROOT, found)
        assert isinstance(self.site, SignInSite)
        self.site.clients.setdefault(OUR_DOCUMENT, {"redirect_uris": [CALLBACK]})
        trip = await plane.leave_for_system(tenant, ROOT, found, CALLBACK, OUR_DOCUMENT)
        code = self.site.person_signs_in(trip.url("a-state"))["code"]
        return await plane.arrive_from_system(tenant, ROOT, trip, code)

    async def tools(self, system: CustomConnector) -> dict[str, CustomTool]:
        """What is stored of the system's tools, by the system's names."""
        rows = await self.systems.store.tools(system.tenant_id, system.connector)
        return {row.reviewed.name: row for row in rows}

    async def turn_on(
        self, system: CustomConnector, *names: str, unasked: tuple[str, ...] = ()
    ) -> None:
        """An admin has exactly these on, as they are shown now."""
        rows = await self.tools(system)
        chosen = ToolChoices(
            on=frozenset(rows[name].action for name in names),
            unasked=frozenset(rows[name].action for name in unasked),
            seen={row.action: row.sha256 for row in rows.values()},
        )
        await self.h.plane.choose_system_tools(system.tenant_id, ROOT, system.connector, chosen)

    async def check(self, system: CustomConnector, name: str = "add_note") -> Checked:
        action = ids.custom_action_name(system.connector, name)
        return await self.systems.check(system.tenant_id, system.connector, action)

    def told(self) -> list[str]:
        """What the admins were told in Slack."""
        return [message["text"] for message in self.slack.messages]

    async def token(self, system: CustomConnector) -> str | None:
        return await self.systems.access_token(system.tenant_id, system.connector)

    async def kept(self, system: CustomConnector) -> str | None:
        return await self.credentials.system_sign_in(system.tenant_id, system.connector)

    async def is_broken(self, system: CustomConnector) -> bool:
        view = await self.h.plane.system(system.tenant_id, ROOT, system.connector)
        return view.connection.status == "broken"

    async def events(self) -> list[tuple[str, str]]:
        return [
            (event.tool, event.target)
            for event in await self.h.audit.list(TENANT)
            if event.kind == "connector"
        ]


async def desk(site: McpServer) -> Desk:
    clock, naps = Clock(), []
    keys = RefreshableKeyStore({(t, 1): secrets.token_bytes(32) for t in (TENANT, "globex")})
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)

    async def nap(seconds: float) -> None:
        naps.append(seconds)

    async def admins(_: str) -> list[str]:
        return [ROOT]

    fake = FakeSlack()
    slack = fake_slack_for(fake)
    store = InMemoryCustomConnectorStore(clock)
    health_rows = InMemoryConnectorHealthStore()
    health = ConnectorHealthChecker(
        health_rows,
        InMemoryAuditStore(),
        InMemoryIdempotencyStore(),
        InMemoryMemberStore(),
        slack_for=slack,
        admins_for=admins,
        clock=clock,
        name_of=partial(name_of, store),
    )
    audit = InMemoryAuditStore()
    systems = CustomSystems(store, credentials, site.http(), health, audit, clock=clock, sleep=nap)
    h = ConsoleHarness(
        audit=audit,
        credentials=credentials,
        slack_for=slack,
        systems=systems,
        connector_health=health,
    )
    await h.seed_members()
    return Desk(site, h, systems, credentials, clock, naps, fake, health_rows)


def a_system(tenant: str, name: str = "Notes", number: str = "1") -> CustomConnector:
    return CustomConnector(
        tenant_id=tenant,
        connector=ids.custom_connector(number * 32),
        name=name,
        address=f"https://{number}.example.com/mcp",
        issuer="https://sign-in.example.org",
        token_endpoint="https://sign-in.example.org/token",
        revocation_endpoint=None,
        client_id="client",
        connected_by="U1",
        connected_at=NOW,
    )


def a_tool(system: CustomConnector, name: str = "add_note") -> CustomTool:
    """A tool an admin turned on."""
    reviewed = OutsideTool(name, "Add a note", "Adds a note", {"type": "object"}, {})
    return CustomTool(
        tenant_id=system.tenant_id,
        connector=system.connector,
        action=ids.custom_action_name(system.connector, name),
        reviewed=reviewed,
        sha256=definition_sha256(reviewed),
        is_on=True,
    )
