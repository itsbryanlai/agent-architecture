"""Systems a tenant connects itself, on fakes: the real service and control plane against a
server on this Mac."""

from __future__ import annotations

import secrets
from dataclasses import dataclass

from agentos import ids
from agentos.audit import InMemoryAuditStore
from agentos.connector_health import ConnectorHealthChecker, InMemoryConnectorHealthStore
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.custom_connectors import (
    CustomConnector,
    CustomTool,
    InMemoryCustomConnectorStore,
)
from agentos.custom_systems import CustomSystems
from agentos.members import InMemoryMemberStore
from agentos.slack_client import FakeSlack
from agentos.stores import InMemoryIdempotencyStore
from tests.conftest import TENANT
from tests.helpers.console_harness import ROOT, Clock, ConsoleHarness, fake_slack_for
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.mcp_server import URL, McpServer
from tests.helpers.sign_in_site import OUR_DOCUMENT, SignInSite

CALLBACK = "https://console.example.com/auth/systems/callback"


@dataclass
class Desk:
    """One tenant's console with one system to connect."""

    site: McpServer
    h: ConsoleHarness
    systems: CustomSystems
    credentials: TenantCredentials
    clock: Clock
    naps: list[float]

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

    slack = fake_slack_for(FakeSlack())
    health = ConnectorHealthChecker(
        InMemoryConnectorHealthStore(),
        InMemoryAuditStore(),
        InMemoryIdempotencyStore(),
        InMemoryMemberStore(),
        slack_for=slack,
        admins_for=admins,
        clock=clock,
    )
    store = InMemoryCustomConnectorStore(clock)
    systems = CustomSystems(store, credentials, site.http(), health, clock, nap)
    h = ConsoleHarness(
        credentials=credentials, slack_for=slack, systems=systems, connector_health=health
    )
    await h.seed_members()
    return Desk(site, h, systems, credentials, clock, naps)


def a_tool(system: CustomConnector, name: str = "add_note") -> CustomTool:
    """A tool an admin turned on."""
    return CustomTool(
        tenant_id=system.tenant_id,
        connector=system.connector,
        tool_name=name,
        action=ids.custom_action_name(system.connector, name),
        title="Add a note",
        description="Adds a note",
        input_schema={"type": "object"},
        output_schema=None,
        sha256="ab" * 32,
        is_on=True,
    )
