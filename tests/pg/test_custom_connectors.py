"""The systems a tenant connected itself: one store contract for the in-memory twin and the real
Postgres store, and the renewal of a sign-in by two processes at once over each."""

from __future__ import annotations

import asyncio
import dataclasses
import secrets

import pytest

from agentos.audit import InMemoryAuditStore, PostgresAuditStore
from agentos.connectors.mcp_client import OutsideTool
from agentos.credentials import InMemoryCredentialStore, PostgresCredentialStore, TenantCredentials
from agentos.custom_connectors import (
    READ,
    InMemoryCustomConnectorStore,
    NameTaken,
    Pause,
    PostgresCustomConnectorStore,
    Why,
)
from agentos.custom_systems import CustomSystems, ToolStopped
from agentos.custom_tools import definition_sha256
from agentos.unit_of_work import InMemoryUnitOfWork, PostgresUnitOfWork
from tests.helpers.console_harness import Clock
from tests.helpers.custom_systems import CALLBACK, NOW, a_system, a_tool
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.mcp_server import URL, McpServer, tool
from tests.helpers.sign_in_site import OUR_DOCUMENT, SignInSite


@pytest.fixture
def store(store_pool):
    if store_pool is None:
        return InMemoryCustomConnectorStore()
    return PostgresCustomConnectorStore(store_pool)


async def test_a_tenants_systems_are_its_own(store, tenant: str, other_tenant: str):
    """Fails if a tenant reads, changes or removes another tenant's system or its tools, or two
    tenants can't connect the same one."""
    mine, theirs = a_system(tenant), a_system(other_tenant, "Theirs")
    for system in (mine, theirs):
        await store.save(system)
        await store.save_tool(a_tool(system))
    also_mine = a_system(tenant, "Boards", "2")
    await store.save(also_mine)

    assert await store.all(tenant) == [also_mine, mine]
    assert await store.get(tenant, mine.connector) == mine
    assert await store.delete(tenant, mine.connector) is True
    assert await store.delete(tenant, mine.connector) is False
    assert await store.all(tenant) == [also_mine]
    assert await store.tools(tenant, mine.connector) == []
    assert await store.get(other_tenant, theirs.connector) == theirs
    assert await store.tools(other_tenant, theirs.connector) == [a_tool(theirs)]


async def test_what_is_on_is_read_with_its_system_for_one_tenant(store, tenant, other_tenant):
    """Fails if a tenant is given another's tools or one that is off, a paused one is left out,
    or a tool the system dropped can't be deleted alone."""
    mine, boards, theirs = (
        a_system(tenant),
        a_system(tenant, "Boards", "2"),
        a_system(other_tenant),
    )
    for system in (mine, boards, theirs):
        await store.save(system)
        await store.save_tool(a_tool(system))
    off = dataclasses.replace(a_tool(mine, "read_note"), is_on=False)
    paused = dataclasses.replace(a_tool(mine, "find_note"), paused=Pause(Why.GONE, NOW))
    for row in (off, paused):
        await store.save_tool(row)

    assert await store.tools_on(tenant) == [
        (boards, a_tool(boards)),
        (mine, a_tool(mine)),
        (mine, paused),
    ]
    await store.delete_tool(a_tool(mine))
    assert await store.tools(tenant, mine.connector) == [paused, off]
    assert await store.tools_on(other_tenant) == [(theirs, a_tool(theirs))]


async def test_a_system_saved_again_keeps_its_tools(store, tenant: str):
    """Fails if a new sign-in or a new name loses what an admin decided about the tools, or a
    tool saved again keeps its old review."""
    system = a_system(tenant)
    await store.save(system)
    now = OutsideTool("add_note", "Add", "Says more", {"type": "object"}, {"readOnlyHint": True})
    paused = dataclasses.replace(
        a_tool(system),
        effect=READ,
        paused=Pause(Why.CHANGED, NOW, now, definition_sha256(now)),
    )
    await store.save_tool(a_tool(system))
    await store.save_tool(paused)
    changed = dataclasses.replace(
        system, name="Our notes", issuer=None, token_endpoint=None, client_id=None
    )

    await store.save(changed)

    assert await store.all(tenant) == [changed]
    assert await store.tools(tenant, system.connector) == [paused]


@pytest.mark.parametrize(
    "name",
    ["Notes", " notes ", "NOTES", "No\u200btes", "\uff2eotes", "N\u00adotes\ufeff"],
    ids=["same", "spaces", "capitals", "zero-width", "wide-letter", "soft-hyphen"],
)
async def test_two_systems_of_a_tenant_can_not_look_alike(store, tenant: str, name: str):
    """Fails if a second system gets a name that reads the same as the first one's."""
    await store.save(a_system(tenant))
    with pytest.raises(NameTaken):
        await store.save(a_system(tenant, name, "2"))
    assert len(await store.all(tenant)) == 1


async def test_one_at_a_time_may_renew_a_sign_in(store, tenant: str):
    """Fails if two hold the lease at once, one lets go of another's, or a holder that died
    keeps it for ever."""
    connector = a_system(tenant).connector
    assert await store.take_lease(tenant, connector, "nobody", 60) is False  # no such system
    await store.save(a_system(tenant))

    assert await store.take_lease(tenant, connector, "a", 60) is True
    await store.drop_lease(tenant, connector, "b")
    assert await store.take_lease(tenant, connector, "b", 60) is False
    await store.drop_lease(tenant, connector, "a")
    assert await store.take_lease(tenant, connector, "b", 0) is True
    assert await store.take_lease(tenant, connector, "a", 60) is True


async def test_two_processes_renew_a_sign_in_once(store, store_pool, tenant: str):
    """Fails if two calls at once each use up the refresh token, or the one that waits is given
    the old token or an error."""
    kept = InMemoryCredentialStore() if store_pool is None else PostgresCredentialStore(store_pool)
    uow = InMemoryUnitOfWork(store, kept) if store_pool is None else PostgresUnitOfWork(store_pool)
    keys = RefreshableKeyStore({(tenant, 1): secrets.token_bytes(32)})
    await keys.refresh()
    credentials, clock = TenantCredentials(kept, keys), Clock()
    waiting, renewed = asyncio.Event(), asyncio.Event()

    async def nap(_: float) -> None:
        waiting.set()
        await renewed.wait()

    async def the_other_waits() -> None:
        await waiting.wait()

    async with SignInSite([tool()], clients={OUR_DOCUMENT: {"redirect_uris": [CALLBACK]}}) as site:
        one, other = (
            CustomSystems(store, credentials, site.http(), uow=uow, clock=clock, sleep=nap)
            for _ in "ab"
        )
        trip = await one.leave(tenant, await one.find(tenant, URL), CALLBACK, OUR_DOCUMENT)
        code = site.person_signs_in(trip.url("a-state"))["code"]
        arrived = await one.arrive(tenant, trip, code)
        async with uow.begin(tenant) as conn:
            system = (await one.save(tenant, "U1", arrived, conn)).system
        site.asked.clear()
        site.before = {"/token": the_other_waits}
        clock.advance(hours=1)

        first = asyncio.create_task(one.access_token(tenant, system.connector))
        first.add_done_callback(lambda _: renewed.set())
        while not site.asked:
            await asyncio.sleep(0)
        second = await other.access_token(tenant, system.connector)

        assert second == await first
        assert second in site.let_in
        assert len(site.requests("/token")) == 1
        async with uow.begin(tenant) as conn:
            ended = await one.remove(system, conn)
        await one.end(tenant, ended)
        assert (await store.all(tenant), site.let_in) == ([], set())


async def test_two_looks_at_once_pause_a_tool_once(store, store_pool, tenant: str):
    """Fails if two calls that both see a changed tool record it twice, or either gets it."""
    log = InMemoryAuditStore() if store_pool is None else PostgresAuditStore(store_pool)
    stores = (store, log)
    uow = InMemoryUnitOfWork(*stores) if store_pool is None else PostgresUnitOfWork(store_pool)
    keys = RefreshableKeyStore({(tenant, 1): secrets.token_bytes(32)})
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)
    system = dataclasses.replace(
        a_system(tenant), address=URL, issuer=None, token_endpoint=None, client_id=None
    )
    await store.save(system)
    await store.save_tool(a_tool(system))
    both_asked = asyncio.Barrier(2)

    async with McpServer([tool()]) as site:

        async def together(writer: asyncio.StreamWriter) -> None:
            answer = site.usual_answer()
            await both_asked.wait()
            await answer(writer)

        site.instead = {"tools/list": together}
        calls = [
            CustomSystems(store, credentials, site.http(), audit=log, uow=uow).check(
                tenant, system.connector, a_tool(system).action
            )
            for _ in "ab"
        ]
        got = await asyncio.gather(*calls, return_exceptions=True)

    assert [type(one) for one in got] == [ToolStopped, ToolStopped]
    events = await log.list(tenant)
    assert [event.tool for event in events] == ["system_tool_paused"]


async def test_a_pause_and_its_record_are_stored_together_or_not_at_all(
    store, store_pool, tenant: str, monkeypatch
):
    """Fails if a tool is paused without a record of it, or recorded as paused while it can be
    called, when the database gives up between the two."""
    log = InMemoryAuditStore() if store_pool is None else PostgresAuditStore(store_pool)
    uow = InMemoryUnitOfWork(store, log) if store_pool is None else PostgresUnitOfWork(store_pool)
    keys = RefreshableKeyStore({(tenant, 1): secrets.token_bytes(32)})
    await keys.refresh()
    credentials = TenantCredentials(InMemoryCredentialStore(), keys)
    system = dataclasses.replace(
        a_system(tenant), address=URL, issuer=None, token_endpoint=None, client_id=None
    )
    await store.save(system)
    await store.save_tool(a_tool(system))
    record = log.record

    async def recorded_and_lost(event, conn=None):
        await record(event, conn=conn)
        raise ConnectionError("the database went away")

    async with McpServer([tool()]) as site:
        systems = CustomSystems(store, credentials, site.http(), audit=log, uow=uow)
        look = (tenant, system.connector, a_tool(system).action)
        monkeypatch.setattr(log, "record", recorded_and_lost)
        with pytest.raises(ConnectionError):
            await systems.check(*look)
        [row] = await store.tools(tenant, system.connector)
        assert (row.paused, await log.list(tenant)) == (None, [])

        monkeypatch.setattr(log, "record", record)
        with pytest.raises(ToolStopped):
            await systems.check(*look)
        [row] = await store.tools(tenant, system.connector)
        events = [event.tool for event in await log.list(tenant)]
        assert (row.paused.why, events) == (Why.CHANGED, ["system_tool_paused"])
