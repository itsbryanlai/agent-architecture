"""The connections of people's own AI assistants: one contract, against the twin and Postgres."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from agentos.own_assistant_store import (
    CODE,
    REFRESH,
    CodeGrant,
    InMemoryAssistantStore,
    PostgresAssistantStore,
    challenge_of,
)

NOW = datetime(2026, 11, 14, 12, 0, tzinfo=UTC)
CLIENT, CALLBACK, VERIFIER = "c" * 64, "http://localhost:1/cb", "v" * 43
GRANT = CodeGrant(CLIENT, CALLBACK, challenge_of(VERIFIER))


@pytest.fixture
def store(store_pool):
    return InMemoryAssistantStore() if store_pool is None else PostgresAssistantStore(store_pool)


async def connected(store, tenant: str, user: str = "U1", now: datetime = NOW):
    _, code = await store.allow(tenant, user, "Claude", GRANT, now)
    return await store.trade(tenant, CODE, code, CLIENT, now, CALLBACK, VERIFIER)


async def test_a_token_opens_its_own_connection_and_no_other_tenants(store, tenant, other_tenant):
    """Fails if a token is found under another tenant or as another kind, one tenant's people
    are listed or ended by another's, or an uninstall leaves something."""
    mine, theirs = await connected(store, tenant), await connected(store, other_tenant)

    assert await store.holder(tenant, REFRESH, mine.refresh, CLIENT, NOW) == "U1"
    assert await store.holder(tenant, CODE, mine.refresh, CLIENT, NOW) is None
    assert await store.holder(tenant, REFRESH, mine.refresh, "another", NOW) is None
    assert (
        await store.holder(tenant, REFRESH, mine.refresh, CLIENT, mine.connection.expires_at)
        is None
    )
    assert await store.holder(other_tenant, REFRESH, mine.refresh, CLIENT, NOW) is None
    assert (await store.find(tenant, mine.access, NOW)).user_id == "U1"
    assert await store.find(other_tenant, mine.access, NOW) is None
    assert await store.find(tenant, mine.refresh, NOW) is None
    assert await store.trade(tenant, REFRESH, mine.access, CLIENT, NOW) is None
    assert await store.trade(other_tenant, REFRESH, mine.refresh, CLIENT, NOW) is None
    assert not await store.end(other_tenant, "U1", mine.connection.connection_id)
    assert not await store.end(tenant, "U2", mine.connection.connection_id)
    assert [c.connection_id for c in await store.of_person(tenant, "U1", NOW)] == [
        mine.connection.connection_id
    ]

    await store.delete_tenant(tenant)

    assert await store.find(tenant, mine.access, NOW) is None
    assert await store.find(other_tenant, theirs.access, NOW) is not None


async def test_one_refresh_token_sent_twice_at_once_leaves_nothing_alive(store, tenant):
    """Fails if two that hold the same refresh token both go on with it."""
    first = await connected(store, tenant)

    got = await asyncio.gather(
        *(store.trade(tenant, REFRESH, first.refresh, CLIENT, NOW) for _ in range(2))
    )

    [issued] = [g for g in got if g is not None]
    assert await store.find(tenant, issued.access, NOW) is None
    assert not await store.exists(tenant, first.connection.connection_id)


async def test_a_connection_ends_90_days_after_it_was_allowed(store, tenant):
    """Fails if renewing its tokens keeps a connection alive for ever, or a token says it works
    longer than it does."""
    held = await connected(store, tenant)
    for day in (29, 58, 87):
        held = await store.trade(tenant, REFRESH, held.refresh, CLIENT, NOW + timedelta(days=day))
    end = NOW + timedelta(days=90)
    last = await store.trade(tenant, REFRESH, held.refresh, CLIENT, end - timedelta(minutes=10))

    assert last.access_until == end
    assert await store.find(tenant, last.access, end - timedelta(minutes=1)) is not None
    assert await store.find(tenant, last.access, end) is None
    assert await store.trade(tenant, REFRESH, last.refresh, CLIENT, end) is None


async def test_a_removed_persons_connections_end_and_expired_ones_are_dropped(store, tenant):
    """Fails if removing a person ends another's connection, or one that ran out is kept when
    the next is made."""
    mine, theirs = await connected(store, tenant), await connected(store, tenant, "U2")
    await store.end_person(tenant, "U1")
    assert await store.find(tenant, mine.access, NOW) is None
    assert (await store.find(tenant, theirs.access, NOW)).user_id == "U2"

    await store.allow(tenant, "U3", "Claude", GRANT, NOW + timedelta(days=30))

    assert not await store.exists(tenant, theirs.connection.connection_id)
    assert await store.of_person(tenant, "U3", NOW + timedelta(days=30)) == []


async def test_calls_are_counted_by_person_and_minute(store, tenant, other_tenant):
    """Fails if a count carries over to the next minute, another person or another tenant."""
    later = NOW + timedelta(minutes=1)

    counts = [
        await store.count_call(tenant, "U1", NOW),
        await store.count_call(tenant, "U1", NOW + timedelta(seconds=59)),
        await store.count_call(tenant, "U2", NOW),
        await store.count_call(other_tenant, "U1", NOW),
        await store.count_call(tenant, "U1", later),
    ]

    assert counts == [1, 2, 1, 1, 1]
