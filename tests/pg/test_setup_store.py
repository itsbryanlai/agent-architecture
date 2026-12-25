"""The setup conversations' store: one contract, run against the in-memory twin and Postgres."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from agentos.setup_errors import SetupBusy, TurnMoved
from agentos.setup_store import (
    ASSISTANT,
    FAILED,
    TOOL,
    TRY,
    WAITING,
    InMemorySetupStore,
    PostgresSetupStore,
    SetupThread,
)
from agentos.stores import tenant_transaction
from tests.helpers.keys import RefreshableKeyStore

NOW = datetime(2026, 11, 14, 12, 0, tzinfo=UTC)


@pytest.fixture
def store(store_pool, tenant: str, other_tenant: str):
    # Nothing is loaded yet: a tenant's key made after start-up is found on first use.
    keys = RefreshableKeyStore({(t, 1): secrets.token_bytes(32) for t in (tenant, other_tenant)})
    return InMemorySetupStore(keys) if store_pool is None else PostgresSetupStore(store_pool, keys)


@pytest.fixture
def mine(tenant: str) -> SetupThread:
    return SetupThread(tenant, "aa", "U1")


async def test_a_turn_begins_once_per_request_and_only_the_running_turn_writes(store, mine):
    """Fails if one request begins two turns, a second message is taken while a turn runs, one
    key stores two messages, or a turn that ended or was replaced still writes."""
    row, began = await store.begin(mine, "r1", {"text": "hi"}, NOW)
    again, began_again = await store.begin(mine, "r1", {"text": "hi"}, NOW)
    assert (row.turn_no, began, again.turn_no, began_again) == (1, True, 1, False)
    with pytest.raises(SetupBusy):
        await store.begin(mine, "r2", {"text": "more"}, NOW)

    first = await store.add(mine, 1, ASSISTANT, "s0", {"content": "a"}, NOW)
    second = await store.add(mine, 1, ASSISTANT, "s0", {"content": "b"}, NOW)
    assert first == second

    assert await store.finish(mine, 1, FAILED, NOW)
    assert not await store.finish(mine, 1, WAITING, NOW)
    with pytest.raises(TurnMoved):
        await store.add(mine, 1, ASSISTANT, "s1", {"content": "late"}, NOW)
    assert (await store.begin_again(mine, NOW)).turn_no == 2
    with pytest.raises(TurnMoved):
        await store.add(mine, 1, ASSISTANT, "s1", {"content": "late"}, NOW)
    assert [m.body for m in await store.messages(mine)] == [{"text": "hi"}, {"content": "a"}]
    assert [m.seq for m in await store.messages(mine, after=1)] == [2]


async def test_a_thread_is_read_only_under_its_whole_key(store, mine, tenant, other_tenant):
    """Fails if a person, an agent, a thread or a tenant reads another's messages, or an
    uninstall leaves the tenant's or takes another tenant's."""
    others = [
        SetupThread(tenant, "aa", "U2"),
        SetupThread(tenant, "bb", "U1"),
        SetupThread(tenant, "aa", "U1", TRY),
        SetupThread(other_tenant, "aa", "U1"),
    ]
    for n, thread in enumerate([mine, *others]):
        await store.begin(thread, "r", {"text": f"t{n}"}, NOW)
        await store.record_spend(thread.tenant_id, thread.member_id, f"k{n}", Decimal(1), NOW)
    read = [[m.body["text"] for m in await store.messages(t)] for t in [mine, *others]]
    assert read == [["t0"], ["t1"], ["t2"], ["t3"], ["t4"]]

    await store.delete_tenant(tenant)

    assert [await store.get(t) for t in [mine, *others[:3]]] == [None] * 4
    assert await store.messages(mine) == []
    assert await store.member_spend(tenant, "U1", NOW) == (0, 0)
    assert len(await store.messages(others[3])) == 1
    assert await store.member_spend(other_tenant, "U1", NOW) == (1, 0)


async def test_a_card_keeps_its_first_outcome_and_clearing_never_reuses_a_turn(store, mine):
    """Fails if a card's outcome is replaced or put on something that is no card, or a
    conversation begun again gives an old turn its number back."""
    await store.begin(mine, "r1", {"text": "hi"}, NOW)
    await store.add(mine, 1, TOOL, "c1", {"content": "x", "card": {"kind": "k"}}, NOW, "t", "c1")
    await store.add(mine, 1, TOOL, "c2", {"content": "x"}, NOW, "t", "c2")

    await store.settle_card(mine, "c1", {"choice": "chosen"})
    await store.settle_card(mine, "c1", {"choice": "declined"})
    no_card = [await store.settle_card(mine, ref, {"choice": "chosen"}) for ref in ("c2", "c9")]

    assert (await store.find(mine, "c1")).body["outcome"] == {"choice": "chosen"}
    assert no_card == [None, None]
    await store.clear(mine, NOW)
    assert await store.messages(mine) == []
    row, _ = await store.begin(mine, "r1", {"text": "again"}, NOW)
    assert row.turn_no == 3


async def test_spend_is_summed_per_person_from_the_start_of_the_month(store, tenant):
    """Fails if a call is counted twice, for another person or from an earlier month, or a
    call without a price is taken for free."""
    start = datetime(2026, 11, 1, tzinfo=UTC)
    for member, key, cost, at in [
        ("U1", "a", Decimal("0.5"), NOW),
        ("U1", "a", Decimal("0.5"), NOW),
        ("U1", "b", None, NOW),
        ("U1", "c", Decimal(9), start - timedelta(seconds=1)),
        ("U2", "d", Decimal(3), NOW),
    ]:
        await store.record_spend(tenant, member, key, cost, at)

    assert await store.member_spend(tenant, "U1", start) == (Decimal("0.5"), 1)


@pytest.mark.parametrize("store_kind", ["real"], indirect=True)
async def test_no_column_holds_what_was_written(store, store_pool, mine, tenant):
    """Fails if a message, a reply or a card's outcome is stored without encryption."""
    await store.begin(mine, "r1", {"text": "salary review"}, NOW)
    body = {"content": "salary review", "card": {"kind": "k"}}
    await store.add(mine, 1, TOOL, "c1", body, NOW, "t", "c1")
    await store.settle_card(mine, "c1", {"choice": "salary review"})

    async with tenant_transaction(store_pool, tenant) as conn:
        cur = await conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE position(%s in body_encrypted) > 0 "
            "OR to_jsonb(m)::text LIKE %s) FROM setup_messages m",
            (b"salary", "%salary%"),
        )
        assert await cur.fetchone() == (2, 0)
