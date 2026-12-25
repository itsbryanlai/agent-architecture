"""The setup conversations' store: one contract, run against the in-memory twin and Postgres."""

from __future__ import annotations

import asyncio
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
    WORKING,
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


async def test_one_request_begins_one_turn(store, mine):
    """Fails if a request that arrives twice stores its message or begins a turn twice."""
    row, began = await store.begin(mine, "r1", {"text": "hi"}, NOW)
    again, began_again = await store.begin(mine, "r1", {"text": "hi"}, NOW)

    assert (row.turn_no, began, again.turn_no, began_again) == (1, True, 1, False)
    assert [m.body for m in await store.messages(mine)] == [{"text": "hi"}]


async def test_a_second_write_under_one_key_returns_the_first(store, mine):
    """Fails if a model step or a tool call that ran twice leaves two messages."""
    await store.begin(mine, "r1", {"text": "hi"}, NOW)

    first = await store.add(mine, 1, ASSISTANT, "s0", {"content": "a"}, NOW)
    second = await store.add(mine, 1, ASSISTANT, "s0", {"content": "b"}, NOW)

    assert first == second
    assert [m.body for m in await store.messages(mine, after=1)] == [{"content": "a"}]


@pytest.mark.parametrize("then", ["ended", "begun-again", "cleared"])
async def test_a_turn_that_is_over_writes_nothing(store, mine, then):
    """Fails if work that outlived its turn still writes, or can end the turn after it."""
    await store.begin(mine, "r1", {"text": "hi"}, NOW)
    if then == "cleared":
        await store.clear(mine, NOW)
    else:
        assert await store.finish(mine, 1, FAILED, NOW)
    if then == "begun-again":
        assert (await store.begin_again(mine, NOW)).turn_no == 2
    before = await store.messages(mine)

    with pytest.raises(TurnMoved):
        await store.add(mine, 1, ASSISTANT, "s1", {"content": "late"}, NOW)
    with pytest.raises(TurnMoved):
        await store.begin_step(mine, 1)
    assert not await store.finish(mine, 1, WAITING, NOW)
    assert await store.messages(mine) == before


async def test_two_messages_of_one_person_at_once_begin_one_turn(store, tenant):
    """Fails if a person who writes about several agents at once has several turns running, is
    not told what to wait for, or another person is held up by it."""
    threads = [SetupThread(tenant, f"agent-{n}", "U1") for n in range(4)]
    threads.append(SetupThread(tenant, "agent-0", "U1", TRY))

    results = await asyncio.gather(
        *(store.begin(t, "r", {"text": "hi"}, NOW) for t in threads), return_exceptions=True
    )

    refused = [r for r in results if isinstance(r, SetupBusy)]
    assert len(refused) == len(threads) - 1
    assert "I'm still working on" in str(refused[0])
    rows = [await store.get(t) for t in threads]
    assert [r.state for r in rows if r is not None] == [WORKING]
    assert (await store.begin(SetupThread(tenant, "agent-0", "U2"), "r", {}, NOW))[1]


async def test_a_turn_that_never_ended_holds_its_person_for_five_minutes(store, tenant, mine):
    """Fails if a turn stuck on one agent keeps its person from writing about any other, or a
    turn that may still run is taken for stuck."""
    other = SetupThread(tenant, "bb", "U1")
    await store.begin(mine, "r1", {"text": "hi"}, NOW)

    with pytest.raises(SetupBusy, match="what you wrote about another agent"):
        await store.begin(other, "r2", {"text": "hi"}, NOW + timedelta(minutes=4, seconds=59))
    row, began = await store.begin(other, "r2", {"text": "hi"}, NOW + timedelta(minutes=5))

    assert (began, row.state, (await store.get(mine)).state) == (True, WORKING, FAILED)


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
        row, _ = await store.begin(thread, "r", {"text": f"t{n}"}, NOW)
        await store.finish(thread, row.turn_no, WAITING, NOW)
        await store.record_spend(thread.tenant_id, thread.member_id, f"k{n}", Decimal(1), NOW)
    read = [[m.body["text"] for m in await store.messages(t)] for t in [mine, *others]]
    assert read == [["t0"], ["t1"], ["t2"], ["t3"], ["t4"]]

    await store.delete_tenant(tenant)

    assert [await store.get(t) for t in [mine, *others[:3]]] == [None] * 4
    assert await store.messages(mine) == []
    assert await store.member_spend(tenant, "U1", NOW) == (0, 0)
    assert len(await store.messages(others[3])) == 1
    assert await store.member_spend(other_tenant, "U1", NOW) == (1, 0)


async def with_card(store, thread) -> None:
    await store.begin(thread, "r1", {"text": "hi"}, NOW)
    card = {"content": "x", "card": {"kind": "k"}}
    await store.add(thread, 1, TOOL, "c1", card, NOW, "t", "c1")
    await store.add(thread, 1, TOOL, "c2", {"content": "x"}, NOW, "t", "c2")


async def test_a_card_clicked_twice_at_once_begins_one_turn(store, mine):
    """Fails if two clicks on a card begin two turns or lose the card's outcome."""
    await with_card(store, mine)
    await store.finish(mine, 1, WAITING, NOW)

    settled = await asyncio.gather(
        *(store.settle_card(mine, "c1", {"choice": "chosen"}, NOW) for _ in range(2))
    )

    assert sorted(row is None for _, row in settled) == [False, True]
    assert (await store.get(mine)).turn_no == 2
    assert (await store.find(mine, "c1")).body["outcome"] == {"choice": "chosen"}


async def test_a_card_used_while_a_turn_runs_waits_unless_a_step_reads_it(store, mine, tenant):
    """Fails if a card used during a turn begins none when no step read its outcome, or one more
    when a step did."""
    await with_card(store, mine)
    _, row = await store.settle_card(mine, "c1", {"choice": "chosen"}, NOW)
    assert row is None
    assert await store.begin_waiting_card(tenant, "U1", NOW) is None  # the turn still runs

    await store.finish(mine, 1, WAITING, NOW)
    thread, row = await store.begin_waiting_card(tenant, "U1", NOW)
    assert (thread, row.turn_no) == (mine, 2)

    third = {"content": "x", "card": {"kind": "k"}}
    await store.add(mine, 2, TOOL, "c3", third, NOW, "t", "c3")
    await store.settle_card(mine, "c3", {"choice": "chosen"}, NOW)
    read = await store.begin_step(mine, 2)
    assert read[-1].body["outcome"] == {"choice": "chosen"}
    await store.finish(mine, 2, WAITING, NOW)
    assert await store.begin_waiting_card(tenant, "U1", NOW) is None


@pytest.mark.parametrize("ref", ["c2", "c9"])
async def test_what_is_no_card_takes_no_outcome(store, mine, ref):
    """Fails if an outcome is put on a tool result that shows no card, or on none."""
    await with_card(store, mine)

    assert await store.settle_card(mine, ref, {"choice": "chosen"}, NOW) is None


async def test_a_conversation_begun_again_never_reuses_a_turn(store, mine):
    """Fails if start again keeps a message or gives an old turn its number back, or a turn that
    was running then and never ended holds its person for more than five minutes."""
    await store.begin(mine, "r1", {"text": "hi"}, NOW)
    await store.clear(mine, NOW)
    assert await store.messages(mine) == []

    row, _ = await store.begin(mine, "r1", {"text": "again"}, NOW + timedelta(minutes=5))

    assert (row.turn_no, row.state) == (3, WORKING)


async def test_starting_again_pays_for_no_second_turn_beside_the_first(store, mine, tenant):
    """Fails if a person can begin a turn while the model call of a conversation they started
    again may still run, or has to wait after it ended."""
    other = SetupThread(tenant, "bb", "U1")
    await store.begin(mine, "r1", {"text": "hi"}, NOW)
    await store.clear(mine, NOW)
    await store.clear(mine, NOW)

    for thread in (mine, other):
        with pytest.raises(SetupBusy, match="You started again while I was still answering"):
            await store.begin(thread, "r2", {"text": "hi"}, NOW)
    await store.finish(mine, 1, WAITING, NOW)

    assert (await store.begin(other, "r2", {"text": "hi"}, NOW))[1]


async def test_a_person_waiting_for_a_card_is_told_so(store, mine):
    """Fails if a person who used a card is told that a message of theirs is being answered."""
    await with_card(store, mine)
    await store.finish(mine, 1, WAITING, NOW)
    await store.settle_card(mine, "c1", {"choice": "chosen"}, NOW)

    with pytest.raises(SetupBusy, match="I'm still working on your last click. "):
        await store.begin(mine, "r2", {"text": "hi"}, NOW)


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
    await store.settle_card(mine, "c1", {"choice": "salary review"}, NOW)

    async with tenant_transaction(store_pool, tenant) as conn:
        cur = await conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE position(%s in body_encrypted) > 0 "
            "OR to_jsonb(m)::text LIKE %s) FROM setup_messages m",
            (b"salary", "%salary%"),
        )
        assert await cur.fetchone() == (2, 0)
