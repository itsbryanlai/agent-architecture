"""What is kept about a trigger's runs, and which run may start: one contract, run against the
in-memory twin and the Postgres store."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from psycopg_pool import AsyncConnectionPool

from agentos import trigger_store as ts
from agentos.trigger_store import (
    InMemoryTriggerStore,
    PostgresTriggerStore,
    TriggerLimits,
    TriggerRun,
)
from agentos.usage import Adjustment, InMemoryUsageStore, PostgresUsageStore, UsageEvent

NOW = datetime(2026, 12, 28, 1, 0, tzinfo=UTC)
LIMITS = TriggerLimits(runs_a_day=24, trigger_usd=Decimal(2), tenant_usd=Decimal(10))
IT = ("it-helper", "tr-0000000a")
HR = ("hr-helper", "tr-0000000b")


@pytest.fixture
def usage(store_pool):
    return InMemoryUsageStore() if store_pool is None else PostgresUsageStore(store_pool)


@pytest.fixture
def store(store_pool, usage):
    return InMemoryTriggerStore(usage) if store_pool is None else PostgresTriggerStore(store_pool)


@pytest.fixture
async def repricing(store_pool, usage, request):
    """The usage store as the repricing command has it: in Postgres, the owner role."""
    if store_pool is None:
        yield usage
        return
    async with AsyncConnectionPool(request.getfixturevalue("db").owner_url, open=False) as pool:
        yield PostgresUsageStore(pool)


def a_run(tenant: str, key: str, at: datetime = NOW, trigger=IT, **over) -> TriggerRun:
    run = TriggerRun(
        tenant_id=tenant,
        run_key=key,
        agent_id=trigger[0],
        trigger_id=trigger[1],
        event_key=f"event-{key}",
        agent_version=3,
        owner="U_ANA",
        conversation_id=f"{tenant}:{key}",
        started_at=at,
    )
    return replace(run, **over)


async def ran(store, tenant, key, at=NOW, outcome=ts.POSTED, trigger=IT):
    """A run that started at ``at`` and ended a minute later."""
    claim = await store.claim(a_run(tenant, key, at, trigger), LIMITS)
    assert claim.outcome == ts.STARTED
    return await store.finish(tenant, key, outcome, None, at + timedelta(minutes=1))


async def spent(usage, tenant, key, cost, at=NOW, asked_in=None):
    call = UsageEvent(tenant, f"{tenant}:{key}:{at}", "llm", "it-helper", 3, "m", at=at)
    cost = None if cost is None else Decimal(cost)
    root = asked_in and f"{tenant}:{asked_in}"
    call = replace(call, cost=cost, conversation_id=f"{tenant}:{key}", root_conversation_id=root)
    await usage.record(call)
    return call.usage_key


async def test_a_run_starts_once_for_its_event(store, tenant, other_tenant):
    """Fails if a repeated claim starts a second run or loses the first one's row, another run
    does the same day again, or one tenant's run stops another's."""
    run = a_run(tenant, "one")
    first = await store.claim(run, LIMITS)
    again = await store.claim(replace(run, started_at=NOW + timedelta(minutes=5)), LIMITS)
    other = await store.claim(a_run(tenant, "two", event_key=run.event_key), LIMITS)
    theirs = await store.claim(replace(run, tenant_id=other_tenant), LIMITS)
    assert [c.outcome for c in (first, again, other, theirs)] == [
        ts.STARTED,
        ts.MINE,
        ts.ALREADY,
        ts.STARTED,
    ]
    assert again.run == run
    assert await store.run(tenant, "two") is None


@pytest.mark.parametrize(
    ("limits", "cost", "of", "outcome"),
    [
        ({}, "1.99", IT, ts.STARTED),
        ({}, "2", IT, ts.TRIGGER_LIMIT),
        ({}, None, IT, ts.TRIGGER_LIMIT),
        ({}, "9.99", HR, ts.STARTED),
        ({}, "10", HR, ts.TENANT_LIMIT),
        ({}, None, HR, ts.TENANT_LIMIT),
        ({"runs_a_day": 1}, "0", IT, ts.DAY_LIMIT),
        ({"runs_a_day": 1}, "0", HR, ts.STARTED),
    ],
)
async def test_a_reached_limit_stops_the_next_run(store, usage, tenant, limits, cost, of, outcome):
    """Fails if a run starts at or above a limit, a call with no known price counts as free, or
    one trigger's limit stops another's."""
    await ran(store, tenant, "before", trigger=of)
    await spent(usage, tenant, "before", cost)
    claim = await store.claim(
        a_run(tenant, "next", NOW + timedelta(hours=1)), replace(LIMITS, **limits)
    )
    assert claim.outcome == outcome
    assert (await store.run(tenant, "next") is not None) == (outcome == ts.STARTED)


async def test_the_day_limit_starts_again_at_midnight_utc(store, tenant):
    """Fails if yesterday's runs count for today."""
    midnight = datetime(2026, 12, 28, tzinfo=UTC)
    one = replace(LIMITS, runs_a_day=1)
    await ran(store, tenant, "late", midnight - timedelta(minutes=5))
    first = await store.claim(a_run(tenant, "early", midnight), one)
    second = await store.claim(a_run(tenant, "again", midnight + timedelta(minutes=5)), one)
    assert (first.outcome, second.outcome) == (ts.STARTED, ts.DAY_LIMIT)


async def test_a_run_waits_for_one_of_five_places(store, tenant):
    """Fails if a sixth run of a tenant starts beside five others, waiting leaves a row that
    makes it lose its turn, or a run that died an hour ago holds its place for good."""
    for n in range(5):
        assert (await store.claim(a_run(tenant, f"r{n}"), LIMITS)).outcome == ts.STARTED
    sixth = a_run(tenant, "r5", trigger=HR)
    assert (await store.claim(sixth, LIMITS)).outcome == ts.NO_PLACE
    await store.finish(tenant, "r0", ts.SILENT, None, NOW)
    assert (await store.claim(sixth, LIMITS)).outcome == ts.STARTED
    waiting = a_run(tenant, "r6", NOW + timedelta(minutes=59))
    assert (await store.claim(waiting, LIMITS)).outcome == ts.NO_PLACE
    later = replace(waiting, started_at=NOW + timedelta(hours=1))
    assert (await store.claim(later, LIMITS)).outcome == ts.STARTED


@pytest.mark.parametrize(
    ("before", "last", "paused"),
    [
        ([ts.FAILED, ts.FAILED], ts.FAILED, True),
        ([ts.FAILED], ts.FAILED, False),
        ([ts.FAILED, ts.FAILED, ts.POSTED], ts.FAILED, False),
        ([ts.FAILED, ts.FAILED, ts.SILENT], ts.FAILED, False),
        ([ts.FAILED, ts.FAILED, ts.SKIPPED], ts.FAILED, True),
        ([ts.FAILED, ts.FAILED], ts.SKIPPED, False),
    ],
)
async def test_the_third_failure_in_a_row_pauses(store, tenant, before, last, paused):
    """Fails if a trigger that keeps failing goes on, a success doesn't start the count again, a
    skipped run counts, or a repeated finish counts twice or says something else."""
    for n, outcome in enumerate(before):
        await ran(store, tenant, f"r{n}", outcome=outcome)
    ended = await ran(store, tenant, "last", outcome=last)
    repeated = await store.finish(tenant, "last", last, None, NOW + timedelta(hours=1))
    assert ended == repeated == ts.Finished(last, paused)
    claim = await store.claim(a_run(tenant, "next"), LIMITS)
    assert claim.outcome == (ts.PAUSED if paused else ts.STARTED)


async def test_a_posted_run_stays_posted(store, tenant, other_tenant):
    """Fails if a failure after the answer was sent counts as a failed run, the message is not
    found as this run's, or another tenant finds it."""
    await store.claim(a_run(tenant, "one"), LIMITS)
    await store.record_posted(tenant, "one", "C_IT", "17.5")
    await store.record_posted(tenant, "one", "C_IT", "18.5")
    ended = await store.finish(tenant, "one", ts.FAILED, "audit", NOW)
    assert ended == ts.Finished(ts.POSTED, False)
    assert (await store.state(tenant, *IT)).failures == 0
    found = await store.posted_at(tenant, "C_IT", "17.5")
    assert found == a_run(
        tenant, "one", finished_at=NOW, outcome=ts.POSTED, channel="C_IT", message_ts="17.5"
    )
    assert await store.posted_at(tenant, "C_IT", "18.5") is None
    assert await store.posted_at(other_tenant, "C_IT", "17.5") is None


@pytest.mark.parametrize("given_up", [ts.FAILED, ts.SKIPPED])
async def test_an_answer_that_arrives_after_the_run_was_given_up_counts_as_posted(
    store, tenant, given_up
):
    """Fails if a send that was slower than its run stays a failure that counts, its message is
    nobody's, or it takes back a pause the owner was told about."""
    for n in range(2):
        await ran(store, tenant, f"r{n}", outcome=ts.FAILED)
    await ran(store, tenant, "slow", outcome=given_up)
    paused = (await store.state(tenant, *IT)).paused_reason
    await store.record_posted(tenant, "slow", "C_IT", "17.5")
    found = await store.posted_at(tenant, "C_IT", "17.5")
    assert found is not None and (found.run_key, found.outcome) == ("slow", ts.POSTED)
    state = await store.state(tenant, *IT)
    assert (state.failures, state.paused_reason) == (0, paused)
    assert paused == (ts.KEPT_FAILING if given_up == ts.FAILED else None)


async def test_a_refused_run_is_kept_and_counts_for_nothing(store, tenant, other_tenant):
    """Fails if the page can't say why a run was refused, a refused run uses up the day's runs or
    a place, or refusing twice changes what is kept."""
    refused = a_run(tenant, "refused")
    await store.skip(refused, "late")
    await store.skip(replace(refused, started_at=NOW + timedelta(minutes=5)), "paused")
    assert await store.run(tenant, "refused") == replace(
        refused, finished_at=NOW, outcome=ts.SKIPPED, reason="late"
    )
    claim = await store.claim(a_run(tenant, "next"), replace(LIMITS, runs_a_day=1))
    assert claim.outcome == ts.STARTED
    assert await store.owners(tenant, ["refused", "gone"]) == {"refused": "U_ANA"}
    assert await store.owners(other_tenant, ["refused"]) == {}


async def test_a_paused_trigger_runs_again_when_it_is_resumed(store, tenant, other_tenant):
    """Fails if a second pause replaces the first reason, a pause reaches another trigger or
    tenant, or failures from before a resume pause it early."""
    for n in range(2):
        await ran(store, tenant, f"r{n}", outcome=ts.FAILED)
    assert await store.pause(tenant, *IT, "person", NOW, by="U_ANA")
    assert not await store.pause(tenant, *IT, "owner_left", NOW + timedelta(hours=1))
    state = await store.state(tenant, *IT)
    assert (state.paused_reason, state.paused_at, state.paused_by) == ("person", NOW, "U_ANA")
    claims = [
        await store.claim(run, LIMITS)
        for run in (a_run(tenant, "x"), a_run(tenant, "y", trigger=HR), a_run(other_tenant, "x"))
    ]
    assert [c.outcome for c in claims] == [ts.PAUSED, ts.STARTED, ts.STARTED]
    assert await store.resume(tenant, *IT)
    assert not await store.resume(tenant, *IT)
    assert await ran(store, tenant, "x", outcome=ts.FAILED) == ts.Finished(ts.FAILED, False)


async def test_a_month_the_owner_was_told_about_is_kept(store, tenant):
    """Fails if the owner is told of a reached limit again after a resume."""
    assert (await store.state(tenant, *IT)).told_limit_month is None
    await store.record_limit_told(tenant, *IT, "2026-12")
    await store.pause(tenant, *IT, "person", NOW)
    await store.resume(tenant, *IT)
    assert (await store.state(tenant, *IT)).told_limit_month == "2026-12"


async def test_the_months_cost_is_read_from_the_runs_conversations(
    store, usage, repricing, tenant, other_tenant
):
    """Fails if a conversation nobody started by schedule, another trigger's, another month's or
    another tenant's cost is counted, or a price that came later is not."""
    start = datetime(2026, 12, 1, tzinfo=UTC)
    await ran(store, tenant, "over-midnight", start - timedelta(minutes=5))
    await ran(store, tenant, "it")
    await ran(store, tenant, "hr", trigger=HR)
    await ran(store, other_tenant, "it")
    await spent(usage, tenant, "over-midnight", "0.50", start - timedelta(minutes=4))
    await spent(usage, tenant, "over-midnight", "0.25", start)
    unpriced = await spent(usage, tenant, "it", None)
    await spent(usage, tenant, "hr", "1")
    await spent(usage, tenant, "a-person-asked", "7")
    await spent(usage, other_tenant, "it", "9")

    assert await store.month_spend(tenant, NOW, IT) == ts.TriggerSpend(Decimal("0.25"), 1)
    await repricing.adjust(tenant, [Adjustment(unpriced, Decimal("0.05"), "m", start.date())])
    assert await store.month_spend(tenant, NOW, IT) == ts.TriggerSpend(Decimal("0.30"), 0)
    assert await store.month_spend(tenant, NOW) == ts.TriggerSpend(Decimal("1.30"), 0)


async def test_what_an_asked_agent_spends_counts_once_for_the_run(
    store, usage, tenant, other_tenant
):
    """Fails if the agent a run asks can pass the run's limit, its cost counts twice or for
    another run, or one whose cost is not known is taken for free."""
    await ran(store, tenant, "it")
    await ran(store, tenant, "hr", trigger=HR)
    await spent(usage, tenant, "asked", "1.50", asked_in="it")
    await spent(usage, tenant, "a-person-s", "7", asked_in="a-person-asked")
    await spent(usage, other_tenant, "asked", "9", asked_in="it")
    assert await store.month_spend(tenant, NOW, IT) == ts.TriggerSpend(Decimal("1.50"), 0)
    assert await store.month_spend(tenant, NOW, HR) == ts.TriggerSpend(Decimal(0), 0)
    assert await store.month_spend(tenant, NOW) == ts.TriggerSpend(Decimal("1.50"), 0)

    await spent(usage, tenant, "asked", "0.50", NOW + timedelta(minutes=1), asked_in="it")
    assert (await store.claim(a_run(tenant, "next"), LIMITS)).outcome == ts.TRIGGER_LIMIT
    await spent(usage, tenant, "asked-too", None, asked_in="hr")
    assert await store.month_spend(tenant, NOW, HR) == ts.TriggerSpend(Decimal(0), 1)


async def test_who_set_up_the_work_an_agent_was_asked_in(store, usage, tenant, other_tenant):
    """Fails if what an asked agent did can't be led back to who set it up, or leads to
    somebody of another tenant or to a person's own question."""
    claim = await store.claim(replace(a_run(tenant, "it"), conversation_id="it"), LIMITS)
    assert claim.outcome == ts.STARTED
    for number, where in enumerate(("it", "a-person-asked")):
        call = UsageEvent(tenant, f"k{number}", "llm", "handbook", 1, "m", at=NOW)
        asked = {"conversation_id": f"asked-{where}", "root_conversation_id": where}
        await usage.record(replace(call, **asked))
        await usage.record(replace(call, usage_key=f"more{number}", **asked))

    keys = ["it", "asked-it", "asked-a-person-asked"]
    assert await store.owners(tenant, keys) == {"it": "U_ANA", "asked-it": "U_ANA"}
    assert await store.owners(other_tenant, keys) == {}


async def test_spend_that_could_not_be_recorded_stops_the_next_run(store, tenant):
    """Fails if a paid call that left no usage row is taken for free."""
    await ran(store, tenant, "one")
    await store.mark_spend_unknown(tenant, "one")
    claim = await store.claim(a_run(tenant, "two"), LIMITS)
    assert claim.outcome == ts.TRIGGER_LIMIT


async def test_the_newest_runs_of_each_trigger_come_first(store, tenant, other_tenant):
    """Fails if a list on the page is in another order, too long, or another trigger's or
    tenant's, or one trigger's runs take the place of another's."""
    for n in range(3):
        await ran(store, tenant, f"r{n}", NOW + timedelta(days=n))
    await ran(store, tenant, "hr", NOW + timedelta(days=9), trigger=HR)
    await ran(store, other_tenant, "theirs", NOW + timedelta(days=9))
    agent, it = IT
    second = "tr-0000000c"
    await ran(store, tenant, "second", NOW + timedelta(days=9), trigger=(agent, second))
    found = await store.runs(tenant, agent, [it, second, "tr-0000000d"], limit=2)
    keys = {trigger: [r.run_key for r in runs] for trigger, runs in found.items()}
    assert keys == {it: ["r2", "r1"], second: ["second"]}


async def test_the_states_of_one_agent_s_triggers(store, tenant, other_tenant):
    """Fails if the page is given another agent's or tenant's pause, or misses one of its own."""
    agent, it = IT
    await store.pause(tenant, agent, it, ts.BY_PERSON, NOW, by="U_OWNER")
    await store.pause(tenant, agent, "tr-0000000c", ts.KEPT_FAILING, NOW)
    await store.pause(tenant, "another-agent", it, ts.KEPT_FAILING, NOW)
    await store.pause(other_tenant, agent, "tr-0000000d", ts.KEPT_FAILING, NOW)
    states = await store.states(tenant, agent)
    assert {t: (s.paused_reason, s.paused_by) for t, s in states.items()} == {
        it: (ts.BY_PERSON, "U_OWNER"),
        "tr-0000000c": (ts.KEPT_FAILING, None),
    }


@pytest.mark.parametrize(
    ("same_event", "refused"), [(True, ts.ALREADY), (False, ts.NO_PLACE)], ids=["event", "place"]
)
async def test_two_claims_at_once_get_one_start(pool, tenant, same_event, refused):
    """Fails if two workers that claim at the same moment both start: for one day's run, or for
    the last free place."""
    store = PostgresTriggerStore(pool)
    for n in range(4):
        await store.claim(a_run(tenant, f"r{n}", trigger=HR), LIMITS)
    event = {"event_key": "one-day"} if same_event else {}
    claims = await asyncio.gather(
        *(store.claim(a_run(tenant, key, **event), LIMITS) for key in ("a", "b"))
    )
    assert sorted(c.outcome for c in claims) == sorted([ts.STARTED, refused])
