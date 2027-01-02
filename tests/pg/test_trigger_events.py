"""What a look saw, what waits, and which run gets it: one contract, run against the in-memory
twins and the Postgres stores."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from agentos import ids
from agentos import trigger_store as ts
from agentos.stores import InMemoryExternalWriteStore, PostgresExternalWriteStore
from agentos.trigger_store import (
    EventClaim,
    InMemoryTriggerStore,
    PostgresTriggerStore,
    TriggerLimits,
    TriggerRun,
)
from agentos.trigger_watches import (
    LEASE,
    LOOK_EVERY,
    LOOK_GAP,
    InMemoryWatchStore,
    PostgresWatchStore,
    Seen,
    Standing,
    Watched,
)

SINCE = datetime(2026, 12, 28, 0, 0, tzinfo=UTC)
NOW = SINCE + timedelta(hours=1)
LIMITS = TriggerLimits(runs_a_day=24, trigger_usd=Decimal(2), tenant_usd=Decimal(10))
IT = ("it-helper", "tr-0000000a")
LIST = Watched(*IT, "list", SINCE)
OTHER_LIST = replace(LIST, what_sha256="other", since=NOW)
BOT = "bot-1"


@pytest.fixture
def writes(store_pool):
    return (
        InMemoryExternalWriteStore()
        if store_pool is None
        else PostgresExternalWriteStore(store_pool)
    )


@pytest.fixture
def store(store_pool, writes):
    if store_pool is None:
        return InMemoryTriggerStore(writes=writes)
    return PostgresTriggerStore(store_pool)


@pytest.fixture
def watches(store_pool, store):
    return InMemoryWatchStore(store) if store_pool is None else PostgresWatchStore(store_pool)


async def look(watches, tenant, *new: str, before: tuple[str, ...] = (), at=NOW, own=BOT) -> bool:
    """One look that finds these."""
    held = await watches.take(tenant, at)
    assert held is not None
    seen = [Seen(i, True) for i in new] + [Seen(i, False) for i in before]
    return await watches.looked(held, seen, [own], at)


async def claim(store, tenant, key, at=NOW, most=20, what="list", limits=LIMITS):
    run = TriggerRun(tenant, key, *IT, key, 3, "U_ANA", key, at)
    return (await store.claim(run, limits, EventClaim(what, most))).outcome


async def ended(store, tenant, key, outcome=ts.POSTED, at=NOW):
    await store.finish(tenant, key, outcome, None, at)


async def test_only_what_is_new_starts_a_run_and_only_once(store, watches, tenant):
    """Fails if an item from before the watch, one an agent made, or one that was seen already
    starts a run, or a second run of the day is refused."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "a", before=("old", "ours"))
    assert await claim(store, tenant, "one") == ts.STARTED
    assert await store.items(tenant, "one") == ["a"]
    await ended(store, tenant, "one")

    later = NOW + LOOK_EVERY
    await look(watches, tenant, "a", "old", "ours", at=later)
    assert await claim(store, tenant, "none", later) == ts.NO_EVENTS
    assert await store.run(tenant, "none") is None
    await look(watches, tenant, "a", "b", at=later + LOOK_EVERY)
    assert await claim(store, tenant, "two", later + LOOK_EVERY) == ts.STARTED
    assert await store.items(tenant, "two") == ["b"]


async def test_two_attempts_of_a_run_hold_the_same_items(store, watches, tenant):
    """Fails if an attempt that overlaps the first takes more items, or another run gets the same
    ones."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "a", "b", "c")
    outcomes = await asyncio.gather(*(claim(store, tenant, "one", most=2) for _ in range(2)))
    assert sorted(outcomes) == [ts.MINE, ts.STARTED]
    assert await store.items(tenant, "one") == ["a", "b"]
    assert await claim(store, tenant, "two", most=0) == ts.NO_EVENTS
    assert await claim(store, tenant, "two") == ts.STARTED
    assert await store.items(tenant, "two") == ["c"]


async def test_the_oldest_items_go_first(store, watches, tenant):
    """Fails if an item can be passed over again and again by newer ones."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "z")
    await look(watches, tenant, "a", at=NOW + LOOK_EVERY)
    assert await claim(store, tenant, "one", NOW + LOOK_EVERY, most=1) == ts.STARTED
    assert await store.items(tenant, "one") == ["z"]


async def test_two_workers_never_look_at_once(watches, tenant):
    """Fails if two workers get the same look, one that died keeps it for ever, or the one that
    was overtaken still writes what it found."""
    await watches.keep(tenant, [LIST])
    first = await watches.take(tenant, NOW)
    assert await watches.take(tenant, NOW + timedelta(seconds=30)) is None
    late = NOW + LEASE
    second = await watches.take(tenant, late)
    assert second is not None and second.cursor == SINCE
    assert not await watches.looked(first, [Seen("a", True)], [BOT], NOW)
    assert await watches.look_failed(first, late) == 0
    assert await watches.waiting(tenant, late) == {}
    assert await watches.looked(second, [Seen("a", True)], [BOT], late)
    assert await watches.waiting(tenant, late) == {IT: 1}
    assert await watches.take(tenant, late + LOOK_EVERY - timedelta(seconds=1)) is None


async def test_a_look_that_fails_moves_nothing(watches, tenant):
    """Fails if the time a failed or refused look was to cover is skipped by the next one, or
    failures in a row are counted wrong."""
    await watches.keep(tenant, [LIST])
    at, counted = NOW, []
    for _ in range(3):
        counted.append(await watches.look_failed(await watches.take(tenant, at), at))
        at += LOOK_EVERY
    await watches.put_off(await watches.take(tenant, at), at)
    at += LOOK_EVERY
    held = await watches.take(tenant, at)
    assert (counted, held.cursor) == ([1, 2, 3], SINCE)
    await watches.looked(held, [], [BOT], at)
    after = await watches.take(tenant, at + LOOK_EVERY)
    assert after.cursor == at
    assert await watches.look_failed(after, at + LOOK_EVERY) == 1


async def nothing(writes, *key):
    pass


async def under_way(writes, *key):
    await writes.claim(*key, 60)


async def given_up(writes, *key):
    taken = await writes.claim(*key, 60)
    await writes.release(*key, taken.token)


async def answer_lost(writes, *key):
    taken = await writes.claim(*key, 60)
    await writes.mark_issued(*key, taken.token, 60)
    await writes.release(*key, taken.token)


@pytest.mark.parametrize(
    ("outcome", "send", "back"),
    [
        (ts.SKIPPED, nothing, True),
        (ts.FAILED, nothing, True),
        (ts.FAILED, given_up, True),
        (ts.FAILED, under_way, False),
        (ts.FAILED, answer_lost, False),
        (ts.SKIPPED, answer_lost, False),
        (ts.POSTED, nothing, False),
        (ts.SILENT, nothing, False),
    ],
)
async def test_items_wait_again_only_when_nothing_can_have_been_posted(
    store, watches, writes, tenant, outcome, send, back
):
    """Fails if an item is lost with a run that said nothing, or is told of twice because the
    first message may be in Slack."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "a")
    await claim(store, tenant, "one")
    await send(writes, tenant, ids.slack_post_write_key(ids.trigger_answer_key("one")))
    await ended(store, tenant, "one", outcome)
    assert await claim(store, tenant, "two") == (ts.STARTED if back else ts.NO_EVENTS)


async def test_a_run_that_ended_is_not_open_and_gives_nothing_back_twice(store, watches, tenant):
    """Fails if a late attempt may still send for a run that ended, or a second end of it takes
    the items from the run that has them now."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "a")
    await claim(store, tenant, "one")
    assert await store.still_open(tenant, "one")
    assert [r.run_key for r in await store.left_open(tenant, NOW)] == ["one"]
    await ended(store, tenant, "one", ts.FAILED)
    assert not await store.still_open(tenant, "one")
    await claim(store, tenant, "two")
    await ended(store, tenant, "one", ts.FAILED)
    assert await store.items(tenant, "two") == ["a"]
    assert [r.run_key for r in await store.left_open(tenant, NOW)] == ["two"]


async def test_another_list_is_another_watch(store, watches, tenant):
    """Fails if items of the list that was watched before start a run, also when the run that had
    them fails after the change, or the new watch goes on from where the old one was."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "taken")
    await claim(store, tenant, "one")
    await look(watches, tenant, "waits", at=NOW + LOOK_EVERY)
    await watches.keep(tenant, [OTHER_LIST])
    await ended(store, tenant, "one", ts.FAILED)
    assert await watches.waiting(tenant, NOW) == {}
    held = await watches.take(tenant, NOW + LOOK_EVERY)
    assert (held.what_sha256, held.cursor, held.own_ids) == ("other", NOW, {BOT})


async def test_work_that_comes_back_does_not_repeat_what_a_run_had(store, watches, tenant):
    """Fails if removing work and adding it again starts a run for what it posted about, or for
    what waited meanwhile."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "told")
    await claim(store, tenant, "one")
    await ended(store, tenant, "one")
    await look(watches, tenant, "waited", at=NOW + LOOK_EVERY)
    await watches.keep(tenant, [])
    assert await watches.take(tenant, NOW + timedelta(hours=1)) is None

    back = NOW + timedelta(hours=2)
    await watches.keep(tenant, [replace(LIST, since=back)])
    await look(watches, tenant, "told", "new", before=("waited",), at=back)
    await claim(store, tenant, "two", back)
    assert await store.items(tenant, "two") == ["new"]


async def test_a_publish_that_leaves_the_work_alone_changes_nothing(watches, tenant):
    """Fails if the same watch kept again looks at everything from the start or drops what waits."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "a")
    await watches.keep(tenant, [LIST])
    assert await watches.waiting(tenant, NOW) == {IT: 1}
    assert (await watches.take(tenant, NOW + LOOK_EVERY)).cursor == NOW


async def test_our_former_connections_are_remembered(watches, tenant):
    """Fails if a connection made anew forgets who the agents were before, also for a second
    trigger that is added later."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant)
    await look(watches, tenant, at=NOW + LOOK_EVERY, own="bot-2")
    more = Watched("hr-helper", "tr-0000000b", "list", NOW)
    await watches.keep(tenant, [LIST, more])
    looks = [await watches.take(tenant, NOW + 2 * LOOK_EVERY) for _ in range(2)]
    assert [x.own_ids for x in looks] == [{"bot-1", "bot-2"}] * 2


async def test_how_an_agent_s_watches_stand(store, watches, tenant, other_tenant):
    """Fails if the page counts what a run took, what was there before or waited too long, leaves
    out a watch nothing waits for, or counts another agent's or tenant's."""
    quiet = replace(LIST, trigger_id="tr-0000000b")
    await watches.keep(tenant, [LIST, quiet, replace(LIST, agent_id="hr-helper")])
    await watches.keep(other_tenant, [LIST])
    for owner in (other_tenant, tenant):
        while held := await watches.take(owner, NOW):
            if held.trigger_id == quiet.trigger_id:
                await watches.look_failed(held, NOW)
            else:
                await watches.looked(
                    held, [Seen(i, i != "old") for i in ("a", "b", "old")], [], NOW
                )
    await claim(store, tenant, "one", most=1)

    agent, _ = IT
    failing = {quiet.trigger_id: Standing(0, 1)}
    assert await watches.standing(tenant, agent, NOW) == {IT[1]: Standing(1, 0)} | failing
    week = NOW + timedelta(days=7)
    assert await watches.standing(tenant, agent, week) == {IT[1]: Standing(0, 0)} | failing


async def test_an_item_that_waited_a_week_starts_nothing(store, watches, tenant):
    """Fails if an item that waited too long still starts a run, or one that didn't is dropped
    with it."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, "old")
    week = NOW + ts.EVENTS_WAIT
    await look(watches, tenant, "new", at=NOW + timedelta(days=1))
    assert await watches.overdue(tenant, week - timedelta(seconds=1)) == {}
    assert await watches.overdue(tenant, week) == {IT: 1}
    await watches.expire(tenant, *IT, week)
    assert await watches.overdue(tenant, week) == {}
    assert await claim(store, tenant, "one", week) == ts.STARTED
    assert await store.items(tenant, "one") == ["new"]


@pytest.mark.parametrize(
    ("before", "after", "refused"),
    [
        (1, timedelta(minutes=1), None),
        (2, timedelta(hours=11) - timedelta(minutes=1), ts.SPACED),
        (2, timedelta(hours=11), None),
        (4, timedelta(minutes=1), ts.DAY_LIMIT),
    ],
)
async def test_the_second_half_of_the_day_s_runs_is_spread_out(
    store, watches, tenant, before, after, refused
):
    """Fails if a busy list uses up its four runs in the morning, the wait is not what is left of
    the day by the runs left, or asking first says something else than the claim."""
    start = datetime(2026, 12, 28, 2, 0, tzinfo=UTC)  # 22 hours are left
    four = replace(LIMITS, runs_a_day=4)
    await watches.keep(tenant, [LIST])
    await look(watches, tenant, *"abcde")
    for n in range(before):
        assert await claim(store, tenant, f"{n}", start - timedelta(minutes=before - 1 - n), 1) == (
            ts.STARTED
        )
        await ended(store, tenant, f"{n}", at=start)
    at = start + after
    assert await store.refusal(tenant, *IT, four, at) == refused
    assert await claim(store, tenant, "next", at, limits=four) == (refused or ts.STARTED)


async def test_one_tenant_s_items_are_never_another_s(store, watches, tenant, other_tenant):
    """Fails if a tenant takes, counts, expires or deletes what another tenant's look saw."""
    for t in (tenant, other_tenant):
        await watches.keep(t, [LIST])
    await look(watches, tenant, "a")
    await look(watches, other_tenant, "b")
    await watches.expire(other_tenant, *IT, NOW + ts.EVENTS_WAIT)
    await watches.keep(other_tenant, [])
    assert await watches.waiting(tenant, NOW) == {IT: 1}
    assert await claim(store, other_tenant, "theirs") == ts.NO_EVENTS
    assert await claim(store, tenant, "mine") == ts.STARTED
    assert await store.items(other_tenant, "mine") == []
    assert await store.left_open(other_tenant, NOW) == []


async def test_the_first_look_of_a_watch_can_be_told_from_the_later_ones(watches, tenant):
    """Fails if a later look, or the first one after a failure, can't be told from the first,
    which goes by when a file was made."""
    await watches.keep(tenant, [LIST])
    failed = await watches.take(tenant, NOW)
    await watches.look_failed(failed, NOW)
    first = await watches.take(tenant, NOW + LOOK_EVERY)
    assert first.cursor == first.since
    await watches.looked(first, [], [], NOW + LOOK_EVERY)
    later = await watches.take(tenant, NOW + 2 * LOOK_EVERY)
    assert later.cursor != later.since


SECOND = timedelta(seconds=1)


async def due_from(watches, tenant, at) -> bool:
    """True when a look is due at ``at`` and was not a second before."""
    early = await watches.take(tenant, at - SECOND)
    return early is None and await watches.take(tenant, at) is not None


@pytest.mark.parametrize(
    ("asked", "due"),
    [
        (timedelta(seconds=1), LOOK_GAP),
        (timedelta(minutes=1), timedelta(minutes=1)),
        (timedelta(minutes=8), LOOK_EVERY),
    ],
    ids=["right-after-a-look", "between-looks", "after-the-next-look"],
)
async def test_an_asked_look_comes_sooner_and_never_later(watches, tenant, asked, due):
    """Fails if a look that was asked for doesn't come sooner, comes within half a minute of the
    last one, or puts the next one off."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant)
    await watches.ask_sooner(tenant, {"list": NOW + asked})
    assert await due_from(watches, tenant, NOW + due)


@pytest.mark.parametrize(
    ("asked", "due"),
    [
        (-timedelta(minutes=1), LOOK_EVERY),
        (timedelta(seconds=10), LOOK_GAP),
        (timedelta(minutes=1), timedelta(minutes=1)),
        (timedelta(minutes=8), LOOK_EVERY),
    ],
    ids=["before-it-began", "just-after", "a-minute-after", "after-the-next-look"],
)
async def test_a_look_under_way_does_not_forget_what_was_asked(watches, tenant, asked, due):
    """Fails if the end of a look drops a time asked for that it did not cover, or keeps to one
    it did cover."""
    await watches.keep(tenant, [LIST])
    held = await watches.take(tenant, NOW)
    await watches.ask_sooner(tenant, {"list": NOW + asked})
    await watches.looked(held, [], [BOT], NOW)
    assert await due_from(watches, tenant, NOW + due)


async def test_a_time_after_the_next_look_is_kept_for_the_one_after(watches, tenant):
    """Fails if a change that counts only after the next look is looked for five minutes after
    that one, or an earlier time asked for later takes its place."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant)
    late = NOW + LOOK_EVERY + timedelta(minutes=2)
    await watches.ask_sooner(tenant, {"list": late})
    await watches.ask_sooner(tenant, {"list": NOW + LOOK_EVERY + timedelta(minutes=1)})
    await look(watches, tenant, at=NOW + LOOK_EVERY)
    assert await due_from(watches, tenant, late)


async def test_a_burst_is_one_early_look_also_from_two_gateways(watches, tenant):
    """Fails if many events, also handled at once, bring a look within half a minute of the last
    one, also of a look that was put off."""
    await watches.keep(tenant, [LIST])
    await look(watches, tenant)

    async def burst(last):
        asks = (watches.ask_sooner(tenant, {"list": last + k * SECOND}) for k in (1, 2, 3))
        await asyncio.gather(*asks)
        assert await watches.take(tenant, last + LOOK_GAP - SECOND) is None
        return await watches.take(tenant, last + LOOK_GAP)

    early = await burst(NOW)
    await watches.looked(early, [], [BOT], NOW + LOOK_GAP)
    await watches.put_off(await burst(NOW + LOOK_GAP), NOW + 2 * LOOK_GAP)
    assert await burst(NOW + 2 * LOOK_GAP) is not None


async def test_only_the_asked_tenant_s_watches_of_that_list_are_asked(
    watches, tenant, other_tenant
):
    """Fails if asking for one list brings forward another list's watch, or another tenant's
    watch of the same one."""
    elsewhere = replace(LIST, trigger_id="tr-0000000b", what_sha256="other")
    await watches.keep(tenant, [LIST, elsewhere])
    await watches.keep(other_tenant, [LIST])
    for owner in (tenant, tenant, other_tenant):
        await look(watches, owner)
    await watches.ask_sooner(tenant, {"list": NOW + timedelta(minutes=1)})
    at = NOW + timedelta(minutes=1)
    assert await watches.take(other_tenant, at) is None
    assert (await watches.take(tenant, at)).trigger_id == IT[1]
    assert await watches.take(tenant, at) is None


async def test_a_watch_whose_looks_fail_keeps_its_pace(watches, tenant):
    """Fails if events make a source that can't be read be asked more often, and its failure be
    told of after a minute."""
    await watches.keep(tenant, [LIST])
    await watches.look_failed(await watches.take(tenant, NOW), NOW)
    await watches.ask_sooner(tenant, {"list": NOW + timedelta(minutes=1)})
    assert await due_from(watches, tenant, NOW + LOOK_EVERY)
