"""What a run that looks for the effects of a decision keeps, in memory and in Postgres."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from agentos import rollout_store as rows
from agentos.decision_thread import Said, Thread
from agentos.finding import (
    READ,
    Change,
    Coverage,
    Decision,
    ListChecked,
    Passage,
    Place,
    SourceChecked,
    Verdict,
)
from agentos.rollout_store import (
    InMemoryRolloutStore,
    ListRead,
    PageKey,
    PostgresRolloutStore,
    Progress,
    Rollout,
    RolloutClosed,
    RolloutPage,
    SourceScanned,
)

NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
LAUNCH = Change("launch", "7 March", "14 March", None, ("7/3",))
DECISION = Decision("The launch moves.", (LAUNCH,), ("the price",))
PASSAGE = Passage("row", "Plan", "Launch | 7 March", 3, "Task | Date")
COVERAGE = Coverage(
    sources=(SourceChecked("notion", "s", "Wiki", READ, documents=2, read_at="2026-12-30"),),
    lists=(ListChecked("l", "Tasks", READ, rows=4, unread_fields=("Total",)),),
    unopened={"moved": 1},
    places={"change": 1},
    not_searchable=(2,),
    cut=("time",),
    other_systems=("Tracker",),
)


@pytest.fixture
def store(store_pool):
    return InMemoryRolloutStore() if store_pool is None else PostgresRolloutStore(store_pool)


def a_run(tenant: str, name: str = "r1", **more) -> Rollout:
    fields = {"state": rows.FINDING, "decision": DECISION, "channel": "C1", "thread_ts": "1.1"}
    return Rollout(tenant, name, "aa", NOW, NOW, **(fields | more))


def a_page(page_id: str, **more) -> RolloutPage:
    return RolloutPage("notion", page_id, **({"via": ("exact",)} | more))


def a_place(page_id: str, position: int = 3, verdict: Verdict = Verdict.CHANGE) -> Place:
    return Place("notion", page_id, position, 1, verdict, "row", "Plan", "x", "7 March", "14 March")


THREAD = Thread("1.2", "channel", (Said("1.1", "U1", "Ann", "It moves."),), left_out=("U9",))
OVER = (rows.DONE, rows.REPLACED, rows.DIED, rows.ENDED)


def a_tag(tenant: str, name: str = "r1", event: str = "Ev1", minutes: int = 0, **more) -> Rollout:
    """A run as a tag begins it, ``minutes`` after the first."""
    at = NOW + timedelta(minutes=minutes)
    fields = {
        "requester_user_id": "ann",
        "channel": "C1",
        "thread_ts": "1.1",
        "event_key": event,
        "asked_text": "What does this affect?",
        "thread": THREAD,
    }
    return Rollout(tenant, name, "aa", at, at, **(fields | more))


async def with_pages(store, tenant: str, *pages: RolloutPage) -> Rollout:
    await store.open(a_run(tenant))
    run = await store.get(tenant, "r1")
    await store.advance(run, Progress(), pages)
    return await store.get(tenant, "r1")


async def test_a_thread_has_one_open_run_and_a_tenant_sees_its_own(store, tenant, other_tenant):
    """Fails if two runs work in one thread, a retried start is refused, a closed run keeps its
    thread, or a tenant reads or blocks another's run."""
    assert await store.open(a_run(tenant)) and await store.open(a_run(tenant))
    assert not await store.open(a_run(tenant, "r2"))
    assert await store.open(a_run(other_tenant, "r3"))
    assert await store.get(other_tenant, "r1") is None

    await store.end(tenant, "r1", rows.REPLACED)

    assert await store.open(a_run(tenant, "r2"))
    assert (await store.get(tenant, "r2")).decision == DECISION


@pytest.mark.parametrize(
    "write",
    [
        lambda store, run: store.step(run.tenant_id, run.rollout_id, NOW),
        lambda store, run: store.advance(run, Progress(scanned=True), [a_page("new")]),
        lambda store, run: store.settle(
            run, a_page("p", state=rows.JUDGED), rows.TO_OPEN, [a_place("p")]
        ),
        lambda store, run: store.past_limit(run, rows.RANK_MEANING),
        lambda store, run: store.end_search(run.tenant_id, run.rollout_id, NOW),
        lambda store, run: store.keep(run, COVERAGE, [a_place("p")], []),
        lambda store, run: store.set_person(run, PageKey("notion", "p"), {"name": "A"}),
    ],
    ids=["step", "advance", "settle", "past_limit", "end_search", "keep", "set_person"],
)
async def test_a_closed_run_takes_no_more_writes(store, tenant, write):
    """Fails if a run that was replaced still changes what it found."""
    run = await with_pages(store, tenant, a_page("p"))
    await store.end(tenant, "r1", rows.REPLACED)

    with pytest.raises(RolloutClosed):
        await write(store, run)

    [page] = await store.pages(tenant, "r1", rows.TO_OPEN, 10)
    assert (page.page_id, page.person) == ("p", None)
    assert await store.places(tenant, "r1") == []


async def test_progress_and_what_was_found_move_together_and_once(store, tenant):
    """Fails if a step that ran twice counts twice, a document found in two ways gets two rows
    or loses one of them, or the progress is not read back as it was stored."""
    before = await with_pages(store, tenant, a_page("p", rank=1, via=("weak",), scopes=("s1",)))
    progress = Progress(
        ("s1", "p"), False, {"s1": SourceScanned(1, 0, 1, 0)}, None, {"l": ListRead(READ, rows=3)}
    )
    again = a_page("p", via=("exact", "list"), list_id="l", scopes=("s2",))

    assert await store.advance(before, progress, [again])
    assert not await store.advance(before, Progress(scanned=True), [a_page("late")])

    [page] = await store.pages(tenant, "r1", rows.TO_OPEN, 10)
    assert (page.rank, page.via, page.scopes) == (0, ("exact", "list", "weak"), ("s1", "s2"))
    assert (await store.get(tenant, "r1")).progress == progress


async def test_a_document_leaves_a_state_once(store, tenant):
    """Fails if a repeated step settles a document again, or its passages come back changed."""
    run = await with_pages(store, tenant, a_page("p"))
    opened = a_page("p", state=rows.TO_JUDGE, passages=(PASSAGE,), keeper={"item": True})

    assert await store.settle(run, opened, rows.TO_OPEN)
    assert not await store.settle(run, a_page("p", state=rows.UNOPENED), rows.TO_OPEN)

    assert await store.pages(tenant, "r1", rows.TO_JUDGE, 10) == [opened]


async def test_the_best_match_comes_first_and_the_rest_is_counted_as_past_the_limit(store, tenant):
    """Fails if a weak match is opened before an exact one, an older edit before a newer, or a
    document past the limit is lost from the counts."""
    run = await with_pages(
        store,
        tenant,
        a_page("weak", rank=1),
        a_page("old", edited="2026-01-01"),
        a_page("new", edited="2026-02-01"),
        a_page("near", rank=2),
        a_page("item", state=rows.TO_SEARCH),
    )

    opened = await store.pages(tenant, "r1", rows.TO_OPEN, 10, rows.RANK_WEAK)
    assert [page.page_id for page in opened] == ["new", "old", "weak"]
    assert await store.past_limit(run, rows.RANK_WEAK) == 3
    counts = {(c.state, c.rank): c.count for c in await store.counts(tenant, "r1")}
    assert counts == {
        (rows.PAST_LIMIT, 0): 2,
        (rows.PAST_LIMIT, 1): 1,
        (rows.TO_OPEN, 2): 1,
        (rows.TO_SEARCH, 0): 1,
    }


async def test_the_end_of_a_search_keeps_its_places_and_no_document_text(store, tenant):
    """Fails if a repeated end replaces what was checked, the text of a document stays, a place
    of a document out of reach is shown, or a person is looked for twice, or looked for or kept
    for a place that stays as it is."""
    run = await with_pages(store, tenant, *(a_page(name) for name in ("p", "gone", "fine")))
    for name, verdict in [("p", "change"), ("gone", "change"), ("fine", "leave")]:
        judged = a_page(name, state=rows.JUDGED, passages=(PASSAGE,), keeper={"users": []})
        await store.settle(run, judged, rows.TO_OPEN, [a_place(name, verdict=Verdict(verdict))])
    await store.end_search(tenant, "r1", NOW)
    with pytest.raises(RolloutClosed):
        await store.advance(run, Progress(), [a_page("late")])
    left = a_place("p", 5, Verdict.NOT_JUDGED)

    first = await store.keep(run, COVERAGE, [left], [PageKey("notion", "gone")])
    second = await store.keep(run, Coverage(), [a_place("p", 9)], [])

    assert first == second == (await store.get(tenant, "r1")).coverage == COVERAGE
    fine = a_place("fine", verdict=Verdict.LEAVE)
    assert await store.places(tenant, "r1") == [fine, a_place("p"), left]
    judged = await store.pages(tenant, "r1", rows.JUDGED, 10)
    assert {page.page_id: (page.passages, page.keeper) for page in judged} == {
        "p": ((), {"users": []}),
        "gone": ((), None),
        "fine": ((), None),
    }

    assert [page.page_id for page in await store.to_name(tenant, "r1", 10)] == ["p"]
    await store.set_person(run, PageKey("notion", "p"), {})
    assert await store.to_name(tenant, "r1", 10) == []


async def test_a_stopped_run_keeps_nothing_of_its_documents_but_which_they_were(
    store, tenant, other_tenant
):
    """Fails if words, places or keepers of a stopped run stay or come back with a late step, or
    another tenant's go."""
    for owner in (tenant, other_tenant):
        run = await with_pages(store, owner, a_page("p"), a_page("q"))
        for name, state in [("p", rows.JUDGED), ("q", rows.TO_JUDGE)]:
            read = a_page(name, state=state, passages=(PASSAGE,), keeper={"users": []})
            await store.settle(run, read, rows.TO_OPEN, [a_place(name)] if name == "p" else [])

    run = await store.end_search(tenant, "r1", NOW)

    await store.stop(tenant, "r1")

    with pytest.raises(RolloutClosed):
        await store.keep(run, COVERAGE, [a_place("q")], [])

    async def kept(owner):
        judged = await store.pages(owner, "r1", rows.JUDGED, 10)
        opened = await store.pages(owner, "r1", rows.TO_JUDGE, 10)
        read = [(page.page_id, page.passages, page.keeper) for page in judged + opened]
        return len(await store.places(owner, "r1")), read

    assert await kept(tenant) == (0, [("p", (), None), ("q", (), None)])
    held = ((PASSAGE,), {"users": []})
    assert await kept(other_tenant) == (1, [("p", *held), ("q", *held)])


async def test_only_an_item_of_a_list_counts_as_an_item_with_deeper_text(store, tenant):
    """Fails if a page outside a list is said to be an item whose text was not all read."""
    item = a_page("item", too_deep=True, list_id="l")
    await with_pages(store, tenant, item, a_page("page", too_deep=True))

    counts = await store.counts(tenant, "r1")

    assert sorted((c.item_too_deep, c.count) for c in counts) == [(False, 1), (True, 1)]


async def test_a_run_notes_that_it_is_alive_and_what_it_cannot_measure(store, tenant):
    """Fails if a working run looks dead, or a cost that could not be stored or
    the version that worked is forgotten."""
    run = await with_pages(store, tenant)
    later = NOW + timedelta(minutes=5)

    await store.step(tenant, "r1", later)
    await store.mark_spend_unknown(run)
    await store.note_version(run, 4)

    run = await store.get(tenant, "r1")
    assert (run.last_step_at, run.spend_unknown, run.agent_version) == (later, True, 4)


# (the state of the run that is there, how the new one differs, what the new one may do, the state
# of the first afterwards)
TAGS = {
    "no run": (None, {}, "started", None),
    "a retried start": (rows.READING, {"name": "r1", "event": "Ev1"}, "started", rows.READING),
    "the same message": (rows.READING, {"event": "Ev1"}, "again", rows.READING),
    "a retried start, over": (rows.ENDED, {"name": "r1", "event": "Ev1"}, "again", rows.ENDED),
    "the same message, over": (rows.ENDED, {"event": "Ev1"}, "again", rows.ENDED),
    "the same person": (rows.READING, {}, "started", rows.REPLACED),
    "somebody else": (rows.READING, {"by": "bob"}, "busy", rows.READING),
    "almost dead": (rows.FINDING, {"by": "bob", "minutes": 34}, "busy", rows.FINDING),
    "dead": (rows.FINDING, {"by": "bob", "minutes": 36}, "started", rows.DIED),
    "waits": (rows.WAITING, {"by": "bob"}, "started", rows.REPLACED),
    "waits for long": (rows.WAITING, {"by": "bob", "minutes": 36}, "started", rows.REPLACED),
    "posts": (rows.POSTING, {"by": "bob"}, "started", rows.POSTING),
    "another thread": (rows.READING, {"thread_ts": "2.1"}, "started", rows.READING),
}


@pytest.mark.parametrize(("there", "new", "outcome", "after"), TAGS.values(), ids=TAGS)
async def test_what_a_new_tag_does_about_the_run_in_its_thread(
    store, tenant, there, new, outcome, after
):
    """Fails if a thread gets two runs that work, a dead or waiting run blocks it, one message
    starts two runs, or a new run ends one that works for somebody else."""
    if there is not None:
        await store.open(a_tag(tenant, state=rows.READING if there == rows.ENDED else there))
    if there == rows.ENDED:
        await store.end(tenant, "r1", rows.ENDED)
    more = {"name": "r2", "event": "Ev2"} | new
    more["requester_user_id"] = more.pop("by", "ann")

    claimed = await store.claim(a_tag(tenant, **more))

    first, second = await store.get(tenant, "r1"), await store.get(tenant, "r2")
    assert claimed.outcome == outcome
    assert (first and first.state) == after
    assert (second is not None) == (outcome == "started" and more["name"] == "r2")
    told_of_the_first = outcome == "busy" or after == rows.REPLACED
    assert (claimed.other and claimed.other.rollout_id) == ("r1" if told_of_the_first else None)


async def test_tags_at_the_same_moment_leave_one_run(store, tenant):
    """Fails if people who tag at once get more than one run, or one of them an error."""
    tags = [a_tag(tenant, f"r{n}", f"Ev{n}", requester_user_id=f"u{n}") for n in range(4)]

    claimed = await asyncio.gather(*map(store.claim, tags))

    assert sorted(one.outcome for one in claimed) == ["busy", "busy", "busy", "started"]


@pytest.mark.parametrize(
    ("state", "after"),
    [
        (rows.READING, {rows.WAITING, rows.FINDING, rows.REPLACED, rows.DIED, rows.ENDED}),
        (rows.WAITING, {rows.FINDING, rows.REPLACED, rows.ENDED}),
        (rows.FINDING, {rows.FOUND, rows.REPLACED, rows.DIED, rows.ENDED}),
        (rows.FOUND, {rows.POSTING, rows.REPLACED, rows.DIED, rows.ENDED}),
        (rows.POSTING, {rows.DONE, rows.ENDED}),
        *((state, set()) for state in OVER),
    ],
)
async def test_a_run_moves_only_where_its_state_leads(store, tenant, state, after):
    """Fails if a run that is over goes on, a step is skipped, or closing a run that is closed
    already raises or changes how it ended."""
    for to in rows.MOVES:
        await store.open(a_tag(tenant, to, to, thread_ts=to, state=state))
        run = await store.get(tenant, to)
        if to in OVER:
            await store.end(tenant, to, to)
        elif to in after:
            await store.move(run, to, NOW, DECISION)
        else:
            with pytest.raises(RolloutClosed):
                await store.move(run, to, NOW)
        assert (await store.get(tenant, to)).state == (to if to in after else state)


async def test_a_thread_is_read_on_from_where_it_was_and_its_words_go(store, tenant):
    """Fails if a page counts twice, the place to go on from is lost, or the words of a thread
    outlive the run."""
    await store.claim(a_tag(tenant))
    run = await store.get(tenant, "r1")
    assert (run.thread, run.asked_text) == (THREAD, "What does this affect?")
    more = Thread("1.2", "channel", (*THREAD.messages, Said("1.15", "U2", "Bo", "Yes.")))

    assert await store.read_on(run, more, "page 2")
    assert not await store.read_on(run, Thread("1.2"), "page 3")

    run = await store.get(tenant, "r1")
    assert (run.thread, run.thread_cursor) == (more, "page 2")
    await store.end(tenant, "r1", rows.ENDED)
    run = await store.get(tenant, "r1")
    assert (run.thread, run.thread_cursor, run.asked_text) == (None, None, "")


async def test_the_documents_asked_for_are_those_of_the_run(store, tenant, other_tenant):
    """Fails if a title of another run or another tenant is shown with a result."""
    for t, name in ((tenant, "r1"), (tenant, "r2"), (other_tenant, "r1")):
        await store.open(a_run(t, name, thread_ts=name))
        run = await store.get(t, name)
        found = [a_page(p, title=f"{t} {name}") for p in ("p1", "p2")]
        await store.advance(run, Progress(), found)

    [page] = await store.documents(tenant, "r1", ["p2", "elsewhere"])

    assert (page.page_id, page.title) == ("p2", f"{tenant} r1")
    assert await store.documents(tenant, "r1", []) == []
