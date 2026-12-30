"""The stores that keep what a conversation, a task or an index needs, one contract each,
run against the in-memory twin and the Postgres store."""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import UTC, date, datetime, timedelta

import pytest

from agentos import ids
from agentos.content_store import InMemoryContentStore, PostgresContentStore, StoredStep
from agentos.knowledge.notion_text import CHUNK_CHARS
from agentos.knowledge.store import (
    InMemoryKnowledgeStore,
    PageSync,
    PostgresKnowledgeStore,
    ScannedPage,
    StorageFull,
)
from agentos.stores import (
    InMemoryExternalWriteStore,
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
    PostgresExternalWriteStore,
    PostgresHistoryStore,
    PostgresIdempotencyStore,
    PostgresTaskLinkStore,
    PostgresToolOutputStore,
    tenant_transaction,
)

NOW = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)


def twin(store_pool, fake, real):
    return fake() if store_pool is None else real(store_pool)


def unit_vector(position: int) -> list[float]:
    return [1.0 if i == position else 0.0 for i in range(1024)]


from agentos.threads import (
    InMemoryOwnerPingStore,
    InMemoryThreadStore,
    PostgresOwnerPingStore,
    PostgresThreadStore,
)


@pytest.fixture
def external_writes(store_pool):
    return twin(store_pool, InMemoryExternalWriteStore, PostgresExternalWriteStore)


@pytest.fixture
def threads(store_pool):
    return twin(store_pool, InMemoryThreadStore, PostgresThreadStore)


@pytest.fixture
def owner_pings(store_pool):
    return twin(store_pool, InMemoryOwnerPingStore, PostgresOwnerPingStore)


@pytest.fixture
def history(store_pool):
    return twin(store_pool, InMemoryHistoryStore, PostgresHistoryStore)


@pytest.fixture
def idempotency(store_pool):
    return twin(store_pool, InMemoryIdempotencyStore, PostgresIdempotencyStore)


@pytest.fixture
def tool_outputs(store_pool):
    return twin(store_pool, InMemoryToolOutputStore, PostgresToolOutputStore)


@pytest.fixture
def content(store_pool):
    return twin(store_pool, InMemoryContentStore, PostgresContentStore)


@pytest.fixture
def task_links(store_pool):
    return twin(store_pool, InMemoryTaskLinkStore, PostgresTaskLinkStore)


@pytest.fixture
def knowledge(store_pool):
    return twin(store_pool, InMemoryKnowledgeStore, PostgresKnowledgeStore)


async def test_history_appends_once_per_step_and_loads_in_order(history, tenant: str):
    """Fails if a repeated step is stored twice, or messages load out of order."""
    first = await history.append(tenant, "c", "s1", "user", [{"type": "text", "text": "hi"}])
    again = await history.append(tenant, "c", "s1", "user", [{"type": "text", "text": "hi"}])
    second = await history.append(tenant, "c", "s2", "assistant", [{"type": "text", "text": "yo"}])
    assert (first, again, second) == (1, 1, 2)
    assert [m["role"] for m in await history.load(tenant, "c")] == ["user", "assistant"]
    assert await history.load(tenant, "other") == []


async def test_a_thread_is_given_a_beginning_only_while_it_has_none(history, tenant: str):
    """Fails if a thread that has begun is given another beginning, or half of one."""
    begin = [
        ("ask", "user", [{"type": "text", "text": "do it"}]),
        ("answer", "assistant", [{"type": "text", "text": "done"}]),
    ]
    await history.append(tenant, "begun", "s1", "user", [{"type": "text", "text": "hi"}])
    assert await history.begin_with(tenant, "begun", begin) is False
    assert len(await history.load(tenant, "begun")) == 1
    assert await history.begin_with(tenant, "new", begin) is True
    assert await history.begin_with(tenant, "new", begin) is False
    await history.append(tenant, "new", "s2", "user", [{"type": "text", "text": "and?"}])
    said = [m["content"][0]["text"] for m in await history.load(tenant, "new")]
    assert said == ["do it", "done", "and?"]


async def test_idempotency_record_keeps_the_first_value(idempotency, tenant: str):
    """Fails if a second write replaces the value an earlier attempt stored."""
    assert await idempotency.get(tenant, "k") is None
    assert await idempotency.put_if_absent(tenant, "k", {"page": "one"}) == {"page": "one"}
    assert await idempotency.put_if_absent(tenant, "k", {"page": "two"}) == {"page": "one"}
    assert await idempotency.get(tenant, "k") == {"page": "one"}


async def test_tool_outputs_keep_the_first_text_and_read_back_by_id(tool_outputs, tenant: str):
    """Fails if a repeated put overwrites a tool output, or a read returns an ID it was not asked for."""
    await tool_outputs.put(tenant, "c", "u1", "first", False)
    await tool_outputs.put(tenant, "c", "u1", "second", True)
    await tool_outputs.put(tenant, "c", "u2", "boom", True)
    got = await tool_outputs.get_many(tenant, "c", ["u1", "u2", "missing"])
    assert got == {"u1": ("first", False), "u2": ("boom", True)}
    assert await tool_outputs.get_many(tenant, "c", []) == {}


async def test_content_store_keeps_the_first_inbound_event_it_is_given_twice(content, tenant: str):
    """Fails if a retried inbound event replaces the stored one."""
    assert await content.put_inbound(tenant, "Ev1", {"text": "first"}) is True
    assert await content.put_inbound(tenant, "Ev1", {"text": "second"}) is False
    assert await content.get_inbound(tenant, "Ev1") == {"text": "first"}
    assert await content.get_inbound(tenant, "Ev2") is None


async def test_content_store_keeps_the_first_reason_for_each_offer(content, tenant: str):
    """Fails if a retried decline replaces the reason it stored, or an offer reads another's."""
    await content.put_reason(tenant, "k1", "n1", "U_DANA", "too expensive")
    await content.put_reason(tenant, "k1", "n1", "U_ERIN", "another reason")
    assert await content.get_reason(tenant, "k1", "n1") == ("U_DANA", "too expensive")
    assert await content.get_reason(tenant, "k1", "n2") is None


async def test_content_store_counts_the_events_that_wait_since(
    content, tenant: str, other_tenant: str
):
    """Fails if a delivered, a just stored or another tenant's event counts as waiting, or an old one does not."""
    await content.put_inbound(tenant, "Ev1", {})
    await content.put_inbound(tenant, "Ev2", {}, delivered=True)
    await content.put_inbound(other_tenant, "Ev3", {})
    now = datetime.now(UTC)
    assert await content.waiting(tenant, now + timedelta(minutes=1)) == 1
    assert await content.waiting(tenant, now - timedelta(minutes=1)) == 0


async def test_content_store_keeps_the_first_model_step_it_is_given_twice(content, tenant: str):
    """Fails if a retried model step replaces the stored one."""
    one = StoredStep("end_turn", [{"type": "text", "text": "a"}], "a")
    two = StoredStep("tool_use", [{"type": "tool_use", "id": "u", "name": "n", "input": {}}])
    assert await content.put_step(tenant, "c", "k", one) == one
    assert await content.put_step(tenant, "c", "k", two) == one
    assert await content.get_step(tenant, "c", "other") is None


async def test_content_store_keeps_the_first_tool_input_it_is_given_twice(content, tenant: str):
    """Fails if a retried tool call replaces the stored input."""
    await content.put_tool_input(tenant, "c", "u1", {"query": "first"})
    await content.put_tool_input(tenant, "c", "u1", {"query": "second"})
    assert await content.get_tool_input(tenant, "c", "u1") == (True, {"query": "first"})
    assert await content.get_tool_input(tenant, "c", "missing") == (False, None)


async def test_content_store_keeps_the_first_draft_of_a_revision_and_stores_the_next(
    content, tenant: str
):
    """Fails if a retry replaces a draft revision, or a new revision is not stored beside it."""
    await content.put_draft(tenant, "t", 1, {"title": "first"})
    await content.put_draft(tenant, "t", 1, {"title": "second"})
    await content.put_draft(tenant, "t", 2, {"title": "edited"})
    assert await content.get_draft(tenant, "t", 1) == {"title": "first"}
    assert await content.get_draft(tenant, "t", 2) == {"title": "edited"}
    assert await content.get_draft(tenant, "t", 3) is None


async def test_undelivered_events_come_oldest_first_and_leave_once_delivered(content, tenant: str):
    """Fails if the relay's queue is out of order, keeps a delivered event, or loses a delay."""
    for event in ("Ev1", "Ev2", "Ev3"):
        await content.put_inbound(tenant, event, {"n": event})
    await content.put_inbound(tenant, "edit:1", {"kind": "edit"}, delivered=True)

    await content.mark_delivered(tenant, "Ev1", NOW)
    await content.delay_inbound(tenant, "Ev2", 3, NOW + timedelta(minutes=1))

    rows = await content.undelivered(tenant, 10)
    assert [r.event_id for r in rows] == ["Ev2", "Ev3"]
    assert (rows[0].attempts, rows[0].next_attempt_at) == (3, NOW + timedelta(minutes=1))
    assert rows[1].attempts == 0


async def test_task_link_keeps_the_first_task_for_a_page(task_links, tenant: str):
    """Fails if a second link replaces the task a page was first linked to."""
    assert await task_links.task_for_page(tenant, "p") is None
    await task_links.link(tenant, "p", "task-1")
    await task_links.link(tenant, "p", "task-2")
    assert await task_links.task_for_page(tenant, "p") == "task-1"


async def seeded_fruit(knowledge, tenant: str, other_tenant: str):
    chunks = [("about apples", unit_vector(0)), ("about pears", unit_vector(1))]
    await knowledge.replace_page(tenant, "s1", "p1", "Fruit", "https://n/p1", "h1", chunks)
    await knowledge.replace_page(tenant, "s2", "p2", "Hidden", "https://n/p2", "h2", chunks[:1])
    await knowledge.replace_page(
        other_tenant, "s1", "p3", "Theirs", "https://n/p3", "h3", chunks[:1]
    )
    return chunks


@pytest.mark.parametrize(
    "scopes",
    [("s1", "s2"), (ids.drive_scope("folder-1"), ids.drive_scope("folder-2"))],
    ids=["notion", "drive"],
)
async def test_knowledge_search_is_scoped_to_the_tenant_and_ordered_by_distance(
    knowledge, tenant: str, other_tenant: str, scopes
):
    """Fails if search ignores scope or tenant (a Drive scope included), returns a scope
    the agent was not granted, or the nearest chunk is not first."""
    granted, other = scopes
    chunks = [("about apples", unit_vector(0)), ("about pears", unit_vector(1))]
    await knowledge.replace_page(tenant, granted, "p1", "Fruit", "https://n/p1", "h1", chunks)
    await knowledge.replace_page(tenant, other, "p2", "Hidden", "https://n/p2", "h2", chunks[:1])
    await knowledge.replace_page(
        other_tenant, granted, "p3", "Theirs", "https://n/p3", "h3", chunks[:1]
    )

    hits = await knowledge.search(tenant, [granted], unit_vector(1), limit=5)
    assert [(h.page_id, h.text) for h in hits] == [("p1", "about pears"), ("p1", "about apples")]
    assert hits[0].distance == pytest.approx(0.0, abs=1e-6)
    assert (hits[0].title, hits[0].url) == ("Fruit", "https://n/p1")
    assert await knowledge.search(tenant, [], unit_vector(1), limit=5) == []
    assert len(await knowledge.search(tenant, [granted, other], unit_vector(0), limit=5)) == 3
    assert [
        h.page_id for h in await knowledge.search(other_tenant, [granted], unit_vector(0), limit=5)
    ] == ["p3"]
    assert await knowledge.search(tenant, ["no-such-scope"], unit_vector(0), limit=5) == []


async def test_reindexing_a_page_replaces_its_chunks_and_details(
    knowledge, tenant: str, other_tenant: str
):
    """Fails if a re-index leaves old chunks, the old hash, or the old title behind."""
    chunks = await seeded_fruit(knowledge, tenant, other_tenant)

    await knowledge.replace_page(tenant, "s1", "p1", "Fruit v2", "https://n/p1", "h1b", chunks[:1])

    assert await knowledge.page_hashes(tenant, "s1") == {"p1": "h1b"}
    assert [h.text for h in await knowledge.search(tenant, ["s1"], unit_vector(1), limit=5)] == [
        "about apples"
    ]
    assert await knowledge.page_meta(tenant, ["s1"], ["p1", "p2"]) == {
        "p1": ("Fruit v2", "https://n/p1")
    }


async def test_a_title_finds_only_pages_in_the_granted_scopes_of_its_tenant(
    knowledge, tenant: str, other_tenant: str
):
    """Fails if a title finds a page outside the given scopes or of another tenant, or misses
    one whose letters differ only in case."""
    chunks = await seeded_fruit(knowledge, tenant, other_tenant)
    await knowledge.replace_page(tenant, "s2", "p9", "Fruit", "https://n/p9", "h9", chunks[:1])
    await knowledge.replace_page(
        other_tenant, "s1", "p8", "Fruit", "https://n/p8", "h8", chunks[:1]
    )

    assert await knowledge.pages_titled(tenant, ["s1"], "fruit") == ["p1"]
    assert sorted(await knowledge.pages_titled(tenant, ["s1", "s2"], "Fruit")) == ["p1", "p9"]
    assert await knowledge.pages_titled(tenant, [], "Fruit") == []


@pytest.mark.parametrize(
    ("limit", "stored"),
    [(5, 1), (None, 0)],
    ids=["room for one more", "a spending cap and no content limit"],
)
async def test_content_past_a_workspaces_limit_is_refused_whole(
    knowledge, store_pool, tenant: str, other_tenant: str, limit, stored
):
    """Fails if two pages stored at once pass the limit together, a capped workspace with no
    limit stores more than it has, a refusal changes the page, or a page can no longer be
    replaced by one of its size."""
    chunks = [("one", unit_vector(0)), ("two", unit_vector(1)), ("three", unit_vector(2))]

    async def store(page: str, count: int, of: str = tenant):
        await knowledge.replace_page(of, "s", page, "T", "u", f"h{count}", chunks[:count])

    await store("held", 2)
    if store_pool is None:
        knowledge.limits[tenant] = limit
    else:
        async with tenant_transaction(store_pool, tenant) as conn:
            await conn.execute(
                "INSERT INTO tenants (tenant_id, slack_team_id, platform_cap_usd,"
                " platform_max_chunks) VALUES (%s, %s, 20, %s)",
                (tenant, f"T-{tenant}", limit),
            )
    await store("theirs", 3, of=other_tenant)

    both = await asyncio.gather(store("a", 1), store("b", 1), return_exceptions=True)
    assert sum(r is None for r in both) == stored
    assert sum(isinstance(r, StorageFull) for r in both) == 2 - stored
    for refused in (store("held", 3), knowledge.check_room(tenant, "s", "held", 3)):
        with pytest.raises(StorageFull):
            await refused
    assert (await knowledge.page_hashes(tenant, "s"))["held"] == "h2"
    await store("held", 2)
    await store("held", 1)
    assert (await knowledge.page_hashes(tenant, "s"))["held"] == "h1"


async def test_a_page_with_no_chunks_counts_toward_a_workspaces_limit(
    knowledge, store_pool, tenant: str
):
    """Fails if pages with no text are stored past the content limit, one already stored can
    no longer be replaced, or a title of any length is kept."""
    if store_pool is None:
        knowledge.limits[tenant] = 1
    else:
        async with tenant_transaction(store_pool, tenant) as conn:
            await conn.execute(
                "INSERT INTO tenants (tenant_id, slack_team_id, platform_max_chunks)"
                " VALUES (%s, %s, 1)",
                (tenant, f"T-{tenant}"),
            )

    async def store(page: str):
        await knowledge.replace_page(tenant, "s", page, "T" * 100_000, "u", "h", [])

    await store("first")
    with pytest.raises(StorageFull):
        await store("second")
    await store("first")

    assert await knowledge.page_hashes(tenant, "s") == {"first": "h"}
    title, _ = (await knowledge.page_meta(tenant, ["s"], ["first"]))["first"]
    assert title == "T" * CHUNK_CHARS


async def test_deleting_pages_and_scopes_leaves_the_other_tenants_alone(
    knowledge, tenant: str, other_tenant: str
):
    """Fails if a delete misses its rows or reaches another tenant's scope."""
    await seeded_fruit(knowledge, tenant, other_tenant)

    assert sorted(await knowledge.scopes(tenant)) == ["s1", "s2"]
    assert await knowledge.delete_pages(tenant, "s1", ["p1", "nope"]) == 1
    assert await knowledge.delete_scope(tenant, "s2") == 1
    assert await knowledge.scopes(tenant) == []
    assert await knowledge.scopes(other_tenant) == ["s1"]


async def test_knowledge_page_state_round_trips_and_touch_updates_it(knowledge, tenant: str):
    """Fails if the sync columns do not survive a store and read, an upsert keeps stale state, or a touch changes chunks."""
    sync = PageSync(
        "m1", "2026-01-01T00:00:00.000Z", "par", ["root", "mid"], ["c1"], ["d1"], ["r1"]
    )
    sync = dataclasses.replace(
        sync,
        too_deep=False,
        bare_headings=["Travel"],
        gaps_edited_time=sync.last_edited_time,
    )
    assert await knowledge.page_state(tenant, "s", "p") is None

    await knowledge.replace_page(tenant, "s", "p", "T", "u", "h1", [("a", unit_vector(0))], sync)
    state = await knowledge.page_state(tenant, "s", "p")
    assert (state.content_hash, state.sync) == ("h1", sync)
    assert state.indexed_at.tzinfo is not None

    newer = dataclasses.replace(
        sync, embed_model="m2", ancestors=["root"], row_page_ids=[], bare_headings=[]
    )
    await knowledge.replace_page(tenant, "s", "p", "T", "u", "h2", [("a", unit_vector(0))], newer)
    assert (await knowledge.page_state(tenant, "s", "p")).sync == newer

    latest = dataclasses.replace(
        newer,
        last_edited_time="2026-02-02T00:00:00.000Z",
        too_deep=None,
        bare_headings=None,
        gaps_edited_time=None,
    )
    await knowledge.touch_page(tenant, "s", "p", "h3", latest)
    await knowledge.touch_page(tenant, "s", "missing", "h", latest)
    state = await knowledge.page_state(tenant, "s", "p")
    assert (state.content_hash, state.sync) == ("h3", latest)
    assert await knowledge.page_state(tenant, "s", "missing") is None
    assert len(await knowledge.search(tenant, ["s"], unit_vector(0), limit=5)) == 1

    await knowledge.replace_page(tenant, "s", "legacy", "T", "u", "h", [])
    assert await knowledge.count_pages_without_model(tenant) == 1


@pytest.mark.parametrize(
    ("scopes", "after", "limit", "expected"),
    [
        (["s1", "s2"], None, 10, [("s1", "a"), ("s1", "titled"), ("s2", "a")]),
        (["s2"], None, 10, [("s2", "a")]),
        ([], None, 10, []),
        (["s1", "s2"], None, 2, [("s1", "a"), ("s1", "titled")]),
        (["s1", "s2"], ("s1", "titled"), 2, [("s2", "a")]),
    ],
    ids=["both scopes", "one scope", "no scopes", "first page", "after the cursor"],
)
async def test_a_scan_gives_the_pages_of_the_given_scopes_in_order(
    knowledge, tenant: str, other_tenant: str, scopes, after, limit, expected
):
    """Fails if a scan shows another tenant's or another scope's page, leaves out one with no
    text or of another embedding model, or skips or repeats a page at the cursor."""
    body = [("T\nbody", unit_vector(0))]
    for owner, scope, page_id, model, chunks in [
        (tenant, "s2", "a", "m2", body),
        (tenant, "s1", "titled", "m1", []),
        (tenant, "s1", "a", "m1", body),
        (tenant, "s3", "b", "m1", body),
        (other_tenant, "s1", "theirs", "m1", body),
    ]:
        await knowledge.replace_page(
            owner, scope, page_id, "T", "u", "h", chunks, PageSync(embed_model=model)
        )

    pages = await knowledge.scan_text(tenant, scopes, after, limit)

    assert [(page.scope, page.page_id) for page in pages] == expected


async def test_a_document_of_two_sources_is_counted_once(knowledge, tenant: str, other_tenant: str):
    """Fails if a page under two granted roots counts twice, or another scope's or tenant's
    counts at all."""
    body = [("T\nbody", unit_vector(0))]
    for owner, scope, page_id in [
        (tenant, "s1", "a"),
        (tenant, "s2", "a"),
        (tenant, "s2", "b"),
        (tenant, "s3", "c"),
        (other_tenant, "s1", "d"),
    ]:
        await knowledge.replace_page(
            owner, scope, page_id, "T", "u", "h", body, PageSync(embed_model="m")
        )

    assert await knowledge.count_documents(tenant, ["s1", "s2"]) == 2


async def test_a_scanned_page_carries_all_its_text_and_what_is_missing_from_it(
    knowledge, tenant: str
):
    """Fails if a page's pieces come out of order, or a scan loses where the page stands, what
    the index left out of it or where a word may have been cut."""
    full = "x" * CHUNK_CHARS
    texts = [f"T › Trips\n{full}", "T › Trips\nend", *(f"T\nline {n}" for n in range(10))]
    sync = PageSync("m", "t", "par", ["root", "par"], too_deep=True, bare_headings=["Visas"])
    sync.gaps_edited_time = "t"
    chunks = [(text, unit_vector(0)) for text in texts]
    await knowledge.replace_page(tenant, "s", "p", "T", "https://n/p", "h", chunks, sync)

    pages = await knowledge.scan_text(tenant, ["s"], None, 10)

    lines = "\n".join(f"line {n}" for n in range(10))
    assert pages == [
        ScannedPage(
            scope="s",
            page_id="p",
            title="T",
            url="https://n/p",
            parent_ref="par",
            ancestors=["root", "par"],
            text=f"Trips\n{full}end\n{lines}",
            word_edges=[len("Trips\n") + CHUNK_CHARS],
            bare_headings=["Visas"],
            too_deep=True,
        )
    ]


@pytest.mark.parametrize(
    ("read_at", "believed"),
    [("edit 2", (True, ["Visas"])), ("edit 1", (None, None)), (None, (None, None))],
    ids=["this edit", "an older edit", "no edit named"],
)
async def test_what_is_missing_from_a_page_is_believed_only_for_the_edit_it_was_read_from(
    knowledge, tenant: str, read_at, believed
):
    """Fails if what the index left out of an older edit of a page is said of the stored one."""
    sync = PageSync("m", "edit 2", too_deep=True, bare_headings=["Visas"], gaps_edited_time=read_at)
    await knowledge.replace_page(tenant, "s", "p", "T", "u", "h", [], sync)

    state = await knowledge.page_state(tenant, "s", "p")
    [page] = await knowledge.scan_text(tenant, ["s"], None, 10)

    assert (state.sync.too_deep, state.sync.bare_headings) == believed
    assert (page.too_deep, page.bare_headings) == believed


async def test_knowledge_insert_stores_every_chunk_of_a_page_in_order(knowledge, tenant: str):
    """Fails if the one multi-row insert drops, reorders or duplicates chunks, or fails for a page without text."""
    chunks = [(f"chunk {n}", unit_vector(n)) for n in range(7)]
    await knowledge.replace_page(tenant, "s", "p", "T", "u", "h", chunks)
    await knowledge.replace_page(tenant, "s", "empty", "T", "u", "h", [])

    hits = await knowledge.search(tenant, ["s"], unit_vector(0), limit=20)

    assert sorted((h.chunk_no, h.text) for h in hits) == [(n, f"chunk {n}") for n in range(7)]
    assert await knowledge.page_state(tenant, "s", "empty") is not None


async def test_knowledge_search_filters_by_model_and_reports_distance_and_position(
    knowledge, tenant: str
):
    """Fails if a search returns chunks of another embedding model, loses a hit's stored position, or reports a wrong distance."""
    old = PageSync(embed_model="old", parent_ref="x", ancestors=["root"])
    new = PageSync(embed_model="new", parent_ref="y", ancestors=["root", "mid"])
    await knowledge.replace_page(
        tenant, "s", "old-page", "Old", "u", "h", [("o", unit_vector(0))], old
    )
    await knowledge.replace_page(
        tenant, "s", "new-page", "New", "u", "h", [("n", unit_vector(1))], new
    )

    only_new = await knowledge.search(tenant, ["s"], unit_vector(0), limit=5, embed_model="new")
    everything = await knowledge.search(tenant, ["s"], unit_vector(0), limit=5)

    assert [(h.page_id, h.parent_ref, h.ancestors) for h in only_new] == [
        ("new-page", "y", ["root", "mid"])
    ]
    assert only_new[0].distance == pytest.approx(1.0, abs=1e-6)
    assert [h.page_id for h in everything] == ["old-page", "new-page"]
    assert everything[0].distance == pytest.approx(0.0, abs=1e-6)
    assert await knowledge.search(tenant, ["s"], unit_vector(0), limit=5, embed_model="none") == []


async def test_knowledge_delete_keeps_pages_stored_since_the_cutoff(knowledge, tenant: str):
    """Fails if a delete with indexed_before removes a page stored after that time, or keeps one stored before it."""
    for page in ("a", "b"):
        await knowledge.replace_page(tenant, "s", page, "T", "u", "h", [])
    past = datetime.now(UTC) - timedelta(hours=1)
    future = datetime.now(UTC) + timedelta(hours=1)

    assert await knowledge.delete_pages(tenant, "s", ["a", "b"], indexed_before=past) == 0
    assert await knowledge.delete_pages(tenant, "s", ["a"], indexed_before=future) == 1
    assert await knowledge.delete_pages(tenant, "s", ["b"]) == 1


async def test_external_writes_lease_busy_takeover_and_first_result_wins(
    external_writes, tenant: str
):
    """Fails if a live lease can be claimed, a take-over forgets the write was issued, a
    second result replaces the first, or a done write can be claimed again."""
    first = await external_writes.claim(tenant, "k", 60)
    assert (first.status, first.issued) == ("claimed", False)
    assert (await external_writes.claim(tenant, "k", 60)).status == "busy"
    assert await external_writes.mark_issued(tenant, "k", first.token, 60) is True
    await external_writes.release(tenant, "k", first.token)
    second = await external_writes.claim(tenant, "k", 60)
    assert (second.status, second.issued) == ("claimed", True)
    assert second.token != first.token
    assert await external_writes.result(tenant, "k") is None
    assert await external_writes.complete(tenant, "k", second.token, "ref-1") == "ref-1"
    assert await external_writes.complete(tenant, "k", second.token, "ref-2") == "ref-1"
    done = await external_writes.claim(tenant, "k", 60)
    assert (done.status, done.result_ref) == ("done", "ref-1")
    assert await external_writes.result(tenant, "k") == "ref-1"


@pytest.mark.parametrize(
    ("steps", "may_be_sent"),
    [
        ((), False),
        (("claim",), True),
        (("claim", "release"), False),
        (("claim", "mark", "release"), True),
        (("claim", "mark", "refused"), False),
        (("claim", "mark", "complete"), True),
    ],
    ids=["no attempt", "a live lease", "ended unsent", "sent, no result", "refused", "done"],
)
async def test_external_writes_tell_whether_an_attempt_may_have_sent(
    external_writes, tenant: str, other_tenant: str, steps, may_be_sent
):
    """Fails if a write that was sent, or may be being sent, reads as never sent, one that ended
    unsent reads as sent, or another tenant's write is counted."""
    token = ""
    for step in steps:
        if step == "claim":
            token = (await external_writes.claim(tenant, "k", 60)).token
        elif step == "mark":
            assert await external_writes.mark_issued(tenant, "k", token, 60)
        elif step == "complete":
            assert await external_writes.complete(tenant, "k", token, "ref") == "ref"
        else:
            await external_writes.release(tenant, "k", token, unsent=step == "refused")

    assert await external_writes.may_be_sent(tenant, "k") is may_be_sent
    assert await external_writes.may_be_sent(other_tenant, "k") is False


async def test_external_writes_ignore_a_token_whose_lease_was_taken_over(
    external_writes, tenant: str
):
    """Fails if an attempt that lost its lease can end the new holder's lease, mark a
    write, or store a result."""
    stale = await external_writes.claim(tenant, "k", 0)  # a lease that is already over
    holder = await external_writes.claim(tenant, "k", 60)
    assert holder.status == "claimed"

    await external_writes.release(tenant, "k", stale.token)
    assert await external_writes.mark_issued(tenant, "k", stale.token, 60) is False
    assert await external_writes.complete(tenant, "k", stale.token, "stale-ref") is None
    assert (
        await external_writes.claim(tenant, "k", 60)
    ).status == "busy"  # the holder's lease stands
    assert await external_writes.mark_issued(tenant, "k", holder.token, 60) is True
    assert await external_writes.complete(tenant, "k", holder.token, "ref") == "ref"


async def test_a_thread_keeps_the_agent_it_was_last_handed_to(
    threads, tenant: str, other_tenant: str
):
    """Fails if a thread forgets its specialist, or one tenant reads another's thread."""
    assert await threads.agent_for(tenant, f"{tenant}:thread:C1:1.0") is None
    await threads.set_agent(tenant, f"{tenant}:thread:C1:1.0", "it-helper", NOW)
    await threads.set_agent(tenant, f"{tenant}:thread:C1:1.0", "hr-helper", NOW + timedelta(days=1))
    assert await threads.agent_for(tenant, f"{tenant}:thread:C1:1.0") == "hr-helper"
    assert await threads.agent_for(other_tenant, f"{tenant}:thread:C1:1.0") is None


async def test_the_owner_is_mentioned_once_a_day_per_agent_place_and_asker(
    owner_pings, tenant: str, other_tenant: str
):
    """Fails if a second refusal on the same UTC day mentions the owner again, or a new day, asker,
    place or tenant is held back by another's mention."""
    day = date(2026, 11, 16)
    assert await owner_pings.claim(tenant, "aa", "C1", "U1", day) is True
    assert await owner_pings.claim(tenant, "aa", "C1", "U1", day) is False
    assert await owner_pings.claim(tenant, "aa", "C1", "U1", day - timedelta(days=1)) is False
    assert await owner_pings.claim(tenant, "aa", "C1", "U2", day) is True
    assert await owner_pings.claim(tenant, "aa", "C2", "U1", day) is True
    assert await owner_pings.claim(tenant, "bb", "C1", "U1", day) is True
    assert await owner_pings.claim(other_tenant, "aa", "C1", "U1", day) is True
    assert await owner_pings.claim(tenant, "aa", "C1", "U1", day + timedelta(days=1)) is True


async def test_consuming_an_inbound_event_leaves_no_content_and_keeps_the_row(content, tenant: str):
    """Fails if an inbound row still holds text or form values once consumed, or loses its IDs."""
    await content.put_inbound(tenant, "Ev1", {"channel": "C", "text": "secret words"})
    await content.put_inbound(
        tenant, "edit:1", {"task_id": "t", "fields": {"title": "secret title"}}, delivered=True
    )
    for event, stub in (("Ev1", {"channel": "C"}), ("edit:1", {"task_id": "t"})):
        await content.consume_inbound(tenant, event, {**stub, "consumed": True}, NOW)

    assert await content.get_inbound(tenant, "Ev1") == {"channel": "C", "consumed": True}
    assert await content.get_inbound(tenant, "edit:1") == {"task_id": "t", "consumed": True}
    assert await content.put_inbound(tenant, "Ev1", {"text": "again"}) is False
