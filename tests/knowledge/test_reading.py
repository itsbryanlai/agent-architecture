"""Content is read when it is chosen, by the worker's pass, and deleted when nothing wants it."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.client import WorkflowExecutionStatus
from temporalio.exceptions import ApplicationError

from agentos import ids
from agentos.agent_store import AgentVersionRecord, InMemoryAgentStore, seeded_agent_store
from agentos.config import ConfigError, parse_agents_config
from agentos.connectors.notion import FakeNotionAPI, text_block
from agentos.grant_picks import InMemoryGrantPickStore, PickedObject
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.indexing import IndexActivities
from agentos.knowledge.reading import ScopeReading
from agentos.knowledge.reads import InMemoryKnowledgeReadStore, KnowledgeRead
from agentos.knowledge.store import InMemoryKnowledgeStore
from agentos.knowledge.wanted import wanted_scopes
from agentos.schedules import refresh_schedules_once
from agentos.slack_client import FakeSlack
from agentos.switches import CONNECTOR, NOTION
from agentos.tenants import TenantRegistry, runtime_for
from agentos.workflows import INDEX_TIMEOUT
from agentos.workflows.indexing import IndexSummary
from tests.conftest import ROOT_A, ROOT_B, TENANT, knowledge_agents_dict
from tests.helpers.drive import DRIVE_FOLDER, DRIVE_SCOPE, template_grant_block
from tests.helpers.knowledge import (
    SCOPE_A,
    SCOPE_B,
    FakeRunClient,
    FakeScheduleClient,
    search,
)

ROOT_C = "cccccccc-0000-0000-0000-000000000001"
SCOPE_C = ids.knowledge_scope(ROOT_C)
RUN_A = ids.index_workflow_id(TENANT, SCOPE_A)
RUNNING = WorkflowExecutionStatus.RUNNING
COMPLETED = WorkflowExecutionStatus.COMPLETED


class Clock:
    def __init__(self):
        self.now = datetime.now(UTC)

    def __call__(self):
        return self.now


def config(*helpers):
    """The knowledge tenant, with only the named agents keeping their page grants."""
    raw = knowledge_agents_dict()
    for agent_id, agent in raw["agents"].items():
        if agent_id not in helpers:
            agent["grants"]["notion"]["pages"] = []
    return parse_agents_config(raw)


def block(pages=(), drive=None):
    definition = knowledge_agents_dict()["agents"]["it-helper"]
    definition["grants"]["notion"]["pages"] = [{"id": p, "name": "Wiki"} for p in pages]
    if drive:
        definition["grants"]["drive"] = drive
    return definition


async def draft(agents, picks, pages, picked=False, agent_id="draft-helper"):
    await agents.create_agent(TENANT, agent_id, block(pages), "U_OWNER")
    if picked:
        chosen = [PickedObject(page, "page") for page in pages]
        await picks.record(TENANT, agent_id, chosen, "U_OWNER", datetime.now(UTC))


async def step(reading, client, agents, cfg, picks=None):
    picks = picks or InMemoryGrantPickStore()

    async def reread(cfg):
        return await wanted_scopes(agents, picks, cfg, reading.clock())

    await reading.run(client, [(cfg, await reread(cfg))], reread)


def new_reading():
    return ScopeReading(InMemoryKnowledgeStore(), InMemoryKnowledgeReadStore(), Clock())


async def keep_page(knowledge, scope, page_id="p1"):
    await knowledge.replace_page(TENANT, scope, page_id, "T", "u", "h", [])


@pytest.mark.parametrize(
    ("grants", "status", "picked", "age_days", "expected"),
    [
        ({"pages": [ROOT_A]}, "published", False, 0, {SCOPE_A}),
        ({"pages": [ROOT_A]}, "draft", True, 0, {SCOPE_A}),
        ({"pages": [ROOT_A]}, "draft", False, 0, set()),
        ({"pages": [ROOT_A]}, "pending", True, 0, {SCOPE_A}),
        (
            {"drive": {"folders": [{"id": DRIVE_FOLDER, "name": "Team folder"}]}},
            "draft",
            False,
            0,
            {DRIVE_SCOPE},
        ),
        ({"drive": {"templates": [template_grant_block()]}}, "draft", False, 0, set()),
        ({"pages": [ROOT_A]}, "draft", True, 8, set()),
    ],
    ids=[
        "published-typed",
        "draft-picked",
        "draft-typed",
        "pending-picked",
        "drive-draft",
        "template",
        "stale-draft",
    ],
)
async def test_which_scopes_are_wanted(grants, status, picked, age_days, expected):
    """Fails if a scope is read that should not be (a typed ID, a template, a stale draft) or
    one that should be is left out."""
    agents, picks = InMemoryAgentStore(), InMemoryGrantPickStore()
    definition = block(grants.get("pages", ()), grants.get("drive"))
    await agents.create_agent(TENANT, "aa", definition, "U_OWNER")
    if picked:
        chosen = [PickedObject(ROOT_A, "page")]
        await picks.record(TENANT, "aa", chosen, "U_OWNER", datetime.now(UTC))
    if status != "draft":
        await agents.submit(TENANT, "aa", 1, "U_OWNER")
    if status == "published":
        await agents.publish(TENANT, "aa", 1, "U_ADMIN")

    now = datetime.now(UTC) + timedelta(days=age_days)
    wanted = await wanted_scopes(agents, picks, config(), now)

    assert wanted.scopes() == expected


@pytest.mark.parametrize(
    ("status", "outcome", "state", "failed", "error"),
    [
        (COMPLETED, IndexSummary(3, 3, 0, 0, failed=1), "done", 1, None),
        (COMPLETED, IndexSummary(1, 0, 1, 0, root_gone=True), "failed", 0, "root_gone"),
        (WorkflowExecutionStatus.FAILED, "ConnectorOff", "failed", 0, "ConnectorOff"),
        (WorkflowExecutionStatus.TIMED_OUT, None, "failed", 0, "timed_out"),
        (WorkflowExecutionStatus.TERMINATED, None, "failed", 0, "terminated"),
        (COMPLETED, IndexSummary(1, 0, 0, 0, deferred=1), "failed", 0, "budget"),
    ],
    ids=["completed", "root-gone", "failed", "timed-out", "terminated", "budget"],
)
async def test_a_wanted_scope_is_started_once_and_its_end_recorded(
    status, outcome, state, failed, error
):
    """Fails if a scope is started on every pass, started again after it ended, or its end
    is recorded wrongly."""
    reading, client = new_reading(), FakeRunClient()
    cfg = config("it-helper")
    agents = seeded_agent_store(cfg)
    await step(reading, client, agents, cfg)
    await step(reading, client, agents, cfg)
    assert client.started == [RUN_A]

    client.end(RUN_A, status, outcome)
    await step(reading, client, agents, cfg)
    await step(reading, client, agents, cfg)

    row = (await reading.reads.all(TENANT))[SCOPE_A]
    assert (row.state, row.failed_items, row.error) == (state, failed, error)
    assert client.started == [RUN_A]


async def test_a_run_temporal_does_not_know_is_started_again():
    """Fails if a scope whose run vanished stays 'reading' for ever."""
    reading, client = new_reading(), FakeRunClient()
    cfg = config("it-helper")
    agents = seeded_agent_store(cfg)
    await step(reading, client, agents, cfg)
    client.runs.clear()

    await step(reading, client, agents, cfg)

    assert client.started == [RUN_A, RUN_A]


async def test_a_restarted_worker_does_not_start_a_second_run():
    """Fails if a worker restart during a read starts the scope's run again."""
    reading, client = new_reading(), FakeRunClient()
    cfg = config("it-helper")
    agents = seeded_agent_store(cfg)
    await step(reading, client, agents, cfg)

    restarted = ScopeReading(reading.knowledge, reading.reads, reading.clock)
    await step(restarted, client, agents, cfg)

    assert client.started == [RUN_A]


async def test_a_deploy_records_published_content_already_stored_without_reading_it():
    """Fails if the first pass after a deploy reads every published scope again."""
    reading, client = new_reading(), FakeRunClient()
    cfg = config("it-helper", "hr-helper")
    await keep_page(reading.knowledge, SCOPE_A)

    await step(reading, client, seeded_agent_store(cfg), cfg)

    assert client.started == [ids.index_workflow_id(TENANT, SCOPE_B)]
    assert (await reading.reads.all(TENANT))[SCOPE_A].state == "done"


async def test_unused_content_is_deleted_only_once_no_run_can_still_store_it():
    """Fails if a scope nothing wants is deleted while an activity or its run may still be
    going, or is never deleted."""
    reading, client = new_reading(), FakeRunClient()
    agents = seeded_agent_store(config("it-helper"))
    await step(reading, client, agents, config("it-helper"))
    await keep_page(reading.knowledge, SCOPE_A)
    agents = seeded_agent_store(config())

    # No run is going that the pass can see, but a scheduled one's activity may be.
    client.end(RUN_A, COMPLETED, IndexSummary(1, 1, 0, 0))
    await step(reading, client, agents, config())
    assert await reading.knowledge.scopes(TENANT) == [SCOPE_A]
    client.end(RUN_A, RUNNING)
    reading.clock.now += INDEX_TIMEOUT
    await step(reading, client, agents, config())
    assert await reading.knowledge.scopes(TENANT) == [SCOPE_A]

    client.end(RUN_A, COMPLETED, IndexSummary(1, 1, 0, 0))
    await step(reading, client, agents, config())

    assert await reading.knowledge.scopes(TENANT) == []
    assert await reading.reads.all(TENANT) == {}


class BothClient(FakeRunClient, FakeScheduleClient):
    def __init__(self):
        FakeRunClient.__init__(self)
        FakeScheduleClient.__init__(self)


@pytest.mark.parametrize("broken", ["open_versions", "published_all", "for_tenant"])
async def test_nothing_is_deleted_when_the_grants_cannot_be_read(broken, monkeypatch):
    """Fails if a failed read of the grants is treated as nothing being wanted."""
    reading, client = new_reading(), BothClient()
    cfg = config("it-helper")
    agents, picks = seeded_agent_store(cfg), InMemoryGrantPickStore()
    await draft(agents, picks, [ROOT_C], picked=True)
    registry = TenantRegistry({TENANT: runtime_for(cfg, FakeSlack(), FakeNotionAPI())})
    await refresh_schedules_once(client, registry, agents, {}, picks, reading)
    await keep_page(reading.knowledge, SCOPE_A)
    client.end(RUN_A, COMPLETED, IndexSummary(1, 1, 0, 0))
    agents.set_published_unchecked(TENANT, "it-helper", None)
    await refresh_schedules_once(client, registry, agents, {}, picks, reading)
    reading.clock.now += INDEX_TIMEOUT
    target = picks if broken == "for_tenant" else agents

    async def fail(*args, **kwargs):
        raise ConnectionError("database is down")

    with monkeypatch.context() as patch:
        patch.setattr(target, broken, fail)
        await refresh_schedules_once(client, registry, agents, {}, picks, reading)
    assert await reading.knowledge.scopes(TENANT) == [SCOPE_A]

    # The same pass with the read working does delete what nothing wants.
    await refresh_schedules_once(client, registry, agents, {}, picks, reading)
    assert await reading.knowledge.scopes(TENANT) == []


def activities(agents, picks, knowledge, notion, cfg, slack=None, reads=None):
    registry = TenantRegistry({TENANT: runtime_for(cfg, slack, notion)})
    return IndexActivities(registry, knowledge, FakeEmbedder(), agents, picks=picks, reads=reads)


@pytest.mark.parametrize("picked", [False, True], ids=["typed", "chosen"])
async def test_indexing_reads_a_draft_page_only_when_it_was_chosen(picked):
    """Fails if the indexing activity reads a page typed into a draft and never chosen, or
    refuses a chosen one."""
    agents, picks = InMemoryAgentStore(), InMemoryGrantPickStore()
    await draft(agents, picks, [ROOT_C], picked=picked)
    notion, knowledge = FakeNotionAPI(), InMemoryKnowledgeStore()
    notion.add_page_tree(ROOT_C, {"title": "Ops", "blocks": []})
    acts = activities(agents, picks, knowledge, notion, config())
    calls = len(notion.calls)

    if picked:
        await acts.sync_pages(TENANT, SCOPE_C, [ROOT_C], [""])
        assert await knowledge.scopes(TENANT) == [SCOPE_C]
    else:
        with pytest.raises(ApplicationError) as err:
            await acts.sync_pages(TENANT, SCOPE_C, [ROOT_C], [""])
        assert (err.value.type, len(notion.calls)) == ("ScopeNotGranted", calls)


async def test_a_later_run_that_reads_a_failed_scope_marks_it_read():
    """Fails if a scope the first run could not read still says so after a run read it."""
    cfg = config("it-helper")
    knowledge, reads = InMemoryKnowledgeStore(), InMemoryKnowledgeReadStore()
    reading, client = ScopeReading(knowledge, reads, Clock()), FakeRunClient()
    agents = seeded_agent_store(cfg)
    await step(reading, client, agents, cfg)
    client.end(RUN_A, WorkflowExecutionStatus.TIMED_OUT)
    await step(reading, client, agents, cfg)
    await keep_page(knowledge, SCOPE_A, "p1")
    acts = activities(agents, None, knowledge, FakeNotionAPI(), cfg, reads=reads)

    await acts.prune_scope(TENANT, SCOPE_A, ["p1"])

    assert (await reads.all(TENANT))[SCOPE_A].state == "done"


async def test_a_gone_root_only_a_draft_wants_messages_nobody_until_it_is_published():
    """Fails if admins are messaged about a page only a draft wants, or the owner is never
    told once a published agent relies on it."""
    agents, picks = InMemoryAgentStore(), InMemoryGrantPickStore()
    await draft(agents, picks, [ROOT_C], picked=True)
    slack = FakeSlack()
    cfg = config()
    acts = activities(agents, picks, InMemoryKnowledgeStore(), FakeNotionAPI(), cfg, slack)

    await acts.prune_scope(TENANT, SCOPE_C, [], "2026-11-01T03:00:00+00:00", True)
    assert slack.messages == []
    await agents.submit(TENANT, "draft-helper", 1, "U_OWNER")
    await agents.publish(TENANT, "draft-helper", 1, "U_ADMIN")
    await acts.prune_scope(TENANT, SCOPE_C, [], "2026-11-02T03:00:00+00:00", True)

    assert len(slack.messages) == 1


@pytest.mark.parametrize("off", [False, True], ids=["read", "switched-off"])
async def test_a_real_run_is_followed_to_its_end(kharness, off):
    """Fails if the pass cannot read a real run's summary or failure from Temporal."""
    h = kharness
    if off:
        await h.switches.switch_off(TENANT, CONNECTOR, NOTION, "U_ADMIN", datetime.now(UTC))
    reading = ScopeReading(h.knowledge, InMemoryKnowledgeReadStore())
    cfg = config("it-helper")
    agents = h.agent_store
    agents.set_published_unchecked(TENANT, "hr-helper", block())
    await step(reading, h.client, agents, cfg)
    handle = h.client.get_workflow_handle(RUN_A)
    try:
        await handle.result()
    except Exception:  # noqa: BLE001 - the failed row is the assertion
        assert off

    await step(reading, h.client, agents, cfg)

    row = (await reading.reads.all(TENANT))[SCOPE_A]
    assert (row.state, row.error) == (("failed", "ConnectorOff") if off else ("done", None))


async def test_content_read_for_a_draft_is_not_found_by_a_published_agent(kharness):
    """Fails if an answer of a published agent without the grant can use content that was
    read for another agent's draft."""
    h = kharness
    picks = InMemoryGrantPickStore()
    await draft(h.agent_store, picks, [ROOT_C], picked=True)
    h.notion.add_page_tree(
        ROOT_C, {"title": "Ops", "blocks": [text_block("paragraph", "zebra enclosure code")]}
    )
    acts = activities(h.agent_store, picks, h.knowledge, h.notion, h.agents)
    await acts.sync_pages(TENANT, SCOPE_C, [ROOT_C], [""])
    await acts.sync_pages(TENANT, SCOPE_B, [ROOT_B], [""])
    assert await h.knowledge.scopes(TENANT) == sorted([SCOPE_B, SCOPE_C])

    output, _ = await search(h, "hr-helper", "parental leave zebra enclosure code")

    assert "zebra" not in output
    assert "HR wiki" in output


@pytest.mark.parametrize("broken", [False, True], ids=["readable", "unreadable"])
async def test_an_unreadable_draft_stops_neither_the_tenants_reads_nor_is_followed_by_deletes(
    broken, monkeypatch
):
    """Fails if one version that no longer parses stops the tenant's published reads, or
    content is deleted while that version's grants are unknown."""
    reading, client = new_reading(), BothClient()
    cfg = config("it-helper", "hr-helper")
    agents = seeded_agent_store(cfg)
    registry = TenantRegistry({TENANT: runtime_for(cfg, FakeSlack(), FakeNotionAPI())})
    await agents.create_agent(TENANT, "old-helper", block(), "U_OWNER")
    if broken:
        parse = AgentVersionRecord.agent

        def newer_rules(record):
            """Stored under rules this code no longer accepts."""
            if record.agent_id == "old-helper":
                raise ConfigError("unknown field")
            return parse(record)

        monkeypatch.setattr(AgentVersionRecord, "agent", newer_rules)
    await refresh_schedules_once(client, registry, agents, {}, None, reading)
    await keep_page(reading.knowledge, SCOPE_A)
    client.end(RUN_A, COMPLETED, IndexSummary(1, 1, 0, 0))
    agents.set_published_unchecked(TENANT, "it-helper", None)

    for _ in range(2):
        await refresh_schedules_once(client, registry, agents, {}, None, reading)
        reading.clock.now += INDEX_TIMEOUT

    assert await reading.knowledge.scopes(TENANT) == ([SCOPE_A] if broken else [])
    assert ids.index_workflow_id(TENANT, SCOPE_B) in client.started


async def test_a_published_scope_is_read_without_looking_at_open_versions(monkeypatch):
    """Fails if the grant check of a published scope depends on the drafts being readable."""
    cfg = config("it-helper")
    agents, knowledge = seeded_agent_store(cfg), InMemoryKnowledgeStore()
    notion = FakeNotionAPI()
    notion.add_page_tree(ROOT_A, {"title": "IT", "blocks": []})

    async def fail(*args, **kwargs):
        raise ConnectionError("database is down")

    monkeypatch.setattr(agents, "open_versions", fail)

    await activities(agents, None, knowledge, notion, cfg).sync_pages(
        TENANT, SCOPE_A, [ROOT_A], [""]
    )

    assert await knowledge.scopes(TENANT) == [SCOPE_A]


async def test_reads_in_progress_are_limited_and_the_tenants_take_turns():
    """Fails if more than 5 scopes of a tenant or 20 in all are reading at once, or the
    first tenants' long lists keep the others from ever starting."""
    reading, client = new_reading(), FakeRunClient()
    agents, picks = InMemoryAgentStore(), InMemoryGrantPickStore()
    tenants = [f"t{n:02d}" for n in range(25)]
    folders = [{"id": f"folder-{n:04d}", "name": "f"} for n in range(7)]
    for tenant in tenants:
        await agents.create_agent(tenant, "aa", block(drive={"folders": folders}), "U")

    async def reread(cfg):
        return await wanted_scopes(agents, picks, cfg, reading.clock())

    async def one_pass():
        configs = [replace(config(), tenant_id=tenant) for tenant in tenants]
        await reading.run(client, [(c, await reread(c)) for c in configs], reread)
        going = {}
        for tenant in tenants:
            rows = await reading.reads.all(tenant)
            going[tenant] = sum(row.state == "reading" for row in rows.values())
        return going

    first = await one_pass()
    assert sum(first.values()) == 20 and await one_pass() == first
    for workflow_id in list(client.runs):
        client.end(workflow_id, COMPLETED, IndexSummary(1, 1, 0, 0))
    second = await one_pass()

    assert sum(second.values()) == 20
    assert all(first[tenant] or second[tenant] for tenant in tenants)

    alone = ScopeReading(InMemoryKnowledgeStore(), InMemoryKnowledgeReadStore(), reading.clock)
    one = replace(config(), tenant_id=tenants[0])
    await alone.run(client, [(one, await reread(one))], reread)
    assert len(await alone.reads.all(tenants[0])) == 5


async def test_a_later_run_clears_the_count_of_unread_pages():
    """Fails if a scope still says a page could not be read after a later run read them."""
    cfg = config("it-helper")
    knowledge, reads = InMemoryKnowledgeStore(), InMemoryKnowledgeReadStore()
    at = datetime.now(UTC)
    await reads.put(KnowledgeRead(TENANT, SCOPE_A, "notion", "done", at, at, 1))
    await keep_page(knowledge, SCOPE_A, "p1")
    acts = activities(seeded_agent_store(cfg), None, knowledge, FakeNotionAPI(), cfg, reads=reads)

    await acts.prune_scope(TENANT, SCOPE_A, ["p1"])

    assert (await reads.all(TENANT))[SCOPE_A].failed_items == 0


async def test_content_published_after_the_pass_looked_is_not_deleted():
    """Fails if a scope published between the pass's read of the grants and the delete loses
    its stored pages."""
    reading, client = new_reading(), FakeRunClient()
    cfg, none = config("it-helper"), config()
    agents, picks = seeded_agent_store(cfg), InMemoryGrantPickStore()
    await step(reading, client, agents, cfg)
    await keep_page(reading.knowledge, SCOPE_A)
    client.end(RUN_A, COMPLETED, IndexSummary(1, 1, 0, 0))
    stale = await wanted_scopes(seeded_agent_store(none), picks, none, reading.clock())

    async def published_now(cfg):
        return await wanted_scopes(agents, picks, cfg, reading.clock())

    for _ in range(2):
        await reading.run(client, [(cfg, stale)], published_now)
        reading.clock.now += INDEX_TIMEOUT

    assert await reading.knowledge.scopes(TENANT) == [SCOPE_A]
