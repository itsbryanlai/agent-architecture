"""What checks of a draft on an example keep, in memory and in Postgres."""

import asyncio
from dataclasses import replace

import pytest

from agentos import decision_checks as checks
from agentos.agent_store import InMemoryAgentStore, PostgresAgentStore
from agentos.decision_checks import (
    CaseOutcome,
    DecisionCase,
    DecisionRun,
    ExpectedPlace,
    InMemoryDecisionCheckStore,
    PostgresDecisionCheckStore,
)
from tests.helpers.agents import helper_block

PLACES = (
    ExpectedPlace("notion", "a" * 32, "https://www.notion.so/a", "b" * 32),
    ExpectedPlace("drive", "f", "https://docs.google.com/f", found=True),
)
RESULT = CaseOutcome(
    "d" * 64,
    checks.CHECKED,
    ("cap",),
    "0.02",
    ("drive:f",),
    ("notion:x",),
    {"notion:" + "a" * 32: checks.LEFT},
)


@pytest.fixture
def store(store_pool):
    if store_pool is None:
        return InMemoryDecisionCheckStore()
    return PostgresDecisionCheckStore(store_pool)


@pytest.fixture
def agents(store_pool):
    return InMemoryAgentStore() if store_pool is None else PostgresAgentStore(store_pool)


def a_case(tenant: str, case_id: str, version: int = 1) -> DecisionCase:
    return DecisionCase(tenant, "aa", version, case_id, "It moves.", PLACES, created_by="u")


def a_run(tenant: str, run_id: str = "r1", version: int = 1) -> DecisionRun:
    return DecisionRun(tenant, run_id, "aa", version, "u", "a" * 64, ("k1", "k2"), True)


async def test_decisions_are_changed_removed_and_copied_per_version(
    store, agents, tenant: str, other_tenant: str
):
    """Fails if a copy loses a decision or its places, or a change or a removal reaches another
    version or tenant."""
    for t in (tenant, other_tenant):
        await agents.create_agent(t, "aa", helper_block(), "u")
        for case_id in ("k2", "k1"):
            await store.add_case(t, a_case(t, case_id))
    await agents.create_draft(tenant, "aa", "u", from_version=1)
    assert await store.copy_cases(tenant, "aa", 1, 2) == 2

    changed = replace(a_case(tenant, "k1", 2), decision="It stays.", places=PLACES[:1])
    assert await store.change_case(tenant, changed)
    assert not await store.change_case(tenant, a_case(tenant, "gone", 2))
    assert await store.remove_case(tenant, "aa", 2, "k2")
    assert not await store.remove_case(tenant, "aa", 2, "k2")

    [left] = await store.cases(tenant, "aa", 2)
    assert (left.case_id, left.decision, left.places) == ("k1", "It stays.", PLACES[:1])
    for t in (tenant, other_tenant):
        first = await store.cases(t, "aa", 1)
        assert [(c.case_id, c.decision, c.places) for c in first] == [
            ("k2", "It moves.", PLACES),
            ("k1", "It moves.", PLACES),
        ]


async def test_a_result_is_written_once_and_only_while_the_run_goes_on(store, tenant: str):
    """Fails if a repeated step replaces a result by an empty one, or a run that is closed is
    changed or closed again."""
    await store.start_run(tenant, a_run(tenant))
    assert await store.save_result(tenant, "r1", "k1", RESULT)
    assert not await store.save_result(tenant, "r1", "k1", CaseOutcome("d" * 64, checks.CHECKED))
    assert await store.ask_stop(tenant, "r1")
    asked = await store.get_run(tenant, "r1")
    assert (asked.status, asked.stop_asked_at is not None) == (checks.RUNNING, True)

    await store.close_run(tenant, "r1", checks.STOPPED)
    await store.close_run(tenant, "r1", checks.DONE)
    assert not await store.save_result(tenant, "r1", "k2", RESULT)
    assert not await store.ask_stop(tenant, "r1")

    run = await store.get_run(tenant, "r1")
    assert (run.status, run.results) == (checks.STOPPED, {"k1": RESULT})
    assert (run.case_ids, run.approved_reads) == (("k1", "k2"), True)
    assert run.finished_at is not None


async def test_a_version_has_one_running_run(store, tenant: str, other_tenant: str):
    """Fails if two starts at the same moment both spend, or one blocks another version, another
    tenant or the next run."""
    both = [store.start_run(tenant, a_run(tenant, name)) for name in ("r1", "r2")]
    assert sorted(await asyncio.gather(*both)) == [False, True]
    assert await store.start_run(tenant, a_run(tenant, "r3", version=2))
    assert await store.start_run(other_tenant, a_run(other_tenant))

    going = await store.latest_run(tenant, "aa", 1)
    await store.close_run(tenant, going.run_id, checks.DONE)
    assert await store.start_run(tenant, a_run(tenant, "r4"))
    assert (await store.latest_run(tenant, "aa", 1)).run_id == "r4"
