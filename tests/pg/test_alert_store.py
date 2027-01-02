"""The alert store, one contract over the in-memory twin and Postgres, and two posters on it."""

import asyncio
from datetime import timedelta

import pytest

from agentos.alerts import CLAIM_FOR, Found, InMemoryAlertStore, PostgresAlertStore
from agentos.config import AlertChannel
from agentos.slack_client import SlackHistoryUnavailable
from tests.helpers.alerts import FAULT, OTHER_FAULT, START, AlertWorld

LATER = START + timedelta(minutes=5)


@pytest.fixture
def alert_store(store_pool):
    return InMemoryAlertStore() if store_pool is None else PostgresAlertStore(store_pool)


async def test_a_report_opens_what_it_names_and_closes_what_it_does_not_keep(
    alert_store, tenant: str, other_tenant: str
):
    """Fails if a repeated report moves the time a fault opened or loses its new counts, or a close touches a kept fault, another kind or another tenant."""

    async def rows(of: str):
        return [(r.key, r.is_open, r.changed_at, r.ids) for r in await alert_store.list(of)]

    both = {FAULT.key, OTHER_FAULT.key}
    await alert_store.report(tenant, "k", [FAULT, OTHER_FAULT], both, START)
    await alert_store.report(tenant, "z", [FAULT], {FAULT.key}, START)
    await alert_store.report(other_tenant, "k", [OTHER_FAULT], {OTHER_FAULT.key}, START)

    counted = Found(FAULT.key, {"connector": "drive", "tenants": "2"})
    await alert_store.report(tenant, "k", [counted], None, LATER)
    await alert_store.report(tenant, "k", [], {FAULT.key}, LATER)

    assert await rows(tenant) == [
        ("drive", True, START, counted.ids),
        ("notion", False, LATER, OTHER_FAULT.ids),
        ("drive", True, START, FAULT.ids),
    ]
    assert await rows(other_tenant) == [("notion", True, START, OTHER_FAULT.ids)]


async def test_a_step_is_claimed_by_one_and_recorded_only_while_the_claim_is_held(
    alert_store, tenant: str
):
    """Fails if two hold one row, a stale read is claimed or deleted, a claim never runs out, or one that ran out still records."""
    await alert_store.report(tenant, "k", [FAULT], None, START)
    (row,) = await alert_store.list(tenant)
    first = await alert_store.claim(tenant, row, "open", LATER, START)
    assert await alert_store.claim(tenant, row, "open", LATER, START) is None
    assert await alert_store.claim(tenant, first, "open", LATER, START) is None

    after = START + CLAIM_FOR
    second = await alert_store.claim(tenant, first, "open", LATER, after)
    assert await alert_store.settle(tenant, first, "open", "1.1") is None
    settled = await alert_store.settle(tenant, second, "open", "1.2")
    assert (settled.said, settled.posted_ts, settled.opened_at) == ("open", "1.2", LATER)
    assert (settled.pending, settled.claimed_until) == (None, None)

    await alert_store.delete(tenant, row, after)
    assert await alert_store.list(tenant) == [settled]
    await alert_store.delete(tenant, settled, after)
    assert await alert_store.list(tenant) == []


@pytest.mark.parametrize("store_kind", ["real"], indirect=True)
async def test_two_gateways_that_post_at_once_say_each_fault_once(alert_store, tenant: str):
    """Fails if a second gateway posts an alert that the first is posting."""
    w = AlertWorld(alert_store, AlertChannel(tenant, "C0ALERTS"))
    await w.open(FAULT, OTHER_FAULT)
    # Slack shows no history, so only the claim can stop the second one.
    w.slack.refuse_history(SlackHistoryUnavailable("missing_scope"))
    slow = w.slack.hang_after_post()
    first = asyncio.create_task(w.poster.run_once())
    await slow.reached.wait()

    await w.new_poster().run_once()  # leaves the one being posted, posts the other
    slow.release()
    await first

    assert w.posts() == [("C0ALERTS", None)] * 2
    assert await w.rows() == [("drive", True, "open"), ("notion", True, "open")]
