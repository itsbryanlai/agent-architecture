"""An approved write stopped by a broken connection is offered again after the reconnect."""

import json
from datetime import timedelta

import httpx
import pytest
from notion_client.errors import APIResponseError

from agentos.connector_health import (
    BROKEN,
    HEALTHY,
    SIGN_IN_LOST,
    ConnectorHealth,
    ConnectorHealthChecker,
)
from agentos.members import InMemoryMemberStore
from agentos.models import ApprovalDecision
from agentos.switches import AGENT, NOTION
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, DB_ID, TENANT, eventually
from tests.helpers.tasks import NONCE, approve, start_task, thread_posts, wait_state

LINE = (
    "Notion no longer accepts this organisation's connection. "
    "An admin can reconnect Notion on Settings. Nothing was changed."
)
PROMISED = f"{LINE} I'll offer it again once it is connected."


async def set_health(h, status):
    now = await h.wf_env.server.get_current_time()
    cause = SIGN_IN_LOST if status == BROKEN else None
    await h.acts.connector_health.record(
        ConnectorHealth(TENANT, NOTION, status, cause, now if cause else None, now)
    )


def cards(h) -> list[dict]:
    """Each approval card posted so far, as its buttons by action ID."""
    out = []
    for post in h.slack.posts():
        for block in post.get("blocks") or []:
            if block["type"] == "actions":
                buttons = {e["action_id"]: e for e in block["elements"]}
                if "task_approve" in buttons:
                    out.append(buttons)
    return out


def nonce_of(card: dict) -> str:
    return json.loads(card["task_approve"]["value"])["nonce"]


def refusals(h) -> list[str]:
    return [u["text"] for u in h.slack.updates() if "offer it again" in u["text"]]


async def refused(h, times: int = 1):
    """The task has taken the buttons off and is waiting."""
    await eventually(lambda: len(refusals(h)) == times, timeout=20)


async def reconnect(h, offers: int) -> dict:
    """Mark the connector healthy and wait for the new card."""
    await set_health(h, HEALTHY)
    await h.wf_env.sleep(timedelta(minutes=16))
    await eventually(lambda: len(cards(h)) == offers, timeout=20)
    return cards(h)[-1]


async def submit(handle, nonce: str, approved: bool = True):
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, approved))


async def test_a_write_stopped_at_submit_is_offered_again_and_written_once(harness):
    """Fails if a write refused for a broken connection ends the task, is not listed as open,
    or runs without a click on a new card after the reconnect."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)

    assert refusals(h) == [PROMISED]
    assert (await h.acts.tasks.get(TENANT, handle.id)).state == "awaiting_approval"
    card = await reconnect(h, offers=2)
    assert h.notion.all_pages(DB_ID) == []
    assert "task_edit" in card
    await submit(handle, nonce_of(card))

    await eventually(lambda: thread_posts(h, "Filed"), timeout=20)
    assert len(h.notion.all_pages(DB_ID)) == 1


async def test_the_old_cards_nonce_cannot_approve_the_new_offer(harness):
    """Fails if a click on the card from before the break approves the draft offered again."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)
    card = await reconnect(h, offers=2)

    await submit(handle, NONCE)
    await submit(handle, nonce_of(card), approved=False)

    assert await handle.result() == "cancelled"
    assert h.notion.all_pages(DB_ID) == []


async def test_waiting_for_a_reconnect_ends_as_an_expired_approval(harness):
    """Fails if a task waits for a reconnect beyond the approval expiry, or ends saying
    something else."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)

    await h.wf_env.sleep(timedelta(hours=73))

    assert await handle.result() == "expired"
    assert len(thread_posts(h, "expired without approval")) == 1
    assert len(cards(h)) == 1 and h.notion.all_pages(DB_ID) == []


@pytest.mark.parametrize("approved", [True, False], ids=["submit", "cancel"])
async def test_a_write_that_lost_its_sign_in_after_landing_is_found_and_has_no_edit(
    harness, approved
):
    """Fails if a write whose response was lost and whose sign-in then broke is made twice, the
    offer of it can be edited, or the card claims that nothing was written."""
    h = harness

    async def slack_for(tenant_id):
        return h.slack

    async def admins_for(tenant_id):
        return ()

    h.acts._connector_checker = ConnectorHealthChecker(
        h.acts.connector_health,
        h.audit,
        h.idem,
        InMemoryMemberStore(),
        slack_for=slack_for,
        admins_for=admins_for,
    )
    handle = await start_task(h)
    h.notion.fail_after_write("create")
    h.notion.revoke_after_write(
        APIResponseError("unauthorized", 401, "revoked", httpx.Headers(), "", None, None)
    )
    await approve(h, handle)
    await refused(h)
    assert refusals(h) == [
        LINE.replace("Nothing was changed.", "I couldn't confirm whether it was written.")
        + " I'll offer it again once it is connected."
    ]
    card = await reconnect(h, offers=2)
    assert "task_edit" not in card
    await submit(handle, nonce_of(card), approved)

    if not approved:
        assert await handle.result() == "cancelled"
        assert "an earlier attempt may already have been written" in h.slack.updates()[-1]["text"]
        return
    await eventually(lambda: thread_posts(h, "Filed"), timeout=20)
    assert len(h.notion.all_pages(DB_ID)) == 1


async def test_a_second_break_offers_it_again(harness):
    """Fails if a connection that breaks again after the first re-offer ends the task."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)
    second = await reconnect(h, offers=2)
    await set_health(h, BROKEN)
    await submit(handle, nonce_of(second))
    await refused(h, times=2)

    third = await reconnect(h, offers=3)
    await submit(handle, nonce_of(third))

    await eventually(lambda: thread_posts(h, "Filed"), timeout=20)
    assert len(h.notion.all_pages(DB_ID)) == 1


@pytest.mark.parametrize("uninstalled", [False, True], ids=["agent-off", "uninstalled"])
async def test_a_waiting_task_is_still_ended_by_what_ends_a_pending_one(harness, uninstalled):
    """Fails if an agent turned off, or an uninstall, during the wait still gets a new card."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)
    await wait_state(handle, "awaiting_approval")

    if uninstalled:
        h.acts.registry.remove(TENANT)
        h.acts.registry.set_disabled({TENANT})
    else:
        await h.switches.switch_off(
            TENANT, AGENT, "it-helper", "U_ADMIN", await h.wf_env.server.get_current_time()
        )
    await set_health(h, HEALTHY)
    await h.wf_env.sleep(timedelta(minutes=16))

    assert await handle.result() == "cancelled"
    assert len(cards(h)) == 1 and h.notion.all_pages(DB_ID) == []
