"""An approved write stopped by a broken connection is offered again after the reconnect."""

import json
import uuid
from dataclasses import replace
from datetime import timedelta

import httpx
import pytest
from notion_client.errors import APIResponseError

from agentos import ids
from agentos.agent_health import AVAILABLE, UNAVAILABLE, AgentHealth
from agentos.config import TASK_QUEUE
from agentos.connector_health import (
    BROKEN,
    HEALTHY,
    SIGN_IN_LOST,
    ConnectorHealth,
)
from agentos.models import ApprovalDecision, TaskSpec, TurnContext
from agentos.switches import AGENT, NOTION, WRITES
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, BOB, DB_ID, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.drive import (
    DRIVE_DOC,
    DRIVE_SECTION,
    DRIVE_SHEET,
    DRIVE_TEMPLATE,
    SECTION_HEADING,
    SHEET_COLUMNS,
    SHEET_TAB,
    TEMPLATE_BLANKS,
    TEMPLATE_FOLDER,
    add_roster_sheet,
    add_section_doc,
    add_template_tree,
    section_grant_block,
    sheet_grant_block,
    template_grant_block,
)
from tests.helpers.health import FLIPPED_AT, BrokenForOneRead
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


async def set_agent_health(h, status):
    await h.acts.health.record(AgentHealth(TENANT, "it-helper", 1, status, "grant", FLIPPED_AT))


@pytest.mark.parametrize("cause", ["disconnected", "agent-unavailable"])
async def test_a_reconnect_that_is_not_complete_yet_keeps_the_task_waiting(harness, cause):
    """Fails if a disconnected connector, or an agent not yet available again, gets a card or
    ends the task instead of being waited for."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)
    runtime = h.acts.registry.get(TENANT)
    if cause == "disconnected":
        h.acts.registry.set(TENANT, replace(runtime, notion_api=None))
    else:
        await set_agent_health(h, UNAVAILABLE)
    await set_health(h, HEALTHY)

    await h.wf_env.sleep(timedelta(minutes=16))

    assert await handle.query(TaskWorkflow.state) == "awaiting_approval"
    assert len(cards(h)) == 1
    h.acts.registry.set(TENANT, runtime)
    await set_agent_health(h, AVAILABLE)
    await reconnect(h, offers=2)


async def test_a_second_refused_write_is_audited_too(harness):
    """Fails if a draft refused again after a re-offer leaves no error row for that refusal."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)
    second = await reconnect(h, offers=2)
    await set_health(h, BROKEN)
    await submit(handle, nonce_of(second))
    await refused(h, times=2)

    errors = [e for e in h.audit.events if e.kind == "write" and e.outcome == "error"]
    assert len(errors) == 2


async def test_no_wait_runs_past_the_first_refusal_plus_the_expiry(harness):
    """Fails if a second break starts a new full wait, so a task outlives the data it needs."""
    h = harness
    handle = await start_task(h)
    await set_health(h, BROKEN)
    await approve(h, handle)
    await refused(h)
    second = await reconnect(h, offers=2)
    await h.wf_env.sleep(timedelta(hours=71))
    await set_health(h, BROKEN)
    await submit(handle, nonce_of(second))
    await refused(h, times=2)

    await h.wf_env.sleep(timedelta(hours=2))

    await wait_state(handle, "expired")


async def lose_the_connection_in_the_write(h, handle, nonce: str) -> dict:
    """Approve a card whose write finds the connection broken; the card offered again."""
    store = h.acts.connector_health = BrokenForOneRead()
    store.arm()
    await submit(handle, nonce)
    await refused(h)
    await h.wf_env.sleep(timedelta(minutes=6))
    await eventually(lambda: len(cards(h)) == 2, timeout=20)
    return cards(h)[-1]


@pytest.mark.parametrize("ending", ["agent-off", "writes-off", "unavailable", "card-fails"])
async def test_a_write_that_had_started_never_ends_claiming_nothing_changed(harness, ending):
    """Fails if a task whose write had started ends saying nothing changed, or to ask again,
    instead of saying to check first."""
    h = harness
    handle = await start_task(h)

    async def switch_off(scope, target):
        now = await h.wf_env.server.get_current_time()
        await h.switches.switch_off(TENANT, scope, target, "U_ADMIN", now)

    if ending in ("agent-off", "card-fails"):
        h.acts.connector_health = store = BrokenForOneRead()
        store.arm()
        await approve(h, handle)
        await refused(h)
        if ending == "agent-off":
            await switch_off(AGENT, "it-helper")
        else:

            async def down(user_id):
                raise RuntimeError("slack is down")

            h.slack.open_dm = down
        await h.wf_env.sleep(timedelta(minutes=6))
    else:
        card = await lose_the_connection_in_the_write(h, handle, NONCE)
        if ending == "writes-off":
            await switch_off(WRITES, "")
        else:
            await set_agent_health(h, UNAVAILABLE)
        await submit(handle, nonce_of(card))
    await handle.result()

    if ending == "card-fails":
        last = thread_posts(h, "couldn't carry on")[-1]["text"]
    else:
        last = h.slack.updates()[-1]["text"]
    assert "may already have been written" in last
    assert "nothing was" not in last.lower()
    assert "ask again" not in last.lower()
    assert "ask me again" not in last.lower()


def drive_ctx(version: int) -> TurnContext:
    return TurnContext(
        TENANT, "it-helper", version, ALICE, "C_GENERAL", "1700000000.000100", "channel"
    )


async def start_kind(h, kind: str):
    """A stored task of ``kind`` waiting on its card, and how many writes it has made."""
    grants = {}
    if kind == "comment":
        tool_name, tool = "add_comment", "comment_on_file"
        draft = {"item": DRIVE_DOC, "comment": "Please review."}

        def written():
            return len(h.google.drive_comments.get(DRIVE_DOC, []))

    elif kind == "append":
        tool_name, tool = "append_row", "append_row"
        grants = {"sheets": [sheet_grant_block()]}
        add_roster_sheet(h.google)
        draft = {
            "sheet_id": DRIVE_SHEET,
            "tab": SHEET_TAB,
            "columns": list(SHEET_COLUMNS),
            "row": {"name": "bob", "role": "people"},
        }

        def written():
            return len(h.google.sheets[DRIVE_SHEET][SHEET_TAB]["rows"]) - 2

    elif kind == "create-doc":
        tool_name, tool = "create_doc", "create_doc_from_template"
        grants = {"templates": [template_grant_block()]}
        add_template_tree(h.google)
        draft = {
            "template_id": DRIVE_TEMPLATE,
            "folder_id": TEMPLATE_FOLDER,
            "blanks": list(TEMPLATE_BLANKS),
            "title": "Offer for Bob",
            "values": {"name": "Bob", "role": "engineer"},
        }

        def written():
            return len(h.google.drive_children.get(TEMPLATE_FOLDER, []))

    elif kind == "replace-section":
        tool_name, tool = "replace_section", "replace_section"
        grants = {"sections": [section_grant_block()]}
        add_section_doc(h.google)
        draft = {
            "section_id": DRIVE_SECTION,
            "doc_id": DRIVE_SECTION,
            "heading": SECTION_HEADING,
            "text": "The VPN is back up.",
        }

        def written():
            return int(h.google.docs[DRIVE_SECTION]["paragraphs"][1]["text"].endswith("back up.\n"))

    else:
        tool_name, tool = "nudge", ""
        page = h.notion.add_page(DB_ID, {})
        draft = {
            "page_id": page["id"],
            "database_id": DB_ID,
            "item_title": "New monitor",
            "item_url": page["url"],
            "comment": "Any update on this?",
            "assignee_name": "Bob",
            "assignee_notion_id": "",
            "assignee_slack_id": BOB,
            "requester_name": "Alice",
        }

        def written():
            return len(h.notion.comments.get(page["id"].replace("-", ""), []))

    record = await republish(
        h.agent_store, "it-helper", lambda d: d["grants"]["drive"].update(grants)
    )
    task_id = ids.task_id(TENANT, str(uuid.uuid4()))
    await h.acts.content.put_draft(TENANT, task_id, 1, draft)
    spec = TaskSpec(
        drive_ctx(record.version),
        tool_name,
        {},
        NONCE,
        tool=tool,
        draft_ref=task_id,
        revision=1,
        database_id=DB_ID if kind == "nudge" else "",
        nudge_dm=kind == "nudge",
    )
    handle = await h.client.start_workflow(
        TaskWorkflow.run, spec, id=task_id, task_queue=TASK_QUEUE
    )
    await wait_state(handle, "awaiting_approval")
    return handle, written


@pytest.mark.parametrize("kind", ["comment", "append", "create-doc", "replace-section", "nudge"])
async def test_a_connection_lost_during_the_write_offers_every_kind_again(dharness, kind):
    """Fails if a write of this kind refused for a broken connection ends the task, even when
    the connection is back a moment later, or is not made once after the new approval."""
    h = dharness
    handle, written = await start_kind(h, kind)
    assert written() == 0

    card = await lose_the_connection_in_the_write(h, handle, NONCE)
    assert written() == 0
    assert "task_edit" not in card
    await submit(handle, nonce_of(card))

    assert await handle.result() == "done"
    assert written() == 1
