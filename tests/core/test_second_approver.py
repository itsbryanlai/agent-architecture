"""A second person must approve a change: who may, what stops it, and what everyone is told."""

import asyncio
import json
from dataclasses import replace
from datetime import timedelta

import pytest
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.agent_store import InMemoryAgentStore
from agentos.approval_policy import NO_APPROVAL
from agentos.connector_health import BROKEN, HEALTHY, SIGN_IN_LOST, ConnectorHealth
from agentos.models import ApprovalDecision, ApproverDecision, ToolCall
from agentos.slack_client import SlackLookupError, SlackUser
from agentos.switches import AGENT, NOTION
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, BOB, DB_ID, TEAM, TENANT, eventually, title_prop
from tests.helpers.agents import republish
from tests.helpers.slack import slack_error
from tests.helpers.tasks import (
    NONCE,
    approve,
    seed_filing,
    spec,
    start_task,
    thread_posts,
    wait_state,
)

DANA = "U_DANA"
ERIN = "U_ERIN"
GROUP = "S0FINANCE"
WHY = "Too expensive this quarter"

PEOPLE = {
    "U_LEFT": SlackUser("U_LEFT", TEAM, deleted=True),
    "U_GUEST": SlackUser("U_GUEST", TEAM, is_restricted=True),
    "U_BOT": SlackUser("U_BOT", TEAM, is_bot=True),
    "U_ELSEWHERE": SlackUser("U_ELSEWHERE", "T0OTHER"),
}


async def set_approver(h, approver: str, action: str = "*") -> None:
    def change(definition):
        definition["approval"] = {"approvers": {action: approver}} if approver else {}

    await republish(h.agent_store, "it-helper", change)


def approver_cards(h) -> list[dict]:
    """Each approver's card so far: whose it is, where, and the nonce its buttons carry."""
    found = []
    for post in h.slack.posts():
        for block in post["blocks"] or []:
            if block["type"] == "actions" and block["elements"][0]["action_id"] == (
                "approver_approve"
            ):
                value = json.loads(block["elements"][0]["value"])
                found.append({"to": post["channel"], "ts": post["ts"], "nonce": value["nonce"]})
    return found


def last_text(h, card: dict) -> str | None:
    """What an approver's card says now, or None while it is as it was posted."""
    said = [u["text"] for u in h.slack.updates() if u["ts"] == card["ts"]]
    return said[-1] if said else None


def items(h) -> list:
    return h.notion.all_pages(DB_ID)


async def asked(h, count: int = 1) -> list[dict]:
    """Wait until ``count`` approver cards were posted and the thread says whom it waits for."""
    await eventually(lambda: len(approver_cards(h)) >= count, timeout=20)
    return approver_cards(h)


async def submitted(h, approver: str = DANA):
    """A task whose requester approved, now waiting for the second person."""
    await set_approver(h, approver)
    handle = await start_task(h)
    await approve(h, handle)
    [card, *_] = await asked(h)
    await eventually(lambda: thread_posts(h, "must approve it"), timeout=20)
    return handle, card


async def click(handle, card: dict, user_id: str, approved: bool = True, reason_id: str = ""):
    await handle.signal(
        TaskWorkflow.approver_decision,
        ApproverDecision(card["nonce"], user_id, approved, reason_id),
    )


def audited(h) -> list[tuple]:
    kinds = ("approval", "approval_closed", "write")
    return [(e.kind, e.tool, e.approver_user_id) for e in h.audit.events if e.kind in kinds]


# --- who may decide -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("approver", "who", "expected"),
    [
        (DANA, DANA, "yes"),
        (GROUP, DANA, "yes"),
        (DANA, ERIN, "no"),
        (GROUP, ERIN, "no"),
        (ALICE, ALICE, "no"),
        (GROUP, ALICE, "no"),
        *((left, left, "no") for left in PEOPLE),
        *((GROUP, left, "no") for left in PEOPLE),
    ],
)
async def test_only_an_able_person_other_than_the_requester_may_decide(
    harness, approver, who, expected
):
    """Fails if the requester, a stranger, somebody who left, a guest, a bot or a person of
    another workspace may give the second approval, or the right person may not."""
    h = harness
    h.slack.users |= PEOPLE
    h.slack.groups[GROUP] = [ALICE, DANA, *PEOPLE]
    await set_approver(h, approver)

    assert await h.acts.may_decide(replace(spec(), approver=approver), who) == expected


@pytest.mark.parametrize(
    ("approver", "group", "told"),
    [
        (ALICE, [], "nobody who is set to can"),
        ("U_LEFT", [], "nobody who is set to can"),
        (GROUP, [ALICE, "U_GUEST"], "nobody who is set to can"),
        (GROUP, [f"U_{n}" for n in range(51)], "more than 50 people"),
    ],
    ids=["the-requester", "left", "nobody-able-in-group", "group-too-large"],
)
async def test_a_change_nobody_else_can_approve_is_refused_without_a_card(
    harness, approver, group, told
):
    """Fails if the requester gets a card for a change that nobody could approve with them."""
    h = harness
    h.slack.users |= PEOPLE
    h.slack.groups[GROUP] = group
    await set_approver(h, approver)

    handle = await h.client.start_workflow(
        TaskWorkflow.run, spec(), id=ids.task_id(TENANT, "refused"), task_queue=h.wf_env.task_queue
    )

    assert await handle.result() == "failed"
    [line] = h.slack.posts()
    assert told in line["text"] and line["blocks"] is None


# --- both say yes ---------------------------------------------------------------------------


async def test_the_change_runs_once_after_both_said_yes(harness):
    """Fails if the requester's yes alone writes, the audit log misses a person, or a card
    keeps its buttons."""
    h = harness
    handle, card = await submitted(h)
    # A click by the requester, with the approver's nonce, counts for nothing.
    await click(handle, card, ALICE)
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(card["nonce"], DANA, True))
    row = await h.acts.tasks.get(TENANT, handle.id)
    assert (items(h), row.state, row.approver_id) == ([], "awaiting_approval", DANA)

    await click(handle, card, DANA)

    await wait_state(handle, "watching")
    assert len(items(h)) == 1
    assert last_text(h, card).startswith(f"Approved by <@{DANA}>")
    assert audited(h) == [
        ("approval", "create_item", ALICE),
        ("approval", "create_item", DANA),
        ("write", "create_item", DANA),
    ]
    assert (await h.acts.tasks.get(TENANT, handle.id)).approver_id == ""


async def test_in_a_group_the_first_able_click_settles_it(harness):
    """Fails if somebody who may not decide settles it, a person's second click replaces their
    first, or the other member's card stays open."""
    h = harness
    h.slack.groups[GROUP] = [ALICE, DANA, ERIN]
    handle, card = await submitted(h, GROUP)
    cards = await asked(h, 2)
    assert {c["to"] for c in cards} == {f"D-{DANA}", f"D-{ERIN}"}

    await click(handle, card, BOB, approved=False)
    await click(handle, card, ERIN)
    await click(handle, card, ERIN, approved=False)
    await click(handle, card, DANA, approved=False)

    await wait_state(handle, "watching")
    assert [last_text(h, c).startswith(f"Approved by <@{ERIN}>") for c in cards] == [True, True]


async def test_an_action_that_needs_no_approval_still_asks_both(harness):
    """Fails if an admin's "approval off" for comments skips the approver set for them."""
    h = harness
    page = h.notion.add_page(DB_ID, {"Name": title_prop("Broken VPN")})
    await seed_filing(h, page["id"], ALICE)
    await h.acts.policies.set(TENANT, "add_comment", NO_APPROVAL)
    await set_approver(h, DANA, action="add_comment")
    comment = replace(
        spec(), tool_name="add_comment", payload={"item": page["id"], "comment": "Any update?"}
    )
    handle = await start_task(h, comment)
    await approve(h, handle)
    [card] = await asked(h)
    assert h.notion.count("create_comment") == 0

    await click(handle, card, DANA)

    assert await handle.result() == "done"
    assert h.notion.count("create_comment") == 1


# --- no ---------------------------------------------------------------------------------------


async def test_a_decline_tells_the_requester_why_and_keeps_the_words_out(harness, caplog):
    """Fails if a declined change is written, the requester isn't told why, the card stays open,
    or the reason reaches the workflow history, the audit log or a log line."""
    h = harness
    handle, card = await submitted(h)
    reason_id = ids.decline_event_id("one")
    row = {"kind": "decline", "task_id": handle.id, "user_id": DANA, "text": WHY}
    await h.acts.content.put_inbound(TENANT, reason_id, row, delivered=True)

    await click(handle, card, DANA, approved=False, reason_id=reason_id)

    assert await handle.result() == "cancelled"
    assert items(h) == []
    [line] = thread_posts(h, "declined")
    assert line["text"] == f"<@{DANA}> declined 'New monitor': {WHY}"
    assert last_text(h, card) == f"Declined by <@{DANA}>: {WHY}\nNew monitor"
    assert audited(h)[-1] == ("approval_closed", "declined_by_approver", DANA)
    history = (await handle.fetch_history()).to_json()
    assert WHY not in history and WHY not in caplog.text
    assert WHY not in repr(h.audit.events)


async def test_somebody_elses_reason_is_not_shown(harness):
    """Fails if a decline that names another person's stored text shows it in the thread."""
    h = harness
    handle, card = await submitted(h)
    reason_id = ids.decline_event_id("bobs")
    row = {"kind": "decline", "task_id": handle.id, "user_id": BOB, "text": WHY}
    await h.acts.content.put_inbound(TENANT, reason_id, row, delivered=True)

    await click(handle, card, DANA, approved=False, reason_id=reason_id)

    assert await handle.result() == "cancelled"
    assert [p["text"] for p in thread_posts(h, "declined")] == [
        f"<@{DANA}> declined 'New monitor'."
    ]


# --- time -------------------------------------------------------------------------------------


async def test_without_an_answer_it_expires_inside_the_one_window(harness):
    """Fails if the approver's silence keeps the task alive past the approval window, writes,
    blames a person, reminds more than once, or leaves a card open."""
    h = harness
    handle, card = await submitted(h)

    await h.wf_env.sleep(timedelta(hours=73))

    assert await handle.result() == "expired"
    assert items(h) == []
    assert last_text(h, card).startswith("Expired")
    assert len(thread_posts(h, "second approval didn't come in time")) == 1
    assert len([p for p in h.slack.posts() if p["text"].startswith("Reminder: a request")]) == 1
    assert audited(h)[-1] == ("approval_closed", "expired_at_approver", None)


@pytest.mark.parametrize(
    ("window", "ends_after"), [(72, 48), (20, 10)], ids=["a-day-is-kept", "half-when-short"]
)
async def test_the_requester_leaves_the_approver_time(harness, window, ends_after):
    """Fails if the requester may submit so late that the approver has no time, or gets no
    reminder because it was set for later."""
    h = harness

    def change(definition):
        definition["approval"] = {
            "approvers": {"*": DANA},
            "expires_after_hours": window,
            "reminder_after_hours": window - 1,
        }

    await republish(h.agent_store, "it-helper", change)
    handle = await start_task(h)
    started = await h.wf_env.server.get_current_time()

    assert await handle.result() == "expired"
    ended = (await handle.describe()).close_time
    assert ended - started == pytest.approx(timedelta(hours=ends_after), abs=timedelta(minutes=5))
    assert len(thread_posts(h, "waiting for your approval")) == 1


async def test_with_the_approver_gone_the_requester_has_the_whole_window(harness):
    """Fails if a request ends early to leave time for somebody who need not approve any more."""
    h = harness
    await set_approver(h, DANA)
    handle = await start_task(h)
    await set_approver(h, "")
    await h.wf_env.sleep(timedelta(hours=60))
    await approve(h, handle)

    assert await handle.result() == "done"
    assert len(items(h)) == 1


async def test_a_decline_form_can_be_checked_against_what_is_asked_now(harness):
    """Fails if the task doesn't say which approver's card it waits on, or still names one
    after the answer."""
    h = harness
    handle, card = await submitted(h)
    before = await handle.query(TaskWorkflow.draft)
    await click(handle, card, DANA)
    await handle.result()
    after = await handle.query(TaskWorkflow.draft)

    assert (before.approver_nonce, after.approver_nonce) == (card["nonce"], "")


# --- an admin changes who approves -----------------------------------------------------------


async def test_a_new_approver_is_asked_on_a_new_card(harness):
    """Fails if the person who was replaced can still approve, their card stays open, or the
    one named now is not asked."""
    h = harness
    handle, old = await submitted(h)
    await set_approver(h, ERIN)

    await click(handle, old, DANA)

    [_, new] = await asked(h, 2)
    assert new["to"] == f"D-{ERIN}"
    await click(handle, old, DANA)
    await click(handle, new, DANA)
    assert (await handle.query(TaskWorkflow.state), items(h)) == ("awaiting_approval", [])
    await click(handle, new, ERIN)
    await wait_state(handle, "watching")
    assert last_text(h, old).startswith("The approver was changed")


async def test_with_the_approver_removed_the_requesters_yes_is_enough(harness):
    """Fails if a request stays stuck on an approver the admin took away."""
    h = harness
    handle, card = await submitted(h)
    await set_approver(h, "")

    await click(handle, card, DANA, approved=False)

    await wait_state(handle, "watching")
    assert audited(h) == [("approval", "create_item", ALICE), ("write", "create_item", ALICE)]


async def test_a_third_change_of_approver_ends_the_request(harness):
    """Fails if a request goes round for ever while the approver keeps changing."""
    h = harness
    handle, card = await submitted(h)
    for number, name in enumerate((ERIN, BOB, "U_FAY"), start=2):
        await set_approver(h, name)
        await click(handle, card, DANA)
        if number < 4:
            card = (await asked(h, number))[-1]

    assert await handle.result() == "cancelled"
    assert len(thread_posts(h, "changed several times")) == 1
    assert items(h) == []


async def test_an_approver_named_while_the_card_is_open_counts(harness):
    """Fails if a change the requester was already asked about escapes the new rule."""
    h = harness
    handle = await start_task(h)
    await set_approver(h, DANA)

    await approve(h, handle)

    [card] = await asked(h)
    assert items(h) == []
    await click(handle, card, DANA)
    await wait_state(handle, "watching")


# --- what breaks on the way -------------------------------------------------------------------


async def test_after_a_lost_connection_both_say_yes_again(harness):
    """Fails if a draft offered again runs on the approver's earlier yes, or on their old card."""
    h = harness

    async def health(status, cause=None):
        now = await h.wf_env.server.get_current_time()
        row = ConnectorHealth(TENANT, NOTION, status, cause, now if cause else None, now)
        await h.acts.connector_health.record(row)

    handle, first = await submitted(h)
    await health(BROKEN, SIGN_IN_LOST)
    await click(handle, first, DANA)
    await eventually(lambda: [u for u in h.slack.updates() if "offer it again" in u["text"]])
    await health(HEALTHY)
    await h.wf_env.sleep(timedelta(minutes=16))

    async def offered():
        view = await handle.query(TaskWorkflow.draft)
        return view.nonce != NONCE and view.nonce

    nonce = await eventually(offered, timeout=20)
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))
    [_, second] = await asked(h, 2)
    await click(handle, first, DANA)
    assert items(h) == []
    await click(handle, second, DANA)

    await wait_state(handle, "watching")
    assert len(items(h)) == 1


async def test_a_click_while_slack_cannot_be_asked_waits_and_then_counts(harness):
    """Fails if a click is dropped, or counts unchecked, because Slack did not answer."""
    h = harness
    handle, card = await submitted(h)
    h.slack.fail_lookups(SlackLookupError("ratelimited", transient=True))
    before = len(h.slack.lookups())
    await click(handle, card, DANA)
    await eventually(lambda: len(h.slack.lookups()) > before, timeout=20)
    assert items(h) == []

    h.slack.fail_lookups(None)
    await h.wf_env.sleep(timedelta(hours=2))

    await wait_state(handle, "watching")


@pytest.mark.parametrize("uninstalled", [False, True], ids=["agent-off", "uninstalled"])
async def test_what_ends_a_pending_request_ends_it_at_the_approver_too(harness, uninstalled):
    """Fails if an agent turned off leaves the approver a live card or lets the click write, or
    an uninstalled workspace still gets a Slack call."""
    h = harness
    handle, card = await submitted(h)
    before = len(h.slack.calls)
    if uninstalled:
        h.acts.registry.remove(TENANT)
        h.acts.registry.set_disabled({TENANT})
    else:
        now = await h.wf_env.server.get_current_time()
        await h.switches.switch_off(TENANT, AGENT, "it-helper", "U_ADMIN", now)

    await click(handle, card, DANA)

    assert await handle.result() == "cancelled"
    assert items(h) == []
    if uninstalled:
        assert len(h.slack.calls) == before
    else:
        assert last_text(h, card).startswith("Closed")


async def test_an_agent_that_is_gone_ends_the_request_with_a_line(harness):
    """Fails if an error no retry can fix leaves the request open, its card live or the
    requester without a word."""
    h = harness
    handle, card = await submitted(h)
    h.acts.agents = InMemoryAgentStore()

    await click(handle, card, DANA)

    assert await handle.result() == "cancelled"
    assert last_text(h, card).startswith("Closed")
    assert len(thread_posts(h, "couldn't check who else must approve")) == 1


async def test_the_approver_is_told_that_an_earlier_attempt_may_have_landed(harness):
    """Fails if an approver asked again, after a write that had started, reads that nothing
    happens until they approve."""
    h = harness
    await set_approver(h, DANA)
    again = replace(spec(), approver=DANA, approver_nonce="n", no_edit=True, reoffered=True)

    await h.acts.open_approver_stage(again, ids.task_id(TENANT, "again"))

    shown = json.dumps(next(p["blocks"] for p in h.slack.posts() if p["blocks"]))
    assert "may already have been written" in shown and "Nothing happens" not in shown


async def test_a_card_whose_answer_was_lost_is_not_posted_twice(harness):
    """Fails if a retry after a lost response, or a restarted worker, posts a second card."""
    h = harness
    h.slack.groups[GROUP] = [DANA, ERIN]
    await set_approver(h, GROUP)
    handle = await start_task(h)
    h.slack.fail_after_post()
    await approve(h, handle)

    await eventually(lambda: thread_posts(h, "must approve it"), timeout=20)

    assert sorted(c["to"] for c in approver_cards(h)) == [f"D-{DANA}", f"D-{ERIN}"]


async def test_two_overlapping_attempts_post_one_card(harness):
    """Fails if a second attempt that starts while the first is posting posts its own card."""
    h = harness
    await set_approver(h, DANA)
    asked_of = replace(spec(), approver=DANA, approver_nonce="n-approver")
    hang = h.slack.hang_after_post()
    first = asyncio.create_task(h.acts.open_approver_stage(asked_of, "t:task:1"))
    await eventually(lambda: approver_cards(h))
    second = asyncio.create_task(h.acts.open_approver_stage(asked_of, "t:task:1"))
    await asyncio.wait([second], timeout=0.2)
    hang.release()

    results = await asyncio.gather(first, second, return_exceptions=True)

    assert any(not isinstance(r, Exception) for r in results)
    assert len(approver_cards(h)) == 1


async def test_a_card_that_cannot_be_closed_does_not_keep_the_others_open(harness):
    """Fails if one failed update leaves the other approvers with live buttons."""
    h = harness
    h.slack.groups[GROUP] = [DANA, ERIN]
    handle, card = await submitted(h, GROUP)
    cards = await asked(h, 2)
    h.slack.fail_next_update(slack_error("message_not_found"))

    await click(handle, card, ERIN)

    await wait_state(handle, "watching")
    assert [last_text(h, c) is None for c in cards] == [True, False]


@pytest.mark.parametrize(
    ("approved_by", "refused"), [("", True), ("U_LEFT", True), (ERIN, True), (DANA, False)]
)
async def test_the_last_check_before_a_write_asks_for_the_second_yes(harness, approved_by, refused):
    """Fails if a write that reached its last check without the yes of somebody who may still
    give it is let through."""
    h = harness
    h.slack.users |= PEOPLE
    await set_approver(h, DANA)
    ready = replace(spec(), approver=DANA, approver_nonce="n", approved_by=approved_by)

    line = await h.acts.check_before_write(ready, ids.task_id(TENANT, "last"))

    assert (line is not None) == refused
    assert [e.outcome for e in h.audit.events if e.kind == "write"] == ["error"] * refused


async def test_the_list_of_requests_says_whom_one_waits_for(harness):
    """Fails if a person who asks about their requests isn't told it waits for the approver."""
    h = harness
    h.slack.users[DANA] = SlackUser(DANA, TEAM, display_name="Dana")
    await submitted(h)

    ctx = spec().ctx
    conv = ids.conversation_id(TENANT, ctx.channel, ctx.thread_ts)
    call = ToolCall("tu_1", "my_tasks", {})
    await ActivityEnvironment().run(h.acts.run_read_tool, ctx, conv, call, 1)

    listed, _ = (await h.tool_outputs.get_many(TENANT, conv, ["tu_1"]))["tu_1"]
    assert 'waiting_for="Dana\'s approval"' in listed
