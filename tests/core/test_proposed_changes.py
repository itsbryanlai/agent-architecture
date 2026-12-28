"""A change an agent proposes by itself: nobody asked, so only the approver an admin named can
let it through, and everyone concerned is told how it ended."""

import asyncio
import re
from dataclasses import replace
from datetime import timedelta

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos import custom_writes, ids, proposals, task_notices
from agentos.config import TASK_QUEUE
from agentos.connector_health import BROKEN, HEALTHY, SIGN_IN_LOST, ConnectorHealth
from agentos.connectors import calendar, drive
from agentos.connectors.manifest import TOOLS
from agentos.connectors.notion import normalize_id
from agentos.models import ApprovalDecision, ApproverDecision, EditRequest
from agentos.switches import AGENT as AGENT_SWITCH
from agentos.switches import WRITE_REFUSED_TEXT
from agentos.workflows import task
from agentos.workflows.task import TaskWorkflow
from tests.conftest import DB_ID, TENANT, eventually
from tests.helpers.proposals import DANA, ERIN, RUN, cards, named, proposed, works_by_itself
from tests.helpers.trigger_runs import AGENT, OWNER, TRIGGER

GROUP = "S0FINANCE"


def items(h) -> list:
    return h.notion.all_pages(DB_ID)


def audited(h) -> list[tuple]:
    kinds = ("approval", "approval_closed", "write")
    return [
        (e.kind, e.approver_user_id, e.requester_user_id, e.outcome, e.conversation_id)
        for e in h.audit.events
        if e.kind in kinds
    ]


# --- what a run may propose, and who may approve it ------------------------------------------


@pytest.mark.parametrize(
    ("approvers", "action", "may"),
    [
        ({"*": DANA}, "create_item", True),
        ({"*": GROUP}, "create_item", True),
        ({"create_item": DANA}, "create_item", True),
        ({}, "create_item", False),
        ({"*": OWNER}, "create_item", False),
        ({"add_comment": DANA}, "create_item", False),
        ({"*": DANA}, "search_items", False),
        ({"*": DANA}, "append_row", False),
    ],
    ids=["one", "a-group", "for-it", "nobody", "the-owner", "for-another", "a-read", "not-its-own"],
)
async def test_a_run_may_propose_only_what_somebody_else_approves(harness, approvers, action, may):
    """Fails if a run may propose a change nobody was named for, one only its owner could
    approve, or an action the agent doesn't have."""
    h = harness
    await works_by_itself(
        h, approval={"approvers": approvers}, actions=["create_item", "add_comment", "search_items"]
    )
    agent = await h.agent_store.published(TENANT, AGENT)
    assert proposals.may_propose(agent, TOOLS, action, OWNER) == may


@pytest.mark.parametrize(
    ("approver", "group", "who", "answer"),
    [
        (DANA, [], DANA, "yes"),
        (GROUP, [OWNER, DANA], DANA, "yes"),
        (GROUP, [OWNER, DANA], OWNER, "no"),
        (OWNER, [], OWNER, "no"),
        (DANA, [], ERIN, "no"),
    ],
)
async def test_whoever_set_the_work_up_may_not_approve_what_it_proposes(
    harness, approver, group, who, answer
):
    """Fails if the owner of the work, or a stranger, may approve the change, or the right
    person may not."""
    h = harness
    h.slack.groups[GROUP] = group
    await works_by_itself(h, approver)
    change, _ = await proposed(h, approver=approver)
    assert await h.acts.may_decide(change, who) == answer


# --- the last look at the write --------------------------------------------------------------


async def nothing(h) -> None:
    pass


async def approver_gone(h) -> None:
    await named(h, "")


async def another_named(h) -> None:
    await named(h, ERIN)


async def work_paused(h) -> None:
    now = h.acts.clock()
    await h.acts.triggers.pause(TENANT, AGENT, TRIGGER, "by_hand", now, by="U_ADMIN")


async def work_removed(h) -> None:
    await named(h, DANA, triggers=[])


async def setting_off(h) -> None:
    h.acts.settings = replace(h.acts.settings, triggers=None)


async def agent_off(h) -> None:
    await h.switches.switch_off(TENANT, AGENT_SWITCH, AGENT, "U_ADMIN", h.acts.clock())


async def action_gone(h) -> None:
    await named(h, DANA, actions=["search_items"])


async def place_closed(h) -> None:
    await named(h, DANA, audience={"channels": ["C_HR"], "dm": "everyone"})


async def channel_paused(h) -> None:
    now = h.acts.clock()
    await h.acts.pauses.open_pause(TENANT, AGENT, "C_GENERAL", "channel_shared", now)


async def owner_left(h) -> None:
    h.slack.users[OWNER] = replace(h.slack.users[OWNER], deleted=True)


STOPS = [
    approver_gone,
    another_named,
    work_paused,
    work_removed,
    setting_off,
    agent_off,
    action_gone,
    place_closed,
    channel_paused,
    owner_left,
]


@pytest.mark.parametrize("step", ["create_notion_item", "check_before_write"])
@pytest.mark.parametrize(
    ("approved_by", "happens", "writes"),
    [
        (DANA, nothing, True),
        ("", nothing, False),
        (OWNER, nothing, False),
        *((DANA, stop, False) for stop in STOPS),
    ],
    ids=["approved", "no-yes", "the-owners-yes", *(s.__name__ for s in STOPS)],
)
async def test_nothing_is_written_without_a_yes_that_still_holds(
    harness, approved_by, happens, writes, step
):
    """Fails if a proposed change is written with no yes, with its owner's, or after what let
    it run was taken away, at the write itself or at the look before it."""
    h = harness
    await works_by_itself(h)
    change, task_id = await proposed(h, approver=DANA, approver_nonce="n", approved_by=approved_by)
    await happens(h)
    run = ActivityEnvironment().run(getattr(h.acts, step), change, task_id)
    if step == "check_before_write":
        assert (await run is None) == writes
    elif writes:
        await run
    else:
        with pytest.raises(ApplicationError) as refused:
            await run
        assert refused.value.non_retryable
    assert len(items(h)) == (1 if writes and step == "create_notion_item" else 0)
    approvals = [row for row in audited(h) if row[0] == "approval"]
    assert all(row[1:3] == (approved_by, "") for row in approvals)
    assert bool(approvals) <= bool(approved_by)


async def test_a_refusal_after_a_send_that_may_have_landed_is_not_final(harness):
    """Fails if work paused after a write whose answer was lost makes the task say that nothing
    was changed."""
    h = harness
    await works_by_itself(h)
    change, task_id = await proposed(h, approver=DANA, approver_nonce="n", approved_by=DANA)
    h.notion.fail_after_write(times=1)
    env = ActivityEnvironment()
    with pytest.raises(Exception):  # noqa: B017 - whatever Notion's client raises
        await env.run(h.acts.create_notion_item, change, task_id)
    await work_paused(h)

    with pytest.raises(ApplicationError) as refused:
        await env.run(h.acts.create_notion_item, change, task_id)
    assert not refused.value.non_retryable
    assert (await env.run(h.acts.reconcile_notion_item, change, task_id)) is not None
    assert len(items(h)) == 1


async def test_the_item_says_who_proposed_it_and_names_no_requester(harness):
    """Fails if an item nobody asked for carries somebody as its requester, or not where it
    came from."""
    h = harness
    await works_by_itself(h)
    change, task_id = await proposed(h, approver=DANA, approver_nonce="n", approved_by=DANA)
    await ActivityEnvironment().run(h.acts.create_notion_item, change, task_id)
    (page,) = items(h)
    assert page["properties"].get("Requested by", {}).get("people", []) == []
    said = h.notion.bodies[normalize_id(page["id"])][-1]["paragraph"]["rich_text"][0]
    assert said["text"]["content"] == "Proposed by IT helper by itself, set up by Ana."


# --- its task, from the approvers' cards to the end ------------------------------------------


def told(h) -> list[str]:
    """What the thread under the run's message was told."""
    return [p["text"] for p in h.slack.posts() if p["thread_ts"]]


async def waiting(h, **over):
    """The change's task, waiting for its approver: its handle and the open card."""
    change, task_id = await proposed(h, **over)
    before = len(cards(h))
    handle = await h.client.start_workflow(
        TaskWorkflow.run, change, id=task_id, task_queue=TASK_QUEUE
    )
    await eventually(lambda: len(cards(h)) > before, timeout=20)
    return handle, cards(h)[-1]


async def test_one_yes_by_the_approver_makes_the_change(harness):
    """Fails if a proposed change waits for anybody else, is written twice, is audited before
    the yes or without its run, or asks or tells somebody who isn't there."""
    h = harness
    await works_by_itself(h)
    handle, card = await waiting(h)

    assert (card["to"], audited(h), told(h)) == (f"D-{DANA}", [], [])
    assert "IT helper proposes this by itself, every Monday at 09:00 (Singapore)" in card["shown"]
    assert "Set up by Ana." in card["shown"] and "|Read its message>" in card["shown"]
    assert "Proposed by IT helper by itself, set up by Ana." in card["shown"]
    await handle.signal(TaskWorkflow.decision, ApprovalDecision("", "", True))
    await handle.signal(TaskWorkflow.edit, EditRequest("", "", {}, edit_id="e"))
    await handle.signal(
        TaskWorkflow.approver_decision, ApproverDecision(card["nonce"], OWNER, True)
    )
    await handle.signal(TaskWorkflow.approver_decision, ApproverDecision(card["nonce"], DANA, True))

    assert await handle.result() == "done"
    (page,) = items(h)
    url = page["url"]
    assert told(h) == [f"Filed: New monitor ({url}). Approved by <@{DANA}>."]
    assert audited(h) == [("approval", DANA, "", "ok", RUN), ("write", DANA, "", "ok", RUN)]
    row = await h.acts.tasks.get(TENANT, handle.id)
    assert (row.requester_user_id, row.state) == ("", "done")
    assert {c["channel"] for c in h.slack.posts() if not c["thread_ts"]} == {f"D-{DANA}"}


@pytest.mark.parametrize("requester", ["", "U_ALICE"], ids=["neither", "both"])
async def test_a_task_is_from_one_person_or_from_one_run(harness, requester):
    """Fails if a task with nobody behind it, or with a requester and a run, is carried on."""
    h = harness
    await works_by_itself(h)
    change, task_id = await proposed(h, set_up_by=OWNER if requester else "")
    change = replace(change, ctx=replace(change.ctx, requester_user_id=requester))
    handle = await h.client.start_workflow(
        TaskWorkflow.run, change, id=task_id, task_queue=TASK_QUEUE
    )
    with pytest.raises(WorkflowFailureError):
        await handle.result()
    assert h.slack.posts() == [] and items(h) == []


async def declined(h, handle, card) -> None:
    reason_id = ids.decline_event_id("one")
    row = {"kind": "decline", "task_id": handle.id, "user_id": DANA, "text": "Ask again in May."}
    await h.acts.content.put_inbound(TENANT, reason_id, row, delivered=True)
    no = ApproverDecision(card["nonce"], DANA, False, reason_id)
    await handle.signal(TaskWorkflow.approver_decision, no)


async def expired(h, handle, card) -> None:
    await h.wf_env.sleep(timedelta(hours=73))


async def _yes(handle, card) -> None:
    await handle.signal(TaskWorkflow.approver_decision, ApproverDecision(card["nonce"], DANA, True))


async def nobody_named(h, handle, card) -> None:
    await named(h, "")
    await _yes(handle, card)


async def paused_before_the_click(h, handle, card) -> None:
    await work_paused(h)
    await _yes(handle, card)


async def paused_and_nobody_clicks(h, handle, card) -> None:
    await work_paused(h)
    await h.wf_env.sleep(timedelta(hours=25))


SET_UP = f"Set up by <@{OWNER}>."
NOBODY = (
    "Nobody is set to approve this. Nothing was changed. Ask an admin to choose who approves "
    "this agent's changes."
)
PAUSED = "The work this came from is paused. Nothing was changed."


@pytest.mark.parametrize(
    ("ends", "state", "line", "closed"),
    [
        (
            declined,
            "cancelled",
            f"<@{DANA}> declined 'New monitor': Ask again in May. {SET_UP}",
            "Declined by",
        ),
        (
            expired,
            "expired",
            f"The change 'New monitor' expired: nobody approved it in time. {SET_UP}",
            "Expired",
        ),
        (
            nobody_named,
            "cancelled",
            f"The change 'New monitor' was stopped. {NOBODY} {SET_UP}",
            NOBODY,
        ),
        (
            paused_before_the_click,
            "cancelled",
            f"The change 'New monitor' was stopped. {PAUSED} {SET_UP}",
            PAUSED,
        ),
        (
            paused_and_nobody_clicks,
            "cancelled",
            f"The change 'New monitor' was stopped. {PAUSED} {SET_UP}",
            PAUSED,
        ),
    ],
    ids=lambda value: getattr(value, "__name__", ""),
)
async def test_an_end_without_the_change_is_told_to_whoever_set_the_work_up(
    harness, ends, state, line, closed
):
    """Fails if a change that was declined, expired or stopped ends without a word in the
    thread, doesn't name the owner, leaves the approver live buttons, or is made."""
    h = harness
    await works_by_itself(h)
    handle, card = await waiting(h)

    await ends(h, handle, card)

    assert await handle.result() == state
    assert (told(h), items(h)) == ([line], [])
    assert [u["text"] for u in h.slack.updates() if u["ts"] == card["ts"]][-1].startswith(closed)


@pytest.mark.parametrize(
    ("change", "why"),
    [
        (work_paused, "The work this came from is paused. Nothing was changed."),
        (approver_gone, "Nobody who may approve this has. Nothing was changed."),
        (
            channel_paused,
            (
                "The agent is paused in the channel this work posts in. Nothing was changed. "
                "An admin has to confirm who can see it there."
            ),
        ),
        (place_closed, "The agent may no longer post where this work does. Nothing was changed."),
    ],
    ids=["paused", "approver gone", "channel paused", "place closed"],
)
async def test_what_changes_between_the_yes_and_the_write_stops_it(harness, change, why):
    """Fails if a change is made that was stopped after its approver's yes, or nobody is told."""
    h = harness
    await works_by_itself(h)
    handle, card = await waiting(h)
    hang = h.slack.hang_next_update()
    await _yes(handle, card)
    await asyncio.wait_for(hang.reached.wait(), 20)
    await change(h)
    hang.release()

    assert await handle.result() == "cancelled"
    assert items(h) == []
    assert told(h) == [
        f"The change 'New monitor' was stopped. {why} Approved by <@{DANA}>. {SET_UP}"
    ]


async def test_a_change_whose_approver_is_gone_before_the_first_card_ends(harness):
    """Fails if a task that finds nobody named goes on to the write instead of saying so."""
    h = harness
    await works_by_itself(h)
    change, task_id = await proposed(h)
    await named(h, "")
    handle = await h.client.start_workflow(
        TaskWorkflow.run, change, id=task_id, task_queue=TASK_QUEUE
    )
    assert await handle.result() == "cancelled"
    assert told(h) == [f"The change 'New monitor' was stopped. {NOBODY} {SET_UP}"]
    assert (cards(h), audited(h), items(h)) == ([], [], [])


async def test_somebody_named_while_it_waits_gets_a_card_within_a_day(harness):
    """Fails if a change goes on waiting for a person an admin replaced, whom nobody reminds."""
    h = harness
    await works_by_itself(h)
    handle, first = await waiting(h)
    await named(h, ERIN)

    await h.wf_env.sleep(timedelta(hours=25))
    await eventually(lambda: len(cards(h)) == 2, timeout=20)

    second = cards(h)[-1]
    assert second["to"] == f"D-{ERIN}"
    await _yes(handle, first)
    await handle.signal(
        TaskWorkflow.approver_decision, ApproverDecision(second["nonce"], ERIN, True)
    )
    assert await handle.result() == "done"
    assert [row[1] for row in audited(h)] == [ERIN, ERIN]


async def test_after_a_lost_connection_another_person_may_say_yes(harness):
    """Fails if a change that waited for a connection runs on the yes from before, asks a
    requester, or doesn't say that it waits."""
    h = harness
    h.slack.groups[GROUP] = [DANA, ERIN]
    await works_by_itself(h, GROUP)

    async def health(status, cause=None):
        now = await h.wf_env.server.get_current_time()
        row = ConnectorHealth(TENANT, "notion", status, cause, now if cause else None, now)
        await h.acts.connector_health.record(row)

    handle, _ = await waiting(h)
    await eventually(lambda: len(cards(h)) == 2, timeout=20)
    old = cards(h)[0]
    await health(BROKEN, SIGN_IN_LOST)
    await _yes(handle, old)
    await eventually(lambda: any("waits" in line for line in told(h)), timeout=20)
    await health(HEALTHY)
    await h.wf_env.sleep(timedelta(minutes=16))
    await eventually(lambda: len(cards(h)) == 4, timeout=20)
    await _yes(handle, old)
    assert items(h) == []

    new = cards(h)[-1]
    await handle.signal(TaskWorkflow.approver_decision, ApproverDecision(new["nonce"], ERIN, True))

    assert await handle.result() == "done"
    assert len(items(h)) == 1
    assert [row[1] for row in audited(h) if row[0] == "write" and row[3] == "ok"] == [ERIN]
    assert told(h)[0].endswith("I'll ask for approval again once it is connected.")


async def test_an_answer_of_notion_that_was_lost_makes_one_item(harness):
    """Fails if a proposed change is made twice, or called failed, when its answer is lost."""
    h = harness
    await works_by_itself(h)
    handle, card = await waiting(h)
    h.notion.fail_after_write()
    await _yes(handle, card)
    assert await handle.result() == "done"
    assert len(items(h)) == 1


async def test_two_attempts_at_once_make_one_item(harness):
    """Fails if a second attempt that starts during the first writes the change again."""
    h = harness
    await works_by_itself(h)
    change, task_id = await proposed(h, approver=DANA, approver_nonce="n", approved_by=DANA)
    hang = h.notion.hang_after_write()
    first = asyncio.create_task(
        ActivityEnvironment().run(h.acts.create_notion_item, change, task_id)
    )
    await asyncio.wait_for(hang.reached.wait(), 20)
    with pytest.raises(ApplicationError, match="another attempt"):
        await ActivityEnvironment().run(h.acts.create_notion_item, change, task_id)
    hang.release()
    await first
    assert len(items(h)) == 1


# --- the words -------------------------------------------------------------------------------

KINDS = [
    getattr(task_notices, name)
    for name in [
        "CARRY_ON_FAILED",
        "FAILED_CREATE",
        "FILED",
        "FAILED_COMMENT",
        "NOT_CONFIRMED_COMMENT",
        "COMMENTED",
        "APPENDED",
        "FAILED_APPEND",
        "NOT_CONFIRMED_APPEND",
        "CREATED",
        "FAILED_CREATE_DOC",
        "NOT_CONFIRMED_CREATE_DOC",
        "REPLACED",
        "FAILED_REPLACE_SECTION",
        "NOT_CONFIRMED_REPLACE_SECTION",
        "SUGGESTED",
        "SUGGEST_ALREADY_ACCEPTED",
        "FAILED_SUGGEST_EDIT",
        "NOT_CONFIRMED_SUGGEST_EDIT",
        "SUGGESTED_IN_DOC",
        "SUGGEST_IN_DOC_ALREADY_ACCEPTED",
        "EVENT_WRITTEN",
        "EVENT_SINCE_DELETED",
        "FAILED_EVENT",
        "NOT_CONFIRMED_EVENT",
        "DECLINED_BY_APPROVER",
        "EXPIRED_AT_APPROVER",
        "PROPOSAL_STOPPED",
        "PROPOSAL_WAITS",
        "PROPOSAL_UNSURE",
    ]
]
REASONS = [
    drive.DOC_MOVED_TEXT,
    drive.SLIDE_CHANGED_TEXT,
    calendar.EVENT_CHANGED_TEXT,
    calendar.ACCOUNT_CHANGED_TEXT,
    WRITE_REFUSED_TEXT,
    task.APPROVER_UNCHECKED_TEXT,
    task.APPROVER_CHANGED_TEXT,
    task.APPROVER_NOT_REACHED_TEXT,
    task.UNCHECKED_CARD_TEXT,
]
VERDICTS = [
    custom_writes.DONE,
    custom_writes.TOOL_ERROR,
    custom_writes.REFUSED,
    custom_writes.UNKNOWN,
    custom_writes.unsent(custom_writes.CHANGED),
    custom_writes.unsent(custom_writes.NOT_ALLOWED),
    custom_writes.unsent(custom_writes.SIGNED_OUT),
    custom_writes.unsent(custom_writes.UNREACHABLE),
    custom_writes.unsent(custom_writes.TOO_OFTEN),
    custom_writes.unsent(custom_writes.INTERRUPTED),
]
TO_AN_ASKER = re.compile(
    r"<@>|\byou\b|\byour\b|ask (me )?again|second approval|when it's done", re.IGNORECASE
)


@pytest.mark.parametrize("started", [False, True], ids=["never sent", "maybe sent"])
async def test_no_line_speaks_to_somebody_who_asked(harness, started):
    """Fails if any line about a change nobody asked for says "you" to nobody, asks them to ask
    again, or changes a title or a reason that a person wrote."""
    h = harness
    await works_by_itself(h)
    change, _ = await proposed(h, approver=DANA, no_edit=started, approved_by=DANA)
    lines = [
        proposals.notice(
            kind, change, subject="Ask", reason=reason, url="u", approver=DANA, count=1
        )
        for kind in KINDS
        for reason in REASONS
        if kind != task_notices.DECLINED_BY_APPROVER
    ]
    draft = {"system": "Ledger", "label": "Ask"}
    lines += [proposals.call_ended(verdict, draft, change) for verdict in VERDICTS]
    assert [line for line in lines if TO_AN_ASKER.search(line)] == []

    kept = "You may ask me again."
    said = proposals.notice(
        task_notices.DECLINED_BY_APPROVER, change, subject=kept, reason=kept, approver=DANA
    )
    assert said.count(kept) == 2
