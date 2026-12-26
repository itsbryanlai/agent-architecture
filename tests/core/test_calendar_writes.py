"""Creating and moving events and inviting guests: the card, the approval and the one write."""

import asyncio
import logging
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos.connectors.google_calendar import CalendarError, DeletedEvent
from agentos.models import ApprovalDecision, ApproverDecision
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.calendar import (
    BUILT_IN,
    GUESTS,
    INPUTS,
    NOW,
    TEAM_CALENDAR,
    WRITES,
    ask_for,
    card_ref,
    card_text,
    cards,
    event_spec,
    give_calendar,
    start_event_task,
    there,
)
from tests.helpers.live_gateway import Gateway, card_value
from tests.helpers.tasks import approve, thread_posts, wait_state

DANA = "U_DANA"
CREATED_WHEN = "Monday, 11 January 2027, 10:00 to 11:00 (Europe/Berlin, UTC+01:00)"
MOVED_WHEN = "Tuesday, 12 January 2027, 14:00 to 15:00 (Europe/Berlin, UTC+01:00)"
CARDS = {
    "create_event": f"""*IT helper* wants to create an event in the calendar *Team*.
Title
Zebra merger talks
*When*
{CREATED_WHEN}
Where
Room 4 <b>
Description
Bring *numbers*
Will run as the IT helper agent. Nothing is created until you click Submit.""",
    "move_event": f"""*IT helper* wants to move an event in the calendar *Team*.
Title
Zebra review
<https://www.google.com/calendar/event?eid=there|Open it in Google Calendar>
*Now*
{CREATED_WHEN}
*New time*
{MOVED_WHEN}
Guests (2)
dana@other.test
erin@acme.test
Will run as the IT helper agent. Nothing is moved until you click Submit. """
    "Google then emails every guest. A group's address reaches all its members.",
}
CARDS["invite_to_event"] = CARDS["create_event"].replace(
    "*numbers*\n", "*numbers*\nGuests (2)\ndana@other.test\nerin@acme.test\n"
) + (" Google then emails every guest. A group's address reaches all its members.")
AFTER = {
    "create_event": ("Created the event 'Zebra merger talks' (", ").", []),
    "invite_to_event": (
        "Created the event 'Zebra merger talks' (",
        "). Google emails its 2 guests.",
        [tuple(GUESTS)],
    ),
    "move_event": (
        "Moved the event 'Zebra review' (",
        "). Google emails its 2 guests.",
        [tuple(GUESTS)],
    ),
}


def changed(h, kind: str) -> list:
    """The events of the calendar this change is about: the new ones, or the moved one."""
    events = h.acts.google.calendars[TEAM_CALENDAR][1]
    if kind != "move_event":
        return [e for e in events if e.id != "ev-there"]
    was = there()
    return [e for e in events if isinstance(e, DeletedEvent) or e.start != was.start]


def last_line(h) -> str:
    return [p["text"] for p in h.slack.posts() if p["thread_ts"]][-1]


def writes(h) -> list[tuple]:
    kinds = ("approval", "write")
    return [(e.kind, e.tool, e.outcome) for e in h.audit.events if e.kind in kinds]


async def run(activity, spec, task_id):
    return await ActivityEnvironment().run(activity, spec, task_id)


# --- one approved change, from the question to the calendar -----------------------------


@pytest.mark.parametrize("kind", WRITES)
async def test_an_approved_change_is_what_the_card_showed_and_leaves_no_text_behind(
    harness, kind, caplog
):
    """Fails if the calendar gets another time, text or guest than the card showed, or a title,
    a place or an address is kept in a workflow's history, the audit log or the logs."""
    h = harness
    caplog.set_level(logging.DEBUG, logger="agentos")
    google = await give_calendar(h)
    conversation = await ask_for(h, kind)
    [card] = await eventually(lambda: cards(h))
    assert card_text(card["blocks"]) == CARDS[kind]
    assert changed(h, kind) == [] and google.guest_emails == []

    task_id, nonce = card_ref(card)
    task = h.client.get_workflow_handle(task_id)
    await wait_state(task, "awaiting_approval")
    await task.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))
    assert await task.result() == "done"

    [event] = changed(h, kind)
    asked = INPUTS[kind]
    assert [f"{t:%Y-%m-%dT%H:%M%z}" for t in (event.start, event.end)] == [
        f"{asked[name]}+0100" for name in ("start", "end")
    ]
    if kind != "move_event":
        sent = google.new_events[event.id]
        assert (sent.title, sent.place, sent.description) == (
            asked["title"],
            asked["place"],
            asked["description"],
        )
    starts, ends, emailed = AFTER[kind]
    assert last_line(h).startswith(starts) and last_line(h).endswith(ends)
    assert [guests for _, guests in google.guest_emails] == emailed
    assert writes(h) == [("approval", kind, "ok"), ("write", kind, "ok")]
    assert [e.target for e in h.audit.events if e.kind == "write"] == [event.id]

    histories = [await handle.fetch_history() for handle in (conversation, task)]
    history = b"".join(e.SerializeToString() for each in histories for e in each.events)
    for text in ("Zebra", "Room 4", "Bring", *GUESTS):
        assert text.encode() not in history
        assert text not in repr(h.audit.events) and text not in caplog.text


async def test_a_second_person_approves_a_calendar_change_too(harness):
    """Fails if an event is created before the second person approved it, or their card doesn't
    show who is invited."""
    h = harness
    await give_calendar(h)
    await republish(
        h.agent_store,
        "it-helper",
        lambda d: d.update(approval={"approvers": {"invite_to_event": DANA}}),
    )
    task = await start_event_task(h, "invite_to_event")
    await wait_state(task, "awaiting_approval")
    await approve(h, task)
    await eventually(lambda: thread_posts(h, "must approve it"), timeout=20)
    assert changed(h, "invite_to_event") == []

    card = next(c for c in cards(h) if c["channel"] == f"D-{DANA}")
    assert all(guest in card_text(card["blocks"]) for guest in GUESTS)
    _, nonce = card_ref(card)
    await task.signal(TaskWorkflow.approver_decision, ApproverDecision(nonce, DANA, True, ""))

    assert await task.result() == "done"
    assert len(changed(h, "invite_to_event")) == 1


async def test_a_draft_that_is_refused_shows_no_card_and_quotes_nothing(harness):
    """Fails if a change that can't be made gets a card, or the reason, which passes through
    the workflow's history, repeats an address."""
    h = harness
    await give_calendar(h)
    bad = INPUTS["invite_to_event"] | {"guests": [GUESTS[0], "not-an-address@"]}
    conversation = await ask_for(h, "invite_to_event", bad)

    told = h.llm.calls[1]["messages"][2]["content"][0]["content"]
    assert "Guest 2 is not an email address." in told
    await eventually(lambda: h.slack.updates())
    assert cards(h) == []
    history = b"".join(e.SerializeToString() for e in (await conversation.fetch_history()).events)
    assert b"not-an-address" not in history and GUESTS[0].encode() not in history


@pytest.mark.parametrize("own_user", [True, False], ids=["own user", "built-in address"])
async def test_inviting_is_offered_only_with_the_agents_own_google_user(harness, own_user):
    """Fails if the model may invite people through an account whose invitations Google
    refuses, or not through the one that can."""
    h = harness
    await give_calendar(h, own_user=own_user)
    await ask_for(h, "create_event")
    offered = {t["name"] for t in h.llm.calls[0]["tools"]}
    assert ("invite_to_event" in offered) == own_user
    assert {"create_event", "move_event", "my_tasks"} <= offered


# --- the Edit form ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("field", "value", "said"),
    [
        ("start", "2026-12-30 10:00", "in the past"),
        ("end", "2027-01-11 09:00", "later than 'start'"),
        ("start", "tomorrow", "date and time like"),
        ("title", "", "can't be empty"),
        ("title", "Pay\u202e day", "nobody can see"),
        ("guests", "dana@other.test, erin@", "Guest 2 is not an email address"),
    ],
)
async def test_an_edit_that_breaks_a_rule_keeps_the_form_open_at_its_field(
    harness, field, value, said
):
    """Fails if a person can save a time, a title or a guest the first draft would refuse, or
    isn't told which field is wrong."""
    h = harness
    await give_calendar(h)
    gateway = Gateway(h)
    await wait_state(await start_event_task(h, "invite_to_event"), "awaiting_approval")
    await gateway.click("task_edit", card_value(h))
    form = {
        b["block_id"]: b["element"]["initial_value"] for b in h.slack.views()[-1]["view"]["blocks"]
    }
    answer = (await gateway.save_edit(form | {field: value})).json()
    assert list(answer["errors"]) == [field] and said in answer["errors"][field]


async def test_a_saved_edit_is_what_is_shown_again_and_created(harness):
    """Fails if an edited time, place or guest is not on the new card, or the event is created
    as it was first drafted."""
    h = harness
    google = await give_calendar(h)
    gateway = Gateway(h)
    task = await start_event_task(h, "invite_to_event")
    await wait_state(task, "awaiting_approval")
    first = card_value(h)
    await gateway.click("task_edit", first)
    form = {
        b["block_id"]: b["element"]["initial_value"] for b in h.slack.views()[-1]["view"]["blocks"]
    }
    assert (form["start"], form["guests"]) == ("2027-01-11 10:00", "\n".join(GUESTS))
    new = {"start": "2027-01-11 10:30", "place": "", "guests": "bob@acme.test"}
    await gateway.save_edit(form | new)
    await eventually(lambda: card_value(h) != first, timeout=20)

    shown = card_text([u["blocks"] for u in h.slack.updates() if u["blocks"]][-1])
    assert "10:30 to 11:00" in shown and "Guests (1)\nbob@acme.test" in shown
    assert "Where" not in shown and GUESTS[0] not in shown
    await gateway.click("task_approve", card_value(h))
    assert await task.result() == "done"
    [sent] = google.new_events.values()
    assert sent.start == datetime.fromisoformat("2027-01-11T10:30+01:00")
    assert (sent.place, sent.guests) == ("", ("bob@acme.test",))


# --- exactly once ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", WRITES)
async def test_a_lost_answer_never_changes_the_calendar_or_emails_twice(harness, kind):
    """Fails if a change whose answer was lost is made again, emails its guests again, or isn't
    reported as done."""
    h = harness
    google = await give_calendar(h)
    google.fail_after_write("event")
    task = await start_event_task(h, kind)
    await wait_state(task, "awaiting_approval")
    await approve(h, task)
    assert await task.result() == "done"

    assert len(changed(h, kind)) == 1
    assert [guests for _, guests in google.guest_emails] == AFTER[kind][2]
    sent = [c for c in google.calendar_calls if c[0] in ("insert_event", "move_event")]
    assert len(sent) == 1
    assert last_line(h).startswith(AFTER[kind][0])
    assert writes(h) == [("approval", kind, "ok"), ("write", kind, "ok")]


@pytest.mark.parametrize("kind", WRITES)
async def test_a_second_attempt_beside_a_running_one_changes_nothing(harness, kind):
    """Fails if an attempt that starts while another is writing changes the calendar too."""
    h = harness
    google = await give_calendar(h)
    spec, task_id = await event_spec(h, kind)
    hang = google.hang_after_write("event")
    first = asyncio.create_task(run(h.acts.write_calendar_event, spec, task_id))
    await hang.reached.wait()
    with pytest.raises(ApplicationError) as busy:
        await run(h.acts.write_calendar_event, spec, task_id)
    assert busy.value.type == "WriteInProgress"
    hang.release()
    assert await first == await run(h.acts.write_calendar_event, spec, task_id)
    sent = [c for c in google.calendar_calls if c[0] in ("insert_event", "move_event")]
    assert len(sent) == 1 and len(changed(h, kind)) == 1


@pytest.mark.parametrize("kind", ["create_event", "move_event"])
@pytest.mark.parametrize("then", ["moved elsewhere", "deleted"])
async def test_a_change_somebody_altered_before_the_retry_is_left_as_they_put_it(
    harness, kind, then
):
    """Fails if the retry after a lost answer creates an event somebody just deleted, moves one
    back that somebody just moved, or says that nothing was done."""
    h = harness
    google = await give_calendar(h)
    spec, task_id = await event_spec(h, kind)
    google.fail_after_write("event")
    with pytest.raises(CalendarError):
        await run(h.acts.write_calendar_event, spec, task_id)
    [made] = changed(h, kind)
    if then == "deleted":
        google.delete_event(TEAM_CALENDAR, made.id)
    else:
        later = made.start + timedelta(days=1)
        google.change_event(TEAM_CALENDAR, made.id, start=later)

    outcome = await run(h.acts.write_calendar_event, spec, task_id)
    assert outcome.deleted == (then == "deleted")
    now = google.event(TEAM_CALENDAR, made.id)
    assert isinstance(now, DeletedEvent) if then == "deleted" else now.start == later
    assert len(changed(h, kind)) == 1


async def test_an_event_deleted_after_it_was_made_is_said_to_be_gone(harness):
    """Fails if the thread links to an event that is no longer there, or says it failed."""
    h = harness
    google = await give_calendar(h)
    real = google.insert_event

    async def made_and_deleted(email, calendar, event):
        await real(email, calendar, event)
        google.delete_event(calendar, event.id)
        raise TimeoutError("the answer was lost")

    google.insert_event = made_and_deleted
    task = await start_event_task(h, "create_event")
    await wait_state(task, "awaiting_approval")
    await approve(h, task)
    assert await task.result() == "done"
    assert last_line(h) == (
        "The event 'Zebra merger talks' was created and has since been deleted."
    )


# --- what changed between the card and the write --------------------------------------------


@pytest.mark.parametrize(
    ("change", "moved"),
    [
        ({"etag": "a guest replied"}, True),
        ({"title": "Zebra review, final"}, False),
        ({"guests": (*GUESTS, "boss@acme.test")}, False),
        ({"start": there().start - timedelta(hours=1)}, False),
        (None, False),
    ],
    ids=["a reply", "title", "guests", "time", "deleted"],
)
async def test_an_event_moves_only_as_it_was_on_the_card(harness, change, moved):
    """Fails if an event that was changed after the card is moved anyway, a guest the card did
    not show is emailed, or a mere reply stops an approved move."""
    h = harness
    google = await give_calendar(h)
    task = await start_event_task(h, "move_event")
    await wait_state(task, "awaiting_approval")
    if change is None:
        google.delete_event(TEAM_CALENDAR, "ev-there")
    else:
        google.change_event(TEAM_CALENDAR, "ev-there", **change)
    before = google.event(TEAM_CALENDAR, "ev-there")
    await approve(h, task)
    assert await task.result() == ("done" if moved else "failed")
    after = google.event(TEAM_CALENDAR, "ev-there")
    assert (after != before) == moved == bool(google.guest_emails)
    if not moved:
        assert last_line(h).startswith("I couldn't move the event 'Zebra review': ")
        assert ("write", "move_event", "error") in writes(h)


@pytest.mark.parametrize("kind", ["create_event", "move_event"])
@pytest.mark.parametrize(
    ("meanwhile", "said"),
    [
        ("other account", "connected with another account"),
        ("start passed", "in the past"),
        ("only shared to look", "may only look at that calendar"),
    ],
)
async def test_an_approved_change_that_no_longer_holds_is_refused(harness, kind, meanwhile, said):
    """Fails if a change is made by another Google account than the card was for, after its
    start, or an unshared calendar isn't explained."""
    h = harness
    google = await give_calendar(h)
    spec, task_id = await event_spec(h, kind)
    if meanwhile == "other account":
        await h.acts.calendar_connections.connect(TENANT, BUILT_IN, NOW)
    elif meanwhile == "start passed":
        h.acts.clock = lambda: NOW + timedelta(days=30)
    else:
        info, events = google.calendars[TEAM_CALENDAR]
        google.calendars[TEAM_CALENDAR] = (replace(info, role="reader"), events)
    with pytest.raises(ApplicationError, match=said) as refused:
        await run(h.acts.write_calendar_event, spec, task_id)
    assert refused.value.non_retryable
    assert changed(h, kind) == [] and google.guest_emails == []
