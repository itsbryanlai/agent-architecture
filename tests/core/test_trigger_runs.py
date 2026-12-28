"""One run of the work an agent does by itself: what it may do, its one post, and who is told."""

import asyncio
from dataclasses import replace
from decimal import Decimal

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos import trigger_store as ts
from agentos.activities import NOBODY_ASKED
from agentos.audience import AudienceChecker
from agentos.config import Settings
from agentos.models import Citation
from agentos.switches import AGENT as AGENT_SWITCH
from agentos.trigger_runs import Ended
from agentos.trigger_store import TriggerRun
from tests.conftest import ALICE, TENANT
from tests.helpers.agents import make_published, republish
from tests.helpers.trigger_runs import (
    ADMIN,
    AGENT,
    CONSOLE,
    OWNER,
    TRIGGER,
    TriggerWorld,
    calls,
    says,
    stored,
)
from tests.helpers.triggers import MONDAY

PAGE = f"<{CONSOLE}/ui/{TENANT}/agents/{AGENT}#{TRIGGER}|Open the agent's page>"
LAST_LINE = (
    "Posted by itself, every Monday at 09:00 (Singapore). Set up by Ana. "
    "To ask about it, reply in this thread and mention me."
)


# --- what is offered and refused ---------------------------------------------------------


async def test_a_run_nobody_asked_for_is_offered_reads_and_a_way_to_post_nothing():
    """Fails if work nobody asked for is offered a change or somebody's own list, or an ordinary turn is offered the way to post nothing."""
    w = await TriggerWorld.publish()
    ref = w.ref()
    begun = await w.begin(ref)
    w.llm.queue(says("ok"), says("ok"))
    await w.think(ref, begun.ctx)
    asked = replace(begun.ctx, requester_user_id=ALICE, trigger_id="")
    await w.turn.history.append(TENANT, "acme:conv:1", "m", "user", [])
    await ActivityEnvironment().run(w.turn.call_model, asked, "acme:conv:1", "s0")

    by_itself, in_a_turn = ({t["name"] for t in call["tools"]} for call in w.llm.calls)
    assert by_itself == {"search_items", "stay_silent"}
    assert {"my_items", "my_tasks", "create_item"} <= in_a_turn
    assert "stay_silent" not in in_a_turn


@pytest.mark.parametrize("name", ["create_item", "my_items", "my_tasks", "hand_off"])
async def test_a_tool_that_needs_a_person_is_refused_to_a_run(name):
    """Fails if a model that names a tool it wasn't offered makes a change or reads somebody's own list with nobody asking."""
    w = await TriggerWorld.publish()
    ref = w.ref()
    begun = await w.begin(ref)
    w.llm.queue(calls(name))
    step = await w.think(ref, begun.ctx)
    assert [c.problem for c in step.tool_calls] == [NOBODY_ASKED]


# --- the limits --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("limits", "reason"),
    [
        ({"trigger_limit_usd": Decimal("0.001")}, ts.TRIGGER_LIMIT),
        ({"trigger_org_limit_usd": Decimal("0.001")}, ts.TENANT_LIMIT),
    ],
)
async def test_a_step_does_not_start_once_a_limit_is_reached(limits, reason):
    """Fails if a run, or a retry of its step, calls the model again after its month's limit, or the owner is told of it more than once a month."""
    w = await TriggerWorld.publish(settings=Settings(triggers="1", **limits))
    ref = w.ref()
    begun = await w.begin(ref)
    w.llm.queue(calls("search_items", query="open"))
    await w.think(ref, begun.ctx)

    stopped = [await w.think(ref, begun.ctx, "s1") for _ in range(2)]

    assert [s.stop_reason for s in stopped] == [reason, reason]
    assert len(w.llm.calls) == 1
    await w.finish(ref, Ended(ts.SKIPPED, reason))
    w.later(days=7)
    again = w.ref("2")
    assert (await w.begin(again)).reason == reason
    await w.finish(again, Ended(ts.SKIPPED, reason))
    (told,) = w.slack.in_(f"D-{OWNER}")
    assert "has stopped for this month, because" in told
    assert told.endswith(f"It starts again by itself next month. {PAGE}")


async def test_a_call_whose_cost_is_not_known_stops_the_work_for_the_month():
    """Fails if a paid call that left no usage row lets the run, or the next one, go on paying."""
    w = await TriggerWorld.publish()
    ref = w.ref()
    begun = await w.begin(ref)
    w.usage.lose = True
    w.llm.queue(calls("search_items", query="open"))
    await w.think(ref, begun.ctx)
    w.usage.lose = False

    assert (await w.think(ref, begun.ctx, "s1")).stop_reason == ts.TRIGGER_LIMIT
    w.later(days=7)
    assert (await w.begin(w.ref("2"))).reason == ts.TRIGGER_LIMIT


# --- may it run --------------------------------------------------------------------------


async def setting_off(w):
    w.turn.settings = replace(w.turn.settings, triggers=None)


async def agent_off(w):
    await w.turn.switches.switch_off(TENANT, AGENT_SWITCH, AGENT, ADMIN, w.now)


async def removed(w):
    await w.change(gone=True)


async def moved(w):
    await w.change(schedule=MONDAY | {"time": "10:00"})


async def paused(w):
    await w.store.pause(TENANT, AGENT, TRIGGER, "by_hand", w.now, by=ADMIN)


async def late(w):
    w.later(minutes=61)


async def place_paused(w):
    await w.turn.pauses.open_pause(TENANT, AGENT, "C_IT", "channel_shared", w.now)


async def owner_left(w):
    w.slack.people[OWNER] = {"deleted": True}


async def owner_guest(w):
    w.slack.people[OWNER] = {"is_restricted": True}


async def owner_elsewhere(w):
    w.slack.people[OWNER] = {"team_id": "T_OTHER"}


async def place_closed(w):
    def close(definition):
        definition["audience"] = {"channels": ["C_HR"], "dm": "everyone"}

    await republish(w.agents, AGENT, close)


STOPS = [
    (setting_off, "off", None),
    (agent_off, "agent_off", None),
    (removed, "not_live", None),
    (moved, "replaced", None),
    (paused, ts.PAUSED, None),
    (late, "late", None),
    (place_paused, "place_paused", None),
    (owner_left, "owner_gone", ADMIN),
    (owner_guest, "owner_gone", ADMIN),
    (owner_elsewhere, "owner_gone", ADMIN),
    (place_closed, "place", OWNER),
]


@pytest.mark.parametrize("before_send", [False, True], ids=["at the start", "before the send"])
@pytest.mark.parametrize(("change", "reason", "told"), STOPS, ids=[s[0].__name__ for s in STOPS])
async def test_what_changed_stops_a_run(change, reason, told, before_send):
    """Fails if a run starts or posts after its work was removed, moved, paused or turned off, or its owner or place is no longer allowed; or the wrong person, or nobody, is told, or it counts as a failure."""
    w = await TriggerWorld.publish()
    ref = w.ref()
    if before_send:
        ref, ctx = await w.answered(ref)
        w.turn.audience = _fresh_audience(w)
        await change(w)
        ended = await w.post(ref, ctx)
    else:
        await change(w)
        ended = Ended(ts.SKIPPED, (await w.begin(ref)).reason)
    assert ended == Ended(ts.SKIPPED, reason)

    await w.finish(ref, ended)
    assert w.slack.in_("C_IT") == []
    assert [p["channel"] for p in w.slack.posts] == ([f"D-{told}"] if told else [])
    state = await w.store.state(TENANT, AGENT, TRIGGER)
    assert state.failures == 0
    assert state.paused_reason == (reason if told else "by_hand" if change is paused else None)


async def test_an_answer_to_an_ask_that_was_changed_is_not_posted():
    """Fails if a run posts the answer to what was asked before the last publish."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref())
    await w.change(ask="Summarise closed requests")
    assert await w.post(ref, ctx) == Ended(ts.SKIPPED, "replaced")
    assert w.slack.posts == []


def _fresh_audience(w):
    """What Slack said about a person is kept for a minute; this one has asked nothing yet."""
    return AudienceChecker(w.registry, w.agents, pauses=w.turn.pauses, switches=w.turn.switches)


async def test_a_slack_that_cannot_say_who_the_owner_is_is_asked_again():
    """Fails if a run starts, or its work is paused, while Slack can't say who set it up."""
    w = await TriggerWorld.publish()
    w.slack.lookups_refused = "down"
    with pytest.raises(Exception, match="Slack lookup failed"):
        await w.begin(w.ref())
    w.slack.lookups_refused = None
    assert (await w.begin(w.ref())).ctx is not None
    assert await w.paused() is None


async def test_a_day_that_a_run_has_is_not_done_again():
    """Fails if a schedule that fires twice for one day does the work twice."""
    w = await TriggerWorld.publish()
    assert (await w.begin(w.ref("1"))).ctx is not None
    assert (await w.begin(w.ref("2"))).reason == ts.ALREADY


# --- the one post ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("post_to", "channel", "last_line"),
    [
        ("C_IT", "C_IT", LAST_LINE),
        ("", f"D-{OWNER}", LAST_LINE.replace(" and mention me", "")),
    ],
    ids=["channel", "direct message"],
)
async def test_the_answer_is_posted_as_the_agents_own(post_to, channel, last_line):
    """Fails if the message goes elsewhere, notifies people the model named, or does not say that nobody asked and who set it up."""
    w = await TriggerWorld.publish(stored(post_to=post_to))
    ref, ctx = await w.answered(w.ref(), "Two are open, <!channel> <@U_BOB>.")
    assert await w.post(ref, ctx) == Ended(ts.POSTED)

    (post,) = w.slack.posts
    assert post["channel"] == channel
    assert post["text"].endswith("\n\n" + last_line)
    assert "<!channel>" not in post["text"] and "<@U_BOB>" not in post["text"]
    (event,) = [e for e in w.turn.audit.events if e.kind == "answer"]
    assert (event.requester_user_id, event.conversation_id) == ("", ref.run_key)


async def test_an_answer_whose_receipt_was_lost_is_found_over_an_hour_later():
    """Fails if a retry that comes late posts a second time, or loses the message's place."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref())
    w.slack.lose_next_answer = True
    with pytest.raises(ConnectionError):
        await w.post(ref, ctx)
    w.later(minutes=70)

    assert await w.post(ref, ctx) == Ended(ts.POSTED)
    (post,) = w.slack.posts
    assert (await w.last()).message_ts == post["ts"]


async def test_a_second_attempt_during_the_first_posts_nothing():
    """Fails if an attempt that overlaps the one that is sending posts too."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref())
    hang = w.slack.hang_after_post()
    first = asyncio.create_task(w.post(ref, ctx))
    await hang.reached.wait()
    with pytest.raises(ApplicationError, match="another attempt"):
        await w.post(ref, ctx)
    hang.release()

    assert await first == Ended(ts.POSTED)
    assert await w.post(ref, ctx) == Ended(ts.POSTED)
    assert len(w.slack.posts) == 1


async def test_an_answer_slack_will_not_show_is_not_sent_again():
    """Fails if a message that may be there is posted again because Slack refuses its history."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref())
    w.slack.lose_next_answer, w.slack.history_refused = True, "missing_scope"
    with pytest.raises(ConnectionError):
        await w.post(ref, ctx)

    assert await w.post(ref, ctx) == Ended(ts.POSTED)
    assert len(w.slack.posts) == 1
    run = await w.last()
    assert (run.outcome, run.message_ts) == (ts.POSTED, None)


async def test_an_attempt_to_post_after_the_run_was_given_up_sends_nothing():
    """Fails if a slow attempt posts an answer after the run ended as failed."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref())
    await w.finish(ref, Ended(ts.FAILED, "error"))
    assert await w.post(ref, ctx) == Ended(ts.SKIPPED, "ended")
    assert w.slack.posts == []


# --- the thread under it -----------------------------------------------------------------


async def test_a_thread_under_the_answer_begins_with_the_ask_and_the_answer():
    """Fails if a reply meets an agent that doesn't know what it posted, numbers of the run's sources are left in it, or a retry adds them twice."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref(), "Two are open [1].")
    source = Citation(1, "notion:page:p", "p")
    await w.post(ref, ctx, [source])
    for _ in range(2):
        await ActivityEnvironment().run(w.runs.prepare_trigger_thread, ref, "s0", [source])

    assert _thread(w, await w.last()) == ["Summarise open requests", "Two are open."]


async def test_somebody_who_replied_first_keeps_the_thread():
    """Fails if preparing a thread puts the run's text after a conversation that has begun."""
    w = await TriggerWorld.publish()
    ref, ctx = await w.answered(w.ref())
    await w.post(ref, ctx)
    run = await w.last()
    thread = ids.conversation_id(TENANT, run.channel, run.message_ts)
    await w.turn.history.append(TENANT, thread, "m1", "user", [{"type": "text", "text": "Which?"}])
    await ActivityEnvironment().run(w.runs.prepare_trigger_thread, ref, "s0", [])
    assert _thread(w, run) == ["Which?"]


def _thread(w, run) -> list[str]:
    key = (TENANT, ids.conversation_id(TENANT, run.channel, run.message_ts))
    return [m["content"][0]["text"] for m in w.turn.history.messages[key]]


@pytest.mark.parametrize("still_published", [True, False])
async def test_a_reply_goes_to_the_agent_that_posted(still_published):
    """Fails if a reply under a posted answer reaches the channel's own agent while the one that posted is still there, or nobody once it is gone."""
    w = await TriggerWorld.publish()
    await make_published(w.agents, "hr-helper")
    agent_id = AGENT if still_published else "gone-helper"
    run = TriggerRun(TENANT, "r", agent_id, TRIGGER, "e", 1, OWNER, "r", w.now)
    await w.store.claim(run, ts.TriggerLimits.of(w.turn.settings))
    await w.store.record_posted(TENANT, "r", "C_IT", "17.5")
    owner = await ActivityEnvironment().run(
        w.turn.thread_agent, TENANT, "hr-helper", "C_IT", "17.5"
    )
    assert owner == (AGENT if still_published else "hr-helper")


# --- who is told -------------------------------------------------------------------------


async def test_three_failures_in_a_row_pause_the_work_and_tell_its_owner_once():
    """Fails if work that keeps failing goes on, or its owner isn't told what to do, or is told twice."""
    w = await TriggerWorld.publish()
    for n in range(3):
        assert w.slack.posts == []
        ref = w.ref(str(n))
        assert (await w.begin(ref)).ctx is not None
        await w.finish(ref, Ended(ts.FAILED, "error"))
        w.later(days=7)

    (told,) = w.slack.in_(f"D-{OWNER}")
    assert told == (
        "The work `IT helper` does by itself every Monday at 09:00 (Singapore) is paused, because "
        "it failed 3 times in a row. See what went wrong on the agent's page, then resume it "
        f"there. {PAGE}"
    )
    assert (await w.begin(w.ref("4"))).reason == ts.PAUSED


async def test_an_owner_slack_will_not_message_does_not_fail_the_run():
    """Fails if an owner who can't be messaged makes telling them fail for ever."""
    w = await TriggerWorld.publish()
    w.slack.refused[OWNER] = "user_disabled"
    ref = w.ref()
    await place_closed(w)
    await w.finish(ref, Ended(ts.SKIPPED, (await w.begin(ref)).reason))
    assert await w.paused() == "place"
