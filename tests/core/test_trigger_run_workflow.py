"""A whole run on Temporal's time-skipping server."""

from datetime import timedelta

import pytest
from temporalio.api.enums.v1 import EventType
from temporalio.exceptions import ApplicationError

from agentos import trigger_store as ts
from agentos.trigger_runs import Ended
from tests.conftest import TENANT, eventually
from tests.helpers.trigger_runs import AGENT, OWNER, TRIGGER, TriggerWorld, calls, says, silent


@pytest.mark.parametrize(
    ("replies", "ended", "posts"),
    [
        ([calls("search_items", query="open"), says("Two are open.")], Ended(ts.POSTED), 1),
        ([calls("search_items", query="open"), silent()], Ended(ts.SILENT), 0),
        ([says(None)], Ended(ts.SILENT), 0),
        ([says(None, "max_tokens")], Ended(ts.FAILED, "no_answer"), 0),
        ([says(None, "refusal")], Ended(ts.FAILED, "no_answer"), 0),
        ([calls("search_items", query="open")] * 6, Ended(ts.FAILED, "step_limit"), 0),
        (
            [
                calls("stay_silent", "max_tokens"),
                calls("create_item", title="x"),
                says("Two are open."),
            ],
            Ended(ts.POSTED),
            1,
        ),
        ([], Ended(ts.FAILED, "error"), 0),
    ],
    ids=[
        "posted",
        "silent",
        "nothing to say",
        "cut off",
        "refused",
        "out of steps",
        "calls that are not run",
        "model down",
    ],
)
async def test_how_a_run_ends(temporal_scope, replies, ended, posts):
    """Fails if a run posts when it has no answer, stays quiet when it has one, makes a change, or is kept as something else than what happened."""
    w = await TriggerWorld.publish()
    w.llm.queue(*replies)
    async with w.working(temporal_scope):
        assert await (await w.start(temporal_scope)).result() == ended
    assert len(w.slack.in_("C_IT")) == posts
    run = await w.last()
    assert (run.outcome, run.reason) == (ended.outcome, ended.reason or None)
    assert run.finished_at is not None


async def test_a_limit_reached_between_two_steps_is_not_posted(temporal_scope):
    """Fails if the runtime's own words for a stop are posted as the agent's answer, or the stop counts as a failure."""
    w = await TriggerWorld.publish()
    w.usage.lose = True
    w.llm.queue(calls("search_items", query="open"))
    async with w.working(temporal_scope):
        ended = await (await w.start(temporal_scope)).result()
    assert ended == Ended(ts.SKIPPED, ts.TRIGGER_LIMIT)
    assert w.slack.in_("C_IT") == []
    assert len(w.slack.in_(f"D-{OWNER}")) == 1
    assert (await w.store.state(TENANT, AGENT, TRIGGER)).failures == 0


async def test_a_cost_that_could_not_be_stored_is_kept_when_the_run_ends(temporal_scope):
    """Fails if the next run pays again after a call whose cost was stored nowhere."""
    w = await TriggerWorld.publish()
    w.usage.lose = True
    w.llm.queue(calls("search_items", query="open"))
    mark = w.store.mark_spend_unknown

    async def fails(*args):
        w.store.mark_spend_unknown = mark
        raise ConnectionError("the row was not stored")

    w.store.mark_spend_unknown = fails
    async with w.working(temporal_scope):
        ended = await (await w.start(temporal_scope)).result()
    assert ended.outcome == ts.FAILED
    assert len(w.llm.calls) == 1
    # Not by a run of the next day: the server's clock may be at the end of a month.
    assert (await w.store.month_spend(TENANT, w.now, (AGENT, TRIGGER))).unknown


async def test_a_run_gets_its_end_after_an_outage(temporal_scope):
    """Fails if a run whose end can't be stored for some minutes is left without one."""
    w = await TriggerWorld.publish()
    w.llm.queue(silent())
    finish, refused = w.store.finish, iter(range(8))

    async def fails(*args):
        if next(refused, None) is not None:
            raise ConnectionError("the row was not stored")
        return await finish(*args)

    w.store.finish = fails
    async with w.working(temporal_scope):
        assert await (await w.start(temporal_scope)).result() == Ended(ts.SILENT)
    assert (await w.last()).outcome == ts.SILENT


async def test_a_run_waits_for_a_place(temporal_scope):
    """Fails if a sixth run at once starts, is dropped, or never gets the place that comes free."""
    w = await TriggerWorld.publish()
    w.llm.queue(says("Two are open."))
    async with w.working(temporal_scope):
        w.now = await temporal_scope.server.get_current_time()
        limits = ts.TriggerLimits.of(w.turn.settings)
        others = [
            ts.TriggerRun(
                TENANT, f"o{n}", "hr-helper", f"tr-0000001{n}", "e", 1, OWNER, f"o{n}", w.now
            )
            for n in range(ts.PLACES)
        ]
        for other in others:
            assert (await w.store.claim(other, limits)).outcome == ts.STARTED
        handle = await w.start(temporal_scope)

        async def is_waiting():
            events = (await handle.fetch_history()).events
            return any(e.event_type == EventType.EVENT_TYPE_TIMER_STARTED for e in events)

        await eventually(is_waiting)
        assert w.llm.calls == [] and await w.store.runs(TENANT, AGENT, [TRIGGER]) == {}
        await w.store.finish(TENANT, "o0", ts.SILENT, None, w.now)
        assert await handle.result() == Ended(ts.POSTED)


async def test_a_worker_that_dies_after_the_post_posts_nothing_more(temporal_scope):
    """Fails if a run that goes on in another worker posts again, or ends as anything but posted."""
    w = await TriggerWorld.publish()
    w.llm.queue(says("Two are open."))
    record = w.store.record_posted

    async def dies(*args):
        w.store.record_posted = record
        raise ConnectionError("the worker is gone")

    w.store.record_posted = dies
    async with w.working(temporal_scope):
        handle = await w.start(temporal_scope)
        await eventually(lambda: w.slack.posts)
    async with w.working(temporal_scope):
        assert await handle.result() == Ended(ts.POSTED)
    assert len(w.slack.in_("C_IT")) == 1
    assert (await w.last()).message_ts == w.slack.posts[0]["ts"]


async def test_a_run_ends_itself_after_half_an_hour(temporal_scope):
    """Fails if a run whose steps don't come to an end holds its place for hours."""
    w = await TriggerWorld.publish()
    w.llm.queue(ApplicationError("come back later", next_retry_delay=timedelta(hours=2)))
    async with w.working(temporal_scope):
        handle = await w.start(temporal_scope)
        ended = await handle.result()
        done = await handle.describe()
    assert ended == Ended(ts.FAILED, "too_long")
    assert done.close_time - done.start_time < timedelta(minutes=35)
