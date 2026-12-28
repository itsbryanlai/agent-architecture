"""Work that starts when a new item comes into a list: what counts as new, which run gets it, and
what happens to it when the run does not post."""

import asyncio
from dataclasses import replace
from decimal import Decimal

import pytest

from agentos import ids
from agentos import trigger_store as ts
from agentos.budgets import BudgetGuard, InMemoryBudgetStore
from agentos.config import TASK_QUEUE
from agentos.connectors.notion import text_block
from agentos.switches import AGENT as AGENT_SWITCH
from agentos.trigger_events import TriggerEvents
from agentos.trigger_runs import Ended
from agentos.trigger_watches import LOOK_EVERY
from agentos.triggers import parse_triggers
from agentos.workflows.trigger_run import TriggerRunWorkflow
from tests.conftest import DB_ID, OTHER_DB_ID, TENANT
from tests.helpers.agents import republish
from tests.helpers.trigger_events import EventWorld, by_event
from tests.helpers.trigger_runs import ADMIN, AGENT, OWNER, TRIGGER, both, says, silent, stored
from tests.helpers.triggers import NEW_ITEM

IT = (AGENT, TRIGGER)


async def items_of(w) -> list[str]:
    """What the run that is started now would work on."""
    ref = w.run_ref()
    await w.begin(ref)
    return await w.store.items(TENANT, ref.run_key)


# --- what is new -------------------------------------------------------------------------


async def test_only_what_came_after_the_publish_starts_work():
    """Fails if an item from before the publish starts a run, or one that came between the publish
    and the first look, up to its last minute, is lost."""
    w = await EventWorld.publish(by_event(when=NEW_ITEM | {"source": DB_ID}))
    await w.change(gone=True)
    w.later(minutes=3)
    w.item("Old")
    w.later(minutes=2, seconds=40)
    await w.change()
    new = [w.item("In the same minute")]
    w.later(minutes=2)
    new.append(w.item("Before the first look"))
    await w.events.refresh()
    assert sorted(await items_of(w)) == sorted(new)
    assert await w.run_to_the_end() == Ended(ts.POSTED)
    for _ in range(3):
        await w.look()
    assert w.started() == 1


async def test_after_a_long_outage_only_the_last_week_is_read():
    """Fails if the first look after an outage reads everything since it began, which on a busy
    list never ends in time, so the work never starts again."""
    w = await EventWorld.publish()
    await w.events.refresh()
    w.item("Would be dropped anyway")
    w.later(days=20)
    recent = w.item("Recent")

    await w.look()

    assert await items_of(w) == [recent]


async def test_what_our_own_connection_made_starts_nothing():
    """Fails if an item an agent made starts work, also one of the connection the workspace had
    before, so that agents start each other for ever."""
    w = await EventWorld.publish()
    await w.events.refresh()
    await w.notion.create_page(DB_ID, {"title": {"title": [{"text": {"content": "Ours"}}]}}, [])
    await w.look()
    w.item("Of the former connection", by=w.notion.bot_id)
    w.notion.bot_id = "notion-bot-2"
    w.item("Ours again", by="notion-bot-2")
    await w.look()
    assert w.started() == 0
    a_person_s = w.item("A person's")
    await w.look()
    assert await items_of(w) == [a_person_s]


async def fails(w):
    w.notion.fail_next_query(ConnectionError("Notion is down"))


async def notion_off(w):
    await w.turn.switches.switch_off(TENANT, "connector", "notion", ADMIN, w.now)


async def notion_on(w):
    await w.turn.switches.switch_on(TENANT, "connector", "notion")


async def agent_off(w):
    await w.turn.switches.switch_off(TENANT, AGENT_SWITCH, AGENT, ADMIN, w.now)


async def agent_on(w):
    await w.turn.switches.switch_on(TENANT, AGENT_SWITCH, AGENT)


async def setting_off(w):
    await w.limited(event_triggers=None)


async def setting_on(w):
    await w.limited(event_triggers="1")


async def nothing(w):
    pass


@pytest.mark.parametrize(
    ("stop", "go_on", "reads"),
    [
        (fails, nothing, 1),
        (notion_off, notion_on, 0),
        (agent_off, agent_on, 0),
        (setting_off, setting_on, 0),
    ],
)
async def test_a_look_that_reads_nothing_loses_nothing(stop, go_on, reads):
    """Fails if what came in while a look failed or was not allowed is never seen, or the list is
    read while the agent, Notion or the setting is off."""
    w = await EventWorld.publish()
    await w.events.refresh()
    w.later(minutes=1)
    new = w.item("Meanwhile")
    before = w.notion.count("query_database")
    for _ in range(2):  # further apart than a look goes back
        await stop(w)
        await w.look()
        w.later(hours=1)
    assert w.notion.count("query_database") == before + 2 * reads
    await go_on(w)
    await w.look()
    assert await items_of(w) == [new]


async def test_a_list_the_agent_may_no_longer_read_is_not_read():
    """Fails if the list is asked for after the agent lost it."""
    w = await EventWorld.publish()
    await w.events.refresh()
    w.item("Secret")
    read = w.agents.published

    async def without_the_list(tenant_id, agent_id, conn=None):
        agent = await read(tenant_id, agent_id, conn)
        return replace(agent, grants=replace(agent.grants, notion_databases=[]))

    w.agents.published = without_the_list
    before = len(w.notion.calls)
    await w.look()
    assert (len(w.notion.calls), w.started()) == (before, 0)


async def test_the_owner_is_told_once_that_the_list_can_t_be_read():
    """Fails if a list that can't be read for long goes unsaid, is told at the first hiccup, or at
    every look."""
    w = await EventWorld.publish()
    for n in range(5):
        await fails(w)
        await w.look()
        assert len(w.told()) == (n >= 2)
    [told] = w.told()
    assert "each time a new item comes into IT requests can't start now: the list" in told
    assert "what comes in meanwhile is not lost" in told


async def test_two_workers_start_one_run():
    """Fails if two workers that look at once start two runs, or tell of one item twice."""
    w = await EventWorld.publish()
    other = type(w.events)(w.runs, w.watches, w.temporal)
    w.item("New")
    hang = w.notion.hang_next_read("query_database")
    first = asyncio.create_task(w.events.refresh())
    await hang.reached.wait()
    await other.refresh()
    assert w.notion.count("query_database") == 1
    hang.release()
    await first
    await both(w.events.refresh(), other.refresh())
    assert w.started() == 1


# --- the watch and the definition --------------------------------------------------------


async def test_another_list_begins_anew_and_the_old_one_s_items_are_dropped():
    """Fails if an item of the list that was watched before starts a run, or an old one of the new
    list does."""
    w = await EventWorld.publish()

    def both_lists(definition):
        lists = definition["grants"]["notion"]["databases"]
        lists.append(lists[0] | {"id": OTHER_DB_ID, "name": "HR requests"})

    await republish(w.agents, AGENT, both_lists)
    await w.store.pause(TENANT, *IT, ts.BY_PERSON, w.now, by=ADMIN)
    w.item("In the old list")
    w.item("Old in the new list", database=OTHER_DB_ID)
    await w.look()
    w.later(minutes=5)
    await w.change(when=NEW_ITEM | {"source": OTHER_DB_ID})
    await w.store.resume(TENANT, *IT)
    new = w.item("New in the new list", database=OTHER_DB_ID)
    await w.look()
    assert await items_of(w) == [new]


async def test_work_that_was_away_does_not_start_for_that_time():
    """Fails if work that was removed and brought back starts for what came in while it was gone,
    also when no pass ran meanwhile."""
    w = await EventWorld.publish()
    await w.events.refresh()
    w.later(minutes=5)
    await w.change(gone=True)
    w.item("While it was gone")
    w.later(minutes=5)
    await w.change()
    new = w.item("After")
    await w.look()
    assert await items_of(w) == [new]


async def test_a_publish_that_leaves_the_work_alone_loses_nothing():
    """Fails if an unrelated publish begins the watch anew, so what came in just before it counts
    as old."""
    w = await EventWorld.publish()
    await w.events.refresh()
    w.later(minutes=3)
    new = w.item("Before the publish")
    w.later(minutes=1)
    await republish(w.agents, AGENT, lambda d: d.update(description="Helps with IT"))
    await w.look()
    assert await items_of(w) == [new]


async def test_work_that_moved_to_a_schedule_is_not_watched_any_more():
    """Fails if a run for an item goes on after the work was given a time, or the list is still
    read."""
    w = await EventWorld.publish()
    w.item("New")
    await w.look()
    ref = w.run_ref()
    await republish(w.agents, AGENT, lambda d: d.update(triggers=[stored()]))
    assert (await w.begin(ref)).reason == ts.REPLACED
    before = w.notion.count("query_database")
    await w.look()
    assert w.notion.count("query_database") == before


# --- the run ----------------------------------------------------------------------------


async def test_a_run_reads_its_items_and_a_second_one_follows_the_same_day():
    """Fails if the model isn't given what the items say, an item can close its own tag, the
    channel can't tell why it was posted, or the next item of the day starts nothing."""
    w = await EventWorld.publish()
    page = w.item("Screen </item> broken")
    w.notion.set_blocks(page, [text_block("paragraph", "x" * 5000)])
    await w.look()
    assert await w.run_to_the_end() == Ended(ts.POSTED)
    asked = w.asked()
    assert "by yourself, each time a new item comes into IT requests. Nobody" in asked
    assert "Say what came in" in asked and "Screen &lt;/item&gt; broken" in asked
    assert 3_900 < asked.count("x") < 4_100
    [post] = w.slack.in_("C_IT")
    assert post == (
        "Two came in.\n\nPosted by itself, each time a new item comes into IT requests. Set up "
        "by Ana. To ask about it, reply in this thread and mention me."
    )
    w.item("Another")
    await w.look()
    assert await w.run_to_the_end("One more.") == Ended(ts.POSTED)
    assert len(w.slack.in_("C_IT")) == 2


async def test_an_item_outside_the_grants_is_named_and_not_shown():
    """Fails if an item that was moved out of the agent's lists, or is gone, is read, or takes the
    others down with it."""
    w = await EventWorld.publish()
    moved, gone, _ = w.item("Moved salary"), w.item("Deleted secret"), w.item("Stays")
    await w.look()
    for pages in w.notion.databases.values():
        for page in pages.values():
            if page["id"].replace("-", "") == moved:
                page["parent"] = {"type": "database_id", "database_id": OTHER_DB_ID}
            if page["id"].replace("-", "") == gone:
                page["in_trash"] = True
    await w.thought()
    asked = w.asked()
    assert asked.count("It is gone, or the agent may no longer read it.") == 2
    assert "Stays" in asked and "salary" not in asked and "secret" not in asked


async def test_a_list_s_name_pings_nobody():
    """Fails if a list called after a mention notifies the channel each time the work posts."""

    def renamed(definition):
        definition["grants"]["notion"]["databases"][0]["name"] = "<!channel> list"

    w = await EventWorld.publish()
    await republish(w.agents, AGENT, renamed)
    w.item("New")
    await w.look()
    await w.run_to_the_end()
    [post] = w.slack.in_("C_IT")
    assert "comes into &lt;!channel&gt; list. Set up" in post and "<!" not in post


async def test_two_attempts_at_a_start_work_on_the_same_items():
    """Fails if a start whose answer was lost is refused by its own row, or takes what came in
    since."""
    w = await EventWorld.publish()
    first = w.item("First")
    await w.look()
    ref = w.run_ref()
    begun, again = await both(w.begin(ref), w.begin(ref))
    assert begun.ctx is not None and begun == again
    w.item("Second")
    await w.look()
    assert (await w.begin(ref)).ctx is not None
    assert await w.store.items(TENANT, ref.run_key) == [first]


# --- a run that does not post -------------------------------------------------------------


async def skipped(w, ref, ctx):
    return Ended(ts.SKIPPED, ts.AGENT_OFF)


async def failed(w, ref, ctx):
    return Ended(ts.FAILED, ts.NO_ANSWER)


async def answer_lost(w, ref, ctx):
    """Slack has the message, the attempt never heard, and the run is given up."""
    hang = w.slack.hang_after_post()
    attempt = asyncio.create_task(w.post(ref, ctx))
    await hang.reached.wait()
    attempt.cancel()
    await asyncio.gather(attempt, return_exceptions=True)
    return Ended(ts.FAILED, ts.ERROR)


@pytest.mark.parametrize(
    ("ends", "posts"), [(skipped, 1), (failed, 1), (answer_lost, 1)], ids=lambda x: str(x)[10:22]
)
async def test_an_item_is_told_of_exactly_once(ends, posts):
    """Fails if an item is lost with a run that did not post, or told of again when the message
    may be in Slack."""
    w = await EventWorld.publish()
    w.item("New")
    await w.look()
    ref, ctx = await w.thought()
    await w.finish(ref, await ends(w, ref, ctx))
    w.close()
    w.later(hours=1)
    await w.look()
    if w.started() == 2:
        await w.run_to_the_end()
    await w.look()
    assert (len(w.slack.in_("C_IT")), w.started()) == (posts, 1 if ends is answer_lost else 2)


async def test_a_late_attempt_does_not_post_for_a_run_that_ended():
    """Fails if an attempt that wakes up after its run was given up posts beside the next run."""
    w = await EventWorld.publish()
    w.item("New")
    await w.look()
    ref, ctx = await w.thought()
    await w.finish(ref, Ended(ts.FAILED, ts.ERROR))
    w.close()
    await w.look()
    assert await w.post(ref, ctx) == Ended(ts.SKIPPED, ts.ENDED)
    assert await w.run_to_the_end() == Ended(ts.POSTED)
    assert len(w.slack.in_("C_IT")) == 1


async def test_a_run_whose_workflow_is_gone_is_ended_and_its_items_go_on():
    """Fails if a run that nobody will finish keeps its items and its place for ever, one that is
    under way is ended, or three in a row don't pause the work."""
    w = await EventWorld.publish()
    new = w.item("New")
    await w.look()
    for n in range(3):
        ref = w.run_ref()
        await w.begin(ref)
        await w.look()
        assert (await w.store.run(TENANT, ref.run_key)).finished_at is None
        w.close()
        await w.look()
        ended = await w.store.run(TENANT, ref.run_key)
        assert (ended.outcome, ended.reason) == (ts.FAILED, ts.ERROR)
        assert w.started() == (n + 2 if n < 2 else 3)
    assert await w.paused() == ts.KEPT_FAILING
    assert len(w.told()) == 1 and "it failed 3 times in a row" in w.told()[0]
    await w.store.resume(TENANT, *IT)
    await w.look()
    assert await items_of(w) == [new]


async def test_items_wait_while_the_work_is_paused():
    """Fails if a run starts for paused work, or what came in meanwhile is dropped."""
    w = await EventWorld.publish()
    await w.store.pause(TENANT, *IT, ts.BY_PERSON, w.now, by=ADMIN)
    new = w.item("New")
    await w.look()
    assert (w.started(), w.told()) == (0, [])
    await w.store.resume(TENANT, *IT)
    await w.look()
    assert await items_of(w) == [new]


async def test_an_owner_who_left_pauses_the_work_and_the_admins_hear_of_it_once():
    """Fails if work goes on in the name of somebody who left, or is stopped without a word
    because no run could start."""
    w = await EventWorld.publish()
    w.slack.people[OWNER] = {"deleted": True}
    w.item("New")
    for _ in range(3):
        await w.look()
    assert (w.started(), await w.paused()) == (0, ts.OWNER_GONE)
    [told] = w.slack.in_(f"D-{ADMIN}")
    assert "set it up, may no longer use the agent" in told


# --- how often, and how much --------------------------------------------------------------


@pytest.mark.parametrize(
    ("limits", "words"),
    [
        ({"trigger_runs_a_day": 1}, "has stopped for today, because it already ran 1 times"),
        ({"trigger_limit_usd": Decimal(0)}, "has stopped for this month, because it reached"),
    ],
)
async def test_the_owner_hears_once_that_a_limit_is_reached(limits, words):
    """Fails if items wait behind a limit and nobody is told, or it is told at every look."""
    w = await EventWorld.publish()
    w.item("New")
    await w.look()
    await w.run_to_the_end()
    await w.limited(**limits)
    w.item("Another")
    for _ in range(3):
        await w.look()
    assert w.started() == 1
    [told] = w.told()
    assert words in told


async def test_the_day_s_limit_does_not_hide_the_month_s():
    """Fails if an owner who was told of the day's limit never hears that the month's is reached,
    which stops the work for weeks."""
    w = await EventWorld.publish()
    w.item("New")
    await w.look()
    await w.run_to_the_end()
    w.item("Another")
    await w.limited(trigger_runs_a_day=1)
    await w.look()
    await w.limited(trigger_runs_a_day=24, trigger_limit_usd=Decimal(0))
    await w.look()
    day, month = w.told()
    assert "for today" in day and "for this month" in month


async def test_a_budget_that_is_used_up_starts_nothing():
    """Fails if a run is started, and refused at its first step, at every pass."""
    w = await EventWorld.publish()
    budgets = InMemoryBudgetStore()
    w.turn.budgets = BudgetGuard(budgets, w.usage, clock=lambda: w.now)
    await budgets.set_budget(TENANT, AGENT, Decimal(0), ADMIN)
    w.item("New")
    await w.look()
    assert w.started() == 0


@pytest.mark.parametrize(
    ("waiting", "at_most", "taken"), [(0, 2, 2), (0, 10, 3), (2, 2, 1), (3, 2, 0)]
)
async def test_a_run_that_may_propose_takes_no_more_than_it_can_propose_for(
    waiting, at_most, taken
):
    """Fails if a run takes items it may propose nothing for any more, which uses them up."""
    w = await EventWorld.publish(
        approval={"approvers": {"*": "U_DANA"}}, max_writes_per_turn=at_most
    )

    async def proposed(_tenant, _trigger):
        return [None] * waiting

    w.turn.waiting_changes = proposed
    for n in range(4):
        w.item(f"New {n}")
    await w.look()
    assert w.started() == (taken > 0)
    if taken:
        assert len(await items_of(w)) == taken


async def test_what_waited_a_week_is_dropped_and_the_owner_hears_of_it_once_a_day():
    """Fails if items that expire are dropped without a word, or each one is told of by itself."""
    w = await EventWorld.publish()
    await w.store.pause(TENANT, *IT, ts.BY_PERSON, w.now, by=ADMIN)
    w.item("One")
    w.item("Two")
    await w.look()
    w.later(minutes=30)
    w.item("Three")
    await w.look()
    w.later(days=7, minutes=-32)
    await w.look()
    assert ["left out 2 new items: nothing could start for 7 days" in t for t in w.told()] == [True]
    w.later(minutes=30)
    await w.look()
    await w.store.resume(TENANT, *IT)
    await w.look()
    assert (len(w.told()), w.started()) == (1, 0)


async def test_a_trigger_that_can_t_go_on_holds_up_no_other():
    """Fails if one list that doesn't answer keeps another trigger's items from starting."""
    w = await EventWorld.publish(by_event(), by_event(id="tr-0000000b", ask="Count them"))
    w.item("New")
    w.notion.fail_next_query(ConnectionError("Notion is down"))
    await w.look()
    assert w.started() == 1


async def test_history_gets_a_count_and_never_what_an_item_says():
    """Fails if a step of the run hands the workflow an item's words or its ID."""
    w = await EventWorld.publish()
    item = w.item("Salary of Ana")
    await w.look()
    ref = w.run_ref()
    begun = await w.begin(ref)
    read = await w.read(ref, begun.ctx)
    assert read.count == 1
    for given in (repr(begun), repr(read)):
        assert "Salary" not in given and item not in given


# --- on Temporal --------------------------------------------------------------------------


async def test_a_new_item_is_posted_about_from_the_look_to_the_message(temporal_scope):
    """Fails if the workflow the pass starts doesn't take the items, read them and post, or the
    pass starts a second one beside it."""
    w = await EventWorld.publish()
    w.events = TriggerEvents(w.runs, w.watches, temporal_scope.client)
    w.now = await temporal_scope.server.get_current_time() - LOOK_EVERY
    await w.change(ask="Say it")
    w.item("Broken screen")
    w.llm.queue(says("One came in."))
    async with w.working(temporal_scope):
        w.now += LOOK_EVERY
        await both(w.events.refresh(), w.events.refresh())
        workflow_id = ids.trigger_workflow_id(TENANT, AGENT, TRIGGER)
        handle = temporal_scope.client.get_workflow_handle_for(TriggerRunWorkflow.run, workflow_id)
        assert await handle.result() == Ended(ts.POSTED)
        w.item("Second")
        w.llm.queue(silent())
        w.now = await temporal_scope.server.get_current_time() + LOOK_EVERY
        await w.events.refresh()
        assert await handle.result() == Ended(ts.SILENT)
    assert len(w.slack.in_("C_IT")) == 1
    assert "Second" in w.asked()


async def test_a_run_with_nothing_to_do_ends_without_a_trace(temporal_scope):
    """Fails if a start whose items another run took asks the model, posts, or fills the page's
    list of runs."""
    w = await EventWorld.publish()
    await w.events.refresh()
    w.now = await temporal_scope.server.get_current_time()
    async with w.working(temporal_scope):
        (trigger,) = parse_triggers([by_event()])
        ended = await temporal_scope.client.execute_workflow(
            TriggerRunWorkflow.run,
            args=[TENANT, AGENT, TRIGGER, "", trigger.starts.sha256],
            id=ids.trigger_workflow_id(TENANT, AGENT, TRIGGER),
            task_queue=TASK_QUEUE,
        )
    assert ended == Ended(ts.SKIPPED, ts.NO_EVENTS)
    assert w.llm.calls == [] and await w.store.runs(TENANT, AGENT, [TRIGGER]) == {}
