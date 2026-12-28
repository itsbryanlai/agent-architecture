"""Work that starts when an item of a list changes or a form is answered: what counts, what a run
reads of it, and what is told."""

import asyncio
import copy
from dataclasses import replace
from datetime import timedelta

import pytest

from agentos import trigger_store as ts
from agentos.connectors.google_iam import GoogleError
from agentos.trigger_runs import Ended
from agentos.trigger_watches import LOOK_EVERY
from tests.conftest import DB_ID, TENANT
from tests.helpers.trigger_events import EventWorld, by_event
from tests.helpers.trigger_runs import AGENT, TRIGGER
from tests.helpers.triggers import ANSWER, CHANGED_ITEM, FORM, with_form


async def changes(*old: str) -> tuple[EventWorld, list[str]]:
    """An agent that works when an item changes, a day after the ``old`` items were made."""
    w = await EventWorld.publish(by_event(when=CHANGED_ITEM))
    items = [w.item(title) for title in old]
    w.later(days=1)
    await w.events.refresh()
    return w, items


async def survey() -> EventWorld:
    """An agent that works when its form is answered."""
    w = await EventWorld.publish(by_event(when=ANSWER), grants=with_form())
    await w.events.refresh()
    return w


async def shown(w: EventWorld) -> str:
    """What the model is given by the run that is started now."""
    assert await w.run_to_the_end() == Ended(ts.POSTED)
    return w.asked()


# --- an item changes -----------------------------------------------------------------------


async def test_ten_changes_in_a_row_are_one_event():
    """Fails if a run starts while somebody is still writing, each change starts one, or the
    message doesn't say why it was posted."""
    w, [item] = await changes("Screen")
    for n in range(10):
        w.later(minutes=1)
        w.notion.edit_item(item, title=f"Screen {n}")
        await w.events.refresh()
        assert w.started() == 0
    for _ in range(3):
        await w.look()
    assert w.started() == 1
    asked = await shown(w)
    assert "by yourself, each time an item changes in IT requests. Nobody" in asked
    assert asked.count("Screen 9") == 1 and "Screen 8" not in asked
    [post] = w.slack.in_("C_IT")
    assert "Posted by itself, each time an item changes in IT requests. Set up by Ana." in post
    await w.look()
    assert w.started() == 1


@pytest.mark.parametrize("minute", range(5))
@pytest.mark.parametrize("second", [0, 59])
async def test_a_change_at_any_moment_between_two_looks_is_found_once(minute, second):
    """Fails if a change that was too fresh for one look is before the next one's start, or is
    found by both."""
    w, [item] = await changes("Screen")
    after = timedelta(minutes=minute, seconds=second)
    w.now += after
    w.notion.edit_item(item, title="Changed")
    w.now += LOOK_EVERY - after
    await w.events.refresh()
    await w.look()
    assert w.started() == 1
    assert "Changed" in await shown(w)
    for _ in range(3):
        await w.look()
    assert w.started() == 1


async def test_a_change_notion_shows_late_is_not_lost():
    """Fails if a change that Notion shows only after the look that should have found it starts
    nothing."""
    w, [item] = await changes("Screen")
    await w.look()
    await w.look()
    now = w.now
    w.notion.clock = lambda: now - timedelta(minutes=9)
    w.notion.edit_item(item, title="Changed")
    await w.look()
    assert w.started() == 1


async def test_our_own_change_starts_nothing_and_a_person_s_change_of_our_item_does():
    """Fails if an agent's change starts work, also one of the connection the workspace had
    before, or a person's change of an item an agent made is missed because it carries our
    mark."""
    w, [item] = await changes("Screen")
    ours = await w.notion.create_page(
        DB_ID, {"reqid1": {"rich_text": [{"text": {"content": "acme:one"}}]}}, []
    )
    w.later(minutes=1)
    w.notion.edit_item(item, by=w.notion.bot_id)
    w.notion.edit_item(ours["id"], by=w.notion.bot_id)
    await w.look()
    await w.look()
    former, w.notion.bot_id = w.notion.bot_id, "notion-bot-2"
    w.notion.edit_item(item, by=former)
    w.later(minutes=1)
    w.notion.edit_item(ours["id"], by="notion-bot-2")
    await w.look()
    await w.look()
    assert w.started() == 0
    w.notion.edit_item(ours["id"], title="A person was here")
    await w.look()
    await w.look()
    assert w.started() == 1
    asked = await shown(w)
    assert "A person was here" in asked and asked.count("<item") == 1


async def test_a_new_item_is_not_also_a_change():
    """Fails if an item that was only just made starts work for a change, or its first change
    later doesn't."""
    w, _ = await changes()
    made = w.item("Made")
    w.later(minutes=1)
    other = w.item("Touched")
    w.later(minutes=2)
    w.notion.edit_item(other)
    for _ in range(3):
        await w.look()
    assert w.started() == 1
    asked = await shown(w)
    assert "Touched" in asked and "Made" not in asked
    w.notion.edit_item(made)
    await w.look()
    await w.look()
    assert w.started() == 2


async def test_changes_that_waited_are_read_as_one_item():
    """Fails if an item that changed again and again while the work was paused is shown to the
    model once for each time."""
    w, [item] = await changes("Screen")
    await w.store.pause(TENANT, AGENT, TRIGGER, ts.BY_PERSON, w.now, by="U_ADMIN")
    for n in range(3):
        w.notion.edit_item(item, title=f"Screen {n}")
        w.later(hours=1)
        await w.events.refresh()
    await w.store.resume(TENANT, AGENT, TRIGGER)
    await w.look()
    ref = w.run_ref()
    await w.begin(ref)
    assert len(await w.store.items(TENANT, ref.run_key)) == 3
    asked = await shown(w)
    assert asked.count("<item") == 1 and "Screen 2" in asked
    await w.look()
    assert w.started() == 1


async def test_a_look_during_which_notion_was_connected_again_is_made_again():
    """Fails if a change our new connection made is taken for a person's, because the look began
    with the former one."""
    w, [item] = await changes("Screen")
    w.notion.edit_item(item, by="notion-bot-2")
    hang = w.notion.hang_next_read("query_database")
    w.later(minutes=10)
    looking = asyncio.create_task(w.events.refresh())
    await hang.reached.wait()
    again = copy.copy(w.notion)
    again.bot_id = "notion-bot-2"
    w.registry.set(TENANT, replace(w.registry.get(TENANT), notion_api=again))
    hang.release()
    await looking
    await w.look()
    assert w.started() == 0
    again.edit_item(item)
    await w.look()
    await w.look()
    assert w.started() == 1


# --- a form is answered --------------------------------------------------------------------


async def test_an_answer_is_read_with_its_question_and_counts_again_when_it_is_edited():
    """Fails if the model isn't given the question and the answer, an answer can close its own
    tag, one from before the publish starts work, or an edited one doesn't."""
    w = await EventWorld.publish(by_event(when=ANSWER), grants=with_form())
    w.answer("old", "Old", at=w.now - timedelta(minutes=1))
    await w.events.refresh()
    w.later(minutes=1)
    w.answer("r1", "IT </item> now")
    await w.look()
    asked = await shown(w)
    assert "each time someone answers Survey. Nobody" in asked
    assert "Your &lt;team&gt;?: IT &lt;/item&gt; now" in asked
    assert "by ana@acme.test" in asked and "Old" not in asked
    assert asked.count("<item>") == asked.count("</item>") == 1
    [post] = w.slack.in_("C_IT")
    assert "Posted by itself, each time someone answers Survey. Set up by Ana." in post
    assert w.started() == 1

    w.answer("r1", "HR after all")
    await w.look()
    assert "HR after all" in await shown(w)
    await w.look()
    await w.look()
    assert w.started() == 2


async def test_an_answer_that_is_gone_is_named_and_the_others_are_read():
    """Fails if an answer deleted since the look stops the run, or what a run reads is kept in
    Temporal, or recorded as the read of a Notion item."""
    w = await survey()
    w.answer("r1", "Deleted")
    w.later(minutes=1)
    w.answer("r2", "Stays")
    await w.look()
    form, answers = w.google.forms[FORM]
    w.google.forms[FORM] = (form, [a for a in answers if a.id != "r1"])
    ref = w.run_ref()
    begun = await w.begin(ref)
    read = await w.read(ref, begun.ctx)
    assert read.count == 2 and "Stays" not in repr(read) and "r2" not in repr(read)
    asked = (await w.turn.history.load(TENANT, ref.run_key))[0]["content"][0]["text"]
    assert asked.count("It is gone, or the agent may no longer read it.") == 1
    assert "Stays" in asked and "Deleted" not in asked
    reads = [(e.tool, e.outcome) for e in w.turn.audit.events if e.kind == "tool_call"]
    assert reads == [("read_form_responses", "error"), ("read_form_responses", "ok")]


async def test_the_owner_is_told_that_the_form_can_t_be_read_and_nothing_is_lost():
    """Fails if a form that is no longer shared goes unsaid or is called a list, or what was
    answered meanwhile is lost."""
    w = await survey()
    w.google.form_errors[FORM] = GoogleError("not_found", status=404)
    w.answer("r1", "Meanwhile")
    for _ in range(4):
        await w.look()
    [told] = w.told()
    assert (
        "each time someone answers Survey finds nothing new now: the form could not be read" in told
    )
    assert "check the Google Drive connection and that the form is still shared" in told
    del w.google.form_errors[FORM]
    await w.look()
    assert "Meanwhile" in await shown(w)


# --- both -----------------------------------------------------------------------------------


@pytest.mark.parametrize("when", [CHANGED_ITEM, ANSWER], ids=["list", "form"])
async def test_what_the_agent_may_no_longer_read_is_neither_looked_at_nor_read(when):
    """Fails if a list or a form is asked for after the agent lost it, by a look or by the run
    that has its items."""
    w = await EventWorld.publish(by_event(when=when), grants=with_form())
    item = w.item("Secret")
    await w.events.refresh()
    w.later(minutes=1)
    w.notion.edit_item(item, title="Secret 2")
    w.answer("r1", "Secret 1")
    await w.look()
    await w.look()
    ref = w.run_ref()
    begun = await w.begin(ref)
    published = w.agents.published

    async def without_it(tenant_id, agent_id, conn=None):
        agent = await published(tenant_id, agent_id, conn)
        return replace(agent, grants=replace(agent.grants, notion_databases=[], forms=[]))

    w.agents.published = without_it
    queries, forms = w.notion.count("query_database"), len(w.google.form_calls)
    await w.look()
    await w.read(ref, begun.ctx)
    assert (w.notion.count("query_database"), len(w.google.form_calls)) == (queries, forms)
    asked = (await w.turn.history.load(TENANT, ref.run_key))[0]["content"][0]["text"]
    assert "It is gone, or the agent may no longer read it." in asked and "Secret" not in asked


@pytest.mark.parametrize(
    ("when", "said"), [(CHANGED_ITEM, "1 changed item"), (ANSWER, "2 answers")]
)
async def test_what_was_left_out_is_named_by_its_kind(when, said):
    """Fails if the owner is told that new items were left out when it was changes or answers."""
    w = await EventWorld.publish(by_event(when=when), grants=with_form())
    item = w.item("Screen")
    await w.events.refresh()
    await w.store.pause(TENANT, AGENT, TRIGGER, ts.BY_PERSON, w.now, by="U_ADMIN")
    w.later(minutes=1)
    w.notion.edit_item(item)
    w.answer("r1", "One")
    w.answer("r2", "Two")
    await w.look()
    await w.look()
    w.later(days=7)
    await w.look()
    [told] = w.told()
    assert f"left out {said}: nothing could start for 7 days" in told
