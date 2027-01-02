"""A run nobody asked for that wants to change something: what it may draft, that nobody hears of
a change before its message is posted, and what a reply under that message can and can't do."""

from dataclasses import replace
from datetime import timedelta

import pytest

from agentos import ids
from agentos import trigger_store as ts
from agentos.config import TASK_QUEUE
from agentos.connectors.notion import normalize_id
from agentos.models import ApproverDecision, ConversationRef, InboundMessage
from agentos.slack_client import SlackHistoryUnavailable
from agentos.trigger_runs import Ended
from agentos.trigger_watches import InMemoryWatchStore, Seen, Watched
from agentos.triggers import parse_triggers
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.task import TaskWorkflow
from agentos.workflows.trigger_run import TriggerRunWorkflow
from tests.conftest import ALICE, DB_ID, TENANT, eventually, title_prop
from tests.helpers.proposals import (
    DANA,
    cards,
    creates,
    named,
    rows,
    start_run,
    works_by_itself,
)
from tests.helpers.trigger_runs import AGENT, OWNER, calls, says, silent
from tests.helpers.triggers import by_event

CHANNEL = "C_GENERAL"


def items(h) -> list:
    return h.notion.all_pages(DB_ID)


def message(h) -> dict:
    """The one message the run posted."""
    (sent,) = [p for p in h.slack.posts() if p["channel"] == CHANNEL and not p["thread_ts"]]
    return sent


def results(h, call: int) -> list[tuple[str, bool]]:
    """What the model was told of its last calls when it was asked for the ``call``-th time."""
    last = h.llm.calls[call]["messages"][-1]["content"]
    return [(str(r["content"]), bool(r.get("is_error"))) for r in last]


async def yes(h, card, user=DANA):
    handle = h.client.get_workflow_handle_for(TaskWorkflow.run, card["task_id"])
    await handle.signal(TaskWorkflow.approver_decision, ApproverDecision(card["nonce"], user, True))
    return handle


async def test_a_run_posts_and_then_asks_whoever_must_approve(harness):
    """Fails if a change is made without its approver, somebody hears of it before the message
    is there, the message doesn't say who decides, or the run waits for the answer."""
    h = harness
    await works_by_itself(h)
    h.llm.queue(creates("New monitor"), says("I propose a new monitor."))

    assert await (await start_run(h)).result() == Ended(ts.POSTED)

    told, refused = results(h, 1)[0]
    assert "Not done yet." in told and not refused
    sent = message(h)
    assert sent["text"].startswith("I propose a new monitor.\n\nPosted by itself, ")
    assert sent["text"].endswith(
        "\nDana must approve the change above. Replying here doesn't approve it."
    )
    await eventually(lambda: cards(h), timeout=20)
    (card,) = cards(h)
    assert h.slack.posts().index(sent) == 0
    assert (card["to"], items(h)) == (f"D-{DANA}", [])
    assert f"message_ts={sent['ts']}" in card["shown"]
    assert "I propose a new monitor." not in card["shown"]

    assert await (await yes(h, card)).result() == "done"
    assert len(items(h)) == 1
    assert [p["thread_ts"] for p in h.slack.posts() if p["text"].startswith("Filed")] == [
        sent["ts"]
    ]


async def place_closed(h) -> None:
    real = h.acts.run_answer

    async def closes(*args):
        await named(h, DANA, audience={"channels": ["C_HR"], "dm": "everyone"})
        return await real(*args)

    h.acts.run_answer = closes


async def nothing(h) -> None:
    pass


@pytest.mark.parametrize(
    ("then", "happens", "outcome"),
    [
        ([silent()], nothing, ts.FAILED),
        ([says(None)], nothing, ts.FAILED),
        ([calls("search_items", query="x")] * 5, nothing, ts.FAILED),
        ([says("I propose a new monitor.")], place_closed, ts.SKIPPED),
    ],
    ids=["silent", "no answer", "out of steps", "may not post"],
)
async def test_a_run_that_posts_nothing_offers_nothing(harness, then, happens, outcome):
    """Fails if somebody is asked to approve a change that no message tells of, a row of one is
    left, or a run that hid a change counts as a quiet one."""
    h = harness
    await works_by_itself(h)
    await happens(h)
    h.llm.queue(creates("New monitor"), *then)

    ended = await (await start_run(h)).result()

    assert ended.outcome == outcome
    assert (cards(h), await rows(h)) == ([], [])
    assert [p for p in h.slack.posts() if p["channel"] == CHANNEL] == []


@pytest.mark.parametrize(
    ("titles", "most", "kept"),
    [
        (["A", "B"], 5, ["A", "B"]),
        (["A", "A"], 5, ["A"]),
        (["A", "B", "C", "D"], 5, ["A", "B", "C"]),
        (["A", "B"], 1, ["A"]),
    ],
    ids=["two", "the same twice", "more than three", "more than the agent may"],
)
async def test_how_many_changes_one_run_may_propose(harness, titles, most, kept):
    """Fails if one run proposes the same change twice, more than three, or more than its agent
    may make in a turn, or the message counts one that was refused."""
    h = harness
    await works_by_itself(h, max_writes_per_turn=most)
    h.llm.queue(creates(*titles), says("Here they are."))

    await (await start_run(h)).result()

    await eventually(lambda: len(cards(h)) == len(kept), timeout=20)
    assert sorted(r.title for r in await rows(h)) == kept
    assert [refused for _, refused in results(h, 1)] == [
        t in titles[:n] or n >= len(kept) for n, t in enumerate(titles)
    ]
    what = "the change" if len(kept) == 1 else f"the {len(kept)} changes"
    assert f"Dana must approve {what} above." in message(h)["text"]


async def test_a_change_nobody_can_approve_is_refused_before_anything_is_posted(harness):
    """Fails if a run speaks of a change whose approvers are only the person who set it up."""
    h = harness
    h.slack.groups["S0FINANCE"] = [OWNER]
    await works_by_itself(h, "S0FINANCE")
    h.llm.queue(creates("New monitor"), says("Nothing to propose."))

    await (await start_run(h)).result()

    ((told, refused),) = results(h, 1)
    assert refused and "can" in told
    assert "approve" not in message(h)["text"]
    assert await rows(h) == []


async def test_a_draft_refused_when_it_is_tried_again_is_not_offered(harness):
    """Fails if a change that was stored, and then refused because its approver was taken away
    meanwhile, is offered all the same."""
    h = harness
    await works_by_itself(h)
    put = h.acts.content.put_draft

    async def loses_the_answer(*args):
        h.acts.content.put_draft = put
        await put(*args)
        await named(h, "")
        raise ConnectionError("the answer was lost")

    h.acts.content.put_draft = loses_the_answer
    h.llm.queue(creates("New monitor"), says("Nothing to propose."))

    assert await (await start_run(h)).result() == Ended(ts.POSTED)

    assert "approve" not in message(h)["text"]
    assert (cards(h), await rows(h)) == ([], [])


async def test_a_message_that_is_there_offers_its_changes_even_if_its_step_failed(harness):
    """Fails if a message says that Dana must approve and nobody asks her, because the step
    that posted it failed afterwards."""
    h = harness
    await works_by_itself(h)

    async def fails(*_):
        raise ConnectionError("the audit is down")

    h.acts.record_run_answer = fails
    h.llm.queue(creates("New monitor"), says("I propose a new monitor."))

    assert (await (await start_run(h)).result()).outcome == ts.FAILED

    await eventually(lambda: cards(h), timeout=20)
    assert "Dana must approve" in message(h)["text"]


async def test_a_message_whose_place_is_not_known_tells_its_owner(harness):
    """Fails if a change is dropped, or told of nowhere, because Slack won't say where the
    message that proposed it is."""
    h = harness
    await works_by_itself(h)
    h.slack.fail_after_post()
    h.slack.refuse_history(SlackHistoryUnavailable("missing_scope"))
    h.llm.queue(creates("New monitor"), says("I propose a new monitor."))

    assert await (await start_run(h)).result() == Ended(ts.POSTED)

    await eventually(lambda: cards(h), timeout=20)
    (card,) = cards(h)
    assert "Read its message" not in card["shown"]
    assert await (await yes(h, card)).result() == "done"
    assert [p["text"][:5] for p in h.slack.posts() if p["channel"] == f"D-{OWNER}"] == ["Filed"]


async def test_a_run_cut_off_before_it_asked_starts_each_task_once(harness):
    """Fails if a change is lost when the step that offers it dies after storing, a second task
    is started for one that has its own, or that keeps the next change from being offered."""
    h = harness
    await works_by_itself(h)
    listed, ended = h.acts.list_proposal, []

    async def dies_once(spec, task_id):
        await listed(spec, task_id)
        if not ended:
            ended.append(task_id)
            # The first change has had its task, which is over.
            other = await h.client.start_workflow(
                TaskWorkflow.run, "not a task", id=task_id, task_queue=TASK_QUEUE
            )
            await other.terminate()
            raise ConnectionError("the worker is gone")

    h.acts.list_proposal = dies_once
    h.llm.queue(creates("A", "B"), says("I propose two."))

    assert await (await start_run(h)).result() == Ended(ts.POSTED)

    await eventually(lambda: cards(h), timeout=20)
    # The run started the second after the first, so a card of the first would be here.
    (card,) = cards(h)
    assert card["task_id"] != ended[0]
    assert sorted(r.title for r in await rows(h)) == ["A", "B"]


async def test_the_next_run_does_not_propose_what_already_waits(harness):
    """Fails if every run asks again for the change that waits, a different one is held up by
    it, or more than three of one work wait at once."""
    h = harness
    await works_by_itself(h)
    h.llm.queue(creates("A"), says("I propose A."))
    await (await start_run(h, 1)).result()
    await eventually(lambda: len(cards(h)) == 1, timeout=20)

    await h.wf_env.sleep(timedelta(days=1))
    h.llm.queue(creates("A", "B", "C", "D"), says("I propose more."))
    await (await start_run(h, 2)).result()

    assert '"A"' in h.llm.calls[2]["messages"][0]["content"][0]["text"]
    told = results(h, 3)
    assert told[0] == ("This already waits for Dana's approval.", True)
    assert [refused for _, refused in told] == [True, False, False, True]
    await eventually(lambda: len(cards(h)) == 3, timeout=20)

    await h.wf_env.sleep(timedelta(days=1))
    h.llm.queue(creates("E"), says("Nothing more."))
    await (await start_run(h, 3)).result()
    assert [refused for _, refused in results(h, 5)] == [True]
    assert sorted(r.title for r in await rows(h)) == ["A", "B", "C"]


# --- a reply under the message ---------------------------------------------------------------


async def test_a_reply_does_not_approve_the_change_or_draft_it_again(harness):
    """Fails if "yes, do it" from somebody in the thread makes the change or drafts it a second
    time, the agent there isn't told that it waits, or can't list it, or a change of that
    person's own is refused."""
    h = harness
    await works_by_itself(h)
    h.llm.queue(creates("New monitor"), says("I propose a new monitor."))
    await (await start_run(h)).result()
    await eventually(lambda: cards(h), timeout=20)
    thread = message(h)["ts"]

    made = creates("New monitor", "New chair")
    made.tool_calls.append(calls("my_tasks").tool_calls[0])
    made.tool_calls[-1].id = "t9"
    h.llm.queue(made, says("It waits for Dana."))
    reply = {"kind": "message", "agent_id": AGENT, "user_id": ALICE, "text": "yes, do it"}
    place = {"channel": CHANNEL, "thread_ts": thread, "channel_kind": "channel"}
    await h.acts.content.put_inbound(TENANT, "Ev1", reply | place)
    await h.client.start_workflow(
        ConversationWorkflow.run,
        ConversationRef(TENANT, AGENT, CHANNEL, thread),
        id=ids.conversation_id(TENANT, CHANNEL, thread),
        task_queue=TASK_QUEUE,
        start_signal="message",
        start_signal_args=[
            InboundMessage("Ev1", ALICE, "", CHANNEL, thread, "channel", text_stored=True)
        ],
    )
    await eventually(lambda: len(h.llm.calls) == 4, timeout=20)

    begins = h.llm.calls[2]["messages"][0]["content"][0]["text"]
    assert '"New monitor"' in begins and "A reply here doesn't approve them." in begins
    told = results(h, 3)
    assert told[0] == ("This already waits for Dana's approval.", True)
    assert not told[1][1]
    assert "Changes this agent proposed by itself in this thread" in told[2][0]
    assert "New monitor" in told[2][0]
    assert items(h) == []
    assert [c["to"] for c in cards(h) if c["to"] == f"D-{DANA}"] == [f"D-{DANA}"]


async def test_the_same_words_for_another_item_are_another_change(harness):
    """Fails if a change is refused as waiting already although it is about another new item."""
    h = harness
    work = by_event(id="tr-0000000a", owner=OWNER, post_to=CHANNEL)
    await works_by_itself(h, triggers=[work], max_writes_per_turn=1)
    h.acts.settings = replace(h.acts.settings, event_triggers="1")
    now = await h.wf_env.server.get_current_time()
    h.acts.clock = h.notion.clock = lambda: now
    (parsed,) = parse_triggers([work])
    what, watches = parsed.starts.sha256, InMemoryWatchStore(h.acts.triggers)
    await watches.keep(TENANT, [Watched(AGENT, "tr-0000000a", what, now)])
    look = await watches.take(TENANT, now)
    found = [h.notion.add_page(DB_ID, {"Name": title_prop(t)})["id"] for t in ("One", "Two")]
    await watches.looked(look, [Seen(normalize_id(i), True) for i in found], ["bot"], now)
    h.llm.queue(creates("New chair"), says("I propose a chair."))
    h.llm.queue(creates("New chair"), says("And one more."))
    for number in (1, 2):
        run = await h.client.execute_workflow(
            TriggerRunWorkflow.run,
            args=[TENANT, AGENT, "tr-0000000a", "", what],
            id=f"{ids.trigger_workflow_id(TENANT, AGENT, 'tr-0000000a')}-{number}",
            task_queue=TASK_QUEUE,
        )
        assert run == Ended(ts.POSTED)
        assert len(await rows(h)) == number
