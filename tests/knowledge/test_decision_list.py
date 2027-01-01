"""From a tag in a Slack thread to the list of the places the decision makes wrong, over fakes.
What is asserted is what stands in the thread."""

import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.content_store import StoredStep
from agentos.decision_thread import UNDERSTAND_PROMPT
from agentos.finding import JUDGE_PROMPT
from agentos.llm import UnreadableReply
from agentos.models import LLMResponse, TurnContext
from agentos.rollout_store import BUSY, ENDED, InMemoryRolloutStore
from agentos.slack_client import SlackHistoryUnavailable
from agentos.switches import CONNECTOR, DRIVE, NOTION
from agentos.tool_catalog import ManifestCatalog
from tests.conftest import ALICE, BOB, BOB_NOTION, PAGE_A1, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.decisions import (
    CHANNEL,
    CLEAR,
    NOT_CLEAR,
    TAG,
    THREAD,
    a_talk,
    guest,
    message,
    visible,
)
from tests.helpers.finding import A_CALL, AGENT, LosesAnswers, paragraph, spend_the_budget
from tests.helpers.knowledge import plain

DECIDED = "The launch moves from 7 March to 14 March."
FOUND = "I found 1 place that seems wrong now."
BUTTON = "[Say what changes]"
REPLACED = "Somebody asked again in this thread, so this question is closed."
PAUSED = "IT helper is paused in this channel until its owner reviews who can see it."
LATER = "1700000400.000100"
SLACKS_WAIT = timedelta(seconds=301)
AN_HOUR, A_DAY = timedelta(minutes=61), timedelta(hours=24, minutes=1)


@pytest.fixture
async def talk(temporal_scope):
    async with a_talk(temporal_scope) as talk:
        yield talk


def when(talk, prompt: str, hook) -> None:
    """Run ``hook`` as the model is first asked with ``prompt``."""
    answers, done = talk.world.llm.answers, []

    def reply(call):
        if call["system"] == prompt and not done:
            done.append(True)
            hook()
        return answers(call)

    talk.world.llm.answers = reply


def asked(talk, prompt: str) -> list[str]:
    """What the model read each time it was asked with ``prompt``."""
    calls = [call for call in talk.world.llm.calls if call["system"] == prompt]
    return [call["messages"][0]["content"][0]["text"] for call in calls]


async def test_a_tag_on_a_decision_gets_the_list_and_nothing_else_changes(talk):
    """Fails if the list misses what was found, what was checked or what was not, names a place
    that stays right, or leaves words of the thread behind or in Temporal's history."""
    talk.say(message(f"{DECIDED} <@{ALICE}>, please tell the hall."))
    page = talk.world.notion.free_pages[plain(PAGE_A1)]
    page["last_edited_by"] = {"object": "user", "id": BOB_NOTION}

    await talk.tag()
    assert await talk.ended() == "Listed"

    [text] = talk.said()
    today = re.compile(r"\d+ \w+ \d{4}, \d\d:\d\d UTC")
    assert today.sub("TODAY", text).split("\n") == [
        "*What this decision affects*",
        f"This is what I understood from Bob: {DECIDED}",
        '• the launch: from "7 March" to "14 March"',
        FOUND,
        "*Wrong now, as far as I can tell*",
        "*<https://www.notion.so/aaaaaaaa000000000000000000000002|Launch plan>*",
        "Bob probably looks after it: they edited it last.",
        '• "7 March" should be "14 March": The launch is on 7 March.',
        "*What I checked*",
        '• "IT wiki" in Notion: 3 pages. I last went through it on TODAY.',
        '• "Team folder" in Google Drive: 4 files. I last went through it on TODAY.',
        '• The list "IT requests": 0 items, read just now.',
        "• I opened 3 documents again to see how they are now.",
        "*What I didn't check*",
        '• "Team folder" in Google Drive: 1 file of a kind I don\'t read.',
        "• I don't read comments, captions or text in pictures.",
        "I haven't changed anything.",
    ]
    run = await talk.run_of()
    assert (run.state, run.asked_text, run.thread) == ("done", "", None)
    for workflow_id in (run.rollout_id, f"{TENANT}:conv:{CHANNEL}:{THREAD}"):
        history = await talk.world.client.get_workflow_handle(workflow_id).fetch_history()
        for words in ("March", "launch", "affect?", "Bob"):
            assert words not in history.to_json()


@pytest.mark.parametrize(
    ("channel", "kind"),
    [(CHANNEL, "channel"), ("D_ALICE", "im")],
    ids=["outside a thread", "direct message"],
)
async def test_the_words_of_the_tag_are_enough(talk, channel, kind):
    """Fails if a tag that says the decision itself, outside a thread or in a direct message,
    gets a question, no list, or the list somewhere else."""
    await talk.tag(DECIDED, thread=TAG, channel=channel, kind=kind)
    await talk.ended()

    [text] = talk.said()
    assert "understood from Alice" in text and FOUND in text
    post = next(p for p in talk.slack.posts() if FOUND in visible(p))
    assert (post["channel"], post["thread_ts"]) == (channel, TAG)


@pytest.mark.parametrize(
    "understood",
    [
        NOT_CLEAR,
        CLEAR | {"settled": False},
        CLEAR | {"changes": [*CLEAR["changes"] * 3, *NOT_CLEAR["changes"]]},
        CLEAR | {"changes": [*CLEAR["changes"], CLEAR["changes"][0] | {"old": "x" * 201}]},
    ],
    ids=["no old value", "not agreed", "too many changes", "an old value too long"],
)
async def test_an_unclear_decision_is_asked_for_once_and_the_answer_is_looked_for(talk, understood):
    """Fails if the agent guesses, takes an answer that is not from the person who asked, or
    leaves the button on a question that was answered."""
    talk.understood = understood
    talk.say(message("The launch moves to 14 March."))
    await talk.tag()
    run = await talk.waiting()
    [question] = talk.said()
    assert question == (
        "I read this thread, but I can't tell what changes from what to what. Alice, tell me "
        "what changes, and I'll look for the places that are wrong now. Only you can answer, "
        f"within 24 hours.\n{BUTTON}"
    )

    await talk.answer(run, "not hers", by=BOB, new="1 May")
    await talk.answer(run, "hers")
    assert await talk.ended() == "Listed"

    answered, listed = talk.said()
    assert answered == (
        'Thanks. What changes: the launch, from "7 March" to "14 March". I\'m looking for the places '
        "that are wrong now. The list comes in this thread."
    )
    assert "Alice told me what changes:" in listed and FOUND in listed


START = "[List what this decision affects]"


@pytest.mark.parametrize(
    ("text", "before", "stands"),
    [
        ("Which decision do you mean?", True, True),
        ("The launch is on 7 March.", True, False),
        ("Which decision do you mean?", False, False),
    ],
    ids=["it asks back", "it answers", "no talk before"],
)
async def test_an_answer_that_asks_back_can_start_the_list(talk, text, before, stands):
    """Fails if the person who is asked back must write it all again, or if the button stands
    under answers it does not belong to."""
    talk.say(message(DECIDED))
    talk.world.llm.answers = lambda call: LLMResponse(text, [], "end_turn", usage=A_CALL)

    await talk.tag(ts=TAG if before else THREAD)

    shown = await eventually(lambda: next((t for t in talk.answers() if text in t), None))
    assert (START in shown) is stands


async def test_the_list_that_was_started_gets_no_second_button(talk):
    """Fails if an answer that says the list is coming offers to start it again."""
    talk.say(message(DECIDED))
    answers = talk.world.llm.answers

    def asks_too(call):
        last = call["messages"][-1]["content"]
        done = any(block["type"] == "tool_result" for block in last)
        text = "I'm looking. Is that all?"
        return LLMResponse(text, [], "end_turn", usage=A_CALL) if done else answers(call)

    talk.world.llm.answers = asks_too
    await talk.tag()

    shown = await eventually(lambda: next((t for t in talk.answers() if "all?" in t), None))
    assert START not in shown


async def test_a_list_started_under_any_kind_of_step_gets_no_second_button(talk):
    """Fails if the button stands under an answer that says the list is coming, when a specialist
    gave it or it was asked for again with its sources."""
    row = {"user_id": ALICE, "channel": CHANNEL, "thread_ts": THREAD, "ts": TAG}
    content, chat = talk.acts.content, ids.conversation_id(TENANT, CHANNEL, THREAD)
    await content.put_inbound(TENANT, "Ev1", row | {"channel_kind": "channel"})
    used = {"type": "tool_use", "id": "t", "name": "find_affected_places", "input": {}}
    text = "I'm looking. Is that all?"
    said = [{"type": "text", "text": text}]
    ctx = TurnContext(TENANT, AGENT, 1, ALICE, CHANNEL, THREAD, "channel")
    started = StoredStep("tool_use", [used])
    answer = StoredStep("end_turn", said, text)
    await content.put_step(TENANT, chat, "Ev1:h1:s0", started)
    await content.put_step(TENANT, chat, "Ev2:s0", started)
    await content.put_inbound(TENANT, "Ev2", row | {"channel_kind": "channel"})
    for key in ("Ev1:s1", "Ev1:h1:s1", "Ev1:h1:s1:cite", "Ev2:s1:cite"):
        await content.put_step(TENANT, chat, key, answer)
        ts = await talk.slack.post_message(CHANNEL, "Thinking…", THREAD)
        finalize = talk.acts.finalize_model_reply
        await ActivityEnvironment().run(finalize, ctx, ts, key, [], False)

    assert [START in shown for shown in talk.answers()] == [True, False, False, False]


async def test_a_detail_that_replaces_nothing_raises_no_question(talk):
    """Fails if the agent asks back although it knows what changes from what to what, because
    something else in the decision is only new, or if the list hides that it did not look for
    that."""
    start = {"what": "who hears it first", "old": "", "new": "the press", "messages": [1]}
    talk.understood = CLEAR | {"changes": [*CLEAR["changes"], start]}
    talk.say(message("The launch moves from 7 March to 14 March. The press hears it first."))
    await talk.tag()

    assert await talk.ended() == "Listed"
    [listed] = talk.said()
    not_looked_for = "because the thread doesn't say what it was before: who hears it first"
    assert FOUND in listed and not_looked_for in listed


async def test_only_people_who_may_use_the_agent_decide(talk):
    """Fails if what a guest, a program or somebody after the tag wrote counts, or the people
    left out are not said."""
    talk.slack.users["U_GUEST"] = guest("U_GUEST")
    talk.say(
        message(DECIDED, 1),
        message("No, to 21 April!", 2, "U_GUEST"),
        message("Reminder: 22 April", 3, "U_BOT9", is_bot=True),
        replace(message("Make it 23 April"), ts=LATER),
    )

    await talk.tag()
    await talk.ended()

    [read] = asked(talk, UNDERSTAND_PROMPT)
    assert DECIDED in read and "April" not in read
    left_out = "I left out what 1 person wrote: they may not use this agent, or I couldn't check"
    assert left_out in talk.said()[0]


def too_many(talk):
    talk.say(*(replace(message("x"), ts=f"1700000200.{n:06d}") for n in range(501)))


def too_slow(talk):
    talk.slack.limit_next_thread_page(16 * 60)


def refused(talk):
    talk.slack.refuse_history(SlackHistoryUnavailable("missing_scope"))


@pytest.mark.parametrize(
    ("limit", "why"),
    [
        (too_many, "This thread is too long for me to read"),
        (too_slow, "Slack gave me this thread too slowly"),
        (refused, "Slack doesn't let me read this thread"),
    ],
    ids=["too long", "too slow", "refused"],
)
async def test_half_a_thread_is_never_taken_for_the_whole(talk, limit, why):
    """Fails if a decision is read from a part of the thread, or the person isn't told why
    they are asked."""
    talk.say(message(DECIDED))
    limit(talk)

    await talk.tag()
    await talk.waiting()

    [question] = talk.said()
    assert question.startswith(why) and question.endswith(BUTTON)
    assert DECIDED not in asked(talk, UNDERSTAND_PROMPT)[0]


async def test_a_long_thread_is_read_page_by_page_and_slacks_wait_is_kept(talk):
    """Fails if a page is lost or read twice, or a rate limit ends the reading."""
    talk.slack.thread_page_size = 2
    talk.say(*(message(f"word{n}", n) for n in range(1, 6)), message(DECIDED, 6))
    talk.slack.limit_next_thread_page(300)

    await talk.tag()
    await talk.ended(after=SLACKS_WAIT)

    [read] = asked(talk, UNDERSTAND_PROMPT)
    assert re.findall(r"word\d", read) == [f"word{n}" for n in range(1, 6)]
    assert FOUND in talk.said()[0]


# --- a run that ends without a list -------------------------------------------------------------


async def tick_removed(talk):
    await republish(talk.world.agents, AGENT, lambda d: d.update(actions=["search_items"]))


async def setting_removed(talk):
    talk.acts.catalog = ManifestCatalog(False)


async def agent_off(talk):
    await talk.world.switches.switch_off(TENANT, "agent", AGENT, "U_ADMIN", datetime.now(UTC))


async def channel_removed(talk):
    elsewhere = {"channels": ["C_OTHER"], "dm": "everyone"}
    await republish(talk.world.agents, AGENT, lambda d: d.update(audience=elsewhere))


async def channel_paused(talk):
    await talk.acts.pauses.open_pause(TENANT, AGENT, CHANNEL, "guest", datetime.now(UTC))


async def nothing(talk):
    pass


NOT_ON = (
    "I stopped looking for what this decision affects: this agent isn't set up for that any more."
)
NO_ACCESS = (
    "I stopped looking for what this decision affects: the person who asked can't use this agent "
    "here any more."
)
EXPIRED = (
    "Nobody answered within 24 hours, so I stopped looking. Tag me again if you want the list."
)


@pytest.mark.parametrize(
    ("change", "told"),
    [
        (tick_removed, NOT_ON),
        (setting_removed, NOT_ON),
        (agent_off, "IT helper is turned off by an admin."),
        (channel_removed, NO_ACCESS),
        (channel_paused, PAUSED),
        (nothing, EXPIRED),
    ],
    ids=["tick", "setting", "switch", "access", "pause", "expired"],
)
async def test_a_question_that_can_no_longer_be_answered_says_why(talk, change, told):
    """Fails if a question keeps its button after its run ended, or does not say why it did."""
    talk.understood = NOT_CLEAR
    await talk.tag()
    await talk.waiting()

    await change(talk)
    await talk.ended(after=A_DAY if change is nothing else AN_HOUR)

    assert talk.said() == [told]


async def test_a_pause_while_the_agent_looks_stops_the_list(talk):
    """Fails if a list is posted where the agent is paused by then, or nothing says so."""
    talk.say(message(DECIDED))
    calls = talk.world.llm.calls
    pause = lambda: talk.world.llm.run_after(len(calls), lambda: channel_paused(talk))
    when(talk, JUDGE_PROMPT, pause)

    await talk.tag()
    await talk.ended()

    assert talk.said() == [PAUSED]


async def test_a_spent_budget_ends_the_run_with_its_own_words(talk):
    """Fails if the model is asked what was decided after the budget is spent, or the person
    who asked hears nothing."""
    talk.say(message(DECIDED))
    talk.slack.limit_next_thread_page(300)
    await talk.tag()
    await talk.run_of()

    await spend_the_budget(talk.world)
    await talk.ended(after=SLACKS_WAIT)

    assert asked(talk, UNDERSTAND_PROMPT) == []
    assert talk.said() == [
        "IT helper has reached its monthly budget. An admin can raise it in the console."
    ]


class Broken(InMemoryRolloutStore):
    async def end_search(self, *args):
        raise ConnectionError("away")


async def test_a_run_that_breaks_says_so(temporal_scope):
    """Fails if a run that can't go on ends without a word in the thread."""
    async with a_talk(temporal_scope, store=Broken()) as talk:
        talk.say(message(DECIDED))
        await talk.tag()
        await talk.ended(after=AN_HOUR)

        assert talk.said() == [
            "Something went wrong, so I can't list what this decision affects. Tag me to try again."
        ]


# --- two tags in one thread --------------------------------------------------------------------


async def test_a_new_tag_closes_a_question_that_waits(talk):
    """Fails if a question nobody answered blocks the thread for the next person, or keeps its
    button."""
    talk.understood = NOT_CLEAR
    await talk.tag()
    await talk.waiting()

    talk.understood = CLEAR
    await talk.tag(DECIDED, BOB, "Ev2", ts=LATER)
    assert await talk.ended("Ev2") == "Listed"
    await talk.ended("Ev1", after=AN_HOUR)

    closed, listed = talk.said()
    assert closed == REPLACED and FOUND in listed


async def test_a_second_person_hears_that_the_agent_is_at_it(talk):
    """Fails if two runs work for two people in one thread, or the second hears nothing."""
    talk.say(message(DECIDED))
    talk.slack.limit_next_thread_page(300)
    await talk.tag()
    await talk.run_of()

    await talk.tag("And what does it affect?", BOB, "Ev2", ts=LATER)
    busy = "I'm already working this out for Alice. The list comes here."
    await eventually(lambda: busy in talk.said())
    await talk.ended(after=SLACKS_WAIT)

    first, second = talk.said()
    assert first == busy and FOUND in second


class EndsWhenAsked(InMemoryRolloutStore):
    """The run at work ends right after a second one was told of it."""

    async def claim(self, rollout):
        claimed = await super().claim(rollout)
        if claimed.outcome == BUSY:
            await self.end(rollout.tenant_id, claimed.other.rollout_id, ENDED)
        return claimed


async def test_a_second_person_is_not_told_of_a_run_that_is_over(temporal_scope):
    """Fails if somebody is told that a list comes from a run that has just ended."""
    async with a_talk(temporal_scope, store=EndsWhenAsked()) as talk:
        talk.say(message(DECIDED))
        talk.slack.limit_next_thread_page(300)
        await talk.tag()
        await talk.run_of()

        await talk.tag("And what does it affect?", BOB, "Ev2", ts=LATER)
        assert await talk.ended("Ev2") == "Listed"

        [listed] = talk.said()
        assert FOUND in listed


async def test_a_run_that_was_replaced_posts_nothing(talk):
    """Fails if somebody who tags twice gets two lists, or hears of the older run."""
    talk.say(message(DECIDED))
    talk.slack.limit_next_thread_page(300)
    await talk.tag()
    await talk.run_of()

    await talk.tag("Once more, please", event="Ev2", ts=LATER)
    await talk.ended("Ev2")

    assert await talk.ended("Ev1", after=SLACKS_WAIT) == "RolloutClosed"
    [listed] = talk.said()
    assert FOUND in listed


# --- answers that are lost -----------------------------------------------------------------------


class LossyStore(LosesAnswers, InMemoryRolloutStore):
    LOST = ("claim", "read_on", "move", "end")


async def test_a_step_whose_answer_was_lost_goes_on_where_it_was(temporal_scope):
    """Fails if a retried step loses the thread to itself, leaves the question of the run it
    replaced open, pays twice for one answer, or ends the run."""
    async with a_talk(temporal_scope, store=LossyStore()) as talk:
        talk.understood = NOT_CLEAR
        await talk.tag()
        await talk.waiting()
        talk.world.store.lost.clear()

        talk.understood = CLEAR
        await talk.tag(DECIDED, event="Ev2", ts=LATER)
        assert await talk.ended("Ev2") == "Listed"

        assert talk.world.store.lost == set(LossyStore.LOST)
        closed, listed = talk.said()
        assert closed == REPLACED and FOUND in listed
        assert len(asked(talk, UNDERSTAND_PROMPT)) == 2


@pytest.mark.parametrize("history", ["shown", "refused"])
async def test_a_question_whose_answer_was_lost_is_not_asked_twice(talk, history):
    """Fails if a question Slack took without saying so is posted again, or its button is dead."""
    talk.understood = NOT_CLEAR

    def lose():
        talk.slack.fail_after_post()
        if history == "refused":
            refused(talk)

    when(talk, UNDERSTAND_PROMPT, lose)
    await talk.tag()
    await talk.answer(await talk.waiting())
    assert await talk.ended() == "Listed"

    posts = [visible(post) for post in talk.slack.posts()]
    assert len([text for text in posts if text.endswith(BUTTON)]) == 1
    assert len([text for text in posts if FOUND in text]) == 1


@pytest.mark.parametrize("history", ["shown", "refused"])
async def test_a_part_of_the_list_whose_answer_was_lost_is_not_posted_twice(talk, history):
    """Fails if a message of the list Slack took without saying so comes again, the rest of the
    list doesn't come, a message is too large for Slack, or words of a document notify somebody."""
    lines = [f"{n} <!channel> <@U_BOB> 7 March {'x' * 230}" for n in range(60)]
    talk.world.notion.set_blocks(PAGE_A1, [paragraph(line) for line in lines])
    await talk.world.index()

    def lose():
        talk.slack.fail_after_post()
        if history == "refused":
            refused(talk)

    talk.say(message(DECIDED))
    when(talk, JUDGE_PROMPT, lose)
    await talk.tag()
    assert await talk.ended() == "Listed"

    parts = [post for post in talk.slack.posts() if post["text"] != "Thinking…"]
    assert len(parts) > 1
    assert [visible(part).split("\n")[-1] for part in parts] == [
        f"Message {n} of {len(parts)}" for n in range(1, len(parts) + 1)
    ]
    text = "\n".join(map(visible, parts))
    assert "I show 50 of 60 places. Tag me again with a narrower decision" in text
    assert text.count("should be") == 50
    assert "<!channel>" not in text and "<@U_BOB>" not in text
    for part in parts:
        assert len(part["blocks"]) <= 45 and len(visible(part)) < 13_000


async def test_two_attempts_at_one_question_post_one(talk):
    """Fails if a second attempt that overlaps the first posts the question again."""
    talk.understood = NOT_CLEAR
    hung = []
    when(talk, UNDERSTAND_PROMPT, lambda: hung.append(talk.slack.hang_after_post()))
    await talk.tag()
    run = await talk.waiting()  # Slack has it, and the first attempt has not heard so yet

    with pytest.raises(ApplicationError):  # comes again as a retry
        await talk.ask_again(run)
    hung[0].release()
    await talk.answer(run)
    await talk.ended()

    assert len([p for p in talk.slack.posts() if visible(p).endswith(BUTTON)]) == 1


# --- other lists ----------------------------------------------------------------------------------


async def test_nothing_found_says_where_it_looked(talk):
    """Fails if a list without a place claims that nothing is affected, or doesn't say what was
    checked."""
    june = CLEAR["changes"][0] | {"old": "9 June", "old_date": "2027-06-09"}
    talk.understood = CLEAR | {"changes": [june]}
    talk.say(message("The launch moves from 9 June to 14 March."))
    await talk.tag()
    await talk.ended()

    [text] = talk.said()
    assert "In what I checked, I found no place that this decision makes wrong." in text
    assert '• "IT wiki" in Notion: 3 pages.' in text
    assert text.endswith("I haven't changed anything.")


async def test_a_notification_claims_no_search_that_did_not_happen(talk):
    """Fails if Slack's notification says that nothing was found when nothing could be read."""
    for connector in (NOTION, DRIVE):
        await talk.world.switches.switch_off(
            TENANT, CONNECTOR, connector, "U_ADMIN", datetime.now(UTC)
        )
    talk.say(message(DECIDED))
    await talk.tag()
    await talk.ended()

    [post] = [p for p in talk.slack.posts() if "I couldn't look anywhere" in visible(p)]
    assert post["text"] == (
        "I couldn't look for what this decision affects. I haven't changed anything."
    )


def unsure(reply):
    return replace(reply, text=reply.text.replace('"verdict": "change"', '"verdict": "unsure"'))


def unreadable(reply):
    raise UnreadableReply("ValueError")


@pytest.mark.parametrize(
    ("answer", "title"),
    [
        (unsure, "*Please check:* I can't tell whether these are wrong"),
        (unreadable, "*Not judged:* the old value stands here, and I didn't get to check"),
    ],
)
async def test_what_is_not_known_to_be_wrong_is_not_said_to_be(talk, answer, title):
    """Fails if a place the model was unsure of, or gave no usable answer about, is shown as
    wrong or left out."""
    talk.say(message(DECIDED))
    careful = talk.world.llm.answers

    def doubtful(call):
        reply = careful(call)
        return answer(reply) if call["system"] == JUDGE_PROMPT else reply

    talk.world.llm.answers = doubtful
    await talk.tag()
    await talk.ended()

    [text] = talk.said()
    assert title in text and "Launch plan" in text and "The launch is on 7 March." in text
    assert "Wrong now" not in text and "should be" not in text
