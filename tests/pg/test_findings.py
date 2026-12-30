"""What goes wrong in an agent's use: the signals read from stored rows, and the weekly
message. Each test runs over the in-memory twin and the Postgres store."""

import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest

from agentos import ids
from agentos.audit import canonical_sha256
from agentos.feedback import AnswerFeedback
from agentos.findings import FIXED, NOT_A_PROBLEM, WINDOW
from agentos.knowledge.search import NO_MATCH
from agentos.models import NO_ANSWER, AuditEvent
from agentos.slack_directory import PERSON, DirectoryEntry
from tests.helpers.findings import (
    ADMIN,
    ASKER,
    MAKER,
    MAKER_2,
    InMemoryRows,
    PostgresRows,
    WeeklyRun,
)

NOW = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
LAPTOP = "My laptop battery is swelling"


@pytest.fixture
def rows(store_kind, store_pool, tenant):
    return InMemoryRows(tenant) if store_kind == "fake" else PostgresRows(tenant, store_pool)


@pytest.fixture
def run(rows):
    return WeeklyRun(rows)


# --- signals --------------------------------------------------------------------------


class Turns:
    """Steps of people's use of an agent, each a minute after the one before."""

    def __init__(self, rows):
        self.rows, self.at, self.count = rows, NOW - timedelta(days=2), 0

    def tick(self) -> datetime:
        self.at += timedelta(minutes=1)
        self.count += 1
        return self.at

    async def asks(self, text: str = LAPTOP, thread: str = "c1") -> None:
        await self.rows.said(thread, text, self.tick())

    async def event(
        self, kind, *, agent="aa", version=1, thread="c1", output=None, asker=ASKER, **fields
    ):
        at = self.tick()
        await self.rows.event(
            AuditEvent(
                tenant_id=self.rows.tenant,
                event_key=f"e{self.count}",
                kind=kind,
                agent_id=agent,
                agent_version=version,
                requester_user_id=asker,
                identity=f"agent:{agent}",
                conversation_id=thread,
                output_sha256=None if output is None else canonical_sha256(output),
                at=at,
                **fields,
            )
        )

    async def searches(self, output: str, **more) -> None:
        await self.event("tool_call", tool="search_knowledge", output=output, **more)

    async def answers(self, output: str = "Here it is.", **more) -> None:
        await self.event("answer", output=output, **more)

    async def card(self, *drafts: dict, task="t1") -> None:
        for revision, payload in enumerate(drafts, start=1):
            await self.rows.draft(task, revision, payload, self.tick())

    async def approved(self, tool: str, task="t1") -> None:
        await self.event("approval", tool=tool, task_id=task, thread=None)

    async def closed(self, how: str, target=None, task="t1") -> None:
        await self.event("approval_closed", tool=how, target=target, task_id=task, thread=None)

    async def votes(self, vote: str, voter: str, answer: str = "1.1") -> None:
        at = self.tick()
        await self.rows.vote(
            AnswerFeedback(self.rows.tenant, "c1", answer, voter, "aa", 1, vote, None, at)
        )


async def both_searches_found_nothing(t):
    await t.asks()
    await t.searches(NO_MATCH)
    await t.searches(NO_MATCH)
    await t.answers()


async def said_it_has_no_answer(t):
    await t.asks()
    await t.searches("a passage")
    await t.answers(NO_ANSWER)


async def the_second_search_found_it(t):
    await t.asks()
    await t.searches(NO_MATCH)
    await t.searches("a passage")
    await t.answers()


async def another_agent_asked(t):
    asked = ids.partner_key(t.rows.tenant, "c1", "s0", 0)
    await t.asks("Another agent asks you", asked)
    await t.searches(NO_MATCH, thread=asked, asker="")
    await t.searches(NO_MATCH, thread=asked, asker="", outcome="error")


async def a_run_looked_for_effects(t):
    run = ids.rollout_id(t.rows.tenant, "1")
    await t.asks("What does this change?", run)
    await t.searches(NO_MATCH, thread=run, asker="")
    await t.event("notice", tool="failure", thread=run, asker="")


async def the_next_agent_found_it(t):
    await t.asks()
    await t.searches(NO_MATCH)
    await t.searches("a passage", agent="bb")
    await t.answers(agent="bb")


async def tried_from_the_console(t):
    await t.searches(NO_MATCH, thread=None)


REQUEST = {"title": "Monitor", "details": "For desk 4", "database_id": "db"}
COMMENT = {"item": "Monitor", "comment": "Any news?"}
FOUND_COMMENT = {"page_id": "p", "item_title": "Monitor", "item_url": "u", "comment": "Any news?"}
SECTION = {"section_id": "s", "doc_id": "d", "heading": "h", "marker": "m", "text": "Up."}


EVENT = {"event_id": "e", "title": "Sync", "start": "10:00", "end": "11:00", "guests": []}
INVITATION = EVENT | {"guests": ["bo@acme.test"]}


def sheet_row(**row) -> dict:
    return {"sheet_id": "s", "columns": ["name", "seats", "note"], "row": row}


def suggested(*new: str) -> dict:
    return {"page_id": "p", "edits": [{"find": "old", "replace": text} for text in new]}


DECK = {"template_id": "t", "file_type": "slides", "title": "Plan", "values": {}}
SLIDE_TEXT = {"page_id": "p", "slide_id": "s", "before": "a", "after": "b", "text": "b"}


async def a_request_was_corrected(t):
    await t.card(REQUEST, REQUEST | {"title": "Big monitor"}, REQUEST | {"title": "Wide monitor"})
    await t.approved("create_item")


async def an_untouched_comment_was_approved(t):
    await t.card(COMMENT, FOUND_COMMENT)
    await t.approved("add_comment")


async def one_cell_was_corrected(t):
    # The form sends every cell back as text, and one the model left out as empty text.
    await t.card(sheet_row(name="bob", seats=0), sheet_row(name="bobby", seats="0", note=""))
    await t.approved("append_row")


async def a_moved_event_was_corrected(t):
    move = EVENT | {"etag": "1", "guests": ["bo@acme.test"]}
    await t.card(move, move | {"start": "09:00"})
    await t.approved("move_event")


async def an_invitation_went_to_somebody_else(t):
    await t.card(INVITATION, INVITATION | {"guests": ["al@acme.test"]})
    await t.approved("invite_to_event")


async def two_new_texts_were_corrected(t):
    await t.card(suggested("a", "b"), suggested("a2", "b2"))
    await t.approved("suggest_doc_edit")


async def approved_and_then_expired(t):
    await t.card(REQUEST)
    await t.approved("create_item")
    await t.closed("expired", "create_item")


async def declined_with_its_action(t):
    await t.card(SECTION)
    await t.closed("declined", "suggest_edit")


def approved_and_then_at_the_approver(how: str):
    async def turn(t):
        await t.card(REQUEST, REQUEST | {"title": "Big monitor"})
        await t.approved("create_item")
        await t.closed(how, "create_item")

    return turn


async def expired_before_the_action_was_recorded(t):
    for number, draft in enumerate(
        [REQUEST, SECTION, sheet_row(name="bob"), COMMENT, EVENT, DECK, SLIDE_TEXT]
    ):
        await t.card(draft, task=f"t{number}")
        await t.closed("expired", task=f"t{number}")


async def a_reminder_was_approved_in_two_parts(t):
    nudge = FOUND_COMMENT | {"assignee_name": "Bo", "assignee_slack_id": "U1"}
    await t.card(nudge, nudge | {"comment": "Still open?"})
    await t.approved("nudge_comment")
    await t.approved("nudge_dm")


async def turns_that_ended_badly(t):
    await t.asks()
    await t.event("notice", tool="failure")
    await t.event("notice", tool="step_limit")
    await t.event("notice", tool="empty_message")


async def two_people_voted_on_one_answer(t):
    await t.votes("down", "U1")
    await t.votes("down", "U2")
    await t.votes("up", "U3", answer="2.2")


async def asked_again_after_a_hand_off(t):
    await t.asks()
    await t.answers()
    await t.asks("my laptop battery is swelling, please help!")
    await t.answers(agent="bb")


async def asked_again_after_a_failure(t):
    await t.asks()
    await t.event("notice", tool="hand_off")
    await t.asks()
    await t.answers()


def follows(first: str, then: str):
    async def turn(t):
        await t.asks(first)
        await t.answers()
        await t.asks(then)
        await t.answers()

    return turn


async def long_ago(t):
    t.at = NOW - WINDOW - timedelta(days=1)
    await turns_that_ended_badly(t)
    await a_request_was_corrected(t)


async def declined_what_an_agent_proposed_by_itself(t):
    await t.card(REQUEST, REQUEST | {"title": "Big monitor"})
    how = {"tool": "declined_by_approver", "target": "create_item", "task_id": "t1"}
    await t.event("approval_closed", asker="", **how)


async def drafted_before_the_window_and_approved_in_it(t):
    t.at = NOW - WINDOW - timedelta(minutes=2)
    await t.card(REQUEST, REQUEST | {"title": "Big monitor"})
    t.at = NOW - timedelta(days=1)
    await t.approved("create_item")


@pytest.mark.parametrize(
    ("happened", "found"),
    [
        (both_searches_found_nothing, [("no_answer", "")]),
        (said_it_has_no_answer, [("no_answer", "")]),
        (the_second_search_found_it, []),
        (the_next_agent_found_it, []),
        (tried_from_the_console, []),
        (another_agent_asked, []),
        (a_run_looked_for_effects, []),
        (a_request_was_corrected, [("card_edited", "create_item:title")]),
        (an_untouched_comment_was_approved, []),
        (one_cell_was_corrected, [("card_edited", "append_row:name")]),
        (a_moved_event_was_corrected, [("card_edited", "move_event:start")]),
        (an_invitation_went_to_somebody_else, [("card_edited", "invite_to_event:guests")]),
        (two_new_texts_were_corrected, [("card_edited", "suggest_doc_edit:text")]),
        (approved_and_then_expired, []),
        (declined_with_its_action, [("card_declined", "suggest_edit")]),
        (
            approved_and_then_at_the_approver("declined_by_approver"),
            [("card_declined_by_approver", "create_item")],
        ),
        (approved_and_then_at_the_approver("expired_at_approver"), []),
        (
            expired_before_the_action_was_recorded,
            [
                ("card_expired", "create_item"),
                ("card_expired", "section_change"),
                ("card_expired", "append_row"),
                ("card_expired", "add_comment"),
                ("card_expired", "create_event"),
                ("card_expired", "create_slides_from_template"),
                ("card_expired", "replace_slide_text"),
            ],
        ),
        (a_reminder_was_approved_in_two_parts, [("card_edited", "nudge:comment")]),
        (turns_that_ended_badly, [("turn_failed", "failure"), ("turn_failed", "step_limit")]),
        (two_people_voted_on_one_answer, [("voted_down", "")]),
        (asked_again_after_a_hand_off, [("asked_again", "")]),
        (asked_again_after_a_failure, []),
        (follows("Reset my VPN password", "How do I reset my email password?"), []),
        (follows("Yes please go ahead", "yes, please go ahead"), []),
        (long_ago, []),
        (drafted_before_the_window_and_approved_in_it, []),
        (declined_what_an_agent_proposed_by_itself, []),
    ],
    ids=lambda value: getattr(value, "__name__", None),
)
async def test_each_thing_that_went_wrong_is_one_signal(rows, happened, found):
    """Fails if a kind of trouble is missed, counted twice, or seen where nothing went wrong."""
    await happened(Turns(rows))

    signals = await rows.findings.signals(rows.tenant, "aa", NOW - WINDOW)

    assert Counter((s.kind, s.subject) for s in signals.items) == Counter(found)


async def test_a_repeat_is_blamed_on_the_answer_before_it(rows):
    """Fails if the agent or version that answered the repeated question gets the blame."""
    t = Turns(rows)
    await t.asks()
    await t.answers(agent="aa", version=3)
    await t.asks()
    await t.answers(agent="bb", version=7)

    first = await rows.findings.signals(rows.tenant, "aa", NOW - WINDOW)
    second = await rows.findings.signals(rows.tenant, "bb", NOW - WINDOW)

    assert [s.version for s in first.items] == [3]
    assert second.items == ()


async def test_an_edited_card_is_shown_beside_all_the_approved_ones(rows, run):
    """Fails if the total leaves out untouched cards, or takes in cards of another action."""
    t = Turns(rows)
    for number in range(7):
        changed = [REQUEST | {"title": "Big monitor"}] if number < 5 else []
        await t.card(REQUEST, *changed, task=f"t{number}")
        await t.approved("create_item", task=f"t{number}")
    await t.card(COMMENT, task="other")
    await t.approved("add_comment", task="other")

    [finding] = await run.listed("aa")

    assert (finding.count, finding.of) == (5, 7)


# --- the weekly message ---------------------------------------------------------------


async def test_the_message_says_what_to_fix_in_words_and_counts_only(rows):
    """Fails if the message loses a count, the page's link or an agent's name, pings anyone
    through a column's name, or shows a question."""
    run = WeeklyRun(rows, console_url="https://console.example.com/")
    await run.agent("helper")
    t = Turns(rows)
    t.at = run.now - timedelta(days=1)
    column = "<!channel> R&D"
    for number in range(6):
        await t.asks("What is Bo's salary?", thread=f"c{number}")
        await t.answers(NO_ANSWER, agent="helper", thread=f"c{number}")
        await t.card(sheet_row(**{column: "a"}), sheet_row(**{column: "b"}), task=f"t{number}")
        await t.event("approval", agent="helper", tool="append_row", task_id=f"t{number}")

    await run.day()

    [post] = run.slack.posts
    page = f"https://console.example.com/ui/{run.tenant}/agents/helper/feedback"
    text = (
        "What to fix in your agents, from the last 4 weeks\n"
        '`HELPER`: People changed "&lt;!channel&gt; R&amp;D" on 6 of 6 new sheet rows before '
        f"approving. 6 questions found no answer. <{page}|See what to fix>"
    )
    assert (post["channel"], post["text"]) == (f"D-{MAKER}", text)


async def test_a_person_is_told_once_a_week_also_across_a_new_year(run):
    """Fails if a daily run tells the same week twice, or the new year repeats or skips a week."""
    await run.agent("helper")
    told = []
    for _ in range(15):  # Monday 21 December to Monday 4 January
        await run.goes_wrong("helper", 5 * 2 ** len(told))
        before = len(run.said)
        await run.day()
        if len(run.said) > before:
            told.append(f"{run.now:%d %b}")
        run.later(days=1)

    assert told == ["21 Dec", "28 Dec", "04 Jan"]


async def test_a_steady_finding_is_not_said_again_and_one_that_doubled_is(run):
    """Fails if the same trouble is said every week, or one that got much worse is not said."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    await run.day()
    run.later(weeks=1)
    await run.goes_wrong("helper", 4)
    await run.day()
    run.later(weeks=1)
    await run.goes_wrong("helper", 1)
    await run.day()

    assert run.said == [
        (MAKER, "`HELPER`: 5 questions ended with an error."),
        (MAKER, "`HELPER`: 10 questions ended with an error."),
    ]


@pytest.mark.parametrize("why", [FIXED, NOT_A_PROBLEM])
async def test_a_closed_finding_that_comes_back_is_said_again(run, why):
    """Fails if a closed finding is said while it is over, or never again once it is back."""
    await run.agent("helper")
    await run.goes_wrong("helper", 6)
    await run.day()
    run.later(hours=1)
    await run.close("helper", why)
    run.later(weeks=1)
    await run.goes_wrong("helper", 4)
    await run.day()
    quiet = len(run.said)
    run.later(weeks=1)
    await run.goes_wrong("helper", 4)
    await run.day()

    count = 8 if why == FIXED else 14
    assert quiet == 1
    assert run.said[1:] == [(MAKER, f"`HELPER`: {count} questions ended with an error.")]


async def test_what_does_not_fit_leads_the_next_message(run):
    """Fails if an agent cut from a long message is never named."""
    names = [f"agent-{n:02}" for n in range(12)]
    for name in names:
        await run.agent(name)
        await run.goes_wrong(name, 5)
    await run.day()
    run.later(weeks=1)
    for name in names[:10]:
        await run.goes_wrong(name, 5)
    await run.day()

    [first, second] = [[line.split("`")[1].lower() for line in s.splitlines()] for _, s in run.said]
    assert first == names[:10]
    assert second[:2] == names[10:]


async def test_a_post_whose_answer_was_lost_is_not_made_again_the_next_day(run):
    """Fails if a retry a day later cannot find the message Slack already has, or posts a
    shorter one because something was closed in between."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    await run.goes_wrong("helper", 5, tool="step_limit")
    run.slack.lose_next_answer = True
    await run.day()
    run.later(hours=2)
    await run.close("helper", FIXED)
    run.later(days=1)
    await run.day()
    run.later(days=1)
    await run.day()

    assert len(run.said) == 1


async def test_a_post_nobody_can_look_up_is_not_made_again_that_week(run):
    """Fails if a person gets a second message in a week because Slack does not show whether
    the first arrived, or never hears again of what the lost one named."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    run.slack.lose_next_answer, run.slack.history_refused = True, "missing_scope"
    for _ in range(3):
        await run.day()
        run.later(days=1)
    in_the_first_week = len(run.said)
    run.later(days=4)
    await run.day()

    assert (in_the_first_week, len(run.said)) == (1, 2)


async def test_a_post_known_to_have_arrived_is_told_though_a_crash_followed(run, monkeypatch):
    """Fails if a crash right after the post makes the person hear the same again a week later."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    run.slack.history_refused = "missing_scope"
    with monkeypatch.context() as crash:

        async def down(*_):
            raise ConnectionError("the database is gone")

        crash.setattr(run.post_results, "put_if_absent", down)
        await run.day()
    for days in (1, 6):
        run.later(days=days)
        await run.day()

    assert len(run.said) == 1


async def test_a_message_slack_could_not_take_is_sent_the_next_day(run):
    """Fails if a passing Slack fault loses the week's message."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    run.slack.refused = {MAKER: "internal_error"}
    await run.day()
    run.slack.refused = {}
    run.later(days=1)
    await run.day()

    assert run.said == [(MAKER, "`HELPER`: 5 questions ended with an error.")]


async def test_overlapping_runs_compose_one_week_and_post_once(run):
    """Fails if two attempts at the same time make two messages for one person."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)

    first, second = await asyncio.gather(run.compose(), run.compose())
    await asyncio.gather(*(run.send(first.week, MAKER) for _ in range(2)), return_exceptions=True)
    await run.send(second.week, MAKER)

    assert first == second
    assert len(run.said) == 1


async def test_a_person_slack_refuses_stops_nobody_and_the_admins_hear_the_next_week(run):
    """Fails if one gone person keeps others from being told, is tried again the same week, or
    leaves their agent with nobody."""
    await run.agent("lost", MAKER)
    await run.agent("found", MAKER_2)
    await run.goes_wrong("lost", 5)
    await run.goes_wrong("found", 5)
    run.slack.refused = {MAKER: "user_disabled"}
    await run.day()
    run.slack.refused = {}
    run.later(days=1)
    await run.day()
    run.later(days=6)
    await run.day()

    assert run.said == [
        (MAKER_2, "`FOUND`: 5 questions ended with an error."),
        (ADMIN, "`LOST`: 5 questions ended with an error."),
    ]


@pytest.mark.parametrize("gone", ["lost their role", "left the workspace"])
async def test_an_agent_whose_maker_is_gone_is_told_to_the_admins(run, gone):
    """Fails if someone who may no longer open the agent is told about it, or nobody is."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    if gone == "lost their role":
        await run.members.remove_member(run.tenant, MAKER)
    else:
        here = [DirectoryEntry("U_OTHER", "Other")]
        await run.directory.replace(run.tenant, PERSON, here, run.now)

    await run.day()

    assert run.said == [(ADMIN, "`HELPER`: 5 questions ended with an error.")]


@pytest.mark.parametrize(
    ("change", "left"),
    [
        ("closed one", ["6 questions were stopped because they took too many steps."]),
        ("closed both", []),
        ("switched off", []),
        ("lost their role", []),
    ],
)
async def test_what_changed_since_the_week_was_composed_is_left_out(run, change, left):
    """Fails if a message still names what was closed, or goes out after an admin switched it
    off or its person lost the agent."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    await run.goes_wrong("helper", 6, tool="step_limit")
    composed = await run.compose()
    run.later(minutes=1)
    if change.startswith("closed"):
        await run.close("helper", FIXED)
    if change == "closed both":
        await run.close("helper", FIXED, key=("turn_failed", "step_limit"))
    if change == "switched off":
        await run.tenants.set_weekly_findings(run.tenant, False)
    if change == "lost their role":
        await run.members.remove_member(run.tenant, MAKER)

    await run.send(composed.week, MAKER)

    assert run.said == [(MAKER, f"`HELPER`: {said}") for said in left]


async def test_what_was_not_delivered_is_said_the_next_week(run):
    """Fails if a finding counts as told though its message was switched off or never got
    through, so nobody ever hears of it."""
    await run.agent("helper")
    await run.goes_wrong("helper", 5)
    composed = await run.compose()
    await run.tenants.set_weekly_findings(run.tenant, False)
    await run.send(composed.week, MAKER)
    await run.tenants.set_weekly_findings(run.tenant, True)
    run.later(weeks=1)
    run.slack.refused = {MAKER: "internal_error"}
    await run.day()
    run.slack.refused = {}
    run.later(weeks=1)
    await run.day()

    assert run.said == [(MAKER, "`HELPER`: 5 questions ended with an error.")]


async def test_an_agent_that_cannot_be_counted_does_not_silence_the_others(run, monkeypatch):
    """Fails if one agent's failed count stops the week, or marks what it never read as told."""
    await run.agent("broken")
    await run.agent("helper")
    await run.goes_wrong("broken", 5)
    await run.goes_wrong("helper", 5)
    signals = run.rows.findings.signals

    async def failing(tenant_id, agent_id, since):
        if agent_id == "broken":
            raise TimeoutError("the read took too long")
        return await signals(tenant_id, agent_id, since)

    monkeypatch.setattr(run.rows.findings, "signals", failing)
    await run.day()
    monkeypatch.undo()
    run.later(weeks=1)
    await run.day()

    assert run.said == [
        (MAKER, "`HELPER`: 5 questions ended with an error."),
        (MAKER, "`BROKEN`: 5 questions ended with an error."),
    ]
