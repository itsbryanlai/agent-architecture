"""A check of a draft on decisions, from its row to its results and the message at its end, over
fakes."""

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from agentos import decision_checks as checks
from agentos import rollout_store as rows
from agentos.decision_checks import InMemoryDecisionCheckStore
from agentos.decision_thread import UNDERSTAND_PROMPT
from agentos.models import Usage
from agentos.rollout_activities import SOURCE_OFF
from agentos.rollout_store import InMemoryRolloutStore
from agentos.switches import CONNECTOR, DRIVE
from agentos.tool_catalog import ManifestCatalog
from tests.conftest import PAGE_A1, PAGE_A2, PAGE_B1, TENANT
from tests.helpers.agents import ADMIN
from tests.helpers.decision_checks import MOVED, PAGE_URL, RUN_ID, UNCLEAR, a_check
from tests.helpers.drive import DRIVE_DOC, DRIVE_SHEET
from tests.helpers.finding import AGENT, LosesAnswers, add_launch_files, notion_error
from tests.helpers.knowledge import plain

PLAN, MINUTES, NEW = (f"notion:{plain(page)}" for page in (PAGE_A1, PAGE_A2, PAGE_B1))
DOC, SHEET = f"drive:{DRIVE_DOC}", f"drive:{DRIVE_SHEET}"


@pytest.fixture
async def check(temporal_scope):
    async with a_check(temporal_scope) as check:
        yield check


async def texts_kept(check) -> list[str]:
    """What the rows of the searches still hold of the decisions and of documents."""
    world, kept = check.world, []
    for (tenant, rollout_id), run in world.store.runs.items():
        kept += [
            run.asked_text,
            *(said.text for said in (run.thread and run.thread.messages) or ()),
        ]
        kept += [p.passage for p in await world.store.places(tenant, rollout_id)]
        for state in (rows.JUDGED, rows.TO_JUDGE, rows.NO_MATCH):
            pages = await world.store.pages(tenant, rollout_id, state, 100)
            kept += [passage.text for page in pages for passage in page.passages]
    return [text for text in kept if text]


async def test_a_draft_is_checked_on_what_it_may_read_itself(check):
    """Fails if the live version is searched, a found, a missed or another document is counted
    wrong, or somebody is looked up to be named."""
    add_launch_files(check.world)
    item = check.world.add_item("Book the hall for 7 March")
    await check.add(MOVED, PLAN, NEW, f"notion:{item}", MINUTES, "notion:" + "f" * 32)

    run = await check.run()

    [case_id] = check.case_ids
    result = run.results[case_id]
    assert set(result.listed) == {PLAN, NEW, f"notion:{item}", DOC, SHEET}
    assert result.missed == {MINUTES: checks.LEFT, "notion:" + "f" * 32: checks.NOT_READ}
    assert (run.status, result.cut, result.cost != "") == (checks.DONE, (), True)
    assert "users" not in {name for name, _ in check.world.notion.calls}


async def test_an_unclear_decision_is_said_and_the_next_one_is_checked(check):
    """Fails if a decision nobody can read ends the check, waits for an answer or gets a score."""
    await check.add(UNCLEAR, PLAN)
    await check.add(MOVED, PLAN, NEW)

    run = await check.run()

    assert await check.shown(run) == [
        (checks.UNCLEAR, 0, 1, ()),
        (checks.PASSED, 2, 0, ()),
    ]


async def tick_gone(check):
    draft = await check.world.agents.get_version(TENANT, AGENT, check.version)
    definition = {**draft.definition, "actions": ["search_items"]}
    await check.world.agents.replace_draft(TENANT, AGENT, check.version, definition)


async def setting_off(check):
    check.world.acts.catalog = ManifestCatalog(False)


async def agent_off(check):
    await check.world.switches.switch_off(TENANT, "agent", AGENT, ADMIN, datetime.now(UTC))


@pytest.mark.parametrize("take_away", [tick_gone, setting_off])
async def test_a_check_needs_the_tick_and_the_setting(check, take_away):
    """Fails if a draft searches, and pays, without the action it is tried for."""
    await take_away(check)
    await check.add(MOVED, PLAN)

    run = await check.run()

    assert await check.shown(run) == [("ActionOff", 0, 1, ())]
    assert (run.status, check.world.llm.calls) == (checks.FAILED, [])


async def reads_more(check):
    draft = await check.world.agents.get_version(TENANT, AGENT, check.version)
    draft.definition["grants"]["notion"]["pages"].append({"id": "c" * 32, "name": "Salaries"})
    await check.world.agents.replace_draft(TENANT, AGENT, check.version, draft.definition)


@pytest.mark.parametrize(
    ("change", "code"), [(agent_off, "AgentOff"), (reads_more, "DraftChanged")]
)
async def test_a_check_ends_with_its_agent_or_its_draft(check, change, code):
    """Fails if a check goes on with an agent that an admin has off, reads what was added to the
    draft since it began, or says nothing of why it ended."""
    for _ in range(2):
        await check.add(MOVED, PLAN)
    check.world.llm.run_after(1, lambda: change(check))

    run = await check.run()

    assert await check.shown(run) == [(code, 0, 1, ()), None]
    assert (run.status, len(check.world.llm.calls)) == (checks.FAILED, 1)


async def test_a_connector_that_is_off_is_a_reason_and_not_an_end(check):
    """Fails if one source that is off ends the check, or its document is missed without the
    reason."""
    add_launch_files(check.world)
    await check.read_sources()
    await check.add(MOVED, PLAN, NEW, DOC)
    await check.world.switches.switch_off(TENANT, CONNECTOR, DRIVE, ADMIN, datetime.now(UTC))

    run = await check.run()

    assert await check.shown(run) == [(checks.NOT_PASSED, 2, 1, ())]
    assert run.results[check.case_ids[0]].missed == {DOC: SOURCE_OFF}


async def test_each_decision_has_a_cap_of_its_own(check):
    """Fails if one expensive decision leaves the next without money, or passes on matches that
    nobody judged."""
    answers, asked = check.world.llm.answers, []

    def dear_at_first(call):
        reply = answers(call)
        asked.append(call["system"])
        dear = Usage(input_tokens=100_000, model="m")
        return replace(reply, usage=dear) if len(asked) == 1 else reply

    check.world.llm.answers = dear_at_first
    for _ in range(2):
        await check.add(MOVED, PLAN, NEW)

    run = await check.run()

    assert await check.shown(run) == [
        (checks.UNFINISHED, 0, 2, ()),
        (checks.PASSED, 2, 0, ()),
    ]
    first = run.results[check.case_ids[0]]
    assert (first.cut, set(first.missed.values())) == (("cap",), {checks.NOBODY_JUDGED})


async def test_a_decision_that_takes_too_long_did_not_finish(check):
    """Fails if a slow source holds the check for ever, or a search that was cut off passes."""
    query, waits = check.world.notion.query_database, [300, 300]

    async def busy(*args):
        if waits:
            raise notion_error("rate_limited", 429, wait=waits.pop())
        return await query(*args)

    check.world.notion.query_database = busy
    for _ in range(2):
        await check.add(MOVED, PLAN, NEW)

    run = await check.run()

    [first, second] = await check.shown(run)
    assert (first[0], second[0]) == (checks.UNFINISHED, checks.PASSED)
    assert run.results[check.case_ids[0]].cut == ("time",)


async def test_stop_pays_for_no_further_call_and_keeps_what_was_done(check):
    """Fails if a stopped check asks the model again, loses an earlier result, gives the decision
    at hand a score, or lets another check start while it still works."""
    for _ in range(3):
        await check.add(MOVED, PLAN, NEW)
    running, answers, asked = [], check.world.llm.answers, []

    def count(call):
        asked.append(call["system"])
        if asked.count(UNDERSTAND_PROMPT) == 2:
            check.world.llm.run_after(len(asked), stop)
        return answers(call)

    async def stop():
        store = check.world.checks
        await store.ask_stop(TENANT, RUN_ID)
        run = await store.get_run(TENANT, RUN_ID)
        running.append(await store.start_run(TENANT, replace(run, run_id="another")))

    check.world.llm.answers = count

    run = await check.run()

    assert await check.shown(run) == [
        (checks.PASSED, 2, 0, ()),
        (checks.CASE_STOPPED, 0, 2, ()),
        None,
    ]
    assert (run.status, running) == (checks.STOPPED, [False])
    assert asked.count(UNDERSTAND_PROMPT) == 2 and asked[-1] == UNDERSTAND_PROMPT
    assert await texts_kept(check) == []


class LossyChecks(LosesAnswers, InMemoryDecisionCheckStore):
    LOST = ("save_result", "close_run")


async def test_a_result_whose_answer_was_lost_stands_and_no_words_stay(temporal_scope):
    """Fails if a step that runs again, when the places are gone, scores nothing found, or
    leaves words of the decision or of a document behind."""
    store = LossyChecks()
    async with a_check(temporal_scope, checks=store) as check:
        await check.add(MOVED, PLAN, NEW)
        await check.add(UNCLEAR, PLAN)

        run = await check.run()

        assert store.lost == {"save_result", "close_run"}
        [first, _] = await check.shown(run)
        assert first == (checks.PASSED, 2, 0, ())
        assert await texts_kept(check) == []


class ChangedMeanwhile(InMemoryRolloutStore):
    """The answer to opening the first search is lost, and somebody changes the decision then."""

    change = None

    async def open(self, rollout):
        opened = await super().open(rollout)
        if self.change is not None:
            change, self.change = self.change, None
            await change()
            raise ConnectionError("the connection was lost")
        return opened


async def test_a_result_belongs_to_the_words_that_were_searched(temporal_scope):
    """Fails if a decision changed while its check opened shows the result of its old words as
    that of the new ones."""
    store = ChangedMeanwhile()
    async with a_check(temporal_scope, store=store) as check:
        await check.add(MOVED, PLAN, NEW)
        [case] = await check.world.checks.cases(TENANT, AGENT, check.version)

        async def change():
            changed = replace(case, decision="The launch moves from 7 March to 21 March.")
            await check.world.checks.change_case(TENANT, changed)

        store.change = change
        run = await check.run()

        [case] = await check.world.checks.cases(TENANT, AGENT, check.version)
        assert run.results[case.case_id].code == checks.CHECKED
        assert checks.is_old(case, run, run.definition_sha256)


async def test_only_its_starter_hears_of_it_and_history_holds_no_words(check):
    """Fails if a check posts in a channel, tells what was decided, or writes the decision or
    text of a document into Temporal's history."""
    await check.add(MOVED, PLAN, NEW)
    await check.add(MOVED, PLAN, "notion:" + "f" * 32)
    await check.add(UNCLEAR, PLAN)

    await check.run()

    [message] = check.world.slack.posts()
    assert message["channel"] == await check.world.slack.open_dm(ADMIN)
    assert message["text"] == (
        "The check of `IT helper` on decisions is finished: 1 passed, 1 failed, "
        f"1 could not be checked. <{PAGE_URL}|See the results>"
    )
    history = await check.world.client.get_workflow_handle(RUN_ID).fetch_history()
    recorded = history.to_json()
    assert "finish_decision_case" in recorded
    for words in ("March", "launch", "Launch"):
        assert words not in recorded
