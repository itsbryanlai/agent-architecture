"""Decisions to check, on the page of a version: saving them, who may run them and see what a run
found, and what the admin who publishes is told."""

import html
import re
from datetime import timedelta

import pytest

from agentos.decision_checks import DONE, FAILED, NO_MATCH, RUN_LIMIT, RUNNING, STOPPED
from agentos.grant_picks import PickedObject
from tests.conftest import ROOT_B, TENANT
from tests.helpers.console_harness import ADMIN2, OTHER, OWNER, ROOT, part_in, words_in
from tests.helpers.decision_page import (
    AGENT,
    LINK,
    MOVED,
    NOTES,
    OLD_PLAN,
    PLAN,
    TITLE,
    TOOL,
    VERSION,
    a_decision_page,
)

PART = 'id="decisions"'
SCRIPT = {"X-Fragment": "yes"}


@pytest.mark.parametrize(
    ("user", "approved", "status", "sees"),
    [
        (OWNER, True, 303, True),
        (OWNER, False, 409, False),
        (ROOT, False, 303, True),
        (ADMIN2, False, 409, True),
        (OTHER, True, 404, False),
    ],
    ids=["creator", "creator-unapproved", "admin", "admin-not-picked", "another-creator"],
)
async def test_who_may_run_a_check_and_see_what_it_found(user, approved, status, sees):
    """Fails if a person learns from a result what a document says that no admin let the agent
    read, runs a check on such access, or is kept from the results they may see."""
    page = await a_decision_page()
    case_id = await page.add(PLAN)
    if not approved:
        await page.reads_unapproved()
        picked = [PickedObject(ROOT_B, "page")]
        await page.h.plane.record_grant_picks(TENANT, ROOT, AGENT, 2, picked)
    run = await page.begin(ROOT)
    await page.listed(run, case_id, OLD_PLAN, plan=NO_MATCH)
    await page.end(run)

    shown = await page.read(user)
    news = await page.read(user, "/decision-check", **SCRIPT)
    answer, _ = await page.send(user, "/decision-check")

    assert answer.status_code == status
    for text in (shown, news):
        assert (html.escape(TITLE) in text) is sees
        assert ("Found 0 of 1 · also listed 1" in words_in(text)) is sees
    assert TITLE not in shown


@pytest.mark.parametrize(
    ("decision", "links", "said"),
    [
        ("", LINK.format(PLAN), "Write what was decided first."),
        ("x" * 2001, LINK.format(PLAN), "What was decided can have at most 2,000 characters."),
        (MOVED, "", "Give at least one link, one per line."),
        (MOVED, f"{LINK.format(PLAN)}\nour plan", "Line 2 isn't a link to a Notion page"),
        (MOVED, "\n".join(LINK.format(f"{n:032x}") for n in range(21)), "Give at most 20 links."),
    ],
    ids=["no-decision", "long", "no-link", "bad-line", "too-many"],
)
@pytest.mark.parametrize("changing", [False, True], ids=["add", "change"])
async def test_a_refused_decision_keeps_what_was_typed(changing, decision, links, said):
    """Fails if a decision nobody can check is saved, or its refusal loses what was typed."""
    page = await a_decision_page()
    case_id = await page.add(NOTES)

    where = f"/decisions/{case_id}" if changing else "/decisions"
    answer, shown = await page.send(OWNER, where, decision=decision, links=links)

    assert answer.status_code == 409
    form = re.search(rf'<form method="post" action="{VERSION}{where}".*?</form>', shown, re.DOTALL)[
        0
    ]
    assert said in html.unescape(form)
    typed = [
        html.unescape(t) for t in re.findall(r"<textarea[^>]*>\n(.*?)</textarea>", form, re.DOTALL)
    ]
    assert typed == [decision, links]
    [kept] = await page.h.decision_checks.cases(TENANT, AGENT, 2)
    assert (kept.decision, [p.id for p in kept.places]) == (MOVED, [NOTES])


@pytest.mark.parametrize("before", ["going", "retried", "outlived", "not started"])
async def test_one_check_of_a_version_at_a_time(before):
    """Fails if a second press pays for a second check, a retry is refused, or a check that died
    or never started blocks the next one."""
    page = await a_decision_page(fails=before == "not started")
    await page.add()
    token = "a" * 32
    _, shown = await page.send(OWNER, "/decision-check", request_id=token)
    if before == "not started":
        assert "The check could not start. Try again." in shown
        page.starter.fails = False
    if before == "outlived":
        page.h.clock.advance(seconds=(RUN_LIMIT + timedelta(minutes=11)).total_seconds())

    token = token if before == "retried" else "b" * 32
    again, shown = await page.send(OWNER, "/decision-check", request_id=token)

    # The answer to the second press is here, so what it started has started.
    assert (again.status_code, len(page.starter.started)) == {
        "going": (409, 1),
        "retried": (303, 1),
        "outlived": (303, 2),
        "not started": (303, 1),
    }[before]
    assert ("These decisions are being checked already." in shown) is (before == "going")


@pytest.mark.parametrize(
    ("on", "ticked", "cases", "shown"),
    [
        (True, True, 0, "No decisions yet."),
        (True, False, 1, "Tick 'List what a decision affects' to run these."),
        (True, False, 0, None),
        (False, True, 1, None),
    ],
    ids=["ticked", "not-ticked", "not-ticked-empty", "turned-off"],
)
async def test_decisions_are_checked_only_where_the_agent_may_list(on, ticked, cases, shown):
    """Fails if the part is offered for an agent that can't list what a decision affects, a form
    sent all the same starts a check, or taking the tick away loses the decisions."""
    page = await a_decision_page()
    for _ in range(cases):
        await page.add()
    if not ticked:
        await page.set_actions("search_items")
    page.h.plane.decisions_on = on

    text = await page.read(OWNER)
    ran, _ = await page.send(OWNER, "/decision-check")
    added, _ = await page.send(OWNER, "/decisions", decision=MOVED, links=LINK.format(NOTES))

    assert (PART in text) is (shown is not None)
    if shown:
        assert shown in part_in(text, "decisions")
    assert (">Add decision</button>" in text) is (on and ticked)
    assert f'action="{VERSION}/decision-check"' not in text
    assert ran.status_code == 409
    assert page.starter.started == []
    assert added.status_code == (303 if on and ticked else 409)
    kept = await page.h.decision_checks.cases(TENANT, AGENT, 2)
    assert len(kept) == cases + (on and ticked)


async def test_a_result_names_what_was_not_looked_for():
    """Fails if a decision passes and nothing says that a part of it was never looked for."""
    page = await a_decision_page()
    page.unknown_before = ("who hears it first",)
    case_id = await page.add(PLAN)
    run = await page.begin()
    await page.listed(run, case_id, PLAN)
    await page.end(run)

    shown = part_in(await page.read(OWNER), "decisions")

    assert "Understood: 7 March to 14 March" in shown
    assert "Not looked for, because the decision doesn't say what it was before" in shown
    assert "who hears it first" in shown


async def test_a_listed_document_that_belongs_counts_at_once():
    """Fails if a document taken over needs another paid check to count, or one that the check
    did not list can be added as if it had."""
    page = await a_decision_page()
    case_id = await page.add(PLAN)
    run = await page.begin()
    await page.listed(run, case_id, PLAN, OLD_PLAN)
    await page.end(run)
    path = f"/decisions/{case_id}/belongs"

    before = part_in(await page.read(OWNER), "decisions")
    refused, _ = await page.send(OWNER, path, key=f"notion:{NOTES}")
    taken, after = await page.send(OWNER, path, key=f"notion:{OLD_PLAN}")

    assert "Failed" in before and "Found 1 of 1 · also listed 1" in before
    assert (refused.status_code, taken.status_code) == (409, 303)
    assert "Passed" in (now := part_in(after, "decisions"))
    assert "Found 2 of 2 · also listed 0" in now
    assert page.starter.started == [run.run_id]


@pytest.mark.parametrize(
    ("status", "running", "said"),
    [
        (RUNNING, "yes", "Checking 2 of 2"),
        ("stopping", "yes", "Stopping."),
        (STOPPED, "no", "This run was stopped."),
        (DONE, "no", "Checked 1 of 2"),
        (FAILED, "no", "This run did not finish."),
    ],
)
async def test_an_open_page_follows_a_check_to_its_end(status, running, said):
    """Fails if the page asks for ever about a check that is over, stops asking before it is, or
    shows no result until all are there."""
    page = await a_decision_page()
    first, second = await page.add(PLAN), await page.add(NOTES)
    run = await page.begin()
    await page.listed(run, first, PLAN)
    if status == "stopping":
        stopped, _ = await page.send(OWNER, "/decision-check/stop")
        assert stopped.status_code == 303
    elif status != RUNNING:
        await page.end(run, status)

    news = await page.read(OWNER, "/decision-check", **SCRIPT)

    assert f'data-running="{running}"' in news
    assert said in words_in(news)
    rows = dict(re.findall(r'<div data-case="([^"]*)">(.*)', news))
    assert "Passed Found 1 of 1 · also listed 0" in words_in(rows[first])
    assert words_in(rows[second]) == ("Waiting" if running == "yes" else "Not run")


@pytest.mark.parametrize(
    ("last", "said"),
    [
        (None, "Nobody has checked on an example whether it finds what a decision affects."),
        ("passed", None),
        ("failed", "Decisions to check: 1 failed."),
        ("not run", "Decisions to check: 1 not run."),
        ("old", "1 result is older than this version or its decisions."),
    ],
)
async def test_the_admin_who_publishes_is_told_what_the_check_left_open(last, said):
    """Fails if an admin publishes without hearing that the search was never tried, failed, or
    was tried on something else, or is warned of a check that passed."""
    page = await a_decision_page()
    case_id = await page.add(PLAN)
    if last:
        run = await page.begin()
        if last != "not run":
            pages = [NOTES] if last == "failed" else [PLAN]
            await page.listed(run, case_id, *pages, **{"plan": NO_MATCH} if pages != [PLAN] else {})
        await page.end(run)
    if last == "old":
        await page.set_actions(TOOL)
    await page.h.agents.submit(TENANT, AGENT, 2, OWNER)

    text = await page.read(ROOT)

    form = words_in(re.search(r'<form[^>]* id="publish">.*?</form>', text, re.DOTALL)[0])
    assert ("See the decisions" in form) is (said is not None)
    if said:
        assert said in form
    assert MOVED in part_in(text, "decisions")
