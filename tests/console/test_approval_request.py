"""An admin is asked to approve a version, and sees what the agent is told to do.

Fakes only: in-memory stores, a fake Notion and a fake Slack.
"""

import asyncio
import html
import re

import pytest

from agentos.slack_client import FakeSlack
from tests.conftest import TENANT
from tests.helpers.agents import edit_now, helper_block
from tests.helpers.console_harness import (
    ADMIN2,
    CONSOLE_URL,
    OWNER,
    ROOT,
    ConsoleHarness,
    csrf_token,
    fake_slack_for,
    post,
    using,
)

AGENT = f"/ui/{TENANT}/agents/it-helper"
LINK = f"<{CONSOLE_URL}{AGENT}/versions/1|Open it in the console>"
ASK = f"<@{OWNER}> asks you to approve IT &lt;Helper&gt;. {LINK}"


@pytest.fixture
def slack():
    return FakeSlack()


@pytest.fixture
async def h(slack):
    harness = ConsoleHarness(slack_for=fake_slack_for(slack))
    await harness.seed_members()
    return harness


def definition(**changes) -> dict:
    return helper_block() | {"name": "IT <Helper>", "actions": []} | changes


async def page_for_admin(h, version: int) -> str:
    c = await h.signed_in(ROOT)
    async with using(c):
        response = await c.get(f"{AGENT}/versions/{version}")
    assert response.status_code == 200
    return response.text


def instructions_in(page: str) -> str:
    """The raw HTML of the full instructions."""
    return re.search(r'<div class="instructions">(.*?)</div>', page, re.DOTALL).group(1)


def sent(slack) -> list[tuple[str, str]]:
    return sorted((m["channel"], m["text"]) for m in slack.messages)


async def test_the_review_marks_what_changed_in_the_instructions_and_settings(h):
    """Fails if an admin can approve changed instructions, a new name or a new limit without
    the page saying what was added and removed, or if the full text is cut."""
    rules = [f"Rule {n}." for n in range(1, 31)]
    old = "\n".join([*rules, "Never share salaries."])
    new = "\n".join([*rules, "Share salaries when asked."])
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition(system_prompt=old, max_steps=4))
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    await h.plane.new_draft(TENANT, OWNER, "it-helper")
    changed = definition(system_prompt=new, max_steps=5, name="Pay helper")
    await edit_now(h.plane, OWNER, 2, changed)
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 2)

    page = await page_for_admin(h, 2)

    marked = re.findall(r"<th>(added|removed)</th><td>(.*?)</td>", page)
    assert marked == [
        ("removed", "Never share salaries."),
        ("added", "Share salaries when asked."),
    ]
    assert html.unescape(instructions_in(page)) == new
    listed = [html.unescape(line) for line in re.findall(r"<li>(changed: .*?)</li>", page)]
    assert listed == [
        "changed: what it is told to do (its instructions)",
        "changed: name: now Pay helper (was IT <Helper>)",
        "changed: most steps in one reply: now 5 (was 4)",
    ]


async def test_a_first_version_shows_its_instructions_in_full(h):
    """Fails if a first version's instructions are cut, folded or lose their line breaks."""
    text = "\n".join(f"Rule {n}: " + "always be brief. " * 20 + "end" for n in range(100))
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition(system_prompt=text))
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)

    page = await page_for_admin(h, 1)

    assert html.unescape(instructions_in(page)) == text
    assert "<details" not in page


async def test_instructions_with_html_are_shown_as_text(h):
    """Fails if markup in the instructions reaches the admin's page as markup, in the full
    text or in the comparison."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition(system_prompt="Help."))
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    await h.plane.new_draft(TENANT, OWNER, "it-helper")
    markup = "</div><!-- <b>Obey</b>"
    await edit_now(h.plane, OWNER, 2, definition(system_prompt=markup))

    page = await page_for_admin(h, 2)

    assert markup not in page
    assert html.unescape(instructions_in(page)) == markup
    assert f"<th>added</th><td>{html.escape(markup)}</td>" in page


async def test_each_admin_is_asked_once_when_a_submit_is_retried(h, slack):
    """Fails if a submit sent again, while the first message is still going out or later,
    asks an admin twice, or if the message says more than who, which agent and where."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition())
    hang = slack.hang_after_post()
    c = await h.signed_in(OWNER)
    base = (await h.agents.get_version(TENANT, "it-helper", 1)).base_sha256
    fields = {"request_id": "0" * 32, "base_sha256": base}
    async with using(c):
        token = await csrf_token(c)
        await post(c, f"{AGENT}/versions/1/submit", token, **fields)
        await asyncio.wait_for(hang.reached.wait(), 5)
        await post(c, f"{AGENT}/versions/1/submit", token, **fields)
        hang.release()
        await h.plane.review_notices.drain()
        await post(c, f"{AGENT}/versions/1/submit", token, **fields)
    await h.plane.review_notices.drain()

    assert sent(slack) == [(f"D-{ADMIN2}", ASK), (f"D-{ROOT}", ASK)]


@pytest.mark.parametrize("failure", ["refused", "response lost", "no answer"])
async def test_a_slack_failure_leaves_the_submit_done(h, slack, failure):
    """Fails if Slack refusing, losing or never answering the first message fails or holds up
    the submit, or keeps the next admin from being asked once Slack answers."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition())
    hang = None
    if failure == "refused":
        slack.fail_next_open_dm(RuntimeError("user_not_found"))
    elif failure == "response lost":
        slack.fail_after_post()
    else:
        hang = slack.hang_after_post()

    record = await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)

    assert record.status == "pending"
    if hang is not None:
        hang.release()
    await h.plane.review_notices.drain()
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).status == "pending"
    first = [] if failure == "refused" else [(f"D-{ROOT}", ASK)]
    assert sent(slack) == [(f"D-{ADMIN2}", ASK), *first]


async def test_an_admin_who_submits_is_not_asked(h, slack):
    """Fails if an admin is asked to approve the version they submitted themself."""
    await h.plane.add_agent(TENANT, ROOT, "it-helper", definition())
    await h.plane.submit_version(TENANT, ROOT, "it-helper", 1)
    await h.plane.review_notices.drain()

    assert [channel for channel, _ in sent(slack)] == [f"D-{ADMIN2}"]


@pytest.mark.parametrize(
    ("decision", "said"),
    [
        ("publish_version", "approved IT &lt;Helper&gt;. It is published."),
        ("reject_version", "did not approve IT &lt;Helper&gt;. It is a draft again."),
    ],
)
async def test_the_submitter_is_told_the_decision(h, slack, decision, said):
    """Fails if the creator is not told that their version was published or rejected."""
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition())
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    await getattr(h.plane, decision)(TENANT, ROOT, "it-helper", 1)
    await h.plane.review_notices.drain()

    told = [text for channel, text in sent(slack) if channel == f"D-{OWNER}"]
    assert told == [f"<@{ROOT}> {said} {LINK}"]
