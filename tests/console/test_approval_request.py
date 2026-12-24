"""An admin is asked to approve a version, and sees what the agent is told to do.

Fakes only: in-memory stores, a fake Notion and a fake Slack.
"""

import asyncio
import html
import re

import pytest

from agentos.access_diff import diff_instructions
from agentos.hidden_text import has_hidden, mark_hidden
from agentos.review_notices import ReviewNotices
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
ASK = f"<@{OWNER}> asks you to approve `IT &lt;Helper&gt;`. {LINK}"


@pytest.fixture
def slack():
    return FakeSlack()


@pytest.fixture
async def h(slack):
    harness = ConsoleHarness(slack_for=fake_slack_for(slack))
    await harness.seed_members()
    # An admin with no Slack user ID, as the host's operator is: nobody to message.
    await harness.members.add_member(TENANT, "operator", "admin", ROOT)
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


async def test_a_first_version_shows_its_instructions_in_full_and_its_settings(h):
    """Fails if a first version's instructions are cut, folded or lose their line breaks, or
    its settings are left to the raw definition."""
    text = "\n".join(f"Rule {n}: " + "always be brief. " * 20 + "end" for n in range(100))
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition(system_prompt=text))
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)

    page = await page_for_admin(h, 1)

    assert html.unescape(instructions_in(page)) == text
    assert "<details" not in page
    listed = [html.unescape(line) for line in re.findall(r"<li>(added: .*?)</li>", page)]
    assert "added: name: IT <Helper>" in listed
    assert "added: most steps in one reply: 6" in listed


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


def test_a_comparison_that_would_take_long_replaces_the_middle_whole():
    """Fails if many repeated lines are compared pair by pair, which holds up every other
    person's page, or if the lines around the changed middle are not kept as unchanged."""
    old = [f"line {i % 200}" for i in range(2000)]
    new = [f"line {i * 7 % 200}" for i in range(1, 2001)]
    around = ["a", "b", "c", "d"]

    blocks = diff_instructions("\n".join([*around, *old, "end"]), "\n".join([*around, *new, "end"]))

    assert [(b.kind, b.text) for b in blocks] == [
        ("skipped", "1 unchanged line"),
        ("same", "b\nc\nd"),
        ("removed", "\n".join(old)),
        ("added", "\n".join(new)),
        ("same", "end"),
    ]


@pytest.mark.parametrize(
    ("text", "shown"),
    [
        ("a\U000e0041\U000e0042b", "a[U+E0041][U+E0042]b"),
        ("pay\u200broll", "pay[U+200B]roll"),
        ("no\u200dt", "no[U+200D]t"),
        ("\u202eabc\u2066", "[U+202E]abc[U+2066]"),
        ("bell\x07 nul\x00 lone\rreturn", "bell[U+0007] nul[U+0000] lone[U+000D]return"),
        ("\u3164blank\u00ad", "[U+3164]blank[U+00AD]"),
        ("\U0001f600\ufe0f\ufe01\ufe02", "\U0001f600[U+FE0F][U+FE01][U+FE02]"),
        ("x\ufe0f", "x[U+FE0F]"),
        ("\u0645\u200c\u200d\u200c\u062e", "\u0645[U+200C][U+200D][U+200C]\u062e"),
        ("\U0001f3f4\U000e0068\U000e0069\U000e007f", "\U0001f3f4[U+E0068][U+E0069][U+E007F]"),
        ("two\tlines\r\nand\nmore", None),
        ("caf\u00e9 \u2014 na\u00efve\u00a0!", None),
        (
            "\U0001f469\u200d\U0001f4bb \u2764\ufe0f \u2764\ufe0f\u200d\U0001f525 1\ufe0f\u20e3",
            None,
        ),
        ("\U0001f468\U0001f3fd\u200d\U0001f680 \u2194\ufe0f \u203c\ufe0f", None),
        ("\U0001f3f4\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f", None),
        ("\u0645\u06cc\u200c\u062e\u0648\u0627\u0647\u0645", None),
        ("\u0915\u094d\u200d\u0937 \u0dc1\u0dca\u200d\u0dbb\u0dd3", None),
        ("\u1797\u17b6\u200b\u1781", None),
    ],
)
def test_only_characters_that_hide_are_shown_as_codes(text, shown):
    """Fails if a tag, zero-width, direction-changing, control or filler character stays
    invisible, or if ordinary emoji, line breaks, Persian, Indic or Khmer text is flagged."""
    assert mark_hidden(text) == (text if shown is None else shown)
    assert has_hidden(text) is (shown is not None)


WARNING = "contain hidden characters, shown in brackets. Ask why they are there before you approve."


async def test_hidden_characters_are_shown_with_a_warning_on_the_review(h):
    """Fails if a hidden character in the instructions, name, description or a grant's name
    reaches the approver's page unseen, or without the warning."""
    secret = "\U000e0041"
    block = definition(
        system_prompt=f"Help.{secret}", name=f"IT{secret}", description=f"Answers{secret}"
    )
    block["grants"]["notion"]["databases"][0]["name"] = f"Requests{secret}"
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition(system_prompt="Help."))
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    before = await page_for_admin(h, 1)
    await h.plane.publish_version(TENANT, ROOT, "it-helper", 1)
    await h.plane.new_draft(TENANT, OWNER, "it-helper")
    await edit_now(h.plane, OWNER, 2, block)
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 2)

    page = await page_for_admin(h, 2)

    assert WARNING not in before
    assert page.count(WARNING) == 2
    assert f"These instructions {WARNING}" in page
    assert secret not in page
    text = re.sub(r"</?mark[^>]*>", "", page)
    assert instructions_in(text) == "Help.[U+E0041]"
    assert "<th>added</th><td>Help.[U+E0041]</td>" in text
    for shown in (
        "now IT[U+E0041] (was",
        "now Answers[U+E0041] (was",
        "<td>Requests[U+E0041]</td>",
    ):
        assert shown in text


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
        await asyncio.wait_for(hang.reached.wait(), 5)
        async with asyncio.timeout(5):
            while len(slack.messages) < 2:  # the other admin is asked while this one hangs
                await asyncio.sleep(0)
        hang.release()
    await h.plane.review_notices.drain()
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).status == "pending"
    first = [] if failure == "refused" else [(f"D-{ROOT}", ASK)]
    assert sent(slack) == [(f"D-{ADMIN2}", ASK), *first]


async def test_a_person_slack_never_answers_for_is_given_up(h, slack):
    """Fails if one call that never returns keeps the messages from ever finishing, or if a
    console without pages puts a link in the message."""

    async def admins(tenant_id):
        return [ROOT, ADMIN2]

    notices = ReviewNotices(fake_slack_for(slack), admins, h.plane.role_of, person_seconds=0)
    slack.hang_after_post()
    record = await h.plane.add_agent(TENANT, OWNER, "it-helper", definition())

    notices.submitted(record, OWNER)
    await asyncio.wait_for(notices.drain(), 5)

    text = f"<@{OWNER}> asks you to approve `IT &lt;Helper&gt;`."
    assert sent(slack) == [(f"D-{ADMIN2}", text), (f"D-{ROOT}", text)]


@pytest.mark.parametrize(
    ("submitter", "name", "decision", "asked", "told"),
    [
        (OWNER, "IT", "publish_version", [ADMIN2, ROOT], "approved `IT`. It is published."),
        (
            OWNER,
            "IT",
            "reject_version",
            [ADMIN2, ROOT],
            "did not approve `IT`. It is a draft again.",
        ),
        # An admin is neither asked about their own version nor told their own decision.
        (ROOT, "IT", "publish_version", [ADMIN2], None),
        (ROOT, "IT", "reject_version", [ADMIN2], None),
        (OWNER, "IT", "removed, then publish_version", [ADMIN2, ROOT], None),
        # A name stays one line of code: no link, no second sentence, no way out of the code.
        (
            OWNER,
            "IT `\nhttps://evil.example",
            "publish_version",
            [ADMIN2, ROOT],
            "approved `IT ' https://evil.example`. It is published.",
        ),
    ],
)
async def test_who_is_asked_and_who_is_told(h, slack, submitter, name, decision, asked, told):
    """Fails if an admin is asked about their own version, a submitter is not told the
    decision, is told their own or is told after losing their role, someone without a Slack ID
    is messaged, or a name changes how the message reads."""
    await h.plane.add_agent(TENANT, submitter, "it-helper", definition(name=name))
    await h.plane.submit_version(TENANT, submitter, "it-helper", 1)
    await h.plane.review_notices.drain()
    assert [channel for channel, _ in sent(slack)] == [f"D-{admin}" for admin in asked]
    slack.messages.clear()

    if decision.startswith("removed"):
        await h.plane.drop_member(TENANT, ROOT, submitter)
    await getattr(h.plane, decision.split()[-1])(TENANT, ROOT, "it-helper", 1)
    await h.plane.review_notices.drain()

    expected = [] if told is None else [(f"D-{submitter}", f"<@{ROOT}> {told} {LINK}")]
    assert sent(slack) == expected
