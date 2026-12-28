"""The pages on which people set up, pause and read about work an agent does by itself."""

import html
import re
from datetime import timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from agentos import trigger_store as ts
from agentos.slack_client import FakeSlack, SlackLookupError, SlackUser
from agentos.trigger_store import TriggerRun
from agentos.trigger_view import run_row
from tests.conftest import TEAM, TENANT
from tests.helpers.console_harness import (
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    csrf_in,
    fake_slack_for,
    post,
    request_id_in,
    using,
    words_in,
)
from tests.helpers.triggers import block, by_event, entry

AGENT = "it-helper"
PAGE = f"/ui/{TENANT}/agents/{AGENT}"
DRAFT = f"{PAGE}/versions/1"
ASK = "Summarise open requests"
TYPED = {
    "day": ["mon", "fri"],
    "time": "08:30",
    "timezone": "Europe/Paris",
    "place": "C_IT",
    "ask": "Say what is late",
}


def slack_people() -> FakeSlack:
    return FakeSlack(
        team_id=TEAM,
        users={
            OWNER: SlackUser(OWNER, TEAM, display_name="Olive", time_zone="Asia/Singapore"),
            ROOT: SlackUser(ROOT, TEAM, display_name="Ruth"),
        },
        channels={"C_IT": "it", "C_HR": "hr"},
    )


async def console(slack=None, **over) -> ConsoleHarness:
    h = ConsoleHarness(
        slack_for=fake_slack_for(slack or slack_people()), **{"triggers_on": True} | over
    )
    await h.seed_members()
    return h


async def stored(h, version=1):
    return (await h.agents.get_version(TENANT, AGENT, version)).agent().triggers


@pytest.mark.parametrize(
    ("approver", "said"),
    [
        (ROOT, "It may propose, and Ruth approves: Create Notion items."),
        (OWNER, "It can only post."),
        ("", "It can only post."),
    ],
)
async def test_the_page_says_what_the_work_may_do_besides_posting(approver, said):
    """Fails if the page of a version promises changes the runtime refuses, or hides that the
    work may propose one and who decides."""
    h = await console()
    approval = {"approvers": {"*": approver}} if approver else {}
    work = block(entry(), actions=["create_item"], approval=approval)
    await h.plane.add_agent(TENANT, ROOT, AGENT, block())
    draft = await h.agents.get_version(TENANT, AGENT, 1)
    work["triggers"] = [
        {**entry(), "id": "tr-0000000a", "owner": OWNER},
    ]
    await h.agents.replace_draft(TENANT, AGENT, draft.version, work)
    c = await h.signed_in(ROOT)
    async with using(c):
        section = section_in((await c.get(DRAFT)).text)
    assert said in section


async def publish(h, version=1):
    await h.plane.submit_version(TENANT, ROOT, AGENT, version)
    await h.plane.publish_version(TENANT, ROOT, AGENT, version, acknowledge_widening=True)


async def working(h, **over) -> str:
    """The creator's agent, published with one thing it does by itself. Returns its ID."""
    await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry(**over)))
    await publish(h)
    return (await stored(h))[0].trigger_id


def base_in(page: str) -> str:
    return re.search(r'name="base_sha256" value="([^"]+)"', form_in(page)).group(1)


def form_in(page: str) -> str:
    """The form that adds work."""
    return re.search(r'<form[^>]*id="add-work".*?</form>', page, re.DOTALL).group(0)


def section_in(page: str) -> str | None:
    found = re.search(r'<section[^>]* id="by-itself">(.*?)</section>', page, re.DOTALL)
    return None if found is None else words_in(found.group(1))


def work_in(page: str, work: str) -> str:
    """What the agent's page says of one thing the agent does by itself."""
    found = re.search(rf'<li id="{work}">(.*?)(?=<li id=|<h3>)', page, re.DOTALL)
    assert found, f"the page has no {work}"
    return words_in(found.group(1))


async def add(c, page: str, **over):
    fields = TYPED | {"base_sha256": base_in(page)} | over
    return await post(c, f"{DRAFT}/by-itself", csrf_in(page), **fields)


@pytest.mark.parametrize(
    ("place", "posts_to", "said"),
    [("C_IT", "C_IT", "in #it"), ("dm", "", "by direct message to Olive")],
)
async def test_work_added_on_the_page_is_the_person_s_own(place, posts_to, said):
    """Fails if what was typed is not what is stored, somebody else owns it, or the page doesn't
    list it."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    c = await h.signed_in(OWNER)
    async with using(c):
        added = await add(c, (await c.get(DRAFT)).text, place=place, owner=ROOT)
        page = (await c.get(added.headers["location"])).text
    [work] = await stored(h)
    assert (work.owner, work.ask, work.post_to) == (OWNER, "Say what is late", posts_to)
    when = work.schedule
    assert (when.days, when.time, when.timezone) == (("mon", "fri"), "08:30", "Europe/Paris")
    assert added.headers["location"].endswith("#by-itself")
    line = f"Say what is late Every Monday and Friday at 08:30 (Paris), {said} . Set up by Olive ."
    assert "Added. It starts once this change is on." in section_in(page)
    assert line.replace(" .", ".") in section_in(page).replace(" .", ".")


@pytest.mark.parametrize(
    ("over", "refusal"),
    [
        ({"day": []}, "Choose at least one day."),
        ({"time": "25:00"}, "Enter a time, such as 09:00."),
        ({"timezone": "Mars/Base"}, "Choose a time zone."),
        ({"place": ""}, "Choose where it posts."),
        ({"ask": " "}, "Write what it should do."),
        ({"ask": "x" * 2001}, "Write what it should do in at most 2,000 characters."),
    ],
)
async def test_an_incomplete_form_is_refused_with_what_was_typed(over, refusal):
    """Fails if work without a day, time, zone, place or task is saved, or the rest has to be
    typed again."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    c = await h.signed_in(OWNER)
    async with using(c):
        refused = await add(c, (await c.get(DRAFT)).text, **over)
    form = form_in(refused.text)
    assert refused.status_code == 422 and refusal in words_in(form)
    kept = {
        "day": 'value="fri" checked',
        "time": 'value="08:30"',
        "timezone": 'value="Europe/Paris" selected',
        "place": 'value="C_IT" selected',
        "ask": ">Say what is late</textarea>",
    }
    assert [k for k, there in kept.items() if there not in form] == [*over]
    assert await stored(h) == ()


async def test_a_form_from_an_older_page_is_refused_and_can_be_sent_again():
    """Fails if work is added to a draft somebody changed meanwhile without a word, or what was
    typed is lost or can't be sent from the page that says so."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    c = await h.signed_in(OWNER)
    async with using(c):
        old = (await c.get(DRAFT)).text
        await h.plane.edit_draft(TENANT, ROOT, AGENT, 1, block(entry()), base_sha256=base_in(old))
        refused = await add(c, old)
        assert refused.status_code == 409
        assert (
            "Ruth changed this agent just now. This was not added. Look at the list"
            in section_in(refused.text)
        )
        assert "Say what is late</textarea>" in form_in(refused.text)
        assert [t.ask for t in await stored(h)] == [ASK]
        again = await add(c, refused.text)
    assert again.status_code == 303
    assert [(t.ask, t.owner) for t in await stored(h)] == [(ASK, ROOT), ("Say what is late", OWNER)]


async def test_a_form_that_comes_too_late_gives_back_what_was_typed():
    """Fails if somebody loses what they typed because the draft was sent for approval."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    c = await h.signed_in(OWNER)
    async with using(c):
        old = (await c.get(DRAFT)).text
        await h.plane.submit_version(TENANT, ROOT, AGENT, 1)
        refused = await add(c, old)
    assert refused.status_code == 409
    assert "What you typed, not saved: Say what is late" in section_in(refused.text)
    assert await stored(h) == ()


async def test_a_double_click_adds_and_removes_once():
    """Fails if a form sent twice adds the same work twice, or its second copy is refused."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry()))
    [first] = await stored(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(DRAFT)).text
        assert [(await add(c, page)).status_code for _ in range(2)] == [303, 303]
        assert [t.ask for t in await stored(h)] == [ASK, "Say what is late"]
        page = (await c.get(DRAFT)).text
        fields = {"trigger_id": first.trigger_id, "base_sha256": base_in(page)}
        for _ in range(2):
            gone = await post(c, f"{DRAFT}/by-itself/remove", csrf_in(page), **fields)
            assert gone.status_code == 303
    assert [t.ask for t in await stored(h)] == ["Say what is late"]


async def test_while_it_is_off_what_is_there_can_only_be_removed():
    """Fails if the pages offer work that can't be saved, or keep somebody from removing it."""
    h = await console(triggers_on=False)
    await h.plane.add_agent(TENANT, OWNER, "plain-one", block())
    await h.agents.create_agent(TENANT, AGENT, block(entry(id="tr-0000000a", owner=ROOT)), OWNER)
    c = await h.signed_in(OWNER)
    async with using(c):
        for path in ("versions/1", ""):
            plain = (await c.get(f"/ui/{TENANT}/agents/plain-one/{path}".rstrip("/"))).text
            assert 'id="by-itself"' not in plain
        page = (await c.get(DRAFT)).text
        assert 'id="add-work"' not in page
        assert "is turned off here" in section_in(page)
        base = re.search(r'name="base_sha256" value="([^"]+)"', page).group(1)
        fields = {"trigger_id": "tr-0000000a", "base_sha256": base}
        gone = await post(c, f"{DRAFT}/by-itself/remove", csrf_in(page), **fields)
    assert gone.status_code == 303 and await stored(h) == ()


async def test_the_form_starts_with_the_person_s_time_zone():
    """Fails if somebody has to look up the time zone Slack already knows, or a Slack that
    doesn't answer takes the page down."""
    slack = slack_people()
    h = await console(slack)
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    c = await h.signed_in(OWNER)
    async with using(c):
        known = form_in((await c.get(DRAFT)).text)
        slack.fail_lookups(SlackLookupError("ratelimited", transient=True))
        unknown = form_in((await c.get(DRAFT)).text)
    chosen = re.compile(r'<option value="([^"]+)" selected>')
    assert (chosen.findall(known), chosen.findall(unknown)) == (["Asia/Singapore"], [])


async def test_the_draft_says_which_day_daylight_saving_skips():
    """Fails if somebody who chose a time that is skipped is not told."""
    h = await console()
    night = {"days": ["sun"], "time": "02:30", "timezone": "Europe/Paris"}
    await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry(schedule=night)))
    c = await h.signed_in(OWNER)
    async with using(c):
        said = section_in((await c.get(DRAFT)).text)
    assert re.search(r"The clocks there skip 02:30 on \d+ March \d{4}, so it doesn't run", said)


async def off_for_the_agent(h, work):
    await h.plane.turn_off(TENANT, ROOT, "agent", AGENT)


async def paused_by_somebody(h, work):
    await h.plane.pause_work(TENANT, ROOT, AGENT, work)


def paused_for(reason):
    async def pause(h, work):
        await h.triggers.pause(TENANT, AGENT, work, reason, h.clock())

    return pause


async def nothing(h, work):
    pass


@pytest.mark.parametrize(
    ("happened", "state", "why", "button"),
    [
        (nothing, "On", "", "Pause"),
        (off_for_the_agent, "Not running", "The agent isn't answering now.", "Pause"),
        (paused_by_somebody, "Paused", "Ruth paused it on", "Resume"),
        (paused_for(ts.KEPT_FAILING), "Paused", "It failed 3 times in a row.", "Resume"),
        (
            paused_for(ts.OWNER_GONE),
            "Paused",
            "To keep it, remove it and add it again: it is then set up by you.",
            "Resume",
        ),
        (paused_for(ts.PLACE), "Paused", "The agent may no longer post there.", "Resume"),
    ],
    ids=["on", "agent off", "by a person", "failing", "owner gone", "place"],
)
async def test_the_agent_s_page_says_how_its_work_stands(happened, state, why, button):
    """Fails if work that is stopped reads as on or names a next run, or the page doesn't say
    why."""
    h = await console()
    work = await working(h)
    await happened(h, work)
    c = await h.signed_in(ROOT)
    async with using(c):
        told = work_in((await c.get(PAGE)).text, work)
    assert f" {state} {button}" in told and why in told
    assert ("Next: Monday " in told) == (state == "On")


async def test_work_that_is_not_published_has_no_next_run():
    """Fails if the page of an agent that isn't on yet promises a run or offers to pause it."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry()))
    [work] = await stored(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        told = work_in((await c.get(PAGE)).text, work.trigger_id)
    assert told.endswith("Set up by Olive .")


async def test_a_time_zone_that_is_gone_does_not_take_the_pages_down(monkeypatch):
    """Fails if one entry with a zone this machine doesn't know any more keeps the pages from
    opening."""
    h = await console()
    work = await working(h)

    def gone(name):
        raise ZoneInfoNotFoundError(name)

    monkeypatch.setattr("agentos.triggers.ZoneInfo", gone)
    c = await h.signed_in(OWNER)
    async with using(c):
        version = section_in((await c.get(DRAFT)).text)
        told = work_in((await c.get(PAGE)).text, work)
    for said in (version, told):
        assert "The time zone Asia/Singapore isn't known here, so it can't run." in said


def a_run(h, work: str, day: int = 0, **over) -> TriggerRun:
    at = h.clock() - timedelta(days=day)
    key = f"run-{day}"
    return TriggerRun(TENANT, key, AGENT, work, key, 1, OWNER, key, at, **over)


REASONS = [
    *((ts.SKIPPED, r) for r in (ts.OFF, ts.NOT_SERVED, ts.NOT_LIVE, ts.AGENT_OFF)),
    *((ts.SKIPPED, r) for r in (ts.AGENT_UNAVAILABLE, ts.REPLACED, ts.LATE, ts.PLACE_PAUSED)),
    *((ts.SKIPPED, r) for r in (ts.ENDED, ts.OWNER_GONE, ts.PLACE, ts.ALREADY, ts.PAUSED)),
    *((ts.SKIPPED, r) for r in (ts.DAY_LIMIT, ts.TRIGGER_LIMIT, ts.TENANT_LIMIT, ts.NO_PLACE)),
    *((ts.SKIPPED, r) for r in ("switched_off", "budget_reached", "spend_unknown", "no_agent")),
    *((ts.FAILED, r) for r in (ts.TOO_LONG, ts.STEP_LIMIT, ts.NO_ANSWER, ts.SPEND_NOT_STORED)),
]


@pytest.mark.parametrize("on", [True, False])
async def test_the_pages_say_what_starts_work_and_when_it_ran_for_its_owner(on):
    """Fails if work that starts by an event reads as scheduled or names a next run, its runs are
    told in another zone than its owner's, or nobody learns that it is turned off here."""
    h = await console(event_triggers_on=on)
    work = "tr-0000000a"
    definition = block(by_event(id=work, owner=OWNER))
    await h.agents.create_agent(TENANT, AGENT, definition, OWNER)
    await h.agents.submit(TENANT, AGENT, 1, OWNER)
    await h.agents.publish(TENANT, AGENT, 1, ROOT)
    run = a_run(h, work)
    await h.triggers.skip(run, ts.LATE)
    c = await h.signed_in(ROOT)
    async with using(c):
        version = section_in((await c.get(DRAFT)).text)
        told = work_in((await c.get(PAGE)).text, work)
    for said in (version, told):
        assert "ach time a new item comes into IT requests" in said
        off = "Work that starts when something happens is turned off here." in said
        assert off is not on
    assert "Next:" not in told
    in_singapore = run.started_at.astimezone(ZoneInfo("Asia/Singapore"))
    assert f"{in_singapore:%H:%M}" in told


async def test_every_reason_has_words_of_its_own():
    """Fails if a reason a run can end with reads as another one, or as one nobody has words
    for."""
    h = await console()
    work = await working(h)
    [trigger] = await stored(h)
    ends = [*REASONS, (ts.SKIPPED, "new"), (ts.FAILED, "new")]
    said = [
        run_row(a_run(h, work, outcome=outcome, reason=reason), trigger, h.clock()).words
        for outcome, reason in ends
    ]
    assert len(set(said)) == len(ends)


async def test_the_page_lists_the_newest_runs_first():
    """Fails if a run is missing, in the wrong place, or dated in another time zone than the
    work's."""
    h = await console()
    work = await working(h)
    limits = ts.TriggerLimits(24, 100, 100)
    for day, (outcome, reason) in enumerate(
        [(None, None), (ts.POSTED, None), (ts.SILENT, None), (ts.FAILED, ts.TOO_LONG)]
    ):
        run = a_run(h, work, day)
        await h.triggers.claim(run, limits)
        if outcome:
            await h.triggers.finish(TENANT, run.run_key, outcome, reason, run.started_at)
    await h.triggers.skip(a_run(h, work, 4), ts.LATE)
    c = await h.signed_in(OWNER)
    async with using(c):
        told = work_in((await c.get(PAGE)).text, work)
    now = h.clock().astimezone(ZoneInfo("Asia/Singapore"))
    days = [now - timedelta(days=n) for n in range(5)]
    rows = [
        "Under way.",
        "Posted.",
        "Had nothing to tell, so it posted nothing.",
        "Failed: it took too long. Ask for less at once.",
        "Skipped: it was more than an hour late.",
    ]
    listed = " ".join(
        f"{d.day} {d:%B %Y}, {d:%H:%M} {row}" for d, row in zip(days, rows, strict=True)
    )
    assert told.endswith(listed)


async def test_pause_and_resume_on_the_page():
    """Fails if the buttons don't do what they say, or a second click undoes or repeats it."""
    h = await console()
    work = await working(h)
    c = await h.signed_in(OWNER)
    async with using(c):
        page = (await c.get(PAGE)).text
        for action, button, notice in (
            ("pause", "Resume", "Paused. It doesn't run until someone resumes it."),
            ("resume", "Pause", "Resumed."),
        ):
            url = f"{PAGE}/by-itself/{work}/{action}"
            fields = {"request_id": request_id_in(page, url)}
            for _ in range(2):
                sent = await post(c, url, csrf_in(page), **fields)
                assert sent.headers["location"].endswith("#by-itself")
            page = html.unescape((await c.get(sent.headers["location"])).text)
            assert notice in page and f" {button} : {ASK}" in work_in(page, work)
    assert [e.kind for e in h.audit.events][-2:] == ["work_pause", "work_resume"]


async def test_the_page_says_why_work_is_not_resumed():
    """Fails if an admin who resumes work of somebody who left reads an ID, or isn't told what
    to do."""
    slack = slack_people()
    h = await console(slack)
    work = await working(h)
    slack.users[OWNER] = SlackUser(OWNER, TEAM, deleted=True, display_name="Olive")
    await h.triggers.pause(TENANT, AGENT, work, ts.OWNER_GONE, h.clock())
    c = await h.signed_in(ROOT)
    async with using(c):
        token = csrf_in((await c.get(PAGE)).text)
        refused = await post(c, f"{PAGE}/by-itself/{work}/resume", token)
    error = html.unescape(re.search(r'<p class="error">(.*?)</p>', refused.text).group(1))
    assert refused.status_code == 409
    assert error == (
        "This agent posts by itself in #it for Olive, who may not use it there (every Monday at "
        "09:00 (Asia/Singapore)). To keep that work, remove it from the agent and add it again: it "
        "is then set up by you."
    )


async def test_only_who_may_pause_is_offered_it():
    """Fails if the agent's creator is offered to pause what an admin set up, which is refused,
    or somebody who can't see the agent reads what it is told to do."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    [base] = [(await h.agents.get_version(TENANT, AGENT, 1)).base_sha256]
    await h.plane.edit_draft(TENANT, ROOT, AGENT, 1, block(entry()), base_sha256=base)
    await publish(h)
    [work] = await stored(h)
    pages = {}
    for person in (ROOT, OWNER, OTHER):
        c = await h.signed_in(person)
        async with using(c):
            pages[person] = [(await c.get(path)).text for path in (PAGE, DRAFT)]
    action = f"/by-itself/{work.trigger_id}/pause"
    assert [person for person, (page, _) in pages.items() if action in page] == [ROOT]
    assert [person for person, both in pages.items() if ASK in "".join(both)] == [ROOT, OWNER]
