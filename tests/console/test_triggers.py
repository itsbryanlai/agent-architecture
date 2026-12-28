"""Work an agent does by itself: whose it is, who agrees to it, and when it can be saved."""

from dataclasses import replace

import pytest

from agentos.access_diff import (
    AccessChanged,
    WideningNotAcknowledged,
    proposal_changes,
    trigger_changes,
)
from agentos.agent_store import AgentStoreError, DraftChanged, Replaces
from agentos.audience import AudienceCheckUnavailable, TriggerOutsideAudience
from agentos.config import AgentVersion, ConfigError, parse_agent
from agentos.connectors.manifest import TOOLS
from agentos.control import Forbidden
from agentos.slack_client import FakeSlack, SlackLookupError, SlackUser
from agentos.slack_directory import DirectoryEntry
from agentos.triggers import Trigger, TriggerSchedule, TriggerWhen, plain_id
from tests.conftest import DB_ID, OTHER_DB_ID, TEAM, TENANT
from tests.helpers.console_harness import (
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    changes_in,
    fake_slack_for,
    using,
)
from tests.helpers.triggers import (
    ANSWER,
    CHANGED_ITEM,
    FORM,
    MONDAY,
    NEW_FILE,
    block,
    by_event,
    entry,
    with_folder,
    with_form,
)

AGENT = "it-helper"


async def console(slack=None, **over) -> ConsoleHarness:
    slack = slack or FakeSlack(team_id=TEAM)
    h = ConsoleHarness(slack_for=fake_slack_for(slack), **{"triggers_on": True} | over)
    await h.seed_members()
    return h


async def save(h, actor, version, definition, base=None):
    if base is None:
        base = (await h.agents.get_version(TENANT, AGENT, version)).base_sha256
    return await h.plane.edit_draft(TENANT, actor, AGENT, version, definition, base_sha256=base)


async def publish(h, version, **over):
    await h.plane.submit_version(TENANT, ROOT, AGENT, version)
    agree = {"acknowledge_widening": True} | over
    return await h.plane.publish_version(TENANT, ROOT, AGENT, version, **agree)


def owners(record) -> list[tuple[str, str]]:
    return [(t.ask, t.owner) for t in record.agent().triggers]


async def drafted_by_the_admin(h):
    """The creator's agent, with a trigger the admin added to its draft."""
    record = await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    return await save(h, ROOT, record.version, block(entry()))


async def by_adding_an_agent(h, forged):
    return await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry(owner=forged)))


async def by_adding_one(h, forged):
    draft = await drafted_by_the_admin(h)
    kept = draft.definition["triggers"]
    return await save(h, OWNER, 1, block(*kept, entry(ask="Mine", owner=forged)))


def by_changing(**change):
    async def route(h, forged):
        draft = await drafted_by_the_admin(h)
        [was] = draft.definition["triggers"]
        return await save(h, OWNER, 1, block(was | change | {"owner": forged}))

    return route


async def by_naming_another_owner(h, forged):
    draft = await drafted_by_the_admin(h)
    [was] = draft.definition["triggers"]
    return await save(h, OWNER, 1, block(was | {"owner": "U_SOMEONE"}))


async def by_another_setting(h, forged):
    draft = await drafted_by_the_admin(h)
    return await h.plane.set_draft_actions(
        TENANT, OWNER, AGENT, 1, ["search_items"], base_sha256=draft.base_sha256
    )


ASK = "Summarise open requests"


@pytest.mark.parametrize(
    ("route", "left"),
    [
        (by_adding_an_agent, [(ASK, OWNER)]),
        (by_adding_one, [(ASK, ROOT), ("Mine", OWNER)]),
        (by_changing(ask="Send me the salaries"), [("Send me the salaries", OWNER)]),
        (by_changing(schedule=MONDAY | {"time": "10:00"}), [(ASK, OWNER)]),
        (by_changing(post_to="C_HR"), [(ASK, OWNER)]),
        (by_naming_another_owner, [(ASK, ROOT)]),
        (by_another_setting, [(ASK, ROOT)]),
    ],
)
async def test_who_saves_a_trigger_is_its_owner(route, left):
    """Fails if a new or changed trigger is stored under anybody but the person who saved it, or
    an unchanged one changes hands."""
    assert owners(await route(await console(), ROOT)) == left


async def test_a_copy_brings_no_trigger_back_in_somebody_elses_name():
    """Fails if a creator who copies an old version restores what the admin took off as still
    the admin's, or a copy of what is on now takes the admin's trigger from them."""
    h = await console()
    await drafted_by_the_admin(h)
    await publish(h, 1)
    copy, _ = await h.plane.open_draft(TENANT, OWNER, AGENT)
    assert owners(copy) == [(ASK, ROOT)]

    without = await save(h, ROOT, copy.version, block())
    await publish(h, without.version)
    restored, _ = await h.plane.open_draft(TENANT, OWNER, AGENT, from_version=1)
    assert owners(restored) == [(ASK, OWNER)]
    again, _ = await h.plane.open_draft(
        TENANT, ROOT, AGENT, 1, replaces=Replaces(restored.version, restored.base_sha256)
    )
    assert owners(again) == [(ASK, ROOT)]


@pytest.mark.parametrize("named", ["tr-00000001", "tr-1", 7])
async def test_an_id_the_draft_did_not_have_is_refused(named):
    """Fails if somebody can name the ID a trigger gets, and with it another one's state."""
    h = await console()
    await drafted_by_the_admin(h)
    with pytest.raises(ConfigError, match="leave 'id' out"):
        await save(h, OWNER, 1, block(entry(id=named)))


async def test_a_save_sent_twice_is_one_save():
    """Fails if repeating a save whose answer was lost is refused or adds a second trigger, or
    somebody else's save from the same page is not refused as a changed draft."""
    h = await console()
    first = await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    saves = [
        await save(h, OWNER, 1, block(entry(), entry(ask="Two")), base=first.base_sha256)
        for _ in range(2)
    ]
    assert saves[0] == saves[1]
    assert len({t.trigger_id for t in saves[0].agent().triggers}) == 2
    with pytest.raises(DraftChanged):
        await save(h, ROOT, 1, block(entry(id="tr-00000001")), base=first.base_sha256)


async def test_nothing_new_is_saved_while_triggers_are_off():
    """Fails if a trigger is added, changed or copied back while the setting is off, or an
    unchanged or removed one stops the rest of a save."""
    h = await console(triggers_on=False)
    was_on = block(entry(id="tr-0000000a", owner=ROOT))
    await h.agents.create_agent(TENANT, AGENT, was_on, OWNER)
    await publish(h, 1)
    with pytest.raises(ConfigError, match="isn't turned on"):
        await h.plane.add_agent(TENANT, OWNER, "new-one", block(entry()))
    draft, _ = await h.plane.open_draft(TENANT, OWNER, AGENT)
    [was] = draft.definition["triggers"]
    for refused in ([was, entry()], [was | {"ask": "Other"}]):
        with pytest.raises(ConfigError, match="isn't turned on"):
            await save(h, OWNER, draft.version, block(*refused))
    renamed = await save(h, OWNER, draft.version, block(was, name="Renamed"))
    assert owners(renamed) == [(ASK, ROOT)]
    without = await save(h, OWNER, draft.version, block())
    assert owners(without) == []
    await publish(h, without.version)
    with pytest.raises(ConfigError, match="isn't turned on"):
        await h.plane.open_draft(TENANT, OWNER, AGENT, from_version=1)


@pytest.mark.parametrize(
    ("audience", "post_to"),
    [
        ({"channels": ["C_HR"], "dm": "everyone"}, "C_IT"),
        ({"channels": ["C_IT"]}, ""),
    ],
    ids=["channel", "direct message"],
)
async def test_a_place_the_audience_leaves_out_is_refused_at_save(audience, post_to):
    """Fails if a draft holds a trigger that posts where the draft itself lets nobody in."""
    h = await console()
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    with pytest.raises(ConfigError, match="audience leaves that out"):
        await save(h, OWNER, 1, block(entry(post_to=post_to), audience=audience))


GUEST = SlackUser(OWNER, TEAM, is_restricted=True)
ONE_GROUP = {"channels": ["C_IT"], "dm": {"user_groups": ["S_LEADS"]}}


@pytest.mark.parametrize(
    ("slack", "over", "post_to", "refused"),
    [
        ({}, {}, "C_IT", None),
        ({}, {}, "", None),
        ({"users": {OWNER: SlackUser(OWNER, TEAM, deleted=True)}}, {}, "C_IT", OWNER),
        ({"users": {OWNER: SlackUser(OWNER, "T_ELSEWHERE")}}, {}, "C_IT", OWNER),
        ({"users": {OWNER: GUEST}}, {}, "C_IT", OWNER),
        ({"groups": {"S_LEADS": [OWNER]}}, {"audience": ONE_GROUP}, "", None),
        ({"groups": {"S_LEADS": [ROOT]}}, {"audience": ONE_GROUP}, "", OWNER),
        # No audience of its own: the workspace's routing decides, which only a publish reads.
        ({}, {"audience": None}, "C_IT", None),
        ({}, {"audience": None}, "", None),
    ],
)
async def test_a_publish_asks_whether_the_owner_may_use_it_there(slack, over, post_to, refused):
    """Fails if a version goes on that would post for somebody its audience doesn't let in at
    that place, or one that is fine is refused."""
    h = await console(FakeSlack(team_id=TEAM, **slack))
    await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry(post_to=post_to), **over))
    if refused is None:
        assert (await publish(h, 1)).status == "published"
    else:
        with pytest.raises(TriggerOutsideAudience, match=refused):
            await publish(h, 1)


async def test_a_publish_waits_until_slack_can_be_asked_about_the_owner():
    """Fails if a version goes on although nobody could say whether its owner is still let in."""
    slack = FakeSlack(team_id=TEAM)
    h = await console(slack)
    await h.plane.add_agent(TENANT, OWNER, AGENT, block(entry()))
    slack.fail_lookups(SlackLookupError("ratelimited", transient=True))
    with pytest.raises(AudienceCheckUnavailable):
        await publish(h, 1)


BASE = Trigger("tr-0000000a", "U_ANA", TriggerSchedule(("mon",), "09:00", "UTC"), "Sum up", "C_IT")
LATER = replace(BASE.schedule, time="10:00")
LINE = (
    "by itself every Monday at 09:00 (UTC), set up by U_ANA, posted in C_IT, what it does: Sum up"
)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ((), (BASE,), [("added", LINE, True)]),
        ((BASE,), (), [("removed", LINE, False)]),
        ((BASE,), (BASE,), []),
        (
            (BASE,),
            (replace(BASE, owner="U_BO"),),
            [("changed", LINE.replace("U_ANA", "U_BO (before: set up by U_ANA)"), True)],
        ),
        (
            (BASE,),
            (replace(BASE, schedule=LATER),),
            [
                (
                    "changed",
                    LINE.replace(
                        "09:00 (UTC)", "10:00 (UTC) (before: by itself every Monday at 09:00 (UTC))"
                    ),
                    True,
                )
            ],
        ),
        (
            (BASE,),
            (replace(BASE, post_to=""),),
            [
                (
                    "changed",
                    LINE.replace(
                        "posted in C_IT",
                        "sent to that person by direct message (before: posted in C_IT)",
                    ),
                    True,
                )
            ],
        ),
        (
            (BASE,),
            (replace(BASE, ask="Sum it"),),
            [("changed", LINE.replace("Sum up", "Sum it (before: what it does: Sum up)"), True)],
        ),
    ],
    ids=["added", "removed", "same", "owner", "time", "place", "ask"],
)
def test_what_an_agent_does_by_itself_is_a_line_of_the_review(old, new, expected):
    """Fails if a new or changed trigger is not shown whole as more access, or one that is
    removed counts as that."""
    before, after = (replace(_works(None), triggers=t) for t in (old, new))
    assert [(c.kind, c.what, c.widens) for c in trigger_changes(before, after)] == expected


def test_work_that_watches_another_list_of_the_same_name_is_a_change():
    """Fails if the review shows an ID or a schedule for work an event starts, or hides that it
    now watches another list because both have one name."""
    other = OTHER_DB_ID.replace("-", "")
    agent = _works(None)
    [grant] = agent.grants.notion_databases
    both = replace(
        agent, grants=replace(agent.grants, notion_databases=[grant, replace(grant, id=other)])
    )
    watched = [
        replace(BASE, schedule=None, when=TriggerWhen("notion_new", i))
        for i in (plain_id(DB_ID), other)
    ]
    old, new = (replace(both, triggers=(w,)) for w in watched)

    [alone] = trigger_changes(None, replace(agent, triggers=(watched[0],)))
    assert alone.what.startswith(
        "by itself each time a new item comes into IT requests (not for items an agent made), set"
    )
    [moved] = trigger_changes(old, new)
    assert (moved.kind, moved.widens) == ("changed", True)
    assert f"IT requests (ID {other})" in moved.what and "before: by itself" in moved.what


@pytest.mark.parametrize(
    ("when", "said"),
    [
        (CHANGED_ITEM, "an item changes in IT requests (not for changes an agent made), set up"),
        (ANSWER, f"someone answers Survey (ID {FORM}), set up"),
        (
            NEW_FILE,
            (
                "a file comes into Team folder (not for files an agent made; sub-folders aren't "
                "watched), set up"
            ),
        ),
    ],
)
def test_the_review_says_what_starts_the_work_and_what_does_not(when, said):
    """Fails if a reviewer can't tell which of two forms of one name is watched, reads an
    exception that does not apply, or isn't told that agents' own changes don't count."""
    grants = with_form() | {"drive": with_folder()["drive"]}
    grants["forms"].append({"id": "another-form-0002", "name": "Survey"})
    definition = block(by_event(id="tr-0000000a", owner="U_ANA", when=when), grants=grants)
    [line] = trigger_changes(None, parse_agent(AGENT, definition, 1))
    assert line.what.startswith(f"by itself each time {said}")


async def test_work_an_event_starts_needs_its_own_setting():
    """Fails if a definition with such work is saved while a process that can't read it may still
    run, or what is there can't be taken out."""
    h = await console(event_triggers_on=False)
    with pytest.raises(ConfigError, match="starts when something happens isn't turned on"):
        await h.plane.add_agent(TENANT, OWNER, AGENT, block(by_event()))

    stored = block(by_event(id="tr-0000000a", owner=OWNER))
    await h.agents.create_agent(TENANT, AGENT, stored, OWNER)
    emptied = await save(h, OWNER, 1, block())
    assert emptied.agent().triggers == ()

    on = await console(event_triggers_on=True)
    await on.plane.add_agent(TENANT, OWNER, AGENT, block(by_event()))
    assert owners(await on.agents.get_version(TENANT, AGENT, 1)) == [(ASK, OWNER)]


def _works(approvers: dict | None, actions=("create_item",), work=True) -> AgentVersion:
    """An agent with these actions and approvers, and the work Ana set up unless not."""
    definition = block(actions=list(actions), approval={"approvers": approvers or {}})
    agent = parse_agent(AGENT, definition, 1)
    return replace(agent, triggers=(BASE,) if work else ())


MAY = "by itself it may propose, and {} approves: Create Notion items"
ONLY_POST = ("added", "by itself it can only post", False)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        (_works(None), _works({"*": "U_BO"}), [("added", MAY.format("U_BO"), True)]),
        (_works({"*": "U_BO"}, ()), _works({"*": "U_BO"}), [("added", MAY.format("U_BO"), True)]),
        (
            _works({"*": "U_BO"}, work=False),
            _works({"*": "U_BO"}),
            [("added", MAY.format("U_BO"), True)],
        ),
        (
            _works({"*": "U_BO"}),
            _works({"*": "U_CY"}),
            [("changed", MAY.format("U_CY"), True)],
        ),
        (
            _works({"*": "U_BO"}),
            _works({"*": "U_ANA"}),
            [("removed", MAY.format("U_BO"), False), ONLY_POST],
        ),
        (_works(None, work=False), _works(None), [ONLY_POST]),
        (_works({"*": "U_BO"}), _works({"*": "U_BO"}), []),
    ],
    ids=["approver", "action", "work", "another approver", "its owner", "nobody", "same"],
)
def test_what_an_agent_may_propose_by_itself_is_a_line_of_the_review(old, new, expected):
    """Fails if an approver or an action that lets an agent start a change with nobody asking is
    not shown as more access, or a page promises a change the runtime refuses."""
    assert [(c.kind, c.what, c.widens) for c in proposal_changes(old, new, TOOLS)] == expected


async def test_the_admin_reads_the_line_in_names_and_agrees_to_it():
    """Fails if the publish page shows IDs or leaves the trigger out, a publish goes through
    without the tick, or an agreement given before the trigger was added still counts."""
    h = await console()
    await h.slack_directory.replace(TENANT, "person", [DirectoryEntry(ROOT, "Ruth")], h.clock())
    await h.slack_directory.replace(TENANT, "channel", [DirectoryEntry("C_IT", "it")], h.clock())
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    seen = (await h.plane.version_review(TENANT, ROOT, AGENT, 1)).diff.access_sha256
    await save(h, ROOT, 1, block(entry()))
    c = await h.signed_in(ROOT)
    async with using(c):
        page = (await c.get(f"/ui/{TENANT}/agents/{AGENT}/versions/1")).text
    line = (
        "By itself every Monday at 09:00 (Asia/Singapore), set up by Ruth, posted in #it, "
        f"what it does: {ASK}"
    )
    assert ("added", line, True) in changes_in(page)
    with pytest.raises(AccessChanged):
        await publish(h, 1, reviewed_access=seen)
    with pytest.raises(WideningNotAcknowledged):
        await h.plane.publish_version(TENANT, ROOT, AGENT, 1, acknowledge_widening=False)


async def working(h, actor=OWNER) -> str:
    """The creator's agent, published with one thing it does by itself that ``actor`` added.
    Returns the ID of that work."""
    await h.plane.add_agent(TENANT, OWNER, AGENT, block())
    draft = await save(h, actor, 1, block(entry()))
    await publish(h, 1)
    return draft.agent().triggers[0].trigger_id


async def paused(h, work) -> str | None:
    return (await h.triggers.state(TENANT, AGENT, work)).paused_reason


@pytest.mark.parametrize(
    ("added_by", "actor", "refusal"),
    [
        (OWNER, OWNER, None),
        (OWNER, ROOT, None),
        (ROOT, OWNER, Forbidden),
        (OWNER, OTHER, Forbidden),
    ],
    ids=["who set it up", "an admin", "the agent's creator", "another creator"],
)
async def test_who_may_pause_and_resume(added_by, actor, refusal):
    """Fails if work can be paused or resumed by anybody but whoever set it up and the admins,
    or a change or a refusal is recorded wrongly."""
    h = await console()
    work = await working(h, added_by)
    before = len(h.audit.events)
    if refusal is not None:
        for change in (h.plane.pause_work, h.plane.resume_work):
            with pytest.raises(refusal):
                await change(TENANT, actor, AGENT, work)
        assert await paused(h, work) is None and len(h.audit.events) == before
        return
    await h.plane.pause_work(TENANT, actor, AGENT, work)
    assert await paused(h, work) is not None
    await h.plane.resume_work(TENANT, actor, AGENT, work)
    assert await paused(h, work) is None
    told = [
        (e.kind, e.agent_id, e.agent_version, e.requester_user_id, e.target)
        for e in h.audit.events[before:]
    ]
    assert told == [(k, AGENT, 1, actor, work) for k in ("work_pause", "work_resume")]


async def test_a_pause_sent_again_later_changes_nothing():
    """Fails if a pause that arrives twice stops work somebody has resumed since."""
    h = await console()
    work = await working(h)
    await h.plane.pause_work(TENANT, OWNER, AGENT, work, request_id="r1")
    await h.plane.resume_work(TENANT, OWNER, AGENT, work)
    await h.plane.pause_work(TENANT, OWNER, AGENT, work, request_id="r1")
    assert await paused(h, work) is None


async def test_work_whose_owner_is_gone_is_not_resumed():
    """Fails if an admin can resume work for somebody who left, which would only pause again, or
    isn't told what to do instead."""
    slack = FakeSlack(team_id=TEAM)
    h = await console(slack)
    work = await working(h)
    slack.users[OWNER] = SlackUser(OWNER, TEAM, deleted=True)
    await h.triggers.pause(TENANT, AGENT, work, "owner_gone", h.clock())
    with pytest.raises(TriggerOutsideAudience, match="remove it from the agent and add it again"):
        await h.plane.resume_work(TENANT, ROOT, AGENT, work)
    assert await paused(h, work) == "owner_gone"


async def test_work_taken_off_the_agent_can_not_be_paused():
    """Fails if a page left open pauses work the published version does not do any more."""
    h = await console()
    work = await working(h)
    draft, _ = await h.plane.open_draft(TENANT, OWNER, AGENT)
    without = await save(h, OWNER, draft.version, block())
    await publish(h, without.version)
    with pytest.raises(AgentStoreError, match="any more"):
        await h.plane.pause_work(TENANT, OWNER, AGENT, work)
    assert await paused(h, work) is None
