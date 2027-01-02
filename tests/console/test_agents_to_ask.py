"""Choosing which agents an agent may ask: on its pages, by the setup assistant, and at approval."""

import json
import re
import secrets

import pytest

from agentos.access_diff import AccessChanged
from agentos.config import ConfigError
from agentos.setup_assistant import ToolCallContext, run_tool, told
from tests.conftest import TENANT
from tests.helpers.agents import edit_now
from tests.helpers.console_harness import (
    OTHER,
    OWNER,
    ROOT,
    ConsoleHarness,
    access_shown,
    changes_in,
    csrf_in,
    part_in,
    post,
    using,
    words_in,
)
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.partners import ASKING, OPEN, agent_block, change_live, handbook, turned_on
from tests.helpers.setup_chat import talk_harness

PAGE = f"/ui/{TENANT}/agents/{ASKING}"
DRAFT = f"{PAGE}/versions/1"
FEW = {"dm": {"user_groups": ["S0123ABCD"]}}
GUESTS = OPEN | {"guests": True}
OFF = "Asking other agents isn't turned on here, so none can be added."
GONE = "There is no agent 'handbook' that is on and can be asked."
CLOSED = "Handbook can't be asked: that takes an agent set to answer everybody by direct message."


async def console(on: bool = True, **others: dict) -> ConsoleHarness:
    """The console, with the ``others`` turned on, each made by somebody else than the agent
    that asks."""
    h = ConsoleHarness(partners_on=on)
    await h.seed_members()
    for agent_id, block in others.items():
        await turned_on(h, agent_id, block)
    return h


async def drafted(h: ConsoleHarness, *partners: str, **over) -> None:
    """A draft of the agent that asks, straight into the store."""
    await h.agents.create_agent(TENANT, ASKING, agent_block("Desk", *partners, **over), OWNER)


async def live(h: ConsoleHarness, *partners: str, **over) -> None:
    await turned_on(h, ASKING, agent_block("Desk", *partners, **over), OWNER)


async def asks(h: ConsoleHarness, version: int = 1) -> tuple[str, ...]:
    return (await h.agents.get_version(TENANT, ASKING, version)).agent().partners


async def seen(h: ConsoleHarness, path: str = DRAFT, user: str = OWNER) -> str:
    async with using(await h.signed_in(user)) as c:
        return (await c.get(path)).text


async def publish(h: ConsoleHarness, version: int = 1, agent: str = ASKING, access=None):
    record = await h.agents.get_version(TENANT, agent, version)
    on = await h.agents.published(TENANT, agent)
    return await h.plane.publish_version(
        TENANT,
        ROOT,
        agent,
        version,
        reviewed_sha256=record.definition_sha256,
        acknowledge_widening=True,
        reviewed_published="none" if on is None else str(on.version),
        reviewed_access=access or await access_shown(h.plane, version, agent),
    )


async def save(h: ConsoleHarness, *ticked: str, user: str = OWNER, **fields):
    """Tick agents on the draft's page and save, as a browser without script does."""
    async with using(await h.signed_in(user)) as c:
        page = (await c.get(DRAFT)).text
        base = (await h.agents.get_version(TENANT, ASKING, 1)).base_sha256
        sent = {"base_sha256": base, "agent": list(ticked)} | fields
        return await post(c, f"{DRAFT}/may-ask", csrf_in(page), **sent)


def boxes(page: str) -> dict[str, bool]:
    """The agents the form offers, by ID, and whether each is ticked."""
    found = re.findall(r'<input type="checkbox" name="agent" value="([^"]+)"( checked)?', page)
    return {agent_id: bool(ticked) for agent_id, ticked in found}


# --- the form ---------------------------------------------------------------------------------


async def test_a_creator_picks_an_agent_and_takes_it_away_again():
    """Fails if what is ticked is not what the draft holds after saving, or can't be cleared."""
    h = await console(handbook=handbook())
    await drafted(h)

    assert (await save(h, "handbook")).status_code == 303
    assert await asks(h) == ("handbook",)
    assert boxes(await seen(h)) == {"handbook": True}

    assert (await save(h)).status_code == 303
    assert await asks(h) == ()


async def test_only_agents_that_can_be_asked_are_offered():
    """Fails if a person is offered an agent that can't be asked, or the agent itself."""
    h = await console(
        handbook=handbook(),
        payroll=agent_block("Payroll", audience=FEW, description="Pay"),
        silent=agent_block("Silent"),
    )
    await live(h, description="Helps")
    await h.agents.create_draft(TENANT, ASKING, OWNER)

    assert set(boxes(await seen(h, f"{PAGE}/versions/2", ROOT))) == {"handbook"}


@pytest.mark.parametrize(
    ("audience", "guests"), [(OPEN, ""), (GUESTS, ", guests too")], ids=["members", "guests"]
)
async def test_with_nobody_to_ask_the_page_says_why(audience, guests):
    """Fails if a person is left before an empty form, or not told what an agent needs before
    this one can ask it."""
    h = await console(payroll=agent_block("Payroll", audience=FEW, description="Pay"))
    await drafted(h, audience=audience)

    assert part_in(await seen(h), "may-ask") == (
        "Agents it may ask There is no agent it can ask yet. One can be asked once it is on, says "
        f"what it is for, and answers everybody by direct message{guests}."
    )


async def test_a_refused_save_keeps_what_was_ticked():
    """Fails if the person has to choose again after a refusal, or the draft is changed by it."""
    more = {f"book{n}": handbook(name=f"Book {n}") for n in range(6)}
    h = await console(**more)
    await drafted(h, "book0")

    refused = await save(h, *more)

    assert refused.status_code == 422
    assert "An agent may ask at most 5 others." in words_in(refused.text)
    assert boxes(refused.text) == dict.fromkeys(more, True)
    assert await asks(h) == ("book0",)


async def test_a_name_somebody_typed_stays_text():
    """Fails if the name or the description of an agent becomes markup on another one's pages."""
    typed = "<b>Handbook</b>"
    h = await console(handbook=handbook(name=typed, description="<i>All</i>"))
    await live(h, "handbook")
    await h.agents.create_draft(TENANT, ASKING, OWNER)

    for path in (PAGE, f"{PAGE}/versions/2"):
        page = await seen(h, path)
        assert "<b>Handbook" not in page
        assert "<i>All" not in page
        assert "&lt;b&gt;Handbook&lt;/b&gt;" in page


# --- what is refused --------------------------------------------------------------------------


async def add_agent(h):
    await h.plane.add_agent(TENANT, OWNER, ASKING, agent_block("Desk", "handbook"))


async def edit(h):
    await drafted(h)
    await edit_now(h.plane, OWNER, 1, agent_block("Desk", "handbook"), ASKING)


async def copy_an_old_one(h):
    await live(h, "handbook")
    await change_live(h, ASKING, agent_block("Desk"))
    await h.plane.open_draft(TENANT, OWNER, ASKING, 1)


async def submit(h):
    await drafted(h, "handbook")
    await h.plane.submit_version(TENANT, OWNER, ASKING, 1)


async def turn_on(h):
    await drafted(h, "handbook")
    await h.agents.submit(TENANT, ASKING, 1, OWNER)
    await publish(h)


WAYS_IN = [add_agent, edit, copy_an_old_one, submit, turn_on]
NAMES = [way.__name__ for way in WAYS_IN]


@pytest.mark.parametrize("way", WAYS_IN, ids=NAMES)
async def test_turned_off_an_agent_is_let_ask_no_other_on_any_way_in(way):
    """Fails if a definition the release before can't read gets in while the setting is off."""
    h = await console(on=False, handbook=handbook())

    with pytest.raises(ConfigError, match=OFF):
        await way(h)


CHECKED = [w for w in WAYS_IN if w is not copy_an_old_one]


@pytest.mark.parametrize("way", CHECKED, ids=[w.__name__ for w in CHECKED])
@pytest.mark.parametrize(
    ("asked", "owned", "said"),
    [(None, False, GONE), (FEW, False, GONE), (FEW, True, CLOSED)],
    ids=["not there", "somebody else's", "their own"],
)
async def test_an_agent_that_can_not_be_asked_is_refused_on_every_way_in(way, asked, owned, said):
    """Fails if an agent limited to some people can be asked by naming its ID, or a creator is
    told by the refusal that somebody else's agent exists."""
    h = await console()
    if asked:
        await turned_on(h, "handbook", handbook(audience=asked), OWNER if owned else OTHER)
    if way is turn_on:  # an admin turns it on, who sees every agent
        said = CLOSED if asked else GONE

    with pytest.raises(ConfigError) as refused:
        await way(h)

    assert str(refused.value) == said


async def test_an_agent_that_starts_to_answer_guests_can_not_keep_one_that_does_not():
    """Fails if guests are let in to an agent that asks one they may not use."""
    h = await console(handbook=handbook())
    await drafted(h, "handbook")

    with pytest.raises(ConfigError, match="Handbook doesn't answer guests, and Desk does"):
        await edit_now(h.plane, OWNER, 1, agent_block("Desk", "handbook", audience=GUESTS), ASKING)


async def test_an_agent_closed_while_the_change_waits_is_refused_at_approval():
    """Fails if what held when the change was sent is not asked again when it is turned on."""
    h = await console(handbook=handbook())
    await drafted(h, "handbook")
    await h.plane.submit_version(TENANT, OWNER, ASKING, 1)
    await change_live(h, "handbook", handbook(audience=FEW))

    with pytest.raises(ConfigError, match="Handbook can't be asked"):
        await publish(h)


async def test_an_agent_closed_later_blocks_no_change_of_either():
    """Fails if closing an agent is refused because another one asks it, or the other one can't
    be changed and turned on until somebody removes it."""
    h = await console(handbook=handbook())
    await live(h, "handbook")
    draft, _ = await h.plane.open_draft(TENANT, OTHER, "handbook")
    await edit_now(h.plane, OTHER, draft.version, handbook(audience=FEW), "handbook")
    await h.plane.submit_version(TENANT, OTHER, "handbook", draft.version)
    await publish(h, 2, "handbook")

    await h.plane.open_draft(TENANT, OWNER, ASKING)
    await edit_now(h.plane, OWNER, 2, agent_block("Service desk", "handbook"), ASKING)
    await h.plane.submit_version(TENANT, OWNER, ASKING, 2)
    await publish(h, 2)

    assert (await h.agents.published(TENANT, ASKING)).name == "Service desk"
    assert GONE in words_in(await seen(h, PAGE))


async def test_turned_off_what_is_there_is_seen_and_removed():
    """Fails if turning the setting off hides what an agent may ask, or leaves no way to take it
    out before going back to the release before."""
    h = await console(on=False, handbook=handbook(), rules=handbook(name="Rules"))
    await drafted(h, "handbook", "rules")

    page = await seen(h)
    assert "Asking other agents is turned off here" in part_in(page, "may-ask")
    assert boxes(page) == {}
    assert (await save(h, remove="handbook")).status_code == 303

    assert await asks(h) == ("rules",)


async def test_turned_off_the_pages_say_nothing_of_it():
    """Fails if a console with the setting off offers people what does not work."""
    h = await console(on=False, handbook=handbook())
    await drafted(h)

    assert "may ask" not in words_in(await seen(h))
    assert "may ask" not in words_in(await seen(h, PAGE))


# --- what an admin approves -------------------------------------------------------------------

READ_ALONG = " People who read along in its channels, guests too, see those answers."


@pytest.mark.parametrize(
    ("audience", "read_along"),
    [(OPEN, ""), (OPEN | {"channels": ["C_IT"]}, READ_ALONG)],
    ids=["direct messages", "a channel"],
)
async def test_an_admin_is_shown_an_added_agent_as_more_access(audience, read_along):
    """Fails if an admin turns on an agent that asks another without being told, or is not told
    who else reads the answers."""
    h = await console(handbook=handbook())
    await live(h, audience=audience)
    await h.agents.create_draft(TENANT, ASKING, OWNER)
    await h.agents.replace_draft(
        TENANT, ASKING, 2, agent_block("Desk", "handbook", audience=audience)
    )

    assert changes_in(await seen(h, f"{PAGE}/versions/2", ROOT)) == [
        (
            "added",
            f"May ask Handbook (handbook) and use what that agent can read.{read_along}",
            True,
        )
    ]


@pytest.mark.parametrize(
    ("before", "after", "read_along"),
    [
        (OPEN, OPEN | {"channels": ["C_IT"]}, READ_ALONG),
        (OPEN, GUESTS, ""),
        (FEW, OPEN, ""),
        (FEW, {"dm": {"user_groups": ["S0123ABCD", "S0456EFGH"]}}, ""),
    ],
    ids=["a channel", "guests", "everybody", "another group"],
)
async def test_answering_more_people_shows_again_whom_it_asks(before, after, read_along):
    """Fails if an admin opens an agent to more people without being told that they get what the
    agents it asks can read."""
    h = await console(handbook=handbook(audience=GUESTS))
    await live(h, "handbook", audience=before)
    await h.agents.create_draft(TENANT, ASKING, OWNER)
    await h.agents.replace_draft(TENANT, ASKING, 2, agent_block("Desk", "handbook", audience=after))

    assert (
        "changed",
        f"May ask Handbook (handbook) and use what that agent can read.{read_along}",
        True,
    ) in changes_in(await seen(h, f"{PAGE}/versions/2", ROOT))


async def test_answering_fewer_people_says_nothing_of_whom_it_asks():
    """Fails if an admin who closes an agent to most people is told that it gets more access."""
    h = await console(handbook=handbook())
    await live(h, "handbook")
    await h.agents.create_draft(TENANT, ASKING, OWNER)
    await h.agents.replace_draft(TENANT, ASKING, 2, agent_block("Desk", "handbook", audience=FEW))

    changes = changes_in(await seen(h, f"{PAGE}/versions/2", ROOT))
    assert changes and not [what for _, what, _ in changes if "Handbook" in what]


async def test_an_agent_taken_away_is_shown_and_is_not_more_access():
    """Fails if the comparison is silent about it, or asks an admin to accept it as access."""
    h = await console(handbook=handbook())
    await live(h, "handbook")
    await h.agents.create_draft(TENANT, ASKING, OWNER)
    await h.agents.replace_draft(TENANT, ASKING, 2, agent_block("Desk"))

    changes = changes_in(await seen(h, f"{PAGE}/versions/2", ROOT))

    assert changes == [("removed", "May ask Handbook (handbook)", False)]


async def test_an_approval_holds_only_for_the_asked_agent_that_was_shown():
    """Fails if an agent can be changed between the review and the approval, and the access that
    comes with it is approved unseen."""
    h = await console(handbook=handbook())
    await drafted(h, "handbook")
    await h.plane.submit_version(TENANT, OWNER, ASKING, 1)
    shown = await access_shown(h.plane)
    await change_live(h, "handbook", handbook(description="Answers from the pay list"))

    with pytest.raises(AccessChanged):
        await publish(h, access=shown)


async def test_an_approval_of_an_asked_agent_holds_only_for_those_that_asked_it():
    """Fails if an agent starts to be asked between the review of its change and the approval,
    and more people get what it reads than the admin was shown."""
    h = await console(handbook=handbook())
    await h.plane.open_draft(TENANT, OTHER, "handbook")
    await h.plane.submit_version(TENANT, OTHER, "handbook", 2)
    shown = await access_shown(h.plane, 2, "handbook")
    await live(h, "handbook")

    with pytest.raises(AccessChanged):
        await publish(h, 2, "handbook", access=shown)


@pytest.mark.parametrize(
    ("user", "named"),
    [
        (ROOT, "Agents that may ask it, and use what it can read: Desk, Mine."),
        (OTHER, "Your agents that may ask it, and use what it can read: Mine."),
    ],
    ids=["admin", "maker"],
)
async def test_the_asked_agent_names_who_asks_it_as_far_as_the_reader_may_know(user, named):
    """Fails if an admin changes an agent without seeing who else gets its answers, or its maker
    is told the name of somebody else's agent."""
    h = await console(handbook=handbook(), mine=agent_block("Mine", "handbook"))
    await live(h, "handbook")
    page = f"/ui/{TENANT}/agents/handbook"
    await h.plane.open_draft(TENANT, OTHER, "handbook")

    assert named in words_in(await seen(h, f"{page}/versions/2", user))
    review = json.loads(await seen(h, f"/tenants/{TENANT}/agents/handbook/versions/2/review", user))
    assert review["asked_by"] == (["Desk", "Mine"] if user == ROOT else ["Mine"])
    assert ("Desk" in words_in(await seen(h, page, user))) is (user == ROOT)
    assert "Mine" in words_in(await seen(h, page, user))


async def test_a_maker_is_not_told_that_another_agent_has_the_name_of_theirs():
    """Fails if an ID beside the name of a maker's agent gives away somebody else's."""
    h = await console(handbook=handbook(), mine=agent_block("Desk", "handbook"))
    await live(h, "handbook")
    await h.plane.open_draft(TENANT, OTHER, "handbook")

    page = f"/ui/{TENANT}/agents/handbook/versions/2"
    assert "what it can read: Desk." in words_in(await seen(h, page, OTHER))
    admin = words_in(await seen(h, page, ROOT))
    assert "what it can read: Desk (it-helper), Desk (mine)." in admin


async def test_an_agent_that_was_closed_is_named_to_its_own_people_only():
    """Fails if a creator reads the name an agent got after it was closed to them."""
    h = await console(handbook=handbook())
    await drafted(h, "handbook")
    await change_live(h, "handbook", handbook(name="Layoffs", audience=FEW))

    for path in (DRAFT, PAGE):
        assert "Layoffs" not in await seen(h, path)
    assert "Layoffs" in await seen(h, DRAFT, ROOT)


# --- the setup assistant ----------------------------------------------------------------------


async def call(h: ConsoleHarness, *names: str, tool="set_agents_to_ask"):
    """The assistant's call for OWNER, on the draft as it is now."""
    keys = RefreshableKeyStore({(TENANT, 1): secrets.token_bytes(32)})
    t = await talk_harness(keys, h)

    async def fence(conn) -> None:
        return None

    base = (await t.chat.current(TENANT, OWNER, ASKING)).base_sha256
    ctx = ToolCallContext(
        plane=h.plane,
        chat=t.chat,
        tenant_id=TENANT,
        member_id=OWNER,
        agent_id=ASKING,
        base=base,
        nonce="one-call",
        fence=fence,
    )
    return await run_tool(ctx, tool, {"agents": list(names)} if tool != "see_setup" else {})


@pytest.mark.parametrize("said", ["handbook", " HANDBOOK ", "Staff handbook"])
async def test_the_assistant_sets_the_agent_a_person_names(said):
    """Fails if an agent named as people write it is not found."""
    h = await console(handbook=handbook(name="Staff handbook"))
    await drafted(h)

    outcome = await call(h, said)

    assert not outcome.is_error, outcome.text
    assert await asks(h) == ("handbook",)


async def test_the_assistant_reads_which_agents_are_chosen():
    """Fails if the assistant can't tell a person what the draft holds, or that one of them
    can't be asked any more."""
    h = await console(handbook=handbook())
    await drafted(h, "handbook", "gone")

    setup = (await call(h, tool="see_setup")).text

    assert "Agents it may ask: " in setup
    assert ">Handbook</item>" in setup
    assert "<item>Agent 'gone'</item> can't be asked now" in setup


async def test_the_assistant_clears_the_list():
    """Fails if a person who asks for it can't have the agents taken away in the conversation."""
    h = await console(handbook=handbook())
    await drafted(h, "handbook")

    assert not (await call(h)).is_error

    assert await asks(h) == ()


@pytest.mark.parametrize(
    ("others", "said", "answer"),
    [
        ({"payroll": handbook(name="Payroll", audience=FEW)}, "Payroll", "can choose no agent"),
        ({"a1": handbook(), "a2": handbook(name="handbook")}, "Handbook", "Several agents"),
        ({"handbook": agent_block("Handbook")}, "handbook", "doesn't say what it is for"),
    ],
    ids=["one they may not know of", "two of one name", "one that says nothing of itself"],
)
async def test_the_assistant_changes_nothing_when_the_agent_can_not_be_chosen(others, said, answer):
    """Fails if the assistant guesses between two agents, or gets past what the form refuses."""
    h = await console(**others)
    await drafted(h)

    outcome = await call(h, said)

    assert outcome.is_error
    assert answer in outcome.text
    assert await asks(h) == ()


async def test_turned_off_the_assistant_neither_offers_nor_does_it():
    """Fails if the assistant tells people of what is turned off, or does it when a model tries."""
    h = await console(on=False, handbook=handbook())
    await drafted(h)

    outcome = await call(h, "Handbook")

    assert outcome.is_error
    assert await asks(h) == ()
    assert "set_agents_to_ask" not in told(h.plane)
