"""Google Calendar in the console: connecting it, and giving an agent a calendar."""

import re

import pytest

from agentos import ids
from agentos.access_diff import diff_access
from agentos.audience import EffectiveAudience
from agentos.config import ConfigError
from agentos.connectors.google_calendar import CalendarError
from agentos.connectors.manifest import TOOLS
from agentos.control import Forbidden
from tests.conftest import TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import (
    ADMIN2,
    OTHER,
    OWNER,
    ROOT,
    changes_in,
    csrf_in,
    post,
    using,
    words_in,
)
from tests.helpers.google_console import build

ADDRESS = f"{ids.drive_account_id(TENANT)}@test-project.iam.gserviceaccount.com"
SETTINGS = f"/ui/{TENANT}/settings"
VERSION = f"/ui/{TENANT}/agents/it-helper/versions/1"
TEAM = "team@acme.test"
LINK = "https://calendar.google.com/calendar/u/0?cid=dGVhbUBhY21lLnRlc3Q"


async def with_draft(connected=True, **grants):
    h = await build(signin=False)
    if connected:
        await h.plane.connect_calendar(TENANT, ROOT)
    h.google.add_calendar(TEAM, "Team calendar")
    definition = helper_block() | {"actions": ["search_items"]}
    definition["grants"] |= grants
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition)
    return h


async def draft_of(h):
    return (await h.agents.get_version(TENANT, "it-helper", 1)).agent()


def part(page: str, name: str) -> str:
    found = re.search(rf'<li id="{name}">(.*?)\n  </li>', page, re.DOTALL)
    assert found
    return words_in(found.group(1))


@pytest.mark.parametrize("drive_too", [False, True], ids=["alone", "beside Drive"])
async def test_an_admin_connects_and_disconnects_with_one_button_each(drive_too):
    """Fails if connecting takes more than one press or shows no address to share with, or a
    disconnect deletes the address Drive still uses, or leaves one nobody uses."""
    h = await build(signin=False)
    if drive_too:
        await h.plane.connect_drive(TENANT, ROOT)
    async with using(await h.signed_in(ROOT)) as client:
        page = (await client.get(SETTINGS)).text
        assert "Not connected" in part(page, "calendar")
        done = await post(client, f"{SETTINGS}/calendar/connect", csrf_in(page))
        assert done.status_code == 303
        shown = part((await client.get(done.headers["location"])).text, "calendar")
        assert shown.startswith("Google Calendar Connected") and ADDRESS in shown
        done = await post(client, f"{SETTINGS}/calendar/disconnect", csrf_in(page))
        page = (await client.get(done.headers["location"])).text
    assert "Not connected" in part(page, "calendar")
    assert (ids.drive_account_id(TENANT) in h.google.accounts) is drive_too
    events = [(e.tool, e.target) for e in h.audit.events if e.tool.startswith("calendar")]
    assert events == [("calendar_connect", ADDRESS), ("calendar_disconnect", ADDRESS)]


async def test_only_an_admin_connects_or_disconnects():
    """Fails if a creator can connect the organisation's calendar or cut it off."""
    h = await build(signin=False)
    with pytest.raises(Forbidden):
        await h.plane.connect_calendar(TENANT, OWNER)
    await h.plane.connect_calendar(TENANT, ROOT)
    with pytest.raises(Forbidden):
        await h.plane.disconnect_calendar(TENANT, OWNER)
    assert await h.calendar.get(TENANT) is not None


async def test_settings_say_why_calendars_can_not_be_read():
    """Fails if a connection Google refuses still shows as working, or breaks the page."""
    h = await build(signin=False)
    await h.plane.connect_calendar(TENANT, ROOT)
    h.google.calendar_access_error = CalendarError("permission_denied", status=403)
    async with using(await h.signed_in(ROOT)) as client:
        shown = part((await client.get(SETTINGS)).text, "calendar")
    assert "Not working" in shown and "Google refused this account's access" in shown


@pytest.mark.parametrize(
    ("role", "said"),
    [
        ("writer", "Calendar added."),
        ("reader", "shared with the agent only to look"),
        ("freeBusyReader", "free and busy times only"),
    ],
)
@pytest.mark.parametrize("pasted", [TEAM, LINK], ids=["address", "link"])
async def test_a_creator_pastes_a_calendar_and_takes_it_out_again(pasted, role, said):
    """Fails if a pasted address or link does not give the draft that calendar under its real
    name with what was ticked, or a removed one stays."""
    h = await with_draft()
    h.google.add_calendar(TEAM, "Team calendar", role=role)
    async with using(await h.signed_in(OWNER)) as client:
        page = (await client.get(VERSION)).text
        assert ADDRESS in page
        added = await post(
            client,
            f"{VERSION}/calendar/add",
            csrf_in(page),
            calendar=pasted,
            action=["list_events", "create_event"],
        )
        assert added.status_code == 303
        page = (await client.get(added.headers["location"])).text
        assert said in page and "Team calendar" in page
        agent = await draft_of(h)
        [grant] = agent.grants.calendars
        assert (grant.id, grant.name, grant.time_zone) == (TEAM, "Team calendar", "Europe/Berlin")
        assert agent.actions == {"search_items", "list_events", "create_event"}
        gone = await post(client, f"{VERSION}/calendar/remove", csrf_in(page), grant_id=TEAM)
    assert gone.status_code == 303
    assert (await draft_of(h)).grants.calendars == []


@pytest.mark.parametrize(
    ("pasted", "said"),
    [
        ("boss@acme.test", f"share it with {ADDRESS}"),
        ("our calendar", "not a calendar's address or link"),
    ],
    ids=["not shared", "not an address"],
)
async def test_a_calendar_that_can_not_be_added_says_what_to_do_and_keeps_the_text(pasted, said):
    """Fails if a calendar Google does not show is granted, or the page does not say with whom
    to share it."""
    h = await with_draft()
    async with using(await h.signed_in(OWNER)) as client:
        page = (await client.get(VERSION)).text
        refused = await post(client, f"{VERSION}/calendar/add", csrf_in(page), calendar=pasted)
    assert refused.status_code == 422
    assert said in words_in(refused.text) and f'value="{pasted}"' in refused.text
    assert (await draft_of(h)).grants.calendars == []


async def test_a_creator_who_does_not_own_the_agent_gives_it_no_calendar():
    """Fails if somebody without the right to edit the agent can add or remove a calendar."""
    h = await with_draft()
    with pytest.raises(Forbidden):
        await h.plane.add_calendar(TENANT, OTHER, "it-helper", 1, TEAM)
    assert h.google.calendar_calls == []
    await h.plane.add_calendar(TENANT, OWNER, "it-helper", 1, TEAM)
    with pytest.raises(Forbidden):
        await h.plane.remove_calendar_grant(TENANT, OTHER, "it-helper", 1, TEAM)
    assert len((await draft_of(h)).grants.calendars) == 1


@pytest.mark.parametrize("user", [ROOT, OWNER], ids=["admin", "creator"])
async def test_without_a_connection_the_page_says_who_connects_it(user):
    """Fails if a paste field is offered that can't work, or a creator is sent to a page that
    is an admin's."""
    h = await with_draft(connected=False)
    async with using(await h.signed_in(user)) as client:
        page = (await client.get(VERSION)).text
    assert "Google Calendar is not connected." in page
    assert f"{VERSION}/calendar/add" not in page
    assert (f"{SETTINGS}#calendar" in page) is (user == ROOT)


async def test_the_reviewer_sees_the_calendars_real_name_and_address():
    """Fails if a definition written by hand reaches review under a name its author made up,
    or the comparison leaves out the address or does not mark it as more access."""
    listed = {"calendars": [{"id": TEAM, "name": "Lunch menu"}]}
    h = await with_draft(calendar=listed)
    await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    async with using(await h.signed_in(ADMIN2)) as client:
        page = (await client.get(VERSION)).text
    changes = [c for c in changes_in(page) if "Google calendar" in c[1]]
    assert changes == [("added", f"Google calendar 'Team calendar' ({TEAM})", True)]


@pytest.mark.parametrize("case", ["not shared", "not connected", "Google is down"])
async def test_a_draft_with_a_calendar_nobody_can_read_is_not_submitted(case):
    """Fails if an admin is asked to approve a calendar that Google did not confirm."""
    listed = {"calendars": [{"id": TEAM, "name": "Team"}]}
    h = await with_draft(connected=case != "not connected", calendar=listed)
    if case == "not shared":
        h.google.calendars.clear()
    if case == "Google is down":
        h.google.calendar_errors[TEAM] = CalendarError("unavailable", status=503)
    with pytest.raises(CalendarError if case == "Google is down" else ConfigError):
        await h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
    assert (await h.agents.get_version(TENANT, "it-helper", 1)).status == "draft"


async def test_a_changed_time_zone_shows_in_the_comparison():
    """Fails if a calendar's new time zone, which moves every time the agent gives, is hidden."""
    h = await with_draft()
    await h.plane.add_calendar(TENANT, OWNER, "it-helper", 1, TEAM)
    before = await draft_of(h)
    await h.plane.remove_calendar_grant(TENANT, OWNER, "it-helper", 1, TEAM)
    h.google.add_calendar(TEAM, "Team calendar", "Asia/Tokyo")
    await h.plane.add_calendar(TENANT, OWNER, "it-helper", 1, TEAM)
    everyone = EffectiveAudience(True, (), False, (), False)
    [change] = diff_access(before, await draft_of(h), everyone, everyone, TOOLS).changes
    assert change.kind == "changed" and "Asia/Tokyo" in change.what
