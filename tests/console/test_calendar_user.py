"""Google Calendar as the agent's own Google user, beside whatever Drive runs as."""

import html
from urllib.parse import parse_qs, urlsplit

import pytest

from agentos import ids
from agentos.connectors.google_calendar import CalendarError
from agentos.connectors.google_iam import CALENDAR_SCOPES, DRIVE_SCOPES
from agentos.credentials import GOOGLE_CALENDAR_USER
from agentos.drive_connections import SERVICE_ACCOUNT, USER
from agentos.google_signin import ACCESS_MISSING, GoogleUserGrant
from tests.conftest import TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import (
    OWNER,
    ROOT,
    csrf_in,
    csrf_token,
    forwarded_to,
    post,
    using,
    words_in,
)
from tests.helpers.google_console import build, stored_token
from tests.helpers.google_oauth import AGENT_EMAIL, REFRESH_TOKEN

SETTINGS = f"/ui/{TENANT}/settings"
VERSION = f"/ui/{TENANT}/agents/it-helper/versions/1"
ACCOUNT = ids.drive_account_id(TENANT)
EMAIL_SCOPE = "https://www.googleapis.com/auth/userinfo.email"
OTHER_USER = "drive-helper@acme.test"
CONNECT = {"drive": "connect_drive", "calendar": "connect_calendar"}
LABELS = {"drive": "Google Drive", "calendar": "Google Calendar"}


async def connect(h, connector: str, runs_as: str) -> None:
    """Connect ``connector`` as the built-in address or as a Google user."""
    if runs_as == "built-in":
        await getattr(h.plane, CONNECT[connector])(TENANT, ROOT)
    elif runs_as != "none":
        token = f"1//{connector}-{runs_as}"
        h.google.issue_sign_in(runs_as, token)
        grant = GoogleUserGrant(runs_as, token)
        await getattr(h.plane, f"{CONNECT[connector]}_user")(TENANT, ROOT, grant)


def confirm_text(page: str, connector: str) -> str:
    """What Settings says before a connection is ended."""
    words = words_in(page)
    return words.partition(f"Disconnect {LABELS[connector]}? ")[2].partition(" and agents")[0]


@pytest.mark.parametrize(
    ("granted", "connected"),
    [(CALENDAR_SCOPES, True), (CALENDAR_SCOPES[:1], False), (DRIVE_SCOPES, False)],
    ids=["all of it", "one box unticked", "Drive's access"],
)
async def test_the_calendar_sign_in_asks_for_calendars_only_and_leaves_drive_alone(
    granted, connected
):
    """Fails if the calendar's sign-in asks for Drive, is kept without the access it needs, or
    is stored as Drive's."""
    h = await build(scope=" ".join(("openid", EMAIL_SCOPE, *granted)))
    await connect(h, "drive", "built-in")
    async with using(await h.signed_in(ROOT)) as admin:
        started = await post(admin, f"{SETTINGS}/calendar/google/start", await csrf_token(admin))
        query = parse_qs(urlsplit(forwarded_to(started)).query)
        assert query["scope"] == [" ".join(("openid", "email", *CALENDAR_SCOPES))]
        answer = {"code": "abc", "state": query["state"][0]}
        back = await admin.get("/auth/google/callback", params=answer)
    assert (await h.drive.get(TENANT)).kind == SERVICE_ACCOUNT and await stored_token(h) is None
    row = await h.calendar.get(TENANT)
    token = await h.credentials.google_user_token(TENANT, GOOGLE_CALENDAR_USER)
    if connected:
        assert back.headers["location"].endswith("?done=calendar-user-connected")
        assert (row.kind, row.service_account_email) == (USER, AGENT_EMAIL)
        assert token == f"{REFRESH_TOKEN}:abc"
    else:
        assert back.status_code == 422 and ACCESS_MISSING in html.unescape(back.text)
        assert row is None and token is None


async def test_only_an_admin_starts_the_calendar_sign_in():
    """Fails if a creator can put the organisation's calendars on an account of theirs."""
    h = await build()
    async with using(await h.signed_in(OWNER)) as creator:
        refused = await post(
            creator, f"{SETTINGS}/calendar/google/start", await csrf_token(creator)
        )
    assert refused.status_code == 403 and "location" not in refused.headers


async def test_the_calendar_moves_to_the_agents_user_and_back():
    """Fails if switching leaves the calendar on the other account, keeps a sign-in nobody uses,
    or deletes the built-in address that is switched back to."""
    h = await build()
    await connect(h, "calendar", "built-in")
    built_in = (await h.calendar.get(TENANT)).service_account_email
    await connect(h, "calendar", AGENT_EMAIL)
    assert (await h.calendar.get(TENANT)).service_account_email == AGENT_EMAIL
    assert ACCOUNT in h.google.accounts
    await connect(h, "calendar", "built-in")
    row = await h.calendar.get(TENANT)
    assert (row.kind, row.service_account_email) == (SERVICE_ACCOUNT, built_in)
    assert await h.credentials.google_user_token(TENANT, GOOGLE_CALENDAR_USER) is None
    assert not h.google.sign_in_works(f"1//calendar-{AGENT_EMAIL}")


@pytest.mark.parametrize("ended", ["drive", "calendar"])
@pytest.mark.parametrize(
    ("runs_as", "other_runs_as", "deleted", "signed_out", "said"),
    [
        ("built-in", "none", True, False, "This deletes the address at Google"),
        ("built-in", "built-in", False, False, "The address stays, because {other} uses it,"),
        ("built-in", AGENT_EMAIL, True, False, "This deletes the address at Google"),
        (
            AGENT_EMAIL,
            "none",
            True,
            True,
            "This signs the agent out of its Google account, deletes its built-in address if it had one,",
        ),
        (AGENT_EMAIL, "built-in", False, True, "This signs the agent out of its Google account,"),
        (
            AGENT_EMAIL,
            OTHER_USER,
            True,
            True,
            "This signs the agent out of its Google account, deletes its built-in address if it had one,",
        ),
        (
            AGENT_EMAIL,
            AGENT_EMAIL,
            True,
            False,
            "This deletes the agent's built-in address if it had one. The agent stays signed in "
            + "to its Google account, because {other} uses it,",
        ),
    ],
)
async def test_ending_a_connection_deletes_the_built_in_account_only_with_its_last_use(
    ended, runs_as, other_runs_as, deleted, signed_out, said
):
    """Fails if a built-in account no connection uses stays at Google, one still in use is
    deleted, or Settings promises something else than what happens."""
    h = await build()
    other = "calendar" if ended == "drive" else "drive"
    # The built-in account is there already, as after a switch to the agent's own user.
    await connect(h, ended, "built-in")
    await connect(h, other, other_runs_as)
    if runs_as != "built-in":
        await connect(h, ended, runs_as)
    async with using(await h.signed_in(ROOT)) as admin:
        page = html.unescape((await admin.get(SETTINGS)).text)
        assert confirm_text(page, ended) == said.format(other=LABELS[other])
        done = await post(admin, f"{SETTINGS}/{ended}/disconnect", csrf_in(page))
    assert done.status_code == 303
    assert (ACCOUNT not in h.google.accounts) is deleted
    if runs_as != "built-in":
        assert h.google.sign_in_works(f"1//{ended}-{runs_as}") is not signed_out


async def test_a_lost_calendar_sign_in_offers_to_sign_in_again():
    """Fails if an ended sign-in shows as a code, or the page offers only the button that moves
    the calendar to another address."""
    h = await build()
    await connect(h, "calendar", AGENT_EMAIL)
    h.google.calendar_access_error = CalendarError("reconnect_needed", status=401)
    async with using(await h.signed_in(ROOT)) as admin:
        page = html.unescape((await admin.get(SETTINGS)).text)
    assert "/settings/calendar/google/start" in page and "reconnect_needed" not in page
    assert "Sign in again as the agent's Google account" in page and "Connect again" not in page


@pytest.mark.parametrize(
    ("runs_as", "told"),
    [("built-in", True), (AGENT_EMAIL, False)],
)
async def test_the_agents_page_says_why_it_can_not_invite(runs_as, told):
    """Fails if a creator who ticked inviting isn't told that it can't work yet, or is told so
    when it can."""
    h = await build()
    await connect(h, "calendar", runs_as)
    definition = helper_block() | {"actions": ["invite_to_event"]}
    definition["grants"]["calendar"] = {"calendars": [{"id": "team@acme.test", "name": "Team"}]}
    await h.plane.add_agent(TENANT, OWNER, "it-helper", definition)
    async with using(await h.signed_in(OWNER)) as creator:
        page = html.unescape((await creator.get(VERSION)).text)
    assert ("Google lets only an account in your own Google Workspace email guests" in page) is told
