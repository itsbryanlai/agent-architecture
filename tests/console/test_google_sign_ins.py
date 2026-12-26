"""When a Google sign-in is ended. Google ends all of a user's sign-ins at once, so ending one
that is no longer needed must not end one in use."""

from __future__ import annotations

import asyncio

import pytest

from agentos.config import ConfigError
from agentos.connectors.google_iam import GoogleError
from agentos.credentials import GOOGLE_CALENDAR_USER
from agentos.drive_connections import USER
from agentos.google_signin import GoogleUserGrant
from tests.conftest import GLOBEX, TENANT
from tests.helpers.console_harness import ROOT
from tests.helpers.google_console import build, stored_token
from tests.helpers.google_oauth import AGENT_EMAIL, NOW, REFRESH_TOKEN

LIVE = "1//in-use"


async def sign_in(h, token: str, email: str = AGENT_EMAIL) -> None:
    h.google.issue_sign_in(email, token)
    await h.plane.connect_drive_user(TENANT, ROOT, GoogleUserGrant(email, token))


async def calendar_as_the_same_user(h) -> None:
    h.google.issue_sign_in(AGENT_EMAIL, LIVE)
    await h.credentials.store_with_current_key(TENANT, GOOGLE_CALENDAR_USER, LIVE)
    await h.calendar.connect(TENANT, AGENT_EMAIL, NOW, kind=USER)


@pytest.mark.parametrize("letters", [str.lower, str.upper], ids=["same case", "other case"])
async def test_a_new_sign_in_of_the_same_address_keeps_working(letters):
    """Fails if replacing a sign-in ends the user's sign-ins at Google, the new one with them."""
    h = await build()
    await sign_in(h, REFRESH_TOKEN)
    await sign_in(h, LIVE, letters(AGENT_EMAIL))
    assert await stored_token(h) == LIVE
    assert h.google.sign_in_works(LIVE)


async def test_another_organisations_refused_attempt_leaves_the_live_sign_in_working():
    """Fails if an organisation takes over an address another one uses, or its refused attempt
    ends that one's sign-in at Google."""
    h = await build()
    h.google.issue_sign_in(AGENT_EMAIL, LIVE)
    await h.google_addresses.keep(GLOBEX, [AGENT_EMAIL])
    with pytest.raises(ConfigError, match="another organisation"):
        await sign_in(h, REFRESH_TOKEN)
    assert await h.drive.get(TENANT) is None and await stored_token(h) is None
    assert await h.google_addresses.tenant_for(AGENT_EMAIL) == GLOBEX
    assert h.google.sign_in_works(LIVE)


@pytest.mark.parametrize("change", ["disconnect", "built-in address", "another address"])
@pytest.mark.parametrize("calendar_uses_it", [False, True], ids=["last use", "calendar uses it"])
async def test_letting_go_of_a_sign_in_ends_it_only_with_its_last_use(change, calendar_uses_it):
    """Fails if a sign-in no connection uses stays valid at Google, or ending Drive's ends the
    calendar's of the same user."""
    h = await build()
    await sign_in(h, REFRESH_TOKEN)
    if calendar_uses_it:
        await calendar_as_the_same_user(h)
    if change == "disconnect":
        assert await h.plane.disconnect_drive(TENANT, ROOT)
    elif change == "built-in address":
        await h.plane.connect_drive(TENANT, ROOT)
    else:
        await sign_in(h, "1//other", "other@acme.test")
    assert h.google.sign_in_works(REFRESH_TOKEN) is calendar_uses_it
    holder = await h.google_addresses.tenant_for(AGENT_EMAIL)
    assert holder == (TENANT if calendar_uses_it else None)
    if calendar_uses_it:
        assert h.google.sign_in_works(LIVE)


async def test_a_lost_revoke_response_leaves_the_disconnect_standing():
    """Fails if a revoke whose answer is lost turns a committed disconnect into an error."""
    h = await build()
    await sign_in(h, REFRESH_TOKEN)
    h.google.fail_after_write("revoke")
    assert await h.plane.disconnect_drive(TENANT, ROOT) is True
    assert await h.drive.get(TENANT) is None


async def test_a_sign_in_ended_before_it_is_saved_is_refused_and_stores_nothing():
    """Fails if a revoke that is still running while the same user signs in again leaves a
    connection whose sign-in Google has already ended."""
    h = await build()
    await sign_in(h, REFRESH_TOKEN)
    h.google.issue_sign_in(AGENT_EMAIL, "1//again")
    revoking = h.google.hang_after_write("revoke")
    disconnect = asyncio.create_task(h.plane.disconnect_drive(TENANT, ROOT))
    await revoking.reached.wait()
    again = asyncio.create_task(sign_in(h, "1//again"))
    revoking.release()
    assert await disconnect is True
    with pytest.raises(ConfigError, match="Please sign in again"):
        await again
    assert await h.drive.get(TENANT) is None and await stored_token(h) is None


async def test_a_sign_in_google_cannot_check_now_is_not_saved():
    """Fails if a sign-in is stored without Google having confirmed that it works."""
    h = await build()
    h.google.fail_next_check(GoogleError("unavailable"))
    with pytest.raises(GoogleError):
        await sign_in(h, REFRESH_TOKEN)
    assert await h.drive.get(TENANT) is None and await stored_token(h) is None
    assert h.audit.events == []
