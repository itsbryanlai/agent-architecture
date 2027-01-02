"""Connecting a system a tenant names, keeping its sign-in fresh, and letting go of it."""

import asyncio
import dataclasses
import logging

import pytest

from agentos.connectors.base import SignInLost, UnknownConnector
from agentos.custom_systems import SystemBusy, SystemRefused
from tests.conftest import TENANT
from tests.helpers.console_harness import ROOT
from tests.helpers.custom_systems import desk
from tests.helpers.mcp_server import HOST, SIGN_IN_HOST, URL, McpServer, json_reply, reply, tool
from tests.helpers.sign_in_site import OUR_DOCUMENT, SignInSite


@pytest.mark.parametrize(
    ("methods", "reads_documents", "registers"),
    [
        (["none"], True, False),
        (["none"], False, True),
        (["client_secret_basic"], False, True),
        (["client_secret_post"], True, True),
    ],
)
async def test_a_system_is_connected_however_its_sign_in_knows_us(
    methods, reads_documents, registers
):
    """Fails if a sign-in that reads our description, or wants us to register, with a secret or
    without, can't be used, or we register where reading our description is enough."""
    async with SignInSite([tool()], title="Notes") as site:
        site.server["token_endpoint_auth_methods_supported"] = methods
        site.server["client_id_metadata_document_supported"] = reads_documents
        d = await desk(site)
        system = await d.connect()
        assert (system.name, system.host, system.connected_by) == ("Notes", HOST, ROOT)
        assert await d.token(system) in site.let_in
        d.clock.advance(hours=1)
        assert await d.token(system) in site.let_in  # renewed as the same client
        assert (system.client_id != OUR_DOCUMENT, len(site.requests("/register"))) == (
            registers,
            int(registers),
        )


async def test_a_system_without_a_sign_in_is_connected_at_once():
    """Fails if a system that asks for no sign-in can't be connected, or is sent a token."""
    async with McpServer([tool()], title="Open notes") as site:
        d = await desk(site)
        system = await d.connect()
        assert (system.name, await d.token(system)) == ("Open notes", None)
        assert not any("authorization" in seen.headers for seen in site.seen)


@pytest.mark.parametrize("describes", [True, False])
async def test_a_system_that_lists_its_tools_openly_is_still_signed_in_to(describes):
    """Fails if a system that asks for a sign-in only when a tool is used is connected without
    one, or one that describes none is refused."""
    async with SignInSite([tool()], lists_openly=True) as site:
        if not describes:
            site.resource = None
        d = await desk(site)
        system = await d.connect()
        token = await d.token(system)
        assert (token in site.let_in) if describes else (token is None)


DESCRIPTION = "/.well-known/oauth-protected-resource/mcp"


@pytest.mark.parametrize(
    ("trouble", "said"),
    [
        ({"loses": {DESCRIPTION}}, "didn't answer"),
        ({"fails": {DESCRIPTION}}, "didn't answer"),
        ({"server": None}, "isn't supported"),
    ],
)
async def test_an_open_list_does_not_hide_a_sign_in_that_can_not_be_used(trouble, said):
    """Fails if a system is connected without the sign-in it needs because what it says about
    that didn't arrive or can't be used."""
    async with SignInSite([tool()], lists_openly=True, **trouble) as site:
        d = await desk(site)
        with pytest.raises(SystemRefused, match=said):
            await d.connect()


@pytest.mark.parametrize(
    ("url", "answer", "said"),
    [
        ("http://tools.example.com/mcp", None, "must start with https://"),
        ("https://10.0.0.1/mcp", None, "must start with https://"),
        (
            URL,
            reply(301, {"location": "https://new.example.com/m?k=1"}),
            "https://new.example.com/m?k=1",
        ),
        (URL, reply(503), "didn't answer"),
        (URL, json_reply(b"<html>"), "not in a way agents can use"),
        (URL, reply(401), "This system only accepts a key. That isn't supported."),
    ],
)
async def test_an_admin_is_told_why_an_address_can_not_be_connected(url, answer, said, caplog):
    """Fails if an address that can't be used is connected, refused without saying what to do,
    or written with what may be a secret in it to the log."""
    caplog.set_level(logging.DEBUG, "agentos")
    async with McpServer([tool()]) as site:
        if answer is not None:
            site.instead = {"server/discover": answer}
        d = await desk(site)
        with pytest.raises(SystemRefused) as refused:
            await d.h.plane.find_system(TENANT, ROOT, url)
    assert said in str(refused.value)
    assert "/m" not in caplog.text


@pytest.mark.parametrize(
    ("case", "asked"),
    [
        ("register-lost", ["/register"]),
        ("exchange-lost", ["/token"]),
        ("still-refused", ["/token", "/revoke"]),
        ("not-stored", ["/token", "/revoke"]),
    ],
)
async def test_a_connection_that_fails_on_the_way_leaves_nothing(case, asked):
    """Fails if a lost answer, a system that refuses the account after all or a failed save
    leaves a connection, sends something twice, leaves a sign-in alive that nobody has, or keeps
    the admin from trying again."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        site.server["client_id_metadata_document_supported"] = case != "register-lost"
        site.loses = {"register-lost": {"/register"}, "exchange-lost": {"/token"}}.get(case, set())
        if case == "still-refused":
            site.instead = {"tools/list": reply(403)}
        if case == "not-stored":
            d.h.audit.fail_next_records()
        with pytest.raises((SystemRefused, RuntimeError)):
            await d.connect()

        assert await d.systems.store.all(TENANT) == []
        assert [path for path, _ in site.asked] == asked
        assert not site.let_in or case == "exchange-lost"
        site.loses, site.instead = set(), {}
        assert await d.token(await d.connect()) in site.let_in


async def test_connecting_the_same_address_again_repairs_the_system_that_is_there():
    """Fails if a new sign-in for the same address makes a second system, forgets its name or
    what was decided about its tools, or leaves it marked as broken."""
    async with SignInSite([tool()], title="Notes") as site:
        d = await desk(site)
        first = await d.connect()
        await d.h.plane.rename_system(TENANT, ROOT, first.connector, "Our notes")
        await d.turn_on(first, "add_note")
        [decided] = (await d.tools(first)).values()
        site.refreshable.clear()
        d.clock.advance(hours=1)
        with pytest.raises(SignInLost):
            await d.token(first)
        assert await d.is_broken(first)

        again = await d.connect()

        assert (again.connector, again.name) == (first.connector, "Our notes")
        assert await d.systems.store.all(TENANT) == [again]
        assert await d.systems.store.tools(TENANT, again.connector) == [decided]
        assert await d.token(again) in site.let_in
        assert not await d.is_broken(again)


# --- the token of a call ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("case", "error", "broken"),
    [
        ("refused", SignInLost, True),
        ("lost answer", SystemBusy, False),
        ("server error", SystemBusy, False),
        ("no refresh token", SignInLost, True),
    ],
)
async def test_a_sign_in_that_can_not_be_renewed(case, error, broken):
    """Fails if a call gets a token that ran out, a renewal is sent twice, a server that is only
    down marks the connection broken, or one that refused doesn't."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        site.gives_refresh = case != "no refresh token"
        system = await d.connect()
        site.asked.clear()
        d.clock.advance(hours=1)
        if case == "refused":
            site.refreshable.clear()
        if case == "lost answer":
            site.loses = {"/token"}
        if case == "server error":
            site.fails = {"/token"}
        with pytest.raises(error):
            await d.token(system)
        assert await d.is_broken(system) is broken
        assert len(site.asked) == (0 if case == "no refresh token" else 1)


async def test_a_renewal_whose_answer_was_lost_ends_in_a_broken_connection():
    """Fails if a refresh token the server has used up is tried for ever, and no admin hears
    that they have to sign in again."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        system = await d.connect()
        d.clock.advance(hours=1)
        site.loses = {"/token"}
        with pytest.raises(SystemBusy):
            await d.token(system)
        site.loses = set()
        with pytest.raises(SignInLost):
            await d.token(system)
        assert await d.is_broken(system)


@pytest.mark.parametrize("meanwhile", ["disconnected", "connected again"])
async def test_a_renewal_does_not_undo_what_an_admin_did_meanwhile(meanwhile):
    """Fails if a renewal under way brings a disconnected sign-in back, leaves the one it got
    alive at the server, or replaces or ends the newer sign-in of an admin."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        system = await d.connect()
        d.clock.advance(hours=1)

        async def the_admin_acts() -> None:
            site.before.clear()
            if meanwhile == "disconnected":
                await d.h.plane.disconnect_system(TENANT, ROOT, system.connector)
            else:
                await d.connect()

        site.before = {"/token": the_admin_acts}
        with pytest.raises(SystemBusy):
            await d.token(system)

        if meanwhile == "disconnected":
            assert (await d.kept(system), site.let_in) == (None, set())
            with pytest.raises(UnknownConnector):
                await d.token(system)
        else:
            asked = len(site.requests("/token"))
            assert await d.token(system) in site.let_in
            assert len(site.requests("/token")) == asked


async def test_a_renewal_is_stored_although_its_caller_gave_up():
    """Fails if a call that is cancelled while the sign-in is renewed loses the new one, which
    the server gives only once."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        system = await d.connect()
        old = await d.kept(system)
        d.clock.advance(hours=1)
        renewing, go_on = asyncio.Event(), asyncio.Event()

        async def wait() -> None:
            renewing.set()
            await go_on.wait()

        site.before = {"/token": wait}
        call = asyncio.create_task(d.token(system))
        await renewing.wait()
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        go_on.set()
        while await d.kept(system) == old:
            await asyncio.sleep(0)
        assert await d.token(system) in site.let_in
        assert len(site.requests("/token")) == 2


@pytest.mark.parametrize("changed", ["address", "issuer", "client_id"])
async def test_a_sign_in_is_used_only_where_it_was_made_for(changed):
    """Fails if a stored sign-in is sent to another address than the one an admin signed in for,
    or to another sign-in server."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        system = await d.connect()
        moved = dataclasses.replace(system, **{changed: f"https://{SIGN_IN_HOST}/other"})
        await d.systems.store.save(moved)
        site.asked.clear()
        for hours in (0, 1):
            d.clock.advance(hours=hours)
            with pytest.raises(SignInLost):
                await d.token(system)
        assert site.asked == []


# --- letting go -----------------------------------------------------------------------------


@pytest.mark.parametrize("ending", ["works", "lost answer", "server error", "not offered"])
async def test_a_disconnect_stands_whatever_the_server_says(ending):
    """Fails if a sign-in stays alive at a server that can end it, or a server that can't, or
    doesn't answer, keeps the system connected or is asked twice."""
    async with SignInSite([tool()]) as site:
        if ending == "not offered":
            del site.server["revocation_endpoint"]
        d = await desk(site)
        system = await d.connect()
        site.loses = {"/revoke"} if ending == "lost answer" else set()
        site.fails = {"/revoke"} if ending == "server error" else set()

        both = [d.h.plane.disconnect_system(TENANT, ROOT, system.connector) for _ in range(2)]

        assert sorted(await asyncio.gather(*both)) == [False, True]
        assert (await d.systems.store.all(TENANT), await d.kept(system)) == ([], None)
        assert len(site.requests("/revoke")) == (0 if ending == "not offered" else 1)
        assert (site.let_in == set()) is (ending in ("works", "lost answer"))
        assert [event for event, _ in await d.events()] == ["system_disconnect", "system_connect"]
