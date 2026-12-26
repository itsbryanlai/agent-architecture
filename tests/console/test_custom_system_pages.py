"""The pages an admin connects another system on, over HTTP and against a server on this Mac."""

import asyncio
import re

import pytest

from agentos.config import ConfigError, Settings
from agentos.custom_systems import custom_systems_on
from tests.conftest import TENANT
from tests.helpers.console_harness import (
    ADMIN2,
    OWNER,
    ROOT,
    ConsoleHarness,
    csrf_in,
    csrf_token,
    forwarded_to,
    post,
    using,
    words_in,
)
from tests.helpers.custom_systems import CALLBACK, desk
from tests.helpers.mcp_server import HOST, SIGN_IN_HOST, URL, McpServer, tool
from tests.helpers.sign_in_site import OUR_DOCUMENT, SignInSite

SYSTEMS = f"/ui/{TENANT}/systems"
SETTINGS = f"/ui/{TENANT}/settings"
SENTENCE = "Agents act as the account you sign in with. Use one made for agents."


async def found(client, url: str = URL):
    """The page that says where an address leads."""
    return await post(client, SYSTEMS, await csrf_token(client), address=url)


async def go_to_sign_in(d, client) -> dict[str, str]:
    """From the address to what the browser brings back from the system's sign-in."""
    page = (await found(client)).text
    pending = re.search(r'name="found" value="([^"]+)"', page).group(1)
    away = await post(client, f"{SYSTEMS}/sign-in", csrf_in(page), found=pending)
    document = (await client.get(OUR_DOCUMENT)).json()
    d.site.clients[document["client_id"]] = document
    return d.site.person_signs_in(forwarded_to(away))


def test_the_switch_is_on_off_or_wrong():
    """Fails if a mistyped switch starts a process with the feature in a state nobody asked for."""
    said = [custom_systems_on(Settings(custom_connectors=value)) for value in (None, "0", "1")]
    assert said == [False, False, True]
    with pytest.raises(ConfigError):
        custom_systems_on(Settings(custom_connectors="yes"))


async def test_off_there_is_no_route_and_no_page_mentions_it():
    """Fails if a console that did not turn this on has one of its routes or leads to it."""
    h = ConsoleHarness()
    async with using(await h.signed_in(ROOT)) as client:
        token = await csrf_token(client)
        assert "another system" not in (await client.get(SETTINGS)).text
        got = [(await client.get(p)).status_code for p in (OUR_DOCUMENT, CALLBACK, f"{SYSTEMS}/a")]
        paths = (SYSTEMS, f"{SYSTEMS}/sign-in", f"{SYSTEMS}/a/rename", f"{SYSTEMS}/a/disconnect")
        sent = [(await post(client, path, token, address=URL)).status_code for path in paths]
    assert set(got + sent) == {404}


async def test_an_admin_connects_a_system_and_disconnects_it():
    """Fails if the admin isn't told where they sign in and as whom, can't get from the address
    to a connected system and back, or a page shows the address, which may hold a secret."""
    async with SignInSite([tool()], title="Team notes") as site:
        d = await desk(site)
        async with using(await d.h.signed_in(ROOT)) as client:
            page = await found(client)
            said = words_in(page.text)
            assert f"The system: {HOST} Where you sign in: {SIGN_IN_HOST} {SENTENCE}" in said
            back = await client.get(
                CALLBACK,
                params=await go_to_sign_in(d, client),
                headers={"Sec-Fetch-Site": "cross-site", "Sec-Fetch-Mode": "navigate"},
            )
            assert back.status_code == 303
            system_page = back.headers["location"].partition("?")[0]
            shown = (await client.get(back.headers["location"])).text
            settings = (await client.get(SETTINGS)).text
            for text in (words_in(shown), words_in(settings)):
                assert "Team notes" in text and HOST in text and "Connected" in text
            assert SENTENCE in words_in(shown)
            assert URL not in page.text + shown + settings

            gone = await post(client, f"{system_page}/disconnect", csrf_in(shown))
            assert gone.headers["location"].startswith(SETTINGS)
            assert "Team notes" not in (await client.get(SETTINGS)).text
            assert (await client.get(system_page)).status_code == 404
            activity = words_in((await client.get(f"/ui/{TENANT}/activity")).text)
            assert f"disconnected the system at {HOST}" in activity
        assert site.let_in == set()
        connector = f"custom:{system_page.rpartition('/')[2]}"
        assert await d.events() == [
            ("system_disconnect", f"{connector} {HOST}"),
            ("system_connect", f"{connector} {HOST}"),
        ]


@pytest.mark.parametrize(
    "wrong",
    [
        "another server",
        "no server",
        "another admin",
        "another browser",
        "used",
        "no code",
        "refused",
    ],
)
async def test_a_way_back_that_is_not_the_admins_own_connects_nothing(wrong):
    """Fails if a code is traded that another server, another person or another browser sent, that
    came twice, or that the admin did not allow."""
    async with SignInSite([tool()]) as site:
        d = await desk(site)
        async with using(await d.h.signed_in(ROOT)) as client:
            brought = await go_to_sign_in(d, client)
            who = client
            if wrong == "another server":
                brought["iss"] = "https://sign-in.example.net"
            if wrong == "no server":
                del brought["iss"]
            if wrong in ("another admin", "another browser"):
                who = await d.h.signed_in(ADMIN2 if wrong == "another admin" else ROOT)
            if wrong == "no code":
                del brought["code"]
            if wrong == "refused":
                brought["error"] = "<b>access_denied</b>"
            if wrong == "used":
                assert (await client.get(CALLBACK, params=brought)).status_code == 303
            traded = len(site.requests("/token"))

            answer = await who.get(CALLBACK, params=brought)

            assert answer.status_code in (400, 409)
            assert "access_denied" not in answer.text
            assert len(site.requests("/token")) == traded == (1 if wrong == "used" else 0)
            assert len(await d.systems.store.all(TENANT)) == traded
            if who is not client:
                await who.aclose()


@pytest.mark.parametrize("who", ["one admin twice", "two admins"])
async def test_two_ways_back_at_once_make_one_system(who):
    """Fails if a page opened twice trades its code twice, or two admins who connect the same
    address at once, each registering the console, get two systems or an error."""
    async with SignInSite([tool()]) as site:
        site.server["client_id_metadata_document_supported"] = False
        d = await desk(site)
        first, second = await d.h.signed_in(ROOT), await d.h.signed_in(ADMIN2)
        async with using(first), using(second):
            pages = await asyncio.gather(found(first), found(second))
            aways = await asyncio.gather(
                *(
                    post(
                        client,
                        f"{SYSTEMS}/sign-in",
                        csrf_in(page.text),
                        found=re.search(r'name="found" value="([^"]+)"', page.text).group(1),
                    )
                    for client, page in zip((first, second), pages, strict=True)
                )
            )
            mine, theirs = (site.person_signs_in(forwarded_to(away)) for away in aways)
            other = (first, mine) if who == "one admin twice" else (second, theirs)
            answers = await asyncio.gather(
                first.get(CALLBACK, params=mine), other[0].get(CALLBACK, params=other[1])
            )
        twice = who == "one admin twice"
        assert sorted(a.status_code for a in answers) == ([303, 400] if twice else [303, 303])
        assert len(site.requests("/register")) == 2
        assert len(site.requests("/token")) == (1 if twice else 2)
        [system] = await d.systems.store.all(TENANT)
        assert await d.token(system) in site.let_in


async def test_only_an_admin_reads_connects_or_changes_a_system():
    """Fails if a creator can open, connect, rename or disconnect one of the tenant's systems, or
    make the console call an address."""
    async with McpServer([tool()], title="Open notes") as site:
        d = await desk(site)
        system = await d.connect()
        page = f"{SYSTEMS}/{system.connector.removeprefix('custom:')}"
        site.seen.clear()
        async with using(await d.h.signed_in(OWNER)) as client:
            token = await csrf_token(client)
            answers = [await client.get(page)]
            for path in (SYSTEMS, f"{page}/again", f"{page}/rename", f"{page}/disconnect"):
                answers.append(await post(client, path, token, address=URL, name="Mine"))
        assert [answer.status_code for answer in answers] == [403] * 5
        assert (await d.systems.store.all(TENANT), site.seen) == ([system], [])


async def test_a_system_without_a_sign_in_needs_the_address_and_nothing_else():
    """Fails if a system that asks for no sign-in takes the admin more than one form, or its page
    speaks of an account."""
    async with McpServer([tool()], title="Open notes") as site:
        d = await desk(site)
        async with using(await d.h.signed_in(ROOT)) as client:
            shown = await client.get((await found(client)).headers["location"])
        assert "Open notes" in words_in(shown.text)
        assert SENTENCE not in words_in(shown.text)


async def test_a_refused_address_is_given_back_with_the_reason():
    """Fails if an admin has to type an address again that they only mistyped."""
    async with McpServer([tool()]) as site:
        d = await desk(site)
        async with using(await d.h.signed_in(ROOT)) as client:
            page = await found(client, "http://tools.example.com/mcp")
    assert page.status_code == 409
    assert 'value="http://tools.example.com/mcp"' in page.text
    assert "It must start with https://" in page.text


@pytest.mark.parametrize(
    ("name", "status", "shown"),
    [
        ("Bo\u200bards", 303, "Boards"),
        ("NOTES", 409, "Notes (tools.example.com)"),
        ("  ", 409, "Notes (tools.example.com)"),
        ("google drive", 409, "Notes (tools.example.com)"),
    ],
)
async def test_an_admin_names_a_system_so_that_it_can_be_told_apart(name, status, shown):
    """Fails if a second system with the same title reads the same as the first, or an admin can
    give one a name that reads like another connection's, or none."""
    async with McpServer([tool()], title="Notes") as site:
        d = await desk(site)
        await d.connect(f"https://{HOST}/first")
        system = await d.connect()
        page = f"{SYSTEMS}/{system.connector.removeprefix('custom:')}"
        async with using(await d.h.signed_in(ROOT)) as client:
            answer = await post(client, f"{page}/rename", await csrf_token(client), name=name)
        assert answer.status_code == status
        assert {s.name for s in await d.systems.store.all(TENANT)} == {"Notes", shown}


async def test_a_broken_system_says_so_and_is_repaired_by_signing_in_again():
    """Fails if an admin can't see that a system no longer accepts its sign-in, or can't sign in
    again without the address."""
    async with SignInSite([tool()], title="Notes") as site:
        d = await desk(site)
        system = await d.connect()
        page = f"{SYSTEMS}/{system.connector.removeprefix('custom:')}"
        site.refreshable.clear()
        d.clock.advance(hours=1)
        with pytest.raises(Exception, match="no longer accepts"):
            await d.token(system)
        async with using(await d.h.signed_in(ROOT)) as client:
            assert "Notes Not working" in words_in((await client.get(SETTINGS)).text)
            shown = (await client.get(page)).text
            assert "Notes no longer accepts this connection." in words_in(shown)
            again = await post(client, f"{page}/again", csrf_in(shown))
            assert f"Where you sign in: {SIGN_IN_HOST}" in words_in(again.text)
