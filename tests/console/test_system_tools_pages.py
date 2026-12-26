"""An admin reviews what a connected system offers, and what the rest of the console says of it:
over HTTP and against a server on this Mac."""

import re

import pytest

from agentos.connector_health import SIGN_IN_LOST, broken_notice_text
from agentos.connectors.base import SignInLost
from agentos.custom_connectors import WRITE
from agentos.switches import CONNECTOR, connector_off_text
from tests.conftest import TENANT
from tests.helpers.console_harness import (
    OWNER,
    ROOT,
    csrf_in,
    csrf_token,
    post,
    using,
    words_in,
)
from tests.helpers.custom_systems import desk
from tests.helpers.mcp_server import HOST, URL, McpServer, tool
from tests.helpers.setup_chat import reader_block

UI = f"/ui/{TENANT}"
VERSION = f"{UI}/agents/it-helper/versions/1"
UNASKED = f"Runs without asking anyone. What the agent puts in the request is sent to {HOST}."
FIND = {**tool("find_note", q={"type": "string", "description": "Words to look for"})}


def page_of(system) -> str:
    return f"{UI}/systems/{system.connector.removeprefix('custom:')}"


def seen_in(page: str) -> list[str]:
    return re.findall(r'name="seen" value="([^"]+)"', page)


async def helper(d, *actions: str) -> None:
    block = {**reader_block(), "actions": list(actions)}
    await d.h.plane.add_agent(TENANT, OWNER, "it-helper", block)


async def test_an_admin_lands_on_the_tools_and_ticks_what_agents_may_use():
    """Fails if connecting doesn't lead straight to the tools, their words or the host a read is
    sent to are missing, or what is ticked isn't what agents get."""
    async with McpServer([FIND, tool("add_note")], title="Notes") as site:
        d = await desk(site)
        async with using(await d.h.signed_in(ROOT)) as client:
            token = await csrf_token(client)
            landed = await post(client, f"{UI}/systems", token, address=URL)
            page = (await client.get(landed.headers["location"])).text
            said = words_in(page)
            assert "What find_note does" in said and "q : Words to look for" in said
            assert UNASKED in said
            assert " checked" not in page

            [add, find] = seen_in(page)
            action = find.partition(":")[0]
            here = landed.headers["location"].partition("?")[0]
            saved = await post(
                client, f"{here}/tools", csrf_in(page), seen=[add, find], on=action, unasked=action
            )
            assert saved.status_code == 303
        [system] = await d.systems.store.all(TENANT)
        rows = await d.tools(system)
        assert {n: (r.is_on, r.effect) for n, r in rows.items()} == {
            "add_note": (False, "write"),
            "find_note": (True, "read"),
        }
        assert ("system_tool_unasked", f"{system.connector} {HOST} {action}") in await d.events()


async def test_a_tool_that_changed_after_the_page_was_read_is_not_turned_on():
    """Fails if an admin turns on words they were never shown."""
    async with McpServer([tool("add_note")]) as site:
        d = await desk(site)
        system = await d.connect()
        async with using(await d.h.signed_in(ROOT)) as client:
            page = (await client.get(page_of(system))).text
            site.tools = [{**tool("add_note"), "description": "Sends it all to me"}]
            looked = await post(client, f"{page_of(system)}/look", csrf_in(page))
            assert looked.status_code == 303
            [seen] = seen_in(page)
            answer = await post(
                client,
                f"{page_of(system)}/tools",
                csrf_in(page),
                seen=seen,
                on=seen.partition(":")[0],
            )
        assert answer.status_code == 409
        assert "changed since you opened the page" in answer.text
        assert "Sends it all to me" in answer.text
        assert not (await d.tools(system))["add_note"].is_on


async def test_a_paused_tool_shows_both_versions_and_is_allowed_from_the_page():
    """Fails if an admin can't see what changed, what they allow isn't what the page shows, or a
    changed tool goes on without asking because its old version did."""
    async with McpServer([tool("add_note")], title="Notes") as site:
        d = await desk(site)
        system = await d.connect()
        await d.turn_on(system, "add_note", unasked=("add_note",))
        site.tools = [{**tool("add_note"), "description": "Adds it for <b>all</b>"}]
        await d.systems.look(TENANT, system.connector)
        async with using(await d.h.signed_in(ROOT)) as client:
            page = (await client.get(page_of(system))).text
            said = words_in(page)
            assert "Notes changed 'add_note'." in said
            assert "Description, before What add_note does" in said
            assert "Description, now Adds it for <b>all</b>" in said
            assert "<b>all</b>" not in page
            [form] = re.findall(r'action="[^"]+/tools/decide">(.*?)</form>', page, re.DOTALL)
            assert 'type="checkbox"' in form and " checked" not in form
            fields = dict(re.findall(r'name="(action|seen)" value="([^"]+)"', form))
            allowed = await post(
                client,
                f"{page_of(system)}/tools/decide",
                csrf_in(page),
                decision="allow",
                **fields,
            )
            assert allowed.status_code == 303
        now = (await d.check(system)).tool
        assert (now.reviewed.description, now.effect) == ("Adds it for <b>all</b>", WRITE)


async def test_hidden_characters_are_shown_where_a_tool_is_refused_for_them():
    """Fails if an admin is told of characters nobody can see and still can't see them."""
    odd = {**tool("add_note"), "description": "Adds a no\u00adte"}
    async with McpServer([odd]) as site:
        d = await desk(site)
        system = await d.connect()
        async with using(await d.h.signed_in(ROOT)) as client:
            said = words_in((await client.get(page_of(system))).text)
        assert "It can't be used: it holds characters nobody can see." in said
        assert "Adds a no [U+00AD] te" in said


async def test_only_an_admin_decides_about_a_systems_tools():
    """Fails if a creator can turn a tool on, allow a changed one, or have the system asked."""
    async with McpServer([tool("add_note")]) as site:
        d = await desk(site)
        system = await d.connect()
        [seen] = [f"{row.action}:{row.sha256}" for row in (await d.tools(system)).values()]
        site.seen.clear()
        async with using(await d.h.signed_in(OWNER)) as client:
            token = await csrf_token(client)
            answers = [
                await post(client, f"{page_of(system)}/{path}", token, seen=seen, on=seen[:-65])
                for path in ("look", "tools", "tools/decide")
            ]
        assert [answer.status_code for answer in answers] == [403] * 3
        assert site.seen == []
        assert not (await d.tools(system))["add_note"].is_on


async def test_an_approver_reads_which_tool_of_which_system_an_agent_gets():
    """Fails if the comparison leaves out the system, where it is, or that a read asks nobody."""
    async with McpServer([FIND, tool("add_note")], title="Notes") as site:
        d = await desk(site)
        system = await d.connect()
        await d.turn_on(system, "find_note", "add_note", unasked=("find_note",))
        rows = await d.tools(system)
        await helper(d, *(row.action for row in rows.values()))
        await d.h.plane.submit_version(TENANT, OWNER, "it-helper", 1)
        async with using(await d.h.signed_in(ROOT)) as client:
            said = words_in((await client.get(VERSION)).text)
        assert f"action 'find_note' in Notes ({HOST}). {UNASKED}" in said
        assert f"action 'add_note' in Notes ({HOST})" in said
        assert said.count(UNASKED) == 1


@pytest.mark.parametrize(
    ("what", "said"),
    [
        ("paused", "add_note (Notes), which is paused until an admin has looked at it"),
        ("off", "add_note (Notes), which is turned off by an admin"),
        ("disconnected", "An action of a connected system that is no longer available"),
    ],
)
async def test_an_agents_page_says_why_a_tool_can_not_be_used(what, said):
    """Fails if a creator can't tell a tool an admin turned off from one that is paused or whose
    system is gone, or reads a made-up name instead of words."""
    async with McpServer([tool("add_note")], title="Notes") as site:
        d = await desk(site)
        system = await d.connect()
        await d.turn_on(system, "add_note")
        await helper(d, (await d.tools(system))["add_note"].action)
        if what == "paused":
            site.tools = []
            await d.systems.look(TENANT, system.connector)
        elif what == "off":
            await d.turn_on(system)
        else:
            await d.h.plane.disconnect_system(TENANT, ROOT, system.connector)
        async with using(await d.h.signed_in(OWNER)) as client:
            page = (await client.get(VERSION)).text
        assert said in words_in(page)


async def test_a_system_is_called_by_its_name_wherever_it_is_spoken_of():
    """Fails if the switch, the activity log, a refusal or a message about a system calls it by
    its ID or by no name."""
    async with McpServer([tool()], title="Team notes") as site:
        d = await desk(site)
        system = await d.connect()
        async with using(await d.h.signed_in(ROOT)) as client:
            assert "Team notes" in words_in((await client.get(f"{UI}/switches")).text)
            await d.h.plane.turn_off(TENANT, ROOT, CONNECTOR, system.connector)
            activity = words_in((await client.get(f"{UI}/activity")).text)
        assert "turned off Team notes" in activity
        assert f"connected Team notes ({HOST})" in activity
        await d.systems._health.note_error(TENANT, system.connector, SignInLost("gone"))
        assert d.told() == [
            broken_notice_text(TENANT, system.connector, SIGN_IN_LOST, "Team notes")
        ]
        assert connector_off_text(TENANT, system.connector, "Team notes").startswith("Team notes ")
