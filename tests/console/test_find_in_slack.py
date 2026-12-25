"""Finding people, channels and user groups by name from the console."""

import asyncio
from datetime import UTC, datetime

import pytest

from agentos.slack_client import FakeSlack, SlackLookupError
from agentos.slack_directory import DirectoryEntry
from tests.conftest import TENANT
from tests.helpers.console_harness import (
    ADMIN2,
    OWNER,
    ROOT,
    ConsoleHarness,
    fake_slack_for,
    using,
)

FIND = f"/tenants/{TENANT}/slack-directory"
NOW = datetime(2026, 11, 14, 6, 0, tzinfo=UTC)
DEAL = {"id": "C_DEAL", "name": "deal-falcon", "is_guest": False, "is_private": True}
DEALS = {"id": "C_DEALS", "name": "deals", "is_guest": False, "is_private": False}


class HangingSlack(FakeSlack):
    async def private_channels_of(self, user_id):
        await asyncio.Event().wait()


async def harness(slack, kind: str, entries: list[DirectoryEntry], **options) -> ConsoleHarness:
    h = ConsoleHarness(slack_for=fake_slack_for(slack), **options)
    await h.seed_members()
    await h.slack_directory.replace(TENANT, kind, entries, NOW)
    return h


async def find(h: ConsoleHarness, user: str, has_role: bool = True, **params):
    client = await h.signed_in(user)
    if not has_role:
        await h.members.remove_member(TENANT, user)
    async with using(client):
        return await client.get(FIND, params=params)


@pytest.mark.parametrize(
    "asker, lookup, expected",
    [
        (OWNER, "answers", [DEAL, DEALS]),
        (ADMIN2, "answers", [DEALS]),
        (ROOT, "answers", [DEALS]),
        (OWNER, "fails", [DEALS]),
        (OWNER, "hangs", [DEALS]),
    ],
    ids=["member", "non-member", "non-member-admin", "lookup-failed", "lookup-hung"],
)
async def test_a_private_channel_is_named_only_to_someone_in_it(asker, lookup, expected):
    """Fails if a private channel's name reaches a person who is not in it, whatever their
    role, or is given when Slack does not say who is in it."""
    slack = (HangingSlack if lookup == "hangs" else FakeSlack)(channel_members={"C_DEAL": [OWNER]})
    slack.private_channels = {"C_DEAL"}
    if lookup == "fails":
        slack.fail_lookups(SlackLookupError("ratelimited", transient=True))
    entries = [
        DirectoryEntry("C_DEAL", "deal-falcon", is_private=True),
        DirectoryEntry("C_DEALS", "deals"),
    ]
    h = await harness(slack, "channel", entries, name_lookup_seconds=0.05)

    response = await find(h, asker, kind="channel", query="#deal")

    assert response.json() == {"results": expected, "next_cursor": None}


async def test_an_answer_does_not_show_that_a_private_channel_was_left_out():
    """Fails if a page is short, or offers a next page, because of a private channel the person
    is not in."""
    private = [DirectoryEntry(f"C_P{n:02}", f"a-secret-{n:02}", is_private=True) for n in range(45)]
    public = [DirectoryEntry(f"C{n:02}", f"b-open-{n:02}") for n in range(12)]
    after = [DirectoryEntry(f"C_Z{n:02}", f"z-secret-{n:02}", is_private=True) for n in range(12)]
    h = await harness(FakeSlack(), "channel", [*private, *public, *after])

    first = (await find(h, ADMIN2, kind="channel")).json()
    second = (await find(h, ADMIN2, kind="channel", cursor=first["next_cursor"])).json()

    assert [r["name"] for r in first["results"]] == [f"b-open-{n:02}" for n in range(10)]
    assert [r["name"] for r in second["results"]] == ["b-open-10", "b-open-11"]
    assert second["next_cursor"] is None


@pytest.mark.parametrize("query", ["deal", "nothing-like-it", ""])
async def test_the_slack_calls_of_a_channel_search_do_not_depend_on_what_matched(query):
    """Fails if a search asks Slack more, less or something else when a private channel the
    person is not in matches: the time it takes would then give the name away."""
    slack = FakeSlack(channel_members={"C_DEAL": [OWNER]})
    slack.private_channels = {"C_DEAL"}
    h = await harness(slack, "channel", [DirectoryEntry("C_DEAL", "deal-falcon", is_private=True)])

    response = await find(h, ADMIN2, kind="channel", query=query)

    assert response.json() == {"results": [], "next_cursor": None}
    assert slack.calls == [("private_channels_of", {"user_id": ADMIN2})]


async def test_the_channels_a_person_is_in_are_remembered_for_thirty_seconds():
    """Fails if typing asks Slack at every key, a person who left a channel still finds it
    after 30 seconds, one person's answer serves another, or a failed lookup is remembered."""
    slack = FakeSlack(channel_members={"C_DEAL": [OWNER]})
    slack.private_channels = {"C_DEAL"}
    h = await harness(slack, "channel", [DirectoryEntry("C_DEAL", "deal-falcon", is_private=True)])

    async def names(user: str) -> list[str]:
        found = await h.plane.find_in_slack(TENANT, user, "channel", "deal")
        return [r.name for r in found.results]

    slack.fail_lookups(SlackLookupError("ratelimited", transient=True), times=1)
    assert await names(OWNER) == []
    assert await names(OWNER) == ["deal-falcon"]
    slack.members_of["C_DEAL"] = []
    h.clock.advance(seconds=29)
    assert await names(OWNER) == ["deal-falcon"]
    assert len(slack.calls) == 2
    assert await names(ADMIN2) == []
    h.clock.advance(seconds=2)
    assert await names(OWNER) == []


async def test_people_are_found_from_the_table_with_guests_marked():
    """Fails if a search for a person asks Slack anything, or does not say who is a guest."""
    slack = FakeSlack()
    entries = [DirectoryEntry("U1", "Zoë Ray", is_guest=True), DirectoryEntry("U2", "Zoe Day")]
    h = await harness(slack, "person", entries)

    found = (await find(h, OWNER, kind="person", query="ZOE")).json()["results"]

    assert [(r["name"], r["is_guest"]) for r in found] == [("Zoe Day", False), ("Zoë Ray", True)]
    assert slack.calls == []


@pytest.mark.parametrize(
    "has_role, params, status",
    [
        (True, {"kind": "group"}, 200),
        (False, {"kind": "group"}, 403),
        (True, {"kind": "email"}, 422),
        (True, {"kind": "group", "cursor": "bm90LWEtY3Vyc29y"}, 422),
        (True, {"kind": "group", "cursor": "é"}, 422),
    ],
    ids=["creator", "no-role", "unknown-kind", "made-up-cursor", "not-base64"],
)
async def test_who_may_search_and_what_is_refused(has_role, params, status):
    """Fails if a person with no role searches the workspace, or a bad kind or cursor is
    answered or is a server error."""
    h = await harness(FakeSlack(), "group", [])

    assert (await find(h, OWNER, has_role, **params)).status_code == status


async def test_page_names_come_from_the_table_and_only_missing_ones_from_slack():
    """Fails if a page whose names are all stored asks Slack, a name that is not stored stays
    an ID, or a private channel the app has left is still named from the table."""
    slack = FakeSlack(channels={"C_LIVE": "live"})
    h = await harness(slack, "person", [DirectoryEntry(OWNER, "Olive Owner")])
    channels = [DirectoryEntry("C_OPS", "ops"), DirectoryEntry("C_LEFT", "left", is_private=True)]
    await h.slack_directory.replace(TENANT, "channel", channels, NOW)

    names = h.plane.page_names(TENANT)
    await names.resolve(users=[OWNER], channels=["C_OPS"])
    assert (names.users, names.channels) == ({OWNER: "Olive Owner"}, {"C_OPS": "ops"})
    assert slack.calls == []

    await names.resolve(channels=["C_LIVE", "C_LEFT"])
    assert names.channels == {"C_OPS": "ops", "C_LIVE": "live"}
