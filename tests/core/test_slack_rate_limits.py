"""Slack 429s: Retry-After reaches Temporal, and a long workspace read waits out limits."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import pytest
from aiohttp import web
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos.activities import AgentActivities
from agentos.agent_store import InMemoryAgentStore, seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.config import Settings, parse_agents_config
from agentos.heartbeats import HEARTBEAT_SECONDS
from agentos.llm import ScriptedLLMClient
from agentos.models import TurnContext
from agentos.review_notices import ReviewNotices
from agentos.slack_client import (
    MAX_PAGES,
    FakeSlack,
    RealSlackPoster,
    SlackHistoryUnavailable,
    SlackLookupError,
    ThreadMessage,
    ThreadPage,
    post_metadata,
)
from agentos.slack_directory import (
    InMemorySlackDirectoryStore,
    SlackDirectoryActivities,
)
from agentos.stores import (
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.tenants import TenantRegistry, runtime_for
from tests.conftest import ALICE, TEAM, TENANT, make_fake_notion
from tests.helpers.agents import helper_block
from tests.helpers.audience import THREAD, tenant_dict


class FakeSlackServer:
    """A local Slack Web API that answers each request from a scripted queue.

    An item is ``(status, retry_after, body)``; the last item repeats.
    """

    def __init__(self, script: list[tuple[int, str | None, dict]]):
        self.script = list(script)
        self.requests: list[str] = []
        self.sent: list[dict] = []  # what each request carried, in the body or the query

    async def handle(self, request: web.Request) -> web.Response:
        self.requests.append(request.match_info["method"])
        body = await request.json() if request.content_type == "application/json" else {}
        self.sent.append({**dict(await request.post()), **body, **request.query})
        status, retry_after, body = self.script[0] if len(self.script) == 1 else self.script.pop(0)
        headers = {"Retry-After": retry_after} if retry_after is not None else {}
        return web.json_response(body, status=status, headers=headers)


@pytest.fixture
async def serve():
    runners: list[web.AppRunner] = []

    async def start(script) -> tuple[FakeSlackServer, str]:
        server = FakeSlackServer(script)
        app = web.Application()
        app.router.add_route("*", "/api/{method}", server.handle)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        runners.append(runner)
        port = site._server.sockets[0].getsockname()[1]
        return server, f"http://127.0.0.1:{port}/api/"

    yield start
    for runner in runners:
        await runner.cleanup()


@pytest.fixture
def no_waiting(monkeypatch):
    """Rate-limit waits are recorded, not slept."""
    waits: list[float] = []
    real_sleep = asyncio.sleep

    async def record(seconds, *args):
        waits.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr("slack_sdk.http_retry.builtin_async_handlers.asyncio.sleep", record)
    return waits


async def test_a_person_s_time_zone_is_read_from_slack(serve):
    """Fails if the time zone Slack sends for a person is dropped."""
    _, url = await serve([(200, None, {"ok": True, "user": {"id": "U1", "tz": "Asia/Singapore"}})])
    user = await RealSlackPoster("xoxb-test", TENANT, base_url=url).user_info("U1")
    assert user.time_zone == "Asia/Singapore"


RATE_LIMITED = (429, "7", {"ok": False, "error": "ratelimited"})


async def test_lookup_429_carries_retry_after_and_is_not_retried_in_process(serve, no_waiting):
    """Fails if a single lookup sleeps through a 429 itself or loses Slack's Retry-After."""
    server, url = await serve([RATE_LIMITED])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    with pytest.raises(SlackLookupError) as err:
        await poster.user_info("U1")

    assert (err.value.transient, err.value.retry_after) == (True, 7.0)
    assert server.requests == ["users.info"]
    assert no_waiting == []


@pytest.mark.parametrize(
    ("retry_after", "requests"),
    [
        # Two waits, each far longer than one person's limit.
        (
            "60",
            ["conversations.open", "conversations.open", "chat.postMessage", "chat.postMessage"],
        ),
        # Two waits longer together than the whole notice may take.
        ("200", ["conversations.open", "conversations.open", "chat.postMessage"]),
    ],
)
async def test_a_wait_slack_asks_for_does_not_count_against_the_person(
    serve, monkeypatch, retry_after, requests
):
    """Fails if an admin is not asked because Slack asked for a wait longer than a person's
    limit, or if such waits can keep a notice going without end."""
    loop, real_sleep = asyncio.get_running_loop(), asyncio.sleep
    real_time, waited = loop.time, []

    async def advance(seconds, *args):
        waited.append(seconds)
        await real_sleep(0.001)  # lets a limit the wait ran past end the call

    monkeypatch.setattr(loop, "time", lambda: real_time() + sum(waited))
    monkeypatch.setattr("slack_sdk.http_retry.builtin_async_handlers.asyncio.sleep", advance)
    limited = (429, retry_after, {"ok": False, "error": "ratelimited"})
    server, url = await serve(
        [
            limited,
            (200, None, {"ok": True, "channel": {"id": "D1"}}),
            limited,
            (200, None, {"ok": True, "ts": "1.0"}),
        ]
    )

    async def slack_for(tenant_id):
        return RealSlackPoster("xoxb-test", TENANT, base_url=url)

    async def admins(tenant_id):
        return [ALICE]

    notices = ReviewNotices(slack_for, admins, role_of=None)
    record = await InMemoryAgentStore().create_agent(TENANT, "it-helper", helper_block(), "U0B")

    notices.submitted(record, "U0B")
    await notices.drain(1000)

    assert server.requests == requests


async def test_activity_hands_retry_after_to_temporal():
    """Fails if a rate-limited audience check retries on Temporal's backoff, not Slack's Retry-After."""
    config = parse_agents_config(tenant_dict({"dm": "everyone"}))
    slack = FakeSlack()
    acts = AgentActivities(
        settings=Settings(),
        registry=TenantRegistry({TENANT: runtime_for(config, slack, make_fake_notion())}),
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        llm=ScriptedLLMClient(),
        tool_outputs=InMemoryToolOutputStore(),
        audit=InMemoryAuditStore(),
        agents=seeded_agent_store(config),
    )
    slack.fail_lookups(SlackLookupError("ratelimited", transient=True, retry_after=7.0))

    with pytest.raises(ApplicationError) as failed:
        await ActivityEnvironment().run(
            acts.check_audience, TurnContext(TENANT, "it-helper", 1, ALICE, "D1", THREAD, "im")
        )

    assert failed.value.next_retry_delay == timedelta(seconds=7)
    assert not failed.value.non_retryable


async def test_workspace_read_waits_out_rate_limits_and_finishes(serve, no_waiting):
    """Fails if a 429 on a middle page of the workspace read fails the whole read."""

    def page(ids: list[str], cursor: str) -> dict:
        return {
            "ok": True,
            "members": [{"id": i, "team_id": "T1"} for i in ids],
            "response_metadata": {"next_cursor": cursor},
        }

    _, url = await serve(
        [
            (200, None, page(["U1", "U2"], "c2")),
            RATE_LIMITED,
            RATE_LIMITED,
            (200, None, page(["U3"], "")),
        ]
    )
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    users = await poster.list_users()

    assert [u.id for u in users] == ["U1", "U2", "U3"]
    assert len(no_waiting) == 2 and all(7 <= w < 8 for w in no_waiting)


async def test_five_thousand_people_are_stored_at_slacks_pace(serve, no_waiting):
    """Fails if a workspace of 5,000 loses people between pages, takes more than Slack's 20
    calls a minute without waiting as told, or starts over when it is told to wait."""

    def page(number: int) -> tuple[int, None, dict]:
        people = [
            {"id": f"U{n:04}", "team_id": TEAM, "profile": {"display_name": f"Person {n:04}"}}
            for n in range(number * 200, (number + 1) * 200)
        ]
        cursor = f"page{number + 1}" if number < 24 else ""
        body = {"ok": True, "members": people, "response_metadata": {"next_cursor": cursor}}
        return 200, None, body

    server, url = await serve(
        [*(page(n) for n in range(20)), RATE_LIMITED, *(page(n) for n in range(20, 25))]
    )
    config = parse_agents_config(tenant_dict({"dm": "everyone"}))
    slack = RealSlackPoster("xoxb-test", TENANT, base_url=url)
    store = InMemorySlackDirectoryStore()
    acts = SlackDirectoryActivities(TenantRegistry({TENANT: runtime_for(config, slack)}), store)

    counts = await ActivityEnvironment().run(acts.refresh_slack_directory, TENANT, "person")

    assert (counts.seen, counts.removed) == (5000, 0)
    assert len(await store.search(TENANT, "person", "", None, 6000)) == 5000
    assert [sent.get("cursor") for sent in server.sent] == [
        None,
        *(f"page{n}" for n in range(1, 21)),
        *(f"page{n}" for n in range(20, 25)),
    ]
    assert {str(sent["limit"]) for sent in server.sent} == {"200"}
    # The heartbeat sleeps too; what is left is the one wait Slack asked for.
    [waited] = [s for s in no_waiting if s != HEARTBEAT_SECONDS]
    assert 7 <= waited < 8


async def test_the_whole_channel_listing_never_holds_a_private_channel_the_app_is_not_in(serve):
    """Fails if a public channel the app is not in is missing from the whole listing, a private
    one it is not in is there, or a channel that does not say which it is counts as public."""
    rows = [
        {"id": "C1", "name": "general", "is_member": False, "is_private": False},
        {"id": "C2", "name": "deal", "is_member": True, "is_private": True},
        {"id": "C3", "name": "board", "is_member": False, "is_private": True},
        {"id": "C4", "name": "odd", "is_member": True},
    ]
    _, url = await serve([(200, None, channel_page(rows, ""))])

    listed = await RealSlackPoster("xoxb-test", TENANT, base_url=url).list_channels(
        joined_only=False
    )

    assert [(c.id, c.is_private) for c in listed] == [("C1", False), ("C2", True), ("C4", True)]


async def test_user_groups_are_read_by_name_over_the_wire(serve):
    """Fails if the group listing calls another method or loses a group's name."""
    groups = [{"id": "S1", "name": "IT team", "handle": "it"}]
    server, url = await serve([(200, None, {"ok": True, "usergroups": groups})])

    listed = await RealSlackPoster("xoxb-test", TENANT, base_url=url).list_usergroups()

    assert server.requests == ["usergroups.list"]
    assert [(g.id, g.name) for g in listed] == [("S1", "IT team")]


@pytest.mark.parametrize(
    "read",
    [
        lambda slack: slack.list_users(),
        lambda slack: slack.list_channels(),
        lambda slack: slack.list_usergroups(),
        lambda slack: slack.private_channels_of("U1"),
    ],
    ids=["people", "channels", "groups", "a person's channels"],
)
async def test_an_ok_answer_without_its_list_is_a_failed_read(serve, read):
    """Fails if an answer that leaves its list out reads as an empty workspace."""
    _, url = await serve([(200, None, {"ok": True})])

    with pytest.raises(SlackLookupError) as err:
        await read(RealSlackPoster("xoxb-test", TENANT, base_url=url))

    assert (err.value.code, err.value.transient) == ("no_list", True)


async def test_a_persons_private_channels_are_read_over_the_wire(serve):
    """Fails if the lookup asks about another person or other kinds of channel, or loses a page."""
    server, url = await serve(
        [
            (200, None, channel_page([{"id": "C1"}], "c2")),
            (200, None, channel_page([{"id": "C2"}], "")),
        ]
    )

    found = await RealSlackPoster("xoxb-test", TENANT, base_url=url).private_channels_of("U1")

    assert found == {"C1", "C2"}
    assert server.requests == ["users.conversations"] * 2
    assert {(s["user"], s["types"]) for s in server.sent} == {("U1", "private_channel")}
    assert [s.get("cursor") for s in server.sent] == [None, "c2"]
    assert {str(s["exclude_archived"]).lower() for s in server.sent} <= {"1", "true"}


async def test_post_waits_out_one_rate_limit(serve, no_waiting):
    """Fails if an interactive post gives up on its first 429."""
    server, url = await serve([RATE_LIMITED, (200, None, {"ok": True, "ts": "1.2"})])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    assert await poster.post_message("C1", "hi") == "1.2"
    assert server.requests == ["chat.postMessage", "chat.postMessage"]


@pytest.mark.parametrize("thread_ts", ["1.1", None], ids=["thread post", "top-level post"])
async def test_a_post_is_marked_and_looked_up_with_metadata_over_the_wire(serve, thread_ts):
    """Fails if the client stops sending the marker with a post, or reads history without
    asking for metadata or from the start of the thread or channel."""
    marker = post_metadata("m1")
    found = {"ts": "5.5", "metadata": marker}
    server, url = await serve(
        [
            (200, None, {"ok": True, "ts": "5.5"}),
            (200, None, {"ok": True, "messages": [{"ts": "4.4"}, found]}),
        ]
    )
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    await poster.post_message("C1", "hi", thread_ts=thread_ts, metadata=marker)
    ts = await poster.find_post("C1", thread_ts, "m1", since=1700000000.0)

    assert server.sent[0]["metadata"] == marker
    assert server.requests[1] == ("conversations.replies" if thread_ts else "conversations.history")
    assert str(server.sent[1]["include_all_metadata"]).lower() in ("1", "true")
    assert server.sent[1]["oldest"] == "1700000000.000000"
    assert ts == "5.5"


THREAD_ANSWER = {
    "ok": True,
    "messages": [
        {"ts": "1.1", "user": "U1", "text": "We decided <@U2> goes"},
        {"ts": "1.2", "user": "U9", "text": "ok", "bot_id": "B1", "metadata": post_metadata("m1")},
        {"ts": "1.3", "text": "build passed", "subtype": "bot_message", "bot_id": "B2"},
    ],
}


@pytest.mark.parametrize("next_cursor", ["c2", ""], ids=["more to come", "last page"])
async def test_a_page_of_a_thread_is_read_up_to_the_given_message(serve, next_cursor):
    """Fails if a page is not asked for from the cursor up to and with the given message, a
    message loses who wrote it, or the last page does not say that it is the last."""
    metadata = {"response_metadata": {"next_cursor": next_cursor}}
    server, url = await serve([(200, None, THREAD_ANSWER | metadata)])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    page = await poster.thread_page("C1", "1.1", "1.3", cursor="c1")

    assert page == ThreadPage(
        (
            ThreadMessage("1.1", "U1", "We decided <@U2> goes"),
            ThreadMessage("1.2", "U9", "ok", is_bot=True, is_own=True),
            ThreadMessage("1.3", "", "build passed", "bot_message", is_bot=True),
        ),
        next_cursor or None,
    )
    [asked] = server.sent
    assert (asked["channel"], asked["ts"], asked["latest"]) == ("C1", "1.1", "1.3")
    assert asked["cursor"] == "c1"
    assert str(asked["inclusive"]).lower() in ("1", "true")
    assert str(asked["include_all_metadata"]).lower() in ("1", "true")


@pytest.mark.parametrize(
    ("retry_after", "wait"), [("7", 7.0), (None, 60.0)], ids=["named", "not named"]
)
async def test_a_rate_limited_page_of_a_thread_says_how_long_to_wait(
    serve, no_waiting, retry_after, wait
):
    """Fails if a page read waits out a rate limit itself, asks again, or raises."""
    server, url = await serve([(429, retry_after, {"ok": False, "error": "ratelimited"})])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    assert await poster.thread_page("C1", "1.1", "1.3") == ThreadPage(retry_after=wait)
    assert (len(server.requests), no_waiting) == (1, [])


async def test_a_page_of_a_thread_slack_does_not_show_is_refused(serve):
    """Fails if a thread in a channel the app is not in reads as an empty one."""
    _, url = await serve([(200, None, {"ok": False, "error": "not_in_channel"})])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    with pytest.raises(SlackHistoryUnavailable) as refused:
        await poster.thread_page("C1", "1.1", "1.3")
    assert refused.value.code == "not_in_channel"


async def test_a_history_read_refused_for_a_missing_scope_names_the_scope(serve):
    """Fails if Slack's missing_scope answer to a history read is not reported with the scope it names."""
    _, url = await serve(
        [(200, None, {"ok": False, "error": "missing_scope", "needed": "channels:history"})]
    )
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    with pytest.raises(SlackHistoryUnavailable) as refused:
        await poster.find_post("C1", None, "m1", since=1700000000.0)

    assert (refused.value.code, refused.value.scope) == ("missing_scope", "channels:history")


def channel_page(channels: list[dict], cursor: str) -> dict:
    return {
        "ok": True,
        "channels": channels,
        "response_metadata": {"next_cursor": cursor},
    }


@pytest.mark.parametrize(
    "case",
    ["two pages then end", "non-member filtered", "too many pages", "missing scope"],
    ids=["two-pages", "non-member-filtered", "too-many-pages", "missing-scope"],
)
async def test_list_channels_over_the_wire(serve, case):
    """Fails if the channel read loses a page, offers a channel the app is not in, reads
    past the page bound, or drops the scope Slack names when it refuses the read."""
    member = {"id": "C1", "name": "general", "is_member": True, "is_private": False}
    outsider = {"id": "C2", "name": "not-joined", "is_member": False, "is_private": False}
    private_member = {"id": "C3", "name": "team", "is_member": True, "is_private": True}
    scripts = {
        "two pages then end": [
            (200, None, channel_page([member], "c2")),
            (200, None, channel_page([private_member], "")),
        ],
        "non-member filtered": [(200, None, channel_page([member, outsider], ""))],
        "too many pages": [(200, None, channel_page([member], "again"))],
        "missing scope": [
            (200, None, {"ok": False, "error": "missing_scope", "needed": "channels:read"})
        ],
    }
    server, url = await serve(scripts[case])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    if case == "too many pages":
        with pytest.raises(SlackLookupError) as err:
            await poster.list_channels()
        assert err.value.code == "too_many_pages"
        assert len(server.requests) == MAX_PAGES
        return
    if case == "missing scope":
        with pytest.raises(SlackLookupError) as err:
            await poster.list_channels()
        assert (err.value.code, err.value.scope) == ("missing_scope", "channels:read")
        return

    channels = await poster.list_channels()

    assert [c.id for c in channels] == (["C1", "C3"] if case == "two pages then end" else ["C1"])
    assert server.requests == ["conversations.list"] * len(scripts[case])


def wire_blocks(sent: dict) -> list:
    blocks = sent["blocks"]
    return json.loads(blocks) if isinstance(blocks, str) else blocks


async def test_update_carries_the_cards_channel_ts_and_section_only_blocks_over_the_wire(serve):
    """Fails if chat.update misses the card's channel/ts or sends blocks that still hold actions."""
    server, url = await serve(
        [
            (200, None, {"ok": True, "channel": "D1", "ts": "1.2", "text": "New monitor"}),
            (200, None, {"ok": True, "channel": "D1", "ts": "1.2", "text": "turned off"}),
        ]
    )
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)
    card_blocks = [
        {"type": "section", "text": {"type": "mrkdwn", "text": "New monitor"}},
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Submit"},
                    "action_id": "submit",
                    "value": "nonce-1",
                }
            ],
        },
    ]
    ts = await poster.post_message("D1", "New monitor", blocks=card_blocks)
    refusal_blocks = [
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": "IT helper is turned off by an admin. Nothing was changed.",
            },
        }
    ]

    await poster.update_message("D1", ts, "turned off", blocks=refusal_blocks)

    assert server.requests == ["chat.postMessage", "chat.update"]
    sent = server.sent[1]
    assert (sent["channel"], sent["ts"]) == ("D1", "1.2")
    assert wire_blocks(sent) == refusal_blocks


@pytest.mark.parametrize("case", ["found", "not found", "missing scope"])
async def test_user_by_email_over_the_wire(serve, case):
    """Fails if the email lookup misses users.lookupByEmail, or maps Slack's answers wrong."""
    scripts = {
        "found": [(200, None, {"ok": True, "user": {"id": "U1"}})],
        "not found": [(200, None, {"ok": False, "error": "users_not_found"})],
        "missing scope": [
            (200, None, {"ok": False, "error": "missing_scope", "needed": "users:read.email"})
        ],
    }
    server, url = await serve(scripts[case])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    if case == "found":
        assert await poster.user_by_email("a@b.c") == "U1"
    elif case == "not found":
        assert await poster.user_by_email("a@b.c") is None
    else:
        with pytest.raises(SlackLookupError) as err:
            await poster.user_by_email("a@b.c")
        assert (err.value.code, err.value.scope) == ("missing_scope", "users:read.email")
    assert server.requests == ["users.lookupByEmail"]
    assert server.sent[0]["email"] == "a@b.c"


async def test_open_dm_over_the_wire(serve):
    """Fails if opening a DM misses conversations.open with the user, or loses the channel ID."""
    server, url = await serve([(200, None, {"ok": True, "channel": {"id": "D1"}})])
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    assert await poster.open_dm("U1") == "D1"

    assert server.requests == ["conversations.open"]
    assert server.sent[0]["users"] == "U1"


async def test_update_with_no_blocks_sends_an_empty_list_over_the_wire(serve):
    """Fails if update_message(blocks=None) omits blocks, leaving the old buttons on the card."""
    server, url = await serve(
        [(200, None, {"ok": True, "channel": "D1", "ts": "1.2", "text": "Cancelled"})]
    )
    poster = RealSlackPoster("xoxb-test", TENANT, base_url=url)

    await poster.update_message("D1", "1.2", "Cancelled", blocks=None)

    assert server.requests == ["chat.update"]
    assert wire_blocks(server.sent[0]) == []
