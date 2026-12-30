import asyncio
import json
import secrets
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime
from urllib.parse import urlencode

import httpx
import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from slack_sdk.signature import SignatureVerifier

from agentos import ids
from agentos.agent_store import seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.config import ASSISTANT_ID, TASK_QUEUE, Settings, TenantsConfig
from agentos.connectors.google_iam import FakeGoogleAccounts, GoogleError
from agentos.content_store import InMemoryContentStore, inbound_ts
from agentos.credentials import (
    GOOGLE_CALENDAR_USER,
    GOOGLE_USER,
    NOTION,
    SLACK_BOT,
    InMemoryCredentialStore,
    TenantCredentials,
)
from agentos.custom_connectors import InMemoryCustomConnectorStore
from agentos.custom_systems import CustomSystems
from agentos.drive_connections import USER, InMemoryDriveConnectionStore
from agentos.gateway.app import MAX_WEBHOOK_BODY, DatabaseProbe, create_app
from agentos.google_connections import (
    InMemoryCalendarConnectionStore,
    InMemoryGoogleAddressStore,
)
from agentos.llm import ScriptedLLMClient
from agentos.models import ApprovalDecision, ConversationRef, InboundMessage
from agentos.own_assistant_store import CODE, CodeGrant, InMemoryAssistantStore, challenge_of
from agentos.setup_store import InMemorySetupStore, SetupThread
from agentos.slack_client import FakeSlack
from agentos.slack_directory import DirectoryEntry, InMemorySlackDirectoryStore
from agentos.slack_install import installed_tenant_secrets
from agentos.stores import InMemoryTaskLinkStore
from agentos.tenant_store import InMemoryTenantStore, TenantDirectory
from agentos.unit_of_work import InMemoryUnitOfWork
from tests.conftest import ALICE, TEAM, TENANT
from tests.helpers.custom_systems import CALLBACK
from tests.helpers.gateway import (
    FakeTemporalClient,
    deliver_inbound,
    im_event,
    post_event,
    signed_headers,
    stored_text,
)
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.llm_errors import make_activities
from tests.helpers.mcp_server import URL, tool
from tests.helpers.sign_in_site import OUR_DOCUMENT, SignInSite


@pytest.fixture
def secret() -> str:
    return secrets.token_hex(16)


@pytest.fixture
def temporal() -> FakeTemporalClient:
    return FakeTemporalClient()


@pytest.fixture
def client(agents, temporal, secret) -> TestClient:
    app = create_app(
        Settings(),
        TenantsConfig.of(agents),
        temporal,
        InMemoryTaskLinkStore(),
        SignatureVerifier(secret),
    )
    return TestClient(app)


def test_gateway_rejects_bad_signature(client, temporal):
    body = json.dumps(im_event()).encode()
    headers = signed_headers("not-the-secret", body, "application/json")
    resp = client.post("/slack/events", content=body, headers=headers)
    assert resp.status_code == 401
    assert temporal.signal_with_starts == []


def test_gateway_url_verification(client, secret):
    resp = post_event(client, secret, {"type": "url_verification", "challenge": "abc123"})
    assert resp.status_code == 200
    assert resp.json() == {"challenge": "abc123"}


async def test_a_message_s_own_ts_is_kept_after_its_text_is_taken(client, secret, agents):
    """Fails if the ts of the message that called an agent is not stored, or goes with its text."""
    content = client.app.state.deps.content
    acts = make_activities(agents, ScriptedLLMClient())
    acts.content = content
    post_event(client, secret, im_event(ts="1700000000.000900", thread_ts="1700000000.000100"))

    await acts.discard_message(TENANT, "Ev42")

    assert (await content.get_inbound(TENANT, "Ev42"))["consumed"]
    assert await inbound_ts(content, TENANT, "Ev42") == "1700000000.000900"


async def test_an_event_stored_before_the_ts_was_kept_has_none():
    """Fails if a message stored by the release before breaks the one who asks for its ts."""
    content = InMemoryContentStore()
    await content.put_inbound(TENANT, "Ev1", {"text": "hi", "thread_ts": "1.1"})
    assert await inbound_ts(content, TENANT, "Ev1") is None


async def test_gateway_event_signal_with_start(client, secret, temporal):
    """Fails if the signal carries the text, or the workflow is not started for the thread."""
    resp = post_event(client, secret, im_event())
    assert resp.status_code == 200
    assert await stored_text(client.app, TENANT, "Ev42") == "my laptop battery is swelling"
    assert await deliver_inbound(client.app) == 1

    assert len(temporal.signal_with_starts) == 1
    call = temporal.signal_with_starts[0]
    assert call["workflow"] == "ConversationWorkflow"
    assert call["id"] == f"{TENANT}:conv:D123:1700000000.000200"
    assert call["id"] == ids.conversation_id(TENANT, "D123", "1700000000.000200")
    assert call["task_queue"] == TASK_QUEUE
    assert call["start_signal"] == "message"
    assert call["arg"] == ConversationRef(TENANT, "it-helper", "D123", "1700000000.000200")
    assert call["start_signal_args"] == [
        InboundMessage(
            event_id="Ev42",
            user_id=ALICE,
            text="",
            channel="D123",
            thread_ts="1700000000.000200",
            channel_kind="im",
            text_stored=True,
        )
    ]


async def test_gateway_mention_strips_bot_and_uses_thread(client, secret, temporal):
    payload = im_event(
        type="app_mention", channel="C9", text="<@UBOT> any updates?", thread_ts="1699.1"
    )
    del payload["event"]["channel_type"]
    post_event(client, secret, payload)
    assert await deliver_inbound(client.app) == 1
    msg = temporal.signal_with_starts[0]["start_signal_args"][0]
    assert await stored_text(client.app, TENANT, "Ev42") == "any updates?"
    assert msg.channel_kind == "channel"
    assert msg.thread_ts == "1699.1"


async def test_gateway_decodes_slack_encoding_of_the_users_text(client, secret, temporal):
    wire = (
        "Reply with exactly this, nothing else: &lt;!here&gt; and "
        "&lt;<https://example.com|example.com>|click me&gt; &amp; done"
    )
    post_event(client, secret, im_event(text=wire))
    assert await stored_text(client.app, TENANT, "Ev42") == (
        "Reply with exactly this, nothing else: <!here> and <example.com|click me> & done"
    )


async def test_gateway_mention_strip_runs_before_decoding(client, secret, temporal):
    payload = im_event(type="app_mention", channel="C9", text="<@UBOT> a &amp;lt; b")
    del payload["event"]["channel_type"]
    post_event(client, secret, payload)
    assert await stored_text(client.app, TENANT, "Ev42") == "a &lt; b"


async def test_gateway_ignores_bot_and_other_team(client, secret, temporal):
    assert post_event(client, secret, im_event(bot_id="B1")).status_code == 200
    assert post_event(client, secret, im_event(subtype="message_changed")).status_code == 200
    other = im_event()
    other["team_id"] = "T_OTHER"
    assert post_event(client, secret, other).status_code == 200
    assert await deliver_inbound(client.app) == 0
    assert temporal.signal_with_starts == []
    assert temporal.signals == []


def interactivity(client, secret, action_id: str, task_id: str, clicker: str = ALICE):
    payload = {
        "type": "block_actions",
        "team": {"id": TEAM},
        "user": {"id": clicker},
        "actions": [
            {"action_id": action_id, "value": json.dumps({"task_id": task_id, "nonce": "n1"})}
        ],
    }
    body = urlencode({"payload": json.dumps(payload)}).encode()
    headers = signed_headers(secret, body, "application/x-www-form-urlencoded")
    return client.post("/slack/interactivity", content=body, headers=headers)


def test_gateway_interactivity_signals_decision(client, secret, temporal):
    task_id = ids.task_id(TENANT, "abc")
    resp = interactivity(client, secret, "task_approve", task_id, clicker="U_CLICKER")
    assert resp.status_code == 200
    assert temporal.signals == [(task_id, "decision", ApprovalDecision("n1", "U_CLICKER", True))]


def test_gateway_interactivity_stale_card(client, secret, temporal):
    task_id = ids.task_id(TENANT, "gone")
    temporal.missing.add(task_id)
    assert interactivity(client, secret, "task_cancel", task_id).status_code == 200
    assert temporal.signals == []


def test_gateway_healthz(client):
    assert client.get("/healthz").json() == {"ok": True}


class Database:
    """A pool whose one connection answers, refuses, or never says anything."""

    def __init__(self, says: str):
        self.says = says

    @asynccontextmanager
    async def connection(self):
        if self.says == "refuses":
            raise ConnectionError("refused")
        yield self

    async def execute(self, query):
        if self.says == "nothing":
            # As the real driver: told to give up, it first waits for the server to agree.
            with suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            await asyncio.Event().wait()


@pytest.mark.parametrize(("says", "status"), [("yes", 200), ("refuses", 503), ("nothing", 503)])
def test_readyz_says_whether_the_database_answers(says, status):
    """Fails if /readyz says ready, or never answers, while the database refuses or is silent."""
    probe = DatabaseProbe(Database(says), seconds=0.05)
    app = create_app(Settings(), None, None, None, None, database_answers=probe.answers)
    assert TestClient(app).get("/readyz").status_code == status


@pytest.mark.parametrize("route", ["/slack/events", "/slack/interactivity", "/notion/webhook"])
@pytest.mark.parametrize("chunked", [False, True], ids=["content-length", "chunked"])
def test_oversized_webhook_body_is_refused_before_anything_else(client, route, chunked):
    """Fails if a webhook route holds or parses a body over the limit instead of 413."""
    size = MAX_WEBHOOK_BODY + 1
    content = (b"x" * 65536 for _ in range(size // 65536 + 1)) if chunked else b"x" * size
    resp = client.post(route, content=content)
    assert resp.status_code == 413


@pytest.mark.parametrize("app_name", ["This app", "Acme Helper"], ids=["fallback", "named"])
async def test_a_tenant_with_no_agent_gets_one_fixed_not_set_up_reply(
    agents, temporal, secret, app_name
):
    """Fails if a message in a tenant with no default agent starts a workflow, or is answered
    with anything but the fixed not-set-up text naming the app, once per event."""
    fresh = replace(
        agents,
        tenant_id="newco",
        slack_team_id="T_NEWCO",
        agents={},
        default_agent=None,
        channels={},
        secrets=installed_tenant_secrets("newco"),
    )
    slack = FakeSlack()

    async def slack_for(tenant_id):
        return slack

    app = create_app(
        Settings(console_url="https://console.example.com"),
        TenantsConfig.of(agents, fresh),
        temporal,
        InMemoryTaskLinkStore(),
        SignatureVerifier(secret),
        slack_for=slack_for,
        app_name=app_name,
        agents=seeded_agent_store(agents),
    )
    client = TestClient(app)
    event = im_event()
    event["team_id"], event["event_id"] = "T_NEWCO", "EvNew"
    assert post_event(client, secret, event).status_code == 200
    # A Slack retry of the same event posts nothing.
    assert post_event(client, secret, event).status_code == 200
    # The sentinel: a message in the set-up tenant still reaches its workflow.
    assert post_event(client, secret, im_event()).status_code == 200
    assert await deliver_inbound(app) == 1

    assert len(slack.posts()) == 1
    post = slack.posts()[0]
    assert post["text"] == (
        f"{app_name} is installed but not set up yet. "
        "An admin can finish setup at https://console.example.com."
    )
    assert (post["channel"], post["thread_ts"]) == ("D123", "1700000000.000200")
    assert [c["arg"].tenant_id for c in temporal.signal_with_starts] == [TENANT]


@pytest.mark.parametrize(
    "default_agent, event, expected",
    [
        (None, {}, ASSISTANT_ID),
        (None, {"type": "app_mention", "channel": "C0UNMAPPED"}, ASSISTANT_ID),
        (None, {"type": "app_mention", "channel": "C0MAPPED"}, "it-helper"),
        ("it-helper", {}, "it-helper"),
    ],
    ids=["automatic-dm", "automatic-unmapped", "automatic-mapped", "default-set"],
)
async def test_where_a_message_starts(agents, temporal, secret, default_agent, event, expected):
    """Fails if a tenant with published agents and no default agent is not given the built-in
    assistant, or a channel mapping or a set default agent stops winning."""
    config = replace(agents, default_agent=default_agent, channels={"C0MAPPED": "it-helper"})
    app = create_app(
        Settings(),
        TenantsConfig.of(config),
        temporal,
        InMemoryTaskLinkStore(),
        SignatureVerifier(secret),
        agents=seeded_agent_store(agents),
    )

    assert post_event(TestClient(app), secret, im_event(**event)).status_code == 200
    assert await deliver_inbound(app) == 1

    assert [c["arg"].agent_id for c in temporal.signal_with_starts] == [expected]


# --- uninstall --------------------------------------------------------------------

UNINSTALL_TOKEN = "xoxb-made-up-uninstall"
REINSTALL_TOKEN = "xoxb-made-up-reinstall"
NOTION_TOKEN = "ntn-made-up-kept"
SETUP_THREAD = SetupThread(TENANT, "it-helper", "U1")
ALLOWED_AT = datetime(2026, 1, 1, tzinfo=UTC)


@pytest_asyncio.fixture
async def uninstall_gateway(agents, temporal, secret):
    """A gateway with the uninstall flow's stores, a tenant holding both credentials
    and a connected Drive account."""
    store = InMemoryTenantStore(agents)
    credential_store = InMemoryCredentialStore()
    key = secrets.token_bytes(32)
    keys = RefreshableKeyStore({(TENANT, 1): key})
    await keys.refresh()
    credentials = TenantCredentials(credential_store, keys)
    await credentials.store_secret(TENANT, SLACK_BOT, UNINSTALL_TOKEN, 1, key)
    await credentials.store_secret(TENANT, NOTION, NOTION_TOKEN, 1, key)
    drive, calendar = InMemoryDriveConnectionStore(), InMemoryCalendarConnectionStore()
    addresses = InMemoryGoogleAddressStore()
    google = FakeGoogleAccounts()
    account_id = ids.drive_account_id(TENANT)
    await google.ensure_account(account_id)
    await drive.connect(TENANT, google.account_email(account_id), datetime(2026, 1, 1, tzinfo=UTC))
    directory = InMemorySlackDirectoryStore()
    await directory.replace(
        TENANT, "person", [DirectoryEntry("U1", "Ann")], datetime(2026, 1, 1, tzinfo=UTC)
    )
    setup = InMemorySetupStore(keys)
    await setup.begin(SETUP_THREAD, "r1", {"text": "hello"}, datetime(2026, 1, 1, tzinfo=UTC))
    assistants = InMemoryAssistantStore()
    grant = CodeGrant("c", "http://localhost/", challenge_of("v"))
    _, code = await assistants.allow(TENANT, "U1", "Claude", grant, ALLOWED_AT)
    await assistants.trade(TENANT, CODE, code, "c", ALLOWED_AT, "http://localhost/", "v")
    audit = InMemoryAuditStore()
    app = create_app(
        Settings(),
        TenantDirectory(store),
        temporal,
        InMemoryTaskLinkStore(),
        SignatureVerifier(secret),
        tenant_store=store,
        credentials=credentials,
        audit=audit,
        uow=InMemoryUnitOfWork(
            store, credential_store, audit, drive, calendar, addresses, directory, setup, assistants
        ),
        setup=setup,
        assistants=assistants,
        drive=drive,
        google=google,
        calendar=calendar,
        google_addresses=addresses,
        slack_directory=directory,
    )
    return TestClient(app), store, credential_store, audit, credentials, drive, google


async def test_an_uninstall_deletes_the_workspaces_names_and_setup_conversations(
    uninstall_gateway, secret
):
    """Fails if an uninstall leaves the names of the workspace's people, or what they said
    when setting an agent up, stored, or their own AI assistants connected."""
    client, *_ = uninstall_gateway
    directory = client.app.state.deps.slack_directory
    setup = client.app.state.deps.setup
    assistants = client.app.state.deps.assistants
    assert len(await assistants.of_person(TENANT, "U1", ALLOWED_AT)) == 1
    assert not await directory.is_empty(TENANT)
    assert len(await setup.messages(SETUP_THREAD)) == 1
    event = {"type": "app_uninstalled"}
    payload = {"type": "event_callback", "team_id": TEAM, "event_id": "EvU1", "event": event}

    assert post_event(client, secret, payload).status_code == 200

    assert await directory.is_empty(TENANT)
    assert await setup.get(SETUP_THREAD) is None
    assert await setup.messages(SETUP_THREAD) == []
    assert await assistants.of_person(TENANT, "U1", ALLOWED_AT) == []


@pytest.mark.parametrize("ending", ["works", "lost answer"])
async def test_an_uninstall_ends_the_sign_ins_to_the_workspaces_own_systems(
    uninstall_gateway, secret, ending
):
    """Fails if an uninstall leaves a system the workspace connected itself, or its sign-in here
    or at its server, or a server that doesn't answer keeps the workspace installed."""
    client, _, _, _, credentials, *_ = uninstall_gateway
    async with SignInSite([tool()], clients={OUR_DOCUMENT: {"redirect_uris": [CALLBACK]}}) as site:
        systems = CustomSystems(InMemoryCustomConnectorStore(), credentials, site.http())
        client.app.state.deps.systems = systems
        trip = await systems.leave(TENANT, await systems.find(TENANT, URL), CALLBACK, OUR_DOCUMENT)
        code = site.person_signs_in(trip.url("a-state"))["code"]
        arrived = await systems.arrive(TENANT, trip, code)
        system = (await systems.save(TENANT, "U1", arrived, None)).system
        theirs = replace(system, tenant_id="globex")
        await systems.store.save(theirs)
        site.loses = {"/revoke"} if ending == "lost answer" else set()
        payload = {
            "type": "event_callback",
            "team_id": TEAM,
            "event_id": "EvU1",
            "event": {"type": "app_uninstalled"},
        }
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway") as slack:
            assert (await post_event(slack, secret, payload)).status_code == 200

        assert await systems.store.all(TENANT) == []
        assert await credentials.system_sign_in(TENANT, system.connector) is None
        assert await systems.store.all("globex") == [theirs]
        assert (site.let_in, len(site.requests("/revoke"))) == (set(), 1)


@pytest.mark.parametrize(
    "case",
    [
        "app_uninstalled",
        "tokens_revoked bot",
        "repeat and out of order",
        "late retry after reinstall",
        "unknown team",
        "oauth only",
        "drive delete fails",
        "no drive row",
        "user connection",
    ],
    ids=[
        "app-uninstalled",
        "tokens-revoked",
        "repeat",
        "late-retry-after-reinstall",
        "unknown-team",
        "oauth-only",
        "drive-delete-fails",
        "no-drive-row",
        "user-connection",
    ],
)
async def test_uninstall_events(uninstall_gateway, secret, temporal, case):
    """Fails if an uninstall event leaves the tenant enabled, its Slack token stored, its
    Notion token deleted or its Drive account and row kept, a repeat or out-of-order event
    audits again, a late retry of a processed event disables a reinstalled tenant or deletes
    its fresh token, an unknown team or a user-token-only revocation is acted on, a
    refused Google delete blocks the uninstall, an account with no Drive row is kept, or an
    agent user connection of Drive or Calendar leaves its stored sign-in or its address, skips
    its revoke or deletes its address as a service account."""
    client, store, credential_store, audit, credentials, drive, google = uninstall_gateway
    uninstall = {"type": "app_uninstalled"}
    revoked_bot = {"type": "tokens_revoked", "tokens": {"oauth": [], "bot": [UNINSTALL_TOKEN]}}
    revoked_oauth = {
        "type": "tokens_revoked",
        "tokens": {"oauth": ["xoxp-made-up-user"], "bot": []},
    }
    payloads = {
        "app_uninstalled": [(TEAM, "EvU1", uninstall)],
        "tokens_revoked bot": [(TEAM, "EvU1", revoked_bot)],
        "repeat and out of order": [(TEAM, "EvU1", uninstall), (TEAM, "EvU2", revoked_bot)],
        "late retry after reinstall": [(TEAM, "EvU1", uninstall)],
        "unknown team": [("T_OTHER", "EvU1", uninstall)],
        "oauth only": [(TEAM, "EvU1", revoked_oauth)],
        "drive delete fails": [(TEAM, "EvU1", uninstall)],
        "no drive row": [(TEAM, "EvU1", uninstall)],
        "user connection": [(TEAM, "EvU1", uninstall)],
    }[case]
    if case == "drive delete fails":
        google.fail_next_delete(GoogleError("unavailable"))
    if case == "no drive row":
        # The account exists at Google with no row naming it: the uninstall still
        # deletes it, by the derived ID.
        await drive.delete(TENANT)
    if case == "user connection":
        # The agent signed in as its own Google user: the row names that address, and the
        # service account kept from before is still at Google. Its calendar is a sign-in of its
        # own as the same user.
        deps, user, at = (
            client.app.state.deps,
            "it-helper@acme.test",
            datetime(2026, 1, 2, tzinfo=UTC),
        )
        await deps.google_addresses.keep(TENANT, [user])
        for connections, kind in (
            (deps.drive, GOOGLE_USER),
            (deps.calendar, GOOGLE_CALENDAR_USER),
        ):
            await connections.connect(TENANT, user, at, kind=USER)
            google.issue_sign_in(user, f"1//{kind}")
            await credentials.store_with_current_key(TENANT, kind, f"1//{kind}")
    for team, event_id, event in payloads:
        payload = {"type": "event_callback", "team_id": team, "event_id": event_id, "event": event}
        assert post_event(client, secret, payload).status_code == 200
    if case == "late retry after reinstall":
        # A reinstall re-enables the tenant and stores a fresh token; then Slack delivers
        # the same uninstall event again, late.
        await store.set_enabled(TENANT, True)
        await credentials.store_with_current_key(TENANT, SLACK_BOT, REINSTALL_TOKEN)
        payload = {
            "type": "event_callback",
            "team_id": TEAM,
            "event_id": "EvU1",
            "event": uninstall,
        }
        assert post_event(client, secret, payload).status_code == 200
    # The settle: a relay pass finds nothing to deliver, and no workflow was started.
    assert await deliver_inbound(client.app) == 0
    assert temporal.signal_with_starts == []

    ref = await store.ref_for_slack_team(TEAM)
    if case in ("unknown team", "oauth only"):
        assert ref.enabled is True
        assert await credential_store.get(TENANT, SLACK_BOT) is not None
        assert audit.events == []
        assert await drive.get(TENANT) is not None
        assert google.accounts == {
            ids.drive_account_id(TENANT): google.account_email(ids.drive_account_id(TENANT))
        }
        return
    if case == "late retry after reinstall":
        assert ref.enabled is True
        row = await store.load(TENANT)
        assert await credentials.slack_bot_token(row.config) == REINSTALL_TOKEN
        assert await credential_store.get(TENANT, NOTION) is not None
        assert [(e.kind, e.tool) for e in audit.events] == [("uninstall", "app_uninstalled")]
        assert await drive.get(TENANT) is None
        assert google.accounts == {}
        return
    assert ref.enabled is False
    assert await credential_store.get(TENANT, SLACK_BOT) is None
    assert await credential_store.get(TENANT, NOTION) is not None
    assert await drive.get(TENANT) is None
    if case == "drive delete fails":
        # The uninstall stands; the account is left at Google, logged, and a reconnect
        # finds it again by its deterministic ID.
        assert google.accounts == {
            ids.drive_account_id(TENANT): google.account_email(ids.drive_account_id(TENANT))
        }
    else:
        assert google.accounts == {}
    assert len(audit.events) == 1
    recorded = audit.events[0]
    assert (recorded.kind, recorded.tool, recorded.target, recorded.identity) == (
        "uninstall",
        "tokens_revoked" if case == "tokens_revoked bot" else "app_uninstalled",
        TEAM,
        "system:uninstall",
    )
    assert recorded.agent_id is None
    assert UNINSTALL_TOKEN not in repr(recorded)
    if case == "user connection":
        for kind in (GOOGLE_USER, GOOGLE_CALENDAR_USER):
            assert await credential_store.get(TENANT, kind) is None
            assert not google.sign_in_works(f"1//{kind}")
        assert await client.app.state.deps.calendar.get(TENANT) is None
        assert await client.app.state.deps.google_addresses.tenant_for(user) is None
        assert google.delete_calls == [google.account_email(ids.drive_account_id(TENANT))]
