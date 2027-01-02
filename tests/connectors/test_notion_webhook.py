"""The Notion webhook accepts only signed events, never logs the token, and an event about a
list brings the next look of the work that watches it forward."""

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import secrets
import stat
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient
from slack_sdk.signature import SignatureVerifier

from agentos.agent_store import InMemoryAgentStore, seeded_agent_store
from agentos.audit import InMemoryAuditStore, event_json
from agentos.config import Settings, TenantsConfig
from agentos.control import ControlPlane, Forbidden
from agentos.crypto_keys import EnvKeyStore, key_var_name
from agentos.gateway.app import create_app
from agentos.gateway.notion_signature import verify_notion_signature
from agentos.grant_checker import NotionGrantChecker
from agentos.members import InMemoryMemberStore
from agentos.notion_webhook import (
    InMemoryWebhookTokenStore,
    WebhookTokenError,
    WebhookTokens,
    build_parser,
    execute,
)
from agentos.payload_codec import decrypt_for_tenant, encrypt_for_tenant
from agentos.stores import InMemoryTaskLinkStore
from agentos.trigger_store import InMemoryTriggerStore
from agentos.trigger_watches import LOOK_EVERY, InMemoryWatchStore, Watched
from agentos.triggers import TriggerWhen
from agentos.unit_of_work import InMemoryUnitOfWork
from tests.conftest import TENANT, make_fake_notion
from tests.helpers.gateway import FakeTemporalClient

TOKEN = "secret_verification_token_abc123"
PAGE_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
TASK_ID = f"{TENANT}:task:t1"
NOW = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)


def sign(body: bytes, token: str = TOKEN) -> str:
    return "sha256=" + hmac.new(token.encode(), body, hashlib.sha256).hexdigest()


def page_event(event_type: str = "page.properties_updated", page_id: str = PAGE_ID) -> dict:
    return {"id": "evt-1", "type": event_type, "entity": {"id": page_id, "type": "page"}}


@pytest.fixture
def temporal() -> FakeTemporalClient:
    return FakeTemporalClient()


@pytest.fixture
def links() -> InMemoryTaskLinkStore:
    store = InMemoryTaskLinkStore()
    store.links[(TENANT, PAGE_ID.replace("-", ""))] = TASK_ID
    return store


def make_client(
    agents, temporal, links, tmp_path, monkeypatch, token: str | None = TOKEN
) -> TestClient:
    # The secret is read from the environment variable the tenant's config names.
    if token is None:
        monkeypatch.delenv("NOTION_WEBHOOK_VERIFICATION_TOKEN", raising=False)
    else:
        monkeypatch.setenv("NOTION_WEBHOOK_VERIFICATION_TOKEN", token)
    settings = Settings(notion_token_dir=str(tmp_path / "sub"))
    return TestClient(
        create_app(
            settings,
            TenantsConfig.of(agents),
            temporal,
            links,
            SignatureVerifier("x"),
            agents=seeded_agent_store(agents),
        )
    )


def saved_path(tmp_path):
    return tmp_path / "sub" / f"notion-webhook-verification-token-{TENANT}"


def post(client, payload: dict, signature: str | None):
    body = json.dumps(payload).encode()
    headers = {"Content-Type": "application/json"}
    if signature is not None:
        headers["X-Notion-Signature"] = signature
    return client.post("/notion/webhook", content=body, headers=headers)


def test_handshake_writes_token_file_and_does_not_log_it(
    agents, temporal, links, tmp_path, monkeypatch, caplog
):
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    with caplog.at_level(logging.DEBUG):
        resp = post(client, {"verification_token": TOKEN}, None)
    path = saved_path(tmp_path)
    assert resp.status_code == 200
    assert path.read_text() == TOKEN
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(path.parent).st_mode) == 0o700
    assert str(path) in caplog.text
    assert TOKEN not in caplog.text


def test_handshake_with_signature_header_writes_token_file(
    agents, temporal, links, tmp_path, monkeypatch
):
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    body = json.dumps({"verification_token": TOKEN}).encode()
    resp = post(client, {"verification_token": TOKEN}, sign(body))
    assert resp.status_code == 200
    assert (saved_path(tmp_path)).read_text() == TOKEN


def test_event_with_type_and_token_field_is_not_a_handshake(
    agents, temporal, links, tmp_path, monkeypatch
):
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    payload = {**page_event(), "verification_token": "x"}
    assert post(client, payload, None).status_code == 503
    assert not (saved_path(tmp_path)).exists()


def test_second_handshake_is_refused_and_the_file_unchanged(
    agents, temporal, links, tmp_path, monkeypatch, caplog
):
    """Fails if a second handshake replaces the token file the operator has not deleted."""
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    post(client, {"verification_token": "original-token"}, None)
    with caplog.at_level(logging.DEBUG):
        resp = post(client, {"verification_token": "replacement-token"}, None)
    assert resp.status_code == 409
    assert (saved_path(tmp_path)).read_text() == "original-token"
    assert "replacement-token" not in caplog.text
    assert TENANT in caplog.text


def test_handshake_is_accepted_again_once_the_operator_deletes_the_file(
    agents, temporal, links, tmp_path, monkeypatch
):
    """Fails if deleting the file does not reopen the handshake."""
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    post(client, {"verification_token": "original-token"}, None)
    saved_path(tmp_path).unlink()
    assert post(client, {"verification_token": "replacement-token"}, None).status_code == 200
    assert saved_path(tmp_path).read_text() == "replacement-token"


@pytest.mark.parametrize(
    "payload",
    [
        {"verification_token": "t", "extra": "x"},
        {"verification_token": ""},
        {"verification_token": "t" * 1025},
    ],
    ids=["extra-key", "empty", "too-long"],
)
def test_handshake_with_another_shape_is_refused(
    agents, temporal, links, tmp_path, monkeypatch, payload
):
    """Fails if the handshake accepts a body that is not exactly one sane token."""
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    resp = post(client, payload, None)
    assert resp.status_code == 400
    assert not saved_path(tmp_path).exists()


def test_handshake_refuses_a_symlink_at_the_token_path(
    agents, temporal, links, tmp_path, monkeypatch
):
    """Fails if the handshake writes through a symlink planted at the token path."""
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    target = tmp_path / "victim"
    target.write_text("keep")
    path = saved_path(tmp_path)
    path.parent.mkdir()
    path.symlink_to(target)
    resp = post(client, {"verification_token": "t"}, None)
    assert resp.status_code == 409
    assert target.read_text() == "keep"


def test_handshake_refused_when_token_configured(
    agents, temporal, links, tmp_path, monkeypatch, caplog
):
    client = make_client(agents, temporal, links, tmp_path, monkeypatch)
    path = saved_path(tmp_path)
    path.parent.mkdir()
    path.write_text("known-content")
    with caplog.at_level(logging.DEBUG):
        resp = post(client, {"verification_token": "attacker-value"}, None)
    assert resp.status_code == 409
    assert path.read_text() == "known-content"
    assert "attacker-value" not in caplog.text
    assert TOKEN not in caplog.text
    assert "handshake refused" in caplog.text


def test_event_rejected_when_token_not_configured(agents, temporal, links, tmp_path, monkeypatch):
    client = make_client(agents, temporal, links, tmp_path, monkeypatch, token=None)
    body = json.dumps(page_event()).encode()
    assert post(client, page_event(), sign(body)).status_code == 503
    assert temporal.signals == []


@pytest.mark.parametrize("event_type", ["page.properties_updated", "page.content_updated"])
@pytest.mark.parametrize("signature", [sign(b"other body"), None], ids=["wrong body", "missing"])
def test_event_with_bad_signature_rejected(
    agents, temporal, links, tmp_path, monkeypatch, caplog, event_type, signature
):
    """Fails if an event with a missing or wrong signature is accepted, signals anything, or logs the token."""
    client = make_client(agents, temporal, links, tmp_path, monkeypatch)
    with caplog.at_level(logging.DEBUG):
        resp = post(client, page_event(event_type), signature)
    assert resp.status_code == 401
    assert temporal.signals == []
    assert temporal.signal_with_starts == []
    assert TOKEN not in caplog.text


def test_signed_event_signals_task(agents, temporal, links, tmp_path, monkeypatch):
    client = make_client(agents, temporal, links, tmp_path, monkeypatch)
    body = json.dumps(page_event()).encode()
    resp = post(client, page_event(), sign(body))
    assert resp.status_code == 200
    assert len(temporal.signals) == 1
    workflow_id, name, arg = temporal.signals[0]
    assert (workflow_id, name) == (TASK_ID, "external_update")
    assert arg.source == "notion_webhook"


def test_verify_signature_unit():
    body = b'{"a": 1}'
    good = sign(body)
    assert verify_notion_signature(body, good, TOKEN)
    assert not verify_notion_signature(body, sign(body, "wrong"), TOKEN)
    assert not verify_notion_signature(b'{"a": 2}', good, TOKEN)
    assert not verify_notion_signature(body, good.removeprefix("sha256="), TOKEN)
    assert not verify_notion_signature(body, None, TOKEN)
    assert not verify_notion_signature(body, "", TOKEN)


@pytest.mark.parametrize("header", [None, "", "no-prefix", "sha1=abcd", "sha256=bad"])
def test_the_signature_is_computed_even_for_a_header_that_cannot_match(header):
    """Fails if a missing or mis-prefixed header returns before the HMAC, so its timing differs."""
    calls = []

    def counting_mac(key, msg, digest):
        calls.append(key)
        return hmac.new(key, msg, digest)

    assert not verify_notion_signature(b"{}", header, TOKEN, mac=counting_mac)
    assert len(calls) == 1


# --- the token in the database ---------------------------------------------------------


def make_db_app(agents, temporal, links, tmp_path, monkeypatch):
    """A gateway whose webhook tokens live in the (fake) database, encrypted under a generated key."""
    monkeypatch.delenv("NOTION_WEBHOOK_VERIFICATION_TOKEN", raising=False)
    store = InMemoryWebhookTokenStore()
    keys = EnvKeyStore(
        {key_var_name(TENANT, 1): base64.b64encode(secrets.token_bytes(32)).decode()}
    )
    settings = Settings(notion_token_dir=str(tmp_path / "sub"))
    app = create_app(
        settings,
        TenantsConfig.of(agents),
        temporal,
        links,
        SignatureVerifier("x"),
        agents=seeded_agent_store(agents),
        webhook_tokens=WebhookTokens(store, keys),
    )
    return app, store, keys


def db_client(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def apost(client, payload: dict, signature: str | None):
    body = json.dumps(payload).encode()
    headers = {"Content-Type": "application/json"}
    if signature is not None:
        headers["X-Notion-Signature"] = signature
    return await client.post("/notion/webhook", content=body, headers=headers)


async def test_handshake_stores_a_pending_token_once(
    agents, temporal, links, tmp_path, monkeypatch, caplog
):
    """Fails if a second handshake replaces the pending token, or the token reaches a log or a file."""
    app, store, keys = make_db_app(agents, temporal, links, tmp_path, monkeypatch)
    async with db_client(app) as client:
        with caplog.at_level(logging.DEBUG):
            assert (await apost(client, {"verification_token": TOKEN}, None)).status_code == 200
            assert (
                await apost(client, {"verification_token": "replacement-token"}, None)
            ).status_code == 409
    row = store.snapshot()[TENANT]
    assert row.state == "pending"
    assert decrypt_for_tenant(keys, TENANT, row.ciphertext, row.key_version) == TOKEN.encode()
    assert TOKEN.encode() not in row.ciphertext
    assert TOKEN not in caplog.text
    assert "replacement-token" not in caplog.text
    assert TENANT in caplog.text
    assert not (tmp_path / "sub").exists()


@pytest.mark.parametrize(
    ("state", "expected"),
    [("pending", 503), ("confirmed", 200), ("undecryptable", 503)],
)
async def test_an_event_is_verified_only_against_the_confirmed_token(
    agents, temporal, links, tmp_path, monkeypatch, state, expected
):
    """Fails if an event signed with the pending token is accepted, one signed with the confirmed token is refused, or a confirmed token the tenant's key cannot decrypt gives anything but a clean 503."""
    app, store, _keys = make_db_app(agents, temporal, links, tmp_path, monkeypatch)
    async with db_client(app) as client:
        await apost(client, {"verification_token": TOKEN}, None)
        if state == "undecryptable":
            other = EnvKeyStore(
                {key_var_name(TENANT, 1): base64.b64encode(secrets.token_bytes(32)).decode()}
            )
            await store.clear(TENANT)
            await store.put_pending(TENANT, *encrypt_for_tenant(other, TENANT, TOKEN.encode()))
        if state != "pending":
            await store.confirm(TENANT, NOW)
        body = json.dumps(page_event()).encode()
        resp = await apost(client, page_event(), sign(body))
    assert resp.status_code == expected
    assert len(temporal.signals) == (1 if state == "confirmed" else 0)


def webhook_plane(agents, members, store, audit, keys) -> ControlPlane:
    """A control plane whose webhook steps run on the given stores, as the console's does."""
    return ControlPlane(
        InMemoryAgentStore(),
        members,
        audit,
        TenantsConfig.of(agents),
        NotionGrantChecker(lambda t: make_fake_notion()),
        webhook_tokens=WebhookTokens(store, keys),
        unit_of_work=InMemoryUnitOfWork(store, audit),
        clock=lambda: NOW,
    )


@pytest.mark.parametrize("surface", ["cli", "console"])
@pytest.mark.parametrize(
    ("command", "before", "code", "after", "prints_token", "audited"),
    [
        ("show", "pending", 0, "pending", True, ["show"]),
        ("show", "active", 1, "active", False, []),
        ("show", None, 1, None, False, []),
        ("confirm", "pending", 0, "active", False, ["confirm"]),
        ("confirm", "active", 1, "active", False, []),
        ("clear", "active", 0, None, False, ["clear"]),
        ("clear", None, 1, None, False, []),
    ],
)
async def test_a_token_command_changes_only_the_state_it_names_and_audits_the_actor(
    agents, monkeypatch, capsys, surface, command, before, code, after, prints_token, audited
):
    """Fails if a token command, from the host CLI or the console, acts on a token in the wrong state, shows a token it must not, or audits without the actor or with the token."""
    store = InMemoryWebhookTokenStore()
    audit = InMemoryAuditStore()
    keys = EnvKeyStore(
        {key_var_name(TENANT, 1): base64.b64encode(secrets.token_bytes(32)).decode()}
    )
    if before is not None:
        await store.put_pending(TENANT, *encrypt_for_tenant(keys, TENANT, TOKEN.encode()))
        if before == "active":
            await store.confirm(TENANT, NOW)

    if surface == "cli":
        monkeypatch.setattr("agentos.notion_webhook.operator_identity", lambda: "operator:ops")
        args = build_parser().parse_args(["--tenant", TENANT, command])
        assert await execute(args, store, audit, keys, request_id="inv-1") == code
        shown = TOKEN in capsys.readouterr().out
        identity = "operator:ops"
    else:
        members = InMemoryMemberStore()
        await members.add_member(TENANT, "U_ADMIN", "admin", "U_ROOT")
        plane = webhook_plane(agents, members, store, audit, keys)
        call = {
            "show": plane.reveal_webhook_token,
            "confirm": plane.confirm_webhook_token,
            "clear": plane.clear_webhook_token,
        }[command]
        if code == 0:
            result = await call(TENANT, "U_ADMIN", request_id="inv-1")
            shown = result == TOKEN if command == "show" else False
        else:
            with pytest.raises(WebhookTokenError):
                await call(TENANT, "U_ADMIN", request_id="inv-1")
            shown = False
        identity = "user:U_ADMIN"

    row = await store.get(TENANT)
    assert (row.state if row else None) == after
    assert shown is prints_token
    assert [(e.tool, e.identity) for e in audit.events] == [(c, identity) for c in audited]
    assert [e for e in audit.events if TOKEN in event_json(e)] == []


@pytest.mark.parametrize("command", ["show", "confirm", "clear"])
async def test_a_non_admin_cannot_touch_the_webhook_token(agents, command):
    """Fails if a creator can reveal, confirm or clear the tenant's webhook token."""
    store = InMemoryWebhookTokenStore()
    audit = InMemoryAuditStore()
    keys = EnvKeyStore(
        {key_var_name(TENANT, 1): base64.b64encode(secrets.token_bytes(32)).decode()}
    )
    await store.put_pending(TENANT, *encrypt_for_tenant(keys, TENANT, TOKEN.encode()))
    members = InMemoryMemberStore()
    await members.add_member(TENANT, "U_CREATOR", "creator", "U_ROOT")
    plane = webhook_plane(agents, members, store, audit, keys)
    call = {
        "show": plane.reveal_webhook_token,
        "confirm": plane.confirm_webhook_token,
        "clear": plane.clear_webhook_token,
    }[command]

    with pytest.raises(Forbidden):
        await call(TENANT, "U_CREATOR", request_id="inv-1")

    assert (await store.get(TENANT)).state == "pending"
    assert audit.events == []


# --- an event brings the next look forward ----------------------------------------------

LIST_ID = "1234abcd-1234-abcd-1234-abcd1234abcd"
WATCHING = "it-helper"
NEW, CHANGED = "tr-0000000a", "tr-0000000b"
LOOKED = NOW - timedelta(minutes=1)


def list_event(event_type: str = "page.created", **over) -> dict:
    parent = {"id": LIST_ID, "type": "database"}
    return page_event(event_type) | {"data": {"parent": parent}} | over


async def watching(*tenants: str) -> InMemoryWatchStore:
    """A watch for new and one for changed items of the list, looked at a minute ago."""
    watches = InMemoryWatchStore(InMemoryTriggerStore())
    for tenant in tenants or (TENANT,):
        live = [
            Watched(WATCHING, trigger, TriggerWhen(kind, LIST_ID.replace("-", "")).sha256, LOOKED)
            for trigger, kind in ((NEW, "notion_new"), (CHANGED, "notion_changed"))
        ]
        await watches.keep(tenant, live)
        while look := await watches.take(tenant, LOOKED):
            await watches.looked(look, [], [], LOOKED)
    return watches


async def due(watches, at: datetime, tenant: str = TENANT) -> set[str]:
    taken = set()
    while look := await watches.take(tenant, at):
        taken.add(look.trigger_id)
    return taken


@pytest.fixture
def hinted(agents, temporal, links, monkeypatch):
    """A gateway with these watches, at ``NOW``."""
    monkeypatch.setenv("NOTION_WEBHOOK_VERIFICATION_TOKEN", TOKEN)

    def make(watches, settings: Settings | None = None):
        return create_app(
            settings or Settings(triggers="1", event_triggers="1"),
            TenantsConfig.of(agents),
            temporal,
            links,
            SignatureVerifier("x"),
            agents=seeded_agent_store(agents),
            clock=lambda: NOW,
            watches=watches,
        )

    return make


async def send(app, event: dict, token: str = TOKEN) -> int:
    body = json.dumps(event).encode()
    async with db_client(app) as client:
        resp = await client.post(
            "/notion/webhook", content=body, headers={"X-Notion-Signature": sign(body, token)}
        )
    return resp.status_code


async def test_an_event_about_a_list_brings_its_looks_forward(hinted):
    """Fails if new items aren't looked for at once, or changed ones not just after five quiet
    minutes."""
    watches = await watching()
    assert await send(hinted(watches), list_event()) == 200
    assert await due(watches, NOW) == {NEW}
    periodic = LOOKED + LOOK_EVERY
    while look := await watches.take(TENANT, periodic):
        await watches.looked(look, [], [], periodic)
    quiet = NOW + timedelta(minutes=5, seconds=30)
    assert CHANGED not in await due(watches, quiet - timedelta(seconds=1))
    assert CHANGED in await due(watches, quiet)


@pytest.mark.parametrize(
    ("event", "token", "switch", "status", "asked"),
    [
        (list_event("page.properties_updated"), TOKEN, "1", 200, True),
        (list_event("page.deleted"), TOKEN, "1", 200, False),
        (list_event("comment.created"), TOKEN, "1", 200, False),
        (list_event(data={}), TOKEN, "1", 200, False),
        (list_event(data={"parent": "database"}), TOKEN, "1", 200, False),
        (list_event(entity={"id": PAGE_ID, "type": "database"}), TOKEN, "1", 200, False),
        (list_event(), "another token", "1", 401, False),
        (list_event(), TOKEN, None, 200, False),
    ],
    ids=[
        "changed",
        "deleted",
        "comment",
        "names-no-list",
        "parent-not-an-object",
        "not-a-page",
        "unsigned",
        "switched-off",
    ],
)
async def test_which_events_ask_for_a_look(hinted, event, token, switch, status, asked):
    """Fails if an event that names no list, is not about its items or is not Notion's brings a
    look forward, or one does with the switch off."""
    watches = await watching()
    settings = Settings(triggers="1", event_triggers=switch)
    assert await send(hinted(watches, settings), event, token) == status
    assert await due(watches, NOW) == ({NEW} if asked else set())


async def test_an_event_of_another_workspace_asks_for_nothing(hinted, agents):
    """Fails if a look is brought forward for a workspace that is not the tenant's."""
    agents.notion_workspace_id = "ours"
    watches = await watching()
    assert await send(hinted(watches), list_event(workspace_id="theirs")) == 200
    assert await due(watches, NOW) == set()


async def test_another_tenant_s_watch_of_the_same_list_is_left_alone(hinted):
    """Fails if one tenant's event reaches another tenant's watches."""
    watches = await watching(TENANT, "globex")
    await send(hinted(watches), list_event())
    assert await due(watches, NOW, "globex") == set()


async def test_a_database_that_fails_changes_no_answer(hinted, temporal, caplog):
    """Fails if a hint that can't be written turns the webhook's answer into an error, holds up
    the task's signal, or puts anything of the event in the log."""
    watches = await watching()

    async def broken(*_):
        raise OSError(f"no database for {LIST_ID}")

    watches.ask_sooner = broken
    assert await send(hinted(watches), list_event()) == 200
    assert [name for _, name, _ in temporal.signals] == ["external_update"]
    assert f"tenant_id={TENANT} early look not asked for error_type=OSError" in caplog.text
    assert LIST_ID not in caplog.text


async def test_notion_is_answered_before_the_database_is_asked(hinted):
    """Fails if the webhook's answer waits for the hint, or a burst for one list asks the database
    again while it is being asked."""
    watches = await watching()
    release, calls = asyncio.Event(), []

    async def stuck(tenant, _wanted):
        calls.append(tenant)
        await release.wait()

    watches.ask_sooner = stuck
    app = hinted(watches)
    body = json.dumps(list_event()).encode()
    headers = [(b"x-notion-signature", sign(body).encode())]

    async def post_raw():
        answered = asyncio.get_running_loop().create_future()

        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        async def respond(message):
            if message["type"] == "http.response.body":
                answered.set_result(None)

        scope = {
            "type": "http",
            "method": "POST",
            "path": "/notion/webhook",
            "query_string": b"",
            "headers": headers,
        }
        task = asyncio.create_task(app(scope, receive, respond))
        await asyncio.wait_for(answered, 5)
        return task

    first = await post_raw()
    second = await post_raw()
    await second
    assert calls == [TENANT]
    release.set()
    await first
