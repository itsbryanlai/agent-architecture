"""Every process builds its key store through the one factory, so they always agree."""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json
import os
import secrets
from types import SimpleNamespace

import httpx
import pytest
from temporalio.api.common.v1 import Payload
from temporalio.converter import WorkflowSerializationContext

import agentos.gateway.app as gateway_app
from agentos import ids, temporal_client, worker
from agentos.config import Settings, TenantsConfig, load_settings
from agentos.content_store import InMemoryContentStore
from agentos.crypto_keys import key_var_name
from agentos.gateway.app import _real_lifespan, create_app
from agentos.gateway.relay import InboundRelay
from agentos.temporal_client import build_temporal_client
from agentos.tenant_store import as_source
from tests.conftest import TENANT
from tests.helpers.gateway import im_event, signed_headers


class FakePool:
    def __init__(self, *args, **kwargs):
        pass

    async def open(self):
        pass

    async def close(self):
        pass


class FakeRelay:
    def __init__(self, *args, **kwargs):
        pass

    def wake(self):
        pass

    async def run(self):
        pass


class FakeSync:
    def __init__(self, *args, **kwargs):
        pass

    async def run(self, seconds):
        pass


class FakeWorker:
    def __init__(self, *args, **kwargs):
        pass

    async def run(self):
        pass


async def noop(*args, **kwargs):
    return None


async def acme_tenant(*args, **kwargs):
    # Only the tenant IDs matter here: the key check runs before anything reads a config.
    return SimpleNamespace(tenants={"acme": None})


async def fake_client(settings, keys=None, pool=None, lazy=False):
    return object()


ENV_SETTINGS = Settings(
    slack_signing_secret="x", database_url="postgresql://unused", key_source="env"
)
DB_SETTINGS = Settings(
    slack_signing_secret="x", database_url="postgresql://unused", key_source="db"
)


async def test_the_temporal_client_encrypts_with_the_key_variable(monkeypatch):
    """Fails if the Temporal client's converter ignores AGENTOS_KEY_SOURCE=env and looks for a key file instead of the key variable."""
    monkeypatch.setenv(key_var_name("acme", 1), base64.b64encode(secrets.token_bytes(32)).decode())
    captured = {}

    async def fake_connect(address, **kwargs):
        captured["converter"] = kwargs["data_converter"]
        return object()

    monkeypatch.setattr(temporal_client.Client, "connect", fake_connect)
    await build_temporal_client(ENV_SETTINGS)
    codec = captured["converter"].payload_codec.with_context(
        WorkflowSerializationContext(
            namespace="default", workflow_id=ids.conversation_id("acme", "C1", "1.0")
        )
    )
    (encrypted,) = await codec.encode([Payload(metadata={"encoding": b"json/plain"}, data=b'"x"')])
    assert encrypted.metadata["encryption-key-id"] == b"acme/v1"


async def test_the_temporal_client_connects_to_the_configured_namespace(monkeypatch):
    """Fails if the Temporal client connects to a namespace other than the configured one."""
    captured = {}

    async def fake_connect(address, **kwargs):
        captured["namespace"] = kwargs.get("namespace")
        return object()

    monkeypatch.setattr(temporal_client.Client, "connect", fake_connect)
    await build_temporal_client(dataclasses.replace(ENV_SETTINGS, temporal_namespace="agents-two"))
    assert captured["namespace"] == "agents-two"


async def start_gateway(
    monkeypatch, settings, relay=FakeRelay, tenants=acme_tenant, connect=fake_client, running=noop
):
    monkeypatch.setattr("agentos.config.load_settings", lambda: settings)
    monkeypatch.setattr("psycopg_pool.AsyncConnectionPool", FakePool)
    monkeypatch.setattr("agentos.schema_version.wait_for_current_schema", noop)
    monkeypatch.setattr("agentos.tenant_store.startup_tenants", tenants)
    monkeypatch.setattr(gateway_app, "startup_agent_failure", noop)
    monkeypatch.setattr("agentos.gateway.relay.InboundRelay", relay)
    monkeypatch.setattr(temporal_client, "build_temporal_client", connect)
    app = create_app(None, None, None, None, None, lifespan=_real_lifespan)
    async with _real_lifespan(app):
        await running(app)


@pytest.mark.parametrize(
    ("value", "handed_over"), [(None, ["Ev1"]), ("1", [])], ids=["unset", "paused"]
)
async def test_the_running_gateway_hands_stored_messages_to_temporal_unless_delivery_is_paused(
    value, handed_over, monkeypatch, caplog
):
    """Fails if a gateway started with AGENTOS_PAUSE_DELIVERY=1 hands a stored message to Temporal."""
    monkeypatch.setenv("SLACK_SIGNING_SECRET", "x")
    monkeypatch.setenv("AGENTOS_DATABASE_URL", "postgresql://unused")
    monkeypatch.setenv("AGENTOS_KEY_SOURCE", "env")
    monkeypatch.delenv("AGENTOS_PAUSE_DELIVERY", raising=False)
    if value:
        monkeypatch.setenv("AGENTOS_PAUSE_DELIVERY", value)
    content = InMemoryContentStore()
    message = {"agent_id": "it-helper", "user_id": "U1", "channel": "D1", "thread_ts": "1.0"}
    await content.put_inbound("acme", "Ev1", {**message, "channel_kind": "im"})
    monkeypatch.setattr("agentos.content_store.PostgresContentStore", lambda pool: content)
    monkeypatch.setattr(
        "agentos.tenant_store.TenantDirectory", lambda store: SimpleNamespace(snapshot=acme_tenant)
    )
    delivered = []

    class Temporal:
        async def start_workflow(self, *args, **kwargs):
            delivered.extend(message.event_id for message in kwargs["start_signal_args"])

    async def connect(*args, **kwargs):
        return Temporal()

    async def no_tenants(*args, **kwargs):
        # No tenant has a key or a Slack token to check; the relay reads the directory.
        return SimpleNamespace(tenants={})

    async def until_the_relay_has_acted(app):
        async with asyncio.timeout(5):
            while not delivered and "delivery is paused" not in caplog.text:
                await asyncio.sleep(0)

    await start_gateway(
        monkeypatch,
        load_settings(),
        relay=InboundRelay,
        tenants=no_tenants,
        connect=connect,
        running=until_the_relay_has_acted,
    )
    assert delivered == handed_over


async def test_the_gateway_stores_a_message_while_temporal_is_unreachable(monkeypatch, agents):
    """Fails if the gateway does not start, or loses a Slack message, while nothing answers at Temporal's address."""
    content = InMemoryContentStore()
    tenants = as_source(TenantsConfig.of(agents))
    monkeypatch.setattr("agentos.content_store.PostgresContentStore", lambda pool: content)
    monkeypatch.setattr("agentos.tenant_store.TenantDirectory", lambda store: tenants)
    settings = dataclasses.replace(ENV_SETTINGS, temporal_address="127.0.0.1:1")

    async def no_tenants(*args, **kwargs):
        return SimpleNamespace(tenants={})  # none has a key or a Slack token to check

    async def say(app):
        body = json.dumps(im_event()).encode()
        headers = signed_headers(settings.slack_signing_secret, body, "application/json")
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway") as http:
            answer = await http.post("/slack/events", content=body, headers=headers)
        assert answer.status_code == 200

    await start_gateway(
        monkeypatch,
        settings,
        tenants=no_tenants,
        connect=build_temporal_client,
        running=say,
    )
    assert [row.event_id for row in await content.undelivered(TENANT, 10)] == ["Ev42"]


async def start_worker(monkeypatch, settings):
    monkeypatch.setattr(worker, "load_settings", lambda: settings)
    monkeypatch.setattr(worker, "AsyncConnectionPool", FakePool)
    monkeypatch.setattr(worker, "require_current_schema", noop)
    monkeypatch.setattr(worker, "startup_tenants", acme_tenant)
    monkeypatch.setattr(worker, "build_llm", lambda settings: object())
    monkeypatch.setattr(worker, "startup_price_failure", lambda *args, **kwargs: None)
    monkeypatch.setattr(worker, "build_temporal_client", fake_client)
    await worker.main()


@pytest.mark.parametrize("start", [start_gateway, start_worker], ids=["gateway", "worker"])
@pytest.mark.parametrize(
    ("settings", "named"),
    [(ENV_SETTINGS, key_var_name("acme", 1)), (DB_SETTINGS, "AGENTOS_MASTER_KEY_V1")],
    ids=["env", "db without a master"],
)
async def test_start_up_reads_the_key_source_the_settings_name(start, settings, named, monkeypatch):
    """Fails if the gateway or the worker checks tenant keys in a key directory when the settings name key variables, or starts in db mode with no master key variable."""
    for name in list(os.environ):
        if name.startswith("AGENTOS_MASTER_KEY_V"):
            monkeypatch.delenv(name)
    with pytest.raises(SystemExit) as refused:
        await start(monkeypatch, settings)
    assert named in str(refused.value)
