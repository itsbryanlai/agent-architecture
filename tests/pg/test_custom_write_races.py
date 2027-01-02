"""Two senders of one approved change, over the real claims table."""

from __future__ import annotations

import asyncio
import json
import secrets
from dataclasses import replace

import pytest

from agentos import ids
from agentos.credentials import InMemoryCredentialStore, TenantCredentials
from agentos.custom_connectors import InMemoryCustomConnectorStore
from agentos.custom_systems import CustomSystems
from agentos.custom_writes import CallKey, CustomWrites, StillSending
from agentos.stores import (
    InMemoryExternalWriteStore,
    InMemoryToolOutputStore,
    PostgresExternalWriteStore,
    PostgresToolOutputStore,
)
from tests.helpers.console_harness import Clock
from tests.helpers.custom_systems import a_system, a_tool
from tests.helpers.keys import RefreshableKeyStore
from tests.helpers.mcp_server import URL, McpServer

TOOL = {
    "name": "add_note",
    "title": "Add a note",
    "description": "Adds a note",
    "inputSchema": {"type": "object"},
}


@pytest.fixture
async def approved(store_pool, tenant: str):
    """The sender over the stores of this run, an approved draft, its key and the system."""
    writes, outputs = (
        (InMemoryExternalWriteStore(), InMemoryToolOutputStore())
        if store_pool is None
        else (PostgresExternalWriteStore(store_pool), PostgresToolOutputStore(store_pool))
    )
    async with McpServer(tools=[TOOL]) as site:
        keys = RefreshableKeyStore({(tenant, 1): secrets.token_bytes(32)})
        await keys.refresh()
        systems = CustomSystems(
            InMemoryCustomConnectorStore(),
            TenantCredentials(InMemoryCredentialStore(), keys),
            site.http(),
            clock=Clock(),
        )
        system = replace(a_system(tenant), address=URL, issuer=None)
        reviewed = a_tool(system)
        await systems.store.save(system)
        await systems.store.save_tool(reviewed)
        draft = {
            "connector": system.connector,
            "action": reviewed.action,
            "sha256": reviewed.sha256,
            "arguments": json.dumps({}),
        }
        key = CallKey(tenant, ids.call_write_key("task-1"), "conversation")
        yield CustomWrites(systems, writes, outputs), key, draft, site


async def test_two_senders_at_once_make_one_request(approved):
    """Fails if two workers that hold one approved change at the same moment both send it."""
    calls, key, draft, site = approved

    async def allowed() -> str:
        return ""

    ended = await asyncio.gather(
        *(calls.send(key, draft, "", allowed, 60) for _ in range(2)), return_exceptions=True
    )

    assert sorted(type(one).__name__ for one in ended) == ["StillSending", "str"]
    assert await calls.settle(key, 60) == "done"
    assert len(site.carried_out) == 1


async def test_a_sender_without_its_lease_cannot_send_what_was_settled(approved):
    """Fails if a sender whose lease ran out marks and sends the change after its outcome was
    read as not sent."""
    calls, key, draft, site = approved

    async def settled_meanwhile() -> str:
        assert await calls.settle(key, 60) == "unsent:interrupted"
        return ""

    with pytest.raises(StillSending):
        await calls.send(key, draft, "", settled_meanwhile, 0)

    assert site.carried_out == []
