"""The shared control plane and the setup conversation over real Postgres: what one unit of
work keeps, and what two requests at once do."""

from __future__ import annotations

import asyncio
import secrets
from datetime import UTC, datetime

import pytest

from agentos.agent_store import PostgresAgentStore
from agentos.config import Settings, TenantsConfig, parse_agents_config
from agentos.credentials import PostgresCredentialStore, TenantCredentials
from agentos.plane_factory import build_plane
from agentos.setup_assistant import ToolCallContext, run_tool
from agentos.setup_errors import TurnMoved
from agentos.setup_store import SetupThread
from tests.conftest import agents_dict
from tests.helpers.agents import make_published
from tests.helpers.keys import RefreshableKeyStore

ROOT = "U_ROOT"


@pytest.fixture
def built(pool, tenant):
    raw = agents_dict() | {"tenant_id": tenant, "admins": [ROOT]}
    keys = RefreshableKeyStore({(tenant, 1): secrets.token_bytes(32)})

    async def temporal_is_down():
        raise ConnectionError("made up")

    return build_plane(
        Settings(),
        pool,
        keys,
        TenantsConfig.of(parse_agents_config(raw)),
        TenantCredentials(PostgresCredentialStore(pool), keys),
        None,
        temporal_is_down,
    )


async def test_two_first_messages_at_once_make_one_draft_with_its_conversation(built, tenant):
    """Fails if one request posted twice makes two agents or fails for one of them, or a turn
    Temporal did not take leaves the page waiting."""
    views = await asyncio.gather(
        *(built.setup.send(tenant, ROOT, "an IT helper", "same") for _ in range(2))
    )

    [agent] = await built.plane.list_agents(tenant, ROOT)
    assert [v.agent_id for v in views] == [agent.agent_id] * 2
    view = await built.setup.read(tenant, ROOT, agent.agent_id)
    assert [line.text for line in view.lines] == ["an IT helper"]
    assert view.state == "failed"


async def test_a_tool_of_a_turn_that_ended_does_not_change_the_draft(built, tenant):
    """Fails if the check that the turn still runs is not part of the change's own unit of
    work, or refuses the turn that does run."""
    view = await built.setup.send(tenant, ROOT, "an IT helper", "r1")
    thread = SetupThread(tenant, view.agent_id, ROOT)
    running, _ = await built.setup_store.begin(
        thread, "r2", {"text": "go"}, (await built.setup_store.get(thread)).last_at
    )

    def call(turn_no: int, nonce: str) -> ToolCallContext:
        async def fence(conn):
            await built.setup_store.require_turn(thread, turn_no, conn=conn)

        return ToolCallContext(
            built.plane, built.setup, tenant, ROOT, view.agent_id, None, nonce, fence
        )

    done = await run_tool(call(running.turn_no, "n1"), "set_basics", {"name": "Desk"})
    with pytest.raises(TurnMoved):
        await run_tool(call(running.turn_no - 1, "n2"), "set_basics", {"name": "Too late"})

    draft = await built.setup.current(tenant, ROOT, view.agent_id)
    assert (done.is_error, draft.definition["name"]) == (False, "Desk")


async def test_a_turn_that_ends_as_its_tool_opens_a_draft_leaves_none(
    built, pool, tenant, monkeypatch
):
    """Fails if starting again just as a tool opens a new draft of a live agent leaves that
    draft behind."""
    await make_published(PostgresAgentStore(pool), "live-one", tenant=tenant)
    thread = SetupThread(tenant, "live-one", ROOT)
    row, _ = await built.setup_store.begin(thread, "r1", {"text": "go"}, datetime.now(UTC))
    open_draft = built.plane.open_draft

    async def ends_first(*args, **kwargs):
        await built.setup_store.clear(thread, datetime.now(UTC))
        return await open_draft(*args, **kwargs)

    monkeypatch.setattr(built.plane, "open_draft", ends_first)

    async def fence(conn):
        await built.setup_store.require_turn(thread, row.turn_no, conn=conn)

    ctx = ToolCallContext(built.plane, built.setup, tenant, ROOT, "live-one", None, "n1", fence)
    with pytest.raises(TurnMoved):
        await run_tool(ctx, "set_basics", {"name": "Too late"})

    assert [v.version for v in await built.plane.versions(tenant, ROOT, "live-one")] == [1]
