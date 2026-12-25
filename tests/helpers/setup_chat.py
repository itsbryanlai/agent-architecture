"""Setup by conversation on fakes: the console's plane and stores, a scripted model, and a
worker that runs the turns on the test's own task queue."""

from __future__ import annotations

import copy
import itertools
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal

from temporalio.client import Client
from temporalio.testing import ActivityEnvironment
from temporalio.worker import Worker

from agentos import ids
from agentos.activities import AgentActivities
from agentos.budgets import BudgetGuard
from agentos.config import Settings, parse_agents_config
from agentos.crypto_keys import KeyStore
from agentos.grant_picks import PickedObject
from agentos.knowledge.embedder import FakeEmbedder
from agentos.knowledge.indexing import IndexActivities
from agentos.llm import ScriptedLLMClient
from agentos.models import LLMResponse, ToolCall, Usage
from agentos.plane_factory import start_setup_turn
from agentos.setup_activities import MAX_STEPS, SetupActivities
from agentos.setup_chat import SetupAccess, SetupChat, SetupLimits, SetupView
from agentos.setup_store import (
    FAILED,
    TALK,
    WAITING,
    InMemorySetupStore,
    SetupMessage,
    SetupThread,
    SetupTurnRef,
)
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.tenants import TenantRegistry, runtime_for
from agentos.usage import UsageRecorder
from agentos.workflows.indexing import IndexingWorkflow
from agentos.workflows.setup_turn import SetupTurnWorkflow
from tests.conftest import DB_ID, ROOT_A, TENANT, a_tree, knowledge_agents_dict
from tests.helpers.agents import make_published
from tests.helpers.console_harness import OWNER, ConsoleHarness
from tests.helpers.test_runs import PRICE_MODEL, run_prices

ORG_LIMIT, PERSON_LIMIT = Decimal(5), Decimal(2)


# A turn's workflow ID holds the second its conversation began, and the tests share a server.
_seconds = itertools.count()


def says(text: str, dollars: int = 0) -> LLMResponse:
    """A reply that costs this many dollars."""
    usage = Usage(input_tokens=dollars * 1_000_000, model=PRICE_MODEL)
    return LLMResponse(text=text, tool_calls=[], stop_reason="end_turn", usage=usage)


def uses(name: str, call_id: str = "c1", /, **given) -> LLMResponse:
    return LLMResponse(
        text=None, tool_calls=[ToolCall(call_id, name, given)], stop_reason="tool_use"
    )


def reader_block() -> dict:
    """An agent's definition that reads the IT wiki and may file requests."""
    block = copy.deepcopy(knowledge_agents_dict()["agents"]["it-helper"])
    del block["version"]
    return block


@dataclass
class SetupHarness:
    console: ConsoleHarness
    client: Client
    llm: ScriptedLLMClient
    slack: FakeSlack
    acts: AgentActivities
    store: InMemorySetupStore
    chat: SetupChat
    turns: SetupActivities
    started: list[SetupTurnRef]
    # Turned off, the turn's workflow is never started, as when Temporal lost the request.
    starting: bool = True

    async def start(self, turn: SetupTurnRef) -> None:
        self.started.append(turn)
        if self.starting:
            await start_setup_turn(self.client, turn)

    async def finished(self) -> str:
        """Wait for the newest turn; the state it was closed in."""
        return await self.client.get_workflow_handle(self.started[-1].workflow_id).result()

    async def say(self, text: str, agent_id: str, member: str = OWNER, **more) -> SetupView:
        """Send a message, wait for its answer, and read the thread from the beginning."""
        request = more.pop("request_id", f"r{len(self.started) + 1}")
        await self.chat.send(TENANT, member, text, request, agent_id, **more)
        await self.finished()
        return await self.chat.read(TENANT, member, agent_id)

    async def ask(self, question: str, agent_id: str, member: str = OWNER) -> None:
        await self.chat.ask_draft(TENANT, member, agent_id, question, f"t{len(self.started) + 1}")
        await self.finished()

    async def draft(self, agent_id: str = "it-helper", member: str = OWNER) -> str:
        """A draft that reads the IT wiki and a list, both chosen by ``member``."""
        await self.console.plane.add_agent(TENANT, member, agent_id, reader_block())
        await self.pick(agent_id, member)
        return agent_id

    async def pick(self, agent_id: str, member: str) -> None:
        """``member`` chooses what ``reader_block`` reads from their own Notion."""
        chosen = [PickedObject(ROOT_A, "page"), PickedObject(DB_ID, "database")]
        await self.console.plane.record_grant_picks(TENANT, member, agent_id, 1, chosen)

    async def kept(self, agent_id: str, member: str = OWNER, thread=TALK) -> list[SetupMessage]:
        return await self.store.messages(SetupThread(TENANT, agent_id, member, thread))


@dataclass
class TalkHarness:
    """The console's pages with setup by conversation on them, and no Temporal: ``answer``
    runs the activities of the newest turn here, in the order its workflow does."""

    console: ConsoleHarness
    llm: ScriptedLLMClient
    chat: SetupChat
    turns: SetupActivities
    started: list[SetupTurnRef]

    async def answer(self, *replies: LLMResponse) -> None:
        """Answer the newest turn with these replies of the model."""
        self.llm.queue(*replies)
        turn, env = self.started[-1], ActivityEnvironment()
        for step in range(MAX_STEPS):
            asked = await env.run(self.turns.setup_step, turn, step)
            if not asked.calls:
                break
            for call in asked.calls:
                await env.run(self.turns.setup_tool, turn, step, call.id)
        await env.run(self.turns.finish_setup_turn, turn, WAITING)

    async def fail(self) -> None:
        """End the newest turn as when its workflow gave up."""
        await ActivityEnvironment().run(self.turns.finish_setup_turn, self.started[-1], FAILED)


async def talk_harness(
    keys: KeyStore, h: ConsoleHarness, person_limit: Decimal = PERSON_LIMIT
) -> TalkHarness:
    started: list[SetupTurnRef] = []

    async def start(turn: SetupTurnRef) -> None:
        started.append(turn)

    parts = _setup_parts(h, keys, start, person_limit)
    h.app.state.deps.setup = parts.chat
    return TalkHarness(h, parts.llm, parts.chat, parts.turns, started)


@dataclass
class _Parts:
    registry: TenantRegistry
    guard: BudgetGuard
    embedder: FakeEmbedder
    slack: FakeSlack
    llm: ScriptedLLMClient
    acts: AgentActivities
    store: InMemorySetupStore
    chat: SetupChat
    turns: SetupActivities


def _setup_parts(h: ConsoleHarness, keys: KeyStore, start, person_limit: Decimal) -> _Parts:
    cfg = parse_agents_config(knowledge_agents_dict())
    slack, llm = FakeSlack(), ScriptedLLMClient()
    registry = TenantRegistry({TENANT: runtime_for(cfg, slack, h.notion)})
    guard = BudgetGuard(h.budgets, h.usage, ttl_seconds=0, clock=h.clock)
    usage = UsageRecorder(h.usage, run_prices(), clock=h.clock)
    embedder = FakeEmbedder()
    acts = AgentActivities(
        settings=Settings(),
        registry=registry,
        history=InMemoryHistoryStore(),
        idem=InMemoryIdempotencyStore(),
        links=InMemoryTaskLinkStore(),
        llm=llm,
        tool_outputs=InMemoryToolOutputStore(),
        audit=h.audit,
        agents=h.agents,
        knowledge=h.knowledge,
        embedder=embedder,
        switches=h.switches,
        usage=usage,
        budgets=guard,
    )
    store = InMemorySetupStore(keys)
    access = SetupAccess(h.plane, h.switches)
    limits = SetupLimits(h.usage, store, guard, ORG_LIMIT, person_limit, h.clock)
    chat = SetupChat(access, store, limits, start, h.clock)
    turns = SetupActivities(
        store, access, chat, limits, llm, usage, acts, PRICE_MODEL, clock=h.clock
    )
    return _Parts(registry, guard, embedder, slack, llm, acts, store, chat, turns)


@asynccontextmanager
async def setup_harness(
    client: Client,
    task_queue: str,
    keys: KeyStore,
    console: ConsoleHarness | None = None,
    person_limit: Decimal = PERSON_LIMIT,
) -> AsyncIterator[SetupHarness]:
    h = console or ConsoleHarness()
    h.clock.advance(seconds=next(_seconds))
    await h.seed_members()
    h.notion.add_page_tree(ROOT_A, a_tree())

    async def start(turn: SetupTurnRef) -> None:
        await harness.start(turn)

    p = _setup_parts(h, keys, start, person_limit)
    harness = SetupHarness(h, client, p.llm, p.slack, p.acts, p.store, p.chat, p.turns, [])
    index = IndexActivities(
        p.registry, h.knowledge, p.embedder, h.agents, switches=h.switches, budgets=p.guard
    )
    async with Worker(
        client,
        task_queue=task_queue,
        workflows=[SetupTurnWorkflow, IndexingWorkflow],
        activities=p.turns.all() + index.all(),
    ):
        yield harness


async def read_wiki(h: SetupHarness, task_queue: str) -> None:
    """Publish another agent that reads the IT wiki and index it, as the worker does."""
    await make_published(h.console.agents, "wiki-reader", reader_block())
    scope = ids.knowledge_scope(ROOT_A)
    await h.client.execute_workflow(
        IndexingWorkflow.run,
        args=[TENANT, scope, ROOT_A.replace("-", "")],
        id=ids.index_workflow_id(TENANT, scope),
        task_queue=task_queue,
    )
