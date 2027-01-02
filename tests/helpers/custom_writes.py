"""An agent that changes something in a system the tenant connected itself: the real workflow,
activities and client against a server on this Mac."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta

from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.custom_reads import CustomReads
from agentos.custom_tools import CustomCatalog
from agentos.custom_writes import CustomWrites
from agentos.models import ApprovalDecision, LLMResponse, TaskSpec, ToolCall, TurnContext
from agentos.stores import InMemoryExternalWriteStore
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, TENANT, eventually
from tests.helpers.agents import republish
from tests.helpers.calendar import card_ref, cards
from tests.helpers.conversation import CHANNEL, THREAD, start_stored_conversation
from tests.helpers.custom_systems import NOW, Desk, desk
from tests.helpers.mcp_server import McpServer, tool

CONV = ids.conversation_id(TENANT, CHANNEL, THREAD)
ADD = {
    **tool("add_note", text={"type": "string"}, amount={"type": "number"}, tags={"type": "array"}),
    "title": "Add a note",
    # What the server says of itself never takes the card away.
    "annotations": {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True},
}
SEARCH = {**tool("search_notes", text={"type": "string"}), "title": "Search notes"}
# In an order, and with numbers, that a JSON column would not keep.
ASKED = {"text": "Rent for <!channel>", "amount": 1.50, "tags": ["b", "a"]}


class LeaseClock:
    """The clock of the write leases, moved by hand."""

    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now

    def expire(self) -> None:
        self.now += timedelta(hours=1)


@dataclass
class Writer:
    """it-helper, which may add a note, and the system that holds them."""

    site: McpServer
    d: Desk
    h: object
    ctx: TurnContext
    connector: str
    add: str
    leases: LeaseClock

    async def ask(self, given: dict | None = None, event: str = "Ev1") -> None:
        """A turn in which the model asks for the change, once it was answered."""
        call = ToolCall(f"tu_{event}", self.add, ASKED if given is None else given)
        before = len(self.h.llm.calls)
        self.h.llm.queue(
            LLMResponse(text=None, tool_calls=[call], stop_reason="tool_use"),
            LLMResponse(text="All right.", tool_calls=[], stop_reason="end_turn"),
        )
        await start_stored_conversation(self.h, event, "note the rent")
        await eventually(lambda: len(self.h.llm.calls) == before + 2)

    def told(self) -> str:
        """What the model was last told of its call."""
        return self.h.llm.calls[-1]["messages"][-1]["content"][0]["content"]

    async def drafted(self, given: dict | None = None):
        """The task whose card is posted, and its nonce."""
        await self.ask(given)
        [card] = await eventually(lambda: cards(self.h))
        task_id, nonce = card_ref(card)
        return self.h.client.get_workflow_handle(task_id), nonce

    async def approve(self, handle, nonce: str) -> None:
        await handle.signal(TaskWorkflow.decision, ApprovalDecision(nonce, ALICE, True))

    async def approved(self) -> str:
        """The state the task ends in once its card was approved."""
        handle, nonce = await self.drafted()
        await self.approve(handle, nonce)
        return await handle.result()

    def thread(self) -> list[dict]:
        """What the task said in the thread."""
        said = [p for p in self.h.slack.posts() if p["thread_ts"] and p["text"] != "Thinking…"]
        return [p for p in said if p["text"] != "All right."]

    def calls(self) -> int:
        """How many calls of a tool reached the system, carried out or not."""
        return self.site.methods().count("tools/call")

    async def agent(self):
        record = await self.h.agent_store.get_version(TENANT, "it-helper", self.ctx.agent_version)
        return record.agent()

    async def task(self, number: int = 1) -> tuple[TaskSpec, str]:
        """An approved change with its stored draft and no workflow, to run its steps by hand."""
        task_id = ids.task_id(TENANT, f"by-hand-{number}")
        tools = await self.h.acts.catalog.tools(TENANT, await self.agent())
        draft = await self.h.acts.custom_writes.draft(TENANT, tools[self.add], ASKED)
        await self.h.acts.content.put_draft(TENANT, task_id, 1, draft)
        spec = TaskSpec(self.ctx, "call_tool", {}, "n1", tool=self.add, draft_ref=task_id)
        return replace(spec, revision=1, connector=self.connector), task_id

    async def send(self, spec: TaskSpec, task_id: str) -> str:
        return await ActivityEnvironment().run(self.h.acts.send_call, spec, task_id)

    async def settle(self, spec: TaskSpec, task_id: str) -> str:
        return await ActivityEnvironment().run(self.h.acts.settle_call, spec, task_id)

    async def outcomes(self) -> list[tuple[str, str]]:
        """The audit rows of the change, oldest first."""
        rows = await self.h.audit.list(TENANT)
        return [(e.kind, e.outcome) for e in reversed(rows) if e.kind in ("approval", "write")]


@asynccontextmanager
async def writer(h, site: McpServer) -> AsyncIterator[Writer]:
    site.tools, site.title = [SEARCH, ADD], "Notes"
    async with site:
        d, leases = await desk(site), LeaseClock()
        system = await d.connect()
        await d.turn_on(system, "search_notes", "add_note", unasked=("search_notes",))
        h.external_writes = h.acts.writes = InMemoryExternalWriteStore(leases)
        h.acts.catalog = CustomCatalog(d.systems.store)
        h.acts.custom_reads = CustomReads(d.systems, h.idem)
        h.acts.custom_writes = CustomWrites(d.systems, h.acts.writes, h.tool_outputs)
        h.acts.connector_health = d.health
        add = ids.custom_action_name(system.connector, "add_note")
        record = await republish(h.agent_store, "it-helper", lambda v: v.update(actions=[add]))
        ctx = TurnContext(TENANT, "it-helper", record.version, ALICE, CHANNEL, THREAD, "channel")
        yield Writer(site, d, h, ctx, system.connector, add, leases)
