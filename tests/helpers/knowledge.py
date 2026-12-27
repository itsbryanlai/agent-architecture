"""Helpers that index a fake Notion tree and run knowledge-search conversations."""

from temporalio.client import (
    ScheduleAlreadyRunningError,
    WorkflowExecutionStatus,
    WorkflowFailureError,
)
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.config import TASK_QUEUE
from agentos.models import (
    ConversationRef,
    InboundMessage,
    LLMResponse,
    ToolCall,
    TurnContext,
)
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.indexing import IndexingWorkflow
from tests.conftest import (
    ALICE,
    ROOT_A,
    ROOT_B,
    TENANT,
)

SCOPE_A = ids.knowledge_scope(ROOT_A)


SCOPE_B = ids.knowledge_scope(ROOT_B)


CHANNEL = "C_GENERAL"


def plain(page_id: str) -> str:
    return page_id.replace("-", "")


async def index(h, scope, root):
    return await h.client.execute_workflow(
        IndexingWorkflow.run,
        args=[TENANT, scope, plain(root)],
        id=ids.index_workflow_id(TENANT, scope),
        task_queue=TASK_QUEUE,
    )


async def index_both(h):
    await index(h, SCOPE_A, ROOT_A)
    await index(h, SCOPE_B, ROOT_B)


def turn_ctx(agent_id: str) -> TurnContext:
    return TurnContext(
        tenant_id=TENANT,
        agent_id=agent_id,
        agent_version=1,
        requester_user_id=ALICE,
        channel=CHANNEL,
        thread_ts="1.1",
        channel_kind="channel",
    )


async def search(h, agent_id: str, query: str, first_marker: int = 1):
    """Run search_knowledge as an activity; return (output text, result)."""
    # Stored tool output is first-write-wins per tool_use_id, so each search gets its own.
    tool_id = f"tu_s{len(h.tool_outputs.outputs)}"
    call = ToolCall(id=tool_id, name="search_knowledge", input={"query": query})
    result = await ActivityEnvironment().run(
        h.acts.run_read_tool, turn_ctx(agent_id), f"conv-{agent_id}", call, first_marker
    )
    stored = await h.tool_outputs.get_many(TENANT, f"conv-{agent_id}", [tool_id])
    return stored[tool_id][0], result


async def converse(h, agent_id: str, thread: str, text: str = "hello"):
    msg = InboundMessage(f"Ev-{thread}", ALICE, text, CHANNEL, thread, "channel")
    return await h.client.start_workflow(
        ConversationWorkflow.run,
        ConversationRef(TENANT, agent_id, CHANNEL, thread),
        id=ids.conversation_id(TENANT, CHANNEL, thread),
        task_queue=TASK_QUEUE,
        start_signal="message",
        start_signal_args=[msg],
    )


async def converse_stored(h, agent_id: str, thread: str, text: str = "hello"):
    """``converse`` with the text left in the content store, the shape a message has now."""
    event_id = f"Ev-{thread}"
    await h.acts.content.put_inbound(
        TENANT,
        event_id,
        {
            "kind": "message",
            "agent_id": agent_id,
            "user_id": ALICE,
            "text": text,
            "channel": CHANNEL,
            "thread_ts": thread,
            "channel_kind": "channel",
        },
    )
    msg = InboundMessage(event_id, ALICE, "", CHANNEL, thread, "channel", text_stored=True)
    return await h.client.start_workflow(
        ConversationWorkflow.run,
        ConversationRef(TENANT, agent_id, CHANNEL, thread),
        id=ids.conversation_id(TENANT, CHANNEL, thread),
        task_queue=TASK_QUEUE,
        start_signal="message",
        start_signal_args=[msg],
    )


def call(tool_id: str, query: str) -> ToolCall:
    return ToolCall(id=tool_id, name="search_knowledge", input={"query": query})


def tool_turn(*calls: ToolCall) -> LLMResponse:
    return LLMResponse(text=None, tool_calls=list(calls), stop_reason="tool_use")


def answer(text: str) -> LLMResponse:
    return LLMResponse(text=text, tool_calls=[], stop_reason="end_turn")


class FakeScheduleHandle:
    def __init__(self, client, schedule_id):
        self.client, self.id = client, schedule_id

    async def update(self, updater):
        self.client.schedules[self.id] = updater(None).schedule
        self.client.log.append(("update", self.id))

    async def trigger(self, overlap=None):
        self.client.log.append(("trigger", self.id))

    async def delete(self):
        del self.client.schedules[self.id]
        self.client.log.append(("delete", self.id))


class FakeRunClient:
    """Temporal's side of the reading step: a start of a running ID reuses that run (as
    ``USE_EXISTING`` does), and a test says how each run ends."""

    def __init__(self):
        self.started: list[str] = []
        self.runs: dict[str, tuple[WorkflowExecutionStatus, object]] = {}

    async def start_workflow(self, _run, *, args, id, task_queue, id_conflict_policy):
        running = WorkflowExecutionStatus.RUNNING
        if self.runs.get(id, (None, None))[0] != running:
            self.runs[id] = (running, None)
            self.started.append(id)

    def end(self, workflow_id, status, outcome=None):
        self.runs[workflow_id] = (status, outcome)

    def get_workflow_handle(self, workflow_id):
        return FakeRunHandle(self, workflow_id)

    def get_workflow_handle_for(self, _run, workflow_id, run_id=None):
        return FakeRunHandle(self, workflow_id)


class FakeRunHandle:
    def __init__(self, client, workflow_id):
        self.client, self.id = client, workflow_id

    async def describe(self):
        if self.id not in self.client.runs:
            raise RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b"")
        status = self.client.runs[self.id][0]
        return type("Description", (), {"status": status, "run_id": "r1"})()

    async def result(self):
        status, outcome = self.client.runs[self.id]
        if status == WorkflowExecutionStatus.FAILED:
            raise WorkflowFailureError(cause=ApplicationError("no text", type=outcome))
        return outcome


class FakeScheduleClient:
    """Stands in for the Temporal client: the time-skipping test server does not
    implement the schedule listing call, so apply_schedules runs against this.
    Create fails when the schedule exists, as Temporal's does; update replaces it."""

    def __init__(self, existing=()):
        self.schedules = {i: None for i in existing}
        self.log: list[tuple[str, str]] = []
        self.listings = 0  # how often everything was listed

    async def list_schedules(self):
        self.listings += 1

        async def gen():
            for schedule_id in list(self.schedules):
                yield type("S", (), {"id": schedule_id})()

        return gen()

    async def create_schedule(self, schedule_id, schedule):
        if schedule_id in self.schedules:
            raise ScheduleAlreadyRunningError()
        self.schedules[schedule_id] = schedule
        self.log.append(("create", schedule_id))

    def get_schedule_handle(self, schedule_id):
        return FakeScheduleHandle(self, schedule_id)
