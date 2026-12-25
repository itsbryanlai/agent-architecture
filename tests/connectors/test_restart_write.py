"""The README's restart demo, automated: ask in Slack, approve, kill the worker mid-write, start
another, get one item and the follow-up.

This test starts its own Temporal server and workers (a worker restart cannot share the
harness's), and it needs the time-skipping server.
"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agentos.activities import AgentActivities
from agentos.agent_store import seeded_agent_store
from agentos.audit import InMemoryAuditStore
from agentos.config import TASK_QUEUE, Settings, parse_agents_config
from agentos.content_store import InMemoryContentStore
from agentos.llm import ScriptedLLMClient
from agentos.slack_client import FakeSlack
from agentos.stores import (
    InMemoryExternalWriteStore,
    InMemoryHistoryStore,
    InMemoryIdempotencyStore,
    InMemoryTaskLinkStore,
    InMemoryToolOutputStore,
)
from agentos.tasks import InMemoryTaskStore
from agentos.tenants import TenantRegistry, runtime_for
from agentos.workflows.conversation import ConversationWorkflow
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, BOB, DB_ID, TENANT, agents_dict, eventually, make_fake_notion
from tests.helpers.live_gateway import THREAD, Gateway, answer, card_value, create, tool_turn
from tests.helpers.tasks import wait_state


def new_worker(h) -> Worker:
    """A worker process: fresh activities over the stores that outlive it."""
    h.acts = AgentActivities(
        settings=Settings(),
        registry=TenantRegistry({TENANT: runtime_for(h.agents, h.slack, h.notion)}),
        llm=h.llm,
        agents=h.agent_store,
        **h.stores,
    )
    return Worker(
        h.client,
        task_queue=TASK_QUEUE,
        workflows=[ConversationWorkflow, TaskWorkflow],
        activities=h.acts.all(),
        # No sticky queue: a task for a stopped worker must not wait for a sticky timeout.
        max_cached_workflows=0,
    )


async def test_a_request_approved_in_slack_survives_a_worker_killed_mid_write():
    """Fails if a restart after the Notion write files the item twice or loses the follow-up."""
    skew = {"by": timedelta(0)}  # moves the store's clock, to run out the dead worker's lease
    agents = parse_agents_config(agents_dict())
    # Own Temporal server, not the session's: the test kills and restarts the worker and must own the server's history.
    env = await WorkflowEnvironment.start_time_skipping()
    h = SimpleNamespace(
        client=env.client,
        agents=agents,
        agent_store=seeded_agent_store(agents),
        slack=FakeSlack(emails={ALICE: "alice@example.com", BOB: "bob@example.com"}),
        notion=make_fake_notion(),
        llm=ScriptedLLMClient([tool_turn(create("tu_1")), answer("Sent you a card.")]),
        stores={
            "history": InMemoryHistoryStore(),
            "idem": InMemoryIdempotencyStore(),
            "links": InMemoryTaskLinkStore(),
            "tool_outputs": InMemoryToolOutputStore(),
            "audit": InMemoryAuditStore(),
            "content": InMemoryContentStore(),
            "tasks": InMemoryTaskStore(),
            "external_writes": InMemoryExternalWriteStore(
                clock=lambda: datetime.now(UTC) + skew["by"]
            ),
        },
    )
    hang = h.notion.hang_after_write()
    try:
        async with new_worker(h):
            gateway = Gateway(h)
            await gateway.say("My monitor flickers, please file a request.")
            await eventually(lambda: [p for p in h.slack.posts() if p["blocks"]], timeout=20)
            value = card_value(h)
            task = h.client.get_workflow_handle(value["task_id"])
            await wait_state(task, "awaiting_approval")
            assert h.notion.all_pages(DB_ID) == []
            assert (await gateway.click("task_approve", value)).status_code == 200
            await hang.reached.wait()
            # The worker stops with the page created in Notion and the activity unfinished.
        assert len(h.notion.all_pages(DB_ID)) == 1
        skew["by"] = timedelta(minutes=5)

        async with new_worker(h):
            await env.sleep(timedelta(minutes=5))
            await wait_state(task, "watching")
            [page] = h.notion.all_pages(DB_ID)
            h.notion.set_status(page["id"], "Status", "Done")
            await env.sleep(timedelta(minutes=15))
            assert await task.result() == "done"

        assert len(h.notion.all_pages(DB_ID)) == 1
        in_thread = [p["text"] for p in h.slack.posts() if p["thread_ts"] == THREAD]
        assert len([t for t in in_thread if "Filed: New monitor" in t]) == 1
        assert len([t for t in in_thread if "was marked Done" in t]) == 1
    finally:
        hang.release()
        await env.shutdown()
