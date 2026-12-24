"""Helpers that start a task workflow and drive it through approval."""

import uuid
from datetime import UTC, datetime

from agentos import ids
from agentos.config import TASK_QUEUE
from agentos.connectors.notion import normalize_id
from agentos.models import ApprovalDecision, ExternalUpdate, TaskSpec, TurnContext
from agentos.tasks import TaskRecord
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, DB_ID, TENANT, eventually

NONCE = "nonce-123"


def spec() -> TaskSpec:
    ctx = TurnContext(
        tenant_id=TENANT,
        agent_id="it-helper",
        agent_version=1,
        requester_user_id=ALICE,
        channel="C_GENERAL",
        thread_ts="1700000000.000100",
        channel_kind="channel",
    )
    return TaskSpec(
        ctx=ctx,
        tool_name="create_item",
        payload={"title": "New monitor", "details": "Mine flickers.", "database_id": DB_ID},
        approval_nonce=NONCE,
    )


async def start_task(h, task_spec: TaskSpec | None = None):
    handle = await h.client.start_workflow(
        TaskWorkflow.run,
        task_spec or spec(),
        id=ids.task_id(TENANT, str(uuid.uuid4())),
        task_queue=TASK_QUEUE,
    )
    await wait_state(handle, "awaiting_approval")
    return handle


async def wait_state(handle, expected: str):
    async def check():
        return await handle.query(TaskWorkflow.state) == expected

    await eventually(check, timeout=20)


def thread_posts(h, needle: str):
    return [p for p in h.slack.posts() if p["thread_ts"] and needle in p["text"]]


async def approve(h, handle):
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))


class ClosesTaskOnLookup:
    """A task store whose thread lookup closes the task it found, then returns the row
    the lookup saw: the poke that follows finds the workflow gone, as a task that ends
    between the lookup and the poke does. Every other call goes to the store unchanged.
    """

    def __init__(self, inner, h, handle):
        self._inner = inner
        self._h = h
        self._handle = handle

    def __getattr__(self, name):
        return getattr(self._inner, name)

    async def watching_in_thread(self, tenant_id, channel, thread_ts, requester_user_id):
        row = await self._inner.watching_in_thread(tenant_id, channel, thread_ts, requester_user_id)
        if row is not None and row.task_id == self._handle.id:
            page_id = self._h.notion.all_pages(DB_ID)[0]["id"]
            self._h.notion.set_status(page_id, "Status", "Done")
            await self._handle.signal(
                TaskWorkflow.external_update,
                ExternalUpdate(page_id=page_id, source="notion_webhook"),
            )
            await self._handle.result()
        return row


async def seed_filing(h, page_id: str, requester: str):
    """The platform's record of an item filed through a task: its row and its page link."""
    task_id = ids.task_id(TENANT, str(uuid.uuid4()))
    await h.acts.tasks.record(
        TaskRecord(
            tenant_id=TENANT,
            task_id=task_id,
            requester_user_id=requester,
            agent_id="it-helper",
            title="Broken VPN",
            url="https://www.notion.so/brokenvpn",
            page_id=page_id,
            state="watching",
            last_status="To do",
            updated_at=datetime(2026, 11, 14, 12, 0, tzinfo=UTC),
            channel="C_GENERAL",
            thread_ts="1700000000.000100",
        )
    )
    await h.acts.links.link(TENANT, normalize_id(page_id), task_id)
