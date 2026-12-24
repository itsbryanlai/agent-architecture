"""A task the user was told is in hand ends with a message, not silently.

While watching, a transient Notion failure keeps the task watching; a
non-retryable one (404, item moved out of the grant) or a trashed item posts one
"stopped watching" line and ends. In the approval phase a terminal failure
posts one failure line and ends cleanly. The watch poll carries only IDs.
"""

import asyncio
import uuid
from dataclasses import replace
from datetime import timedelta

import httpx
import pytest
from notion_client.errors import APIResponseError

from agentos import ids
from agentos.agent_health import UNAVAILABLE, AgentHealthChecker, refresh_health_once
from agentos.config import TASK_QUEUE
from agentos.connectors.notion import FakeNotFound, normalize_id
from agentos.members import InMemoryMemberStore
from agentos.models import ApprovalDecision, EditRequest, TaskSpec, TurnContext
from agentos.usage import utcnow
from agentos.workflows.task import TaskWorkflow
from tests.conftest import ALICE, DB_ID, TENANT, eventually
from tests.helpers.agents import republish

NONCE = "n-1"
SECRET = "details-that-must-not-reach-history"


def _spec(version: int = 1) -> TaskSpec:
    ctx = TurnContext(
        TENANT, "it-helper", version, ALICE, "C_GENERAL", "1700000000.000100", "channel"
    )
    payload = {"title": "New monitor", "details": SECRET, "database_id": DB_ID}
    return TaskSpec(ctx, "create_item", payload, NONCE)


async def _start(h, version: int = 1):
    handle = await h.client.start_workflow(
        TaskWorkflow.run,
        _spec(version),
        id=ids.task_id(TENANT, str(uuid.uuid4())),
        task_queue=TASK_QUEUE,
    )
    await _state(handle, "awaiting_approval")
    return handle


async def _state(handle, expected: str):
    async def check():
        return await handle.query(TaskWorkflow.state) == expected

    await eventually(check, timeout=20)


async def _watching(h, version: int = 1):
    handle = await _start(h, version)
    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))
    await _state(handle, "watching")
    return handle, h.notion.all_pages(DB_ID)[0]["id"]


def _thread(h, needle: str):
    return [p for p in h.slack.posts() if p["thread_ts"] and needle in p["text"]]


def _fail(obj, name: str, error: Exception, times: int | None = None):
    """Make ``obj.name`` raise ``error`` (``times`` times, or always)."""
    original = getattr(obj, name)
    state = {"left": times}

    async def wrapper(*args, **kwargs):
        if state["left"] is None or state["left"] > 0:
            if state["left"] is not None:
                state["left"] -= 1
            raise error
        return await original(*args, **kwargs)

    setattr(obj, name, wrapper)


# --- watching ---------------------------------------------------------------------


async def test_transient_notion_failure_keeps_watching(harness):
    h = harness
    handle, page_id = await _watching(h)
    _fail(h.notion, "retrieve_page", TimeoutError("notion is down"), times=12)

    await h.wf_env.sleep(timedelta(minutes=16))  # first poll fails past its retry budget
    assert await handle.query(TaskWorkflow.state) == "watching"
    assert _thread(h, "stopped watching") == []

    h.notion.set_status(page_id, "Status", "Done")
    await h.wf_env.sleep(timedelta(hours=1))

    assert await handle.result() == "done"
    assert len(_thread(h, "was marked Done")) == 1


async def test_non_retryable_failure_stops_watching_with_one_line(harness):
    h = harness
    handle, _ = await _watching(h)
    _fail(h.notion, "retrieve_page", FakeNotFound("moved out of the grant"))

    await h.wf_env.sleep(timedelta(minutes=16))

    await _state(handle, "done")
    [line] = _thread(h, "stopped watching")
    assert "New monitor" in line["text"]


async def test_trashed_item_stops_watching(harness):
    h = harness
    handle, page_id = await _watching(h)
    h.notion.databases[normalize_id(DB_ID)][page_id]["in_trash"] = True

    await h.wf_env.sleep(timedelta(minutes=16))

    await _state(handle, "done")  # well before the 30-day watch limit
    assert len(_thread(h, "stopped watching")) == 1


async def test_watch_poll_sends_ids_not_details(harness):
    h = harness
    handle, _ = await _watching(h)
    await h.wf_env.sleep(timedelta(minutes=50))

    polls = []
    async for event in handle.fetch_history_events():
        attrs = event.activity_task_scheduled_event_attributes
        if attrs.activity_type.name == "get_notion_item":
            polls.append(b"".join(p.data for p in attrs.input.payloads))
    assert len(polls) >= 3
    assert all(SECRET.encode() not in raw for raw in polls)


@pytest.mark.parametrize("database", ["unreadable", "readable"])
async def test_a_not_found_item_is_gone_only_when_its_database_can_be_read(harness, database):
    """Fails if a connection that lost the database ends the watch as though the item were
    deleted, leaves the agent available, or a deleted item keeps being watched."""
    h = harness
    handle, _ = await _watching(h)
    checker = AgentHealthChecker(
        h.acts.registry,
        h.agent_store,
        h.acts.health,
        h.audit,
        h.idem,
        InMemoryMemberStore(),
    )
    await checker.check_tenant(TENANT, await h.agent_store.published_all(TENANT))
    reads = h.notion.retrieve_page, h.notion.retrieve_schema
    page_id = h.notion.all_pages(DB_ID)[0]["id"]
    _fail(h.notion, "retrieve_page", FakeNotFound("page"))
    if database == "unreadable":
        _fail(h.notion, "retrieve_schema", FakeNotFound("database"))

    await h.wf_env.sleep(timedelta(minutes=16))

    if database == "readable":
        await _state(handle, "done")
        assert len(_thread(h, "stopped watching")) == 1
        return
    async for event in handle.fetch_history_events():
        if event.HasField("activity_task_failed_event_attributes"):
            break
    else:
        pytest.fail("no poll failed")
    assert await handle.query(TaskWorkflow.state) == "watching"
    await refresh_health_once(checker, h.acts.registry, h.agent_store, h.acts.health, utcnow())
    assert (await h.acts.health.get(TENANT, "it-helper")).status == UNAVAILABLE

    h.notion.retrieve_page, h.notion.retrieve_schema = reads
    await checker.check_tenant(TENANT, await h.agent_store.published_all(TENANT))
    h.notion.set_status(page_id, "Status", "Done")
    await h.wf_env.sleep(timedelta(hours=1))

    assert await handle.result() == "done"
    assert len(_thread(h, "was marked Done")) == 1
    assert _thread(h, "stopped watching") == []


@pytest.mark.parametrize(
    ("ending", "listed"),
    [("unreadable", "untracked"), ("watch-limit", "untracked"), ("done", "done")],
)
async def test_a_watch_that_ends_without_the_item_done_is_listed_untracked(harness, ending, listed):
    """Fails if a watch that gave up is listed as done, or a finished item as untracked."""
    h = harness
    await republish(h.agent_store, "it-helper", lambda d: d.update(follow_up={"max_watch_days": 1}))
    handle, page_id = await _watching(h, version=2)
    if ending == "unreadable":
        _fail(h.notion, "retrieve_page", FakeNotFound("page"))
    elif ending == "done":
        h.notion.set_status(page_id, "Status", "Done")

    await h.wf_env.sleep(timedelta(days=1, minutes=16))

    assert await handle.result() == "done"
    assert (await h.acts.tasks.get(TENANT, handle.id)).state == listed


def _refuse_token(h):
    """Every page read answers 401, as for a revoked token. Returns the reconnect."""
    original = h.notion.retrieve_page
    error = APIResponseError("unauthorized", 401, "token invalid", httpx.Headers(), "", None, None)
    _fail(h.notion, "retrieve_page", error)
    return lambda: setattr(h.notion, "retrieve_page", original)


def _disconnect(h):
    """The tenant has no Notion client, as after Disconnect. Returns the reconnect."""
    runtime = h.acts.registry.get(TENANT)
    h.acts.registry.set(TENANT, replace(runtime, notion_api=None))
    return lambda: h.acts.registry.set(TENANT, runtime)


@pytest.mark.parametrize("lose", [_refuse_token, _disconnect], ids=["token-refused", "no-token"])
async def test_a_lost_notion_connection_keeps_watching_until_access_returns(harness, lose):
    """Fails if a refused or removed Notion token ends an open request's watch, so that
    reconnecting Notion never tells the requester it was done."""
    h = harness
    handle, page_id = await _watching(h)
    reconnect = lose(h)

    await h.wf_env.sleep(timedelta(minutes=16))
    # Settle: a poll has used up its retries, so the workflow has decided what that means.
    async for event in handle.fetch_history_events():
        if event.HasField("activity_task_failed_event_attributes"):
            break
    else:
        pytest.fail("no poll failed")
    assert await handle.query(TaskWorkflow.state) == "watching"
    assert _thread(h, "stopped watching") == []

    reconnect()
    h.notion.set_status(page_id, "Status", "Done")
    await h.wf_env.sleep(timedelta(hours=1))

    assert await handle.result() == "done"
    assert len(_thread(h, "was marked Done")) == 1


# --- approval phase ---------------------------------------------------------------


async def test_card_failure_posts_one_failure_line_and_ends(harness):
    h = harness
    _fail(h.slack, "open_dm", RuntimeError("slack is down"))
    handle = await h.client.start_workflow(
        TaskWorkflow.run, _spec(), id=ids.task_id(TENANT, str(uuid.uuid4())), task_queue=TASK_QUEUE
    )

    assert await handle.result() == "failed"
    [line] = _thread(h, "couldn't")
    assert "New monitor" in line["text"]
    assert [p for p in h.slack.posts() if p["blocks"]] == []


async def test_refresh_failure_posts_one_failure_line_and_ends(harness):
    h = harness
    handle = await _start(h)
    _fail(h.slack, "update_message", RuntimeError("slack is down"))

    await handle.signal(
        TaskWorkflow.edit, EditRequest(NONCE, ALICE, {"title": "Edited", "details": "d"})
    )

    assert await handle.result() == "failed"
    assert len(_thread(h, "couldn't")) == 1
    assert h.notion.count("create_page") == 0


async def test_card_update_failure_does_not_stop_a_cancel(harness):
    h = harness
    handle = await _start(h)
    _fail(h.slack, "update_message", RuntimeError("slack is down"))

    await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, False))

    assert await handle.result() == "cancelled"


async def test_reminder_failure_does_not_stop_the_wait(harness):
    h = harness
    handle = await _start(h)
    _fail(h.slack, "post_message", RuntimeError("slack is down"))
    _fail(h.slack, "update_message", RuntimeError("slack is down"))

    assert await handle.result() == "expired"


# --- uninstalled tenant -------------------------------------------------------------


def _uninstall(h):
    """The runtime stops serving the tenant and reports it disabled, as the sync does."""
    h.acts.registry.remove(TENANT)
    h.acts.registry.set_disabled({TENANT})


async def test_submit_on_an_uninstalled_tenant_ends_cleanly(harness):
    """Fails if a Submit after the uninstall retries, writes to Notion, posts to Slack or
    leaves the task's end unrecorded."""
    h = harness
    handle = await _start(h)
    posts_before = len(h.slack.posts())
    _uninstall(h)

    # No virtual time may pass on its own: a retry's backoff timer would never fire,
    # so the result arriving proves the end took no retry.
    with h.wf_env.auto_time_skipping_disabled():
        await handle.signal(TaskWorkflow.decision, ApprovalDecision(NONCE, ALICE, True))
        assert await asyncio.wait_for(handle.result(), timeout=10) == "cancelled"

    assert len(h.slack.posts()) == posts_before
    assert h.slack.updates() == []
    assert h.notion.count("create_page") == 0
    row = await h.acts.tasks.get(TENANT, handle.id)
    assert row.state == "cancelled"


async def test_watch_on_an_uninstalled_tenant_ends_cleanly(harness):
    """Fails if a watch after the uninstall keeps polling, reads Notion, posts to Slack or
    leaves the task's end unrecorded."""
    h = harness
    handle, _ = await _watching(h)
    posts_before = len(h.slack.posts())
    updates_before = len(h.slack.updates())
    polls_before = h.notion.count("retrieve_page")
    _uninstall(h)

    with h.wf_env.auto_time_skipping_disabled():
        await h.wf_env.sleep(timedelta(minutes=16))  # the next poll lands
        await _state(handle, "cancelled")

    assert await handle.result() == "cancelled"
    assert len(h.slack.posts()) == posts_before
    assert len(h.slack.updates()) == updates_before
    assert h.notion.count("retrieve_page") == polls_before
    row = await h.acts.tasks.get(TENANT, handle.id)
    assert row.state == "cancelled"


@pytest.fixture(autouse=True)
def _quiet_workflow_logs(caplog):
    caplog.set_level("ERROR", logger="temporalio.workflow")
    caplog.set_level("ERROR", logger="temporalio.activity")
