"""Every gate asks the catalog: a tool the agent's creator did not tick, or that does not exist,
gets through none of them, whichever source it comes from."""

from dataclasses import replace

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.connectors.base import UnknownConnector
from agentos.models import LLMResponse, TaskSpec, ToolCall, ToolCallRef, TurnContext
from tests.conftest import ALICE, DB_ID, TENANT
from tests.helpers.agents import republish
from tests.helpers.catalog import CLOSE, FILE, LOOK_UP, TenantCatalog, custom_tool, ticket_tools

CHANNEL = "C_GENERAL"
THREAD = "1700000000.000100"
CONV = ids.conversation_id(TENANT, CHANNEL, THREAD)
SEARCH_TICKETS = ids.custom_action_name("custom:ab12cd34ef", "search tickets")
GONE = "That action is no longer available."
TICKED = ["create_item", "search_items", LOOK_UP, FILE]


@pytest.fixture
async def ctx(harness):
    """it-helper with one of ours and two of the tenant's own actions ticked."""
    harness.acts.catalog = TenantCatalog(
        *ticket_tools(), custom_tool(SEARCH_TICKETS, "Search tickets")
    )
    record = await republish(harness.agent_store, "it-helper", lambda d: d.update(actions=TICKED))
    return TurnContext(TENANT, "it-helper", record.version, ALICE, CHANNEL, THREAD, "channel")


async def ask(h, ctx, *calls):
    h.llm.queue(LLMResponse(text="Hi", tool_calls=[*calls], stop_reason="end_turn"))
    return await ActivityEnvironment().run(h.acts.call_model, ctx, CONV, "Ev1:s0")


async def test_the_model_is_offered_what_is_ticked_and_nothing_else(harness, ctx):
    """Fails if a tick on a tool of the tenant's own system offers nothing, or an unticked one
    is offered."""
    await ask(harness, ctx)

    offered = {t["name"] for t in harness.llm.calls[0]["tools"]}
    assert offered - {"search_knowledge"} == {*TICKED, "my_tasks"}


@pytest.mark.parametrize(
    ("name", "tool_input", "kind", "problem"),
    [
        ("search_items", {"query": "x"}, "read", ""),
        ("add_comment", {"item": "a", "comment": "b"}, "add_comment", "comment on Notion items"),
        ("my_tasks", {}, "read", ""),
        ("made_up", {}, "", ""),
        (LOOK_UP, {}, "read", ""),
        (SEARCH_TICKETS, {}, "read", "search tickets"),
        (CLOSE, {}, "create_item", "close tickets"),
    ],
    ids=["ticked", "unticked", "helper", "unknown", "custom read", "custom unticked", "its write"],
)
async def test_a_call_is_judged_by_its_tick(harness, ctx, name, tool_input, kind, problem):
    """Fails if a call to an unticked or unknown tool reaches the workflow as one to run."""
    step = await ask(harness, ctx, ToolCall("tu_1", name, tool_input))

    [ref] = step.tool_calls
    said = f"This agent isn't set up to {problem}." if problem else ""
    assert (ref.kind, ref.problem) == (kind, said)


@pytest.mark.parametrize(
    ("name", "said"),
    [
        ("search_items", "No matching items"),
        ("my_items", "This agent isn't set up to"),
        ("my_tasks", "no "),
        ("made_up", "Unknown tool"),
        (LOOK_UP, UnknownConnector),
        (SEARCH_TICKETS, "This agent isn't set up to search tickets."),
    ],
    ids=["ticked", "unticked", "helper", "unknown", "custom ticked", "custom unticked"],
)
async def test_the_read_gate_checks_the_tick_again(harness, ctx, name, said):
    """Fails if a read the agent may not use runs because the call came that far. A ticked
    custom read gets past the gate; no connector of that name can be built yet."""
    run = harness.acts.run_read_tool(ctx, CONV, ToolCall("tu_1", name, {"query": "x"}), 1)
    if said is UnknownConnector:
        with pytest.raises(UnknownConnector):
            await run
        return
    await run

    text, _ = (await harness.tool_outputs.get_many(TENANT, CONV, ["tu_1"]))["tu_1"]
    assert said.lower() in text.lower()


WRITES = pytest.mark.parametrize(
    ("name", "refused"),
    [
        ("create_item", ""),
        ("add_comment", "This agent isn't set up to comment on Notion items."),
        ("made_up", GONE),
        (FILE, ""),
        (CLOSE, "This agent isn't set up to close tickets."),
    ],
    ids=["ticked", "unticked", "unknown", "custom ticked", "custom unticked"],
)


def drafted(name: str) -> ToolCallRef:
    """The reference of a write as a workflow may still hold it: judged fine when it was made."""
    return ToolCallRef("tu_w", name, "create_item")


@WRITES
async def test_the_draft_gate_checks_the_tick_again(harness, ctx, name, refused):
    """Fails if a write the agent may not use is drafted, or a ticked one is refused before its
    input is read."""
    await ask(harness, ctx, ToolCall("tu_w", name, {"details": "no title"}))

    outcome = await harness.acts.draft_task(ctx, CONV, drafted(name), "task-1")

    assert outcome.error == (refused or "create_item needs a non-empty 'title'.")


@WRITES
async def test_a_test_run_never_counts_a_refused_write_as_drafted(harness, ctx, name, refused):
    """Fails if a case that expects a write passes on one the agent may not make."""
    await ask(harness, ctx, ToolCall("tu_w", name, {"title": "VPN"}))
    judged = ActivityEnvironment().run(harness.acts.record_test_write, ctx, CONV, drafted(name))
    if refused:
        with pytest.raises(ApplicationError, match=refused) as err:
            await judged
        assert err.value.non_retryable
    else:
        assert (await judged).tool == name


@WRITES
async def test_the_write_gate_checks_the_tick_again(harness, ctx, name, refused):
    """Fails if an approved write runs although the agent may no longer use its tool."""
    payload = {"title": "VPN", "details": "broken", "database_id": DB_ID}
    spec = TaskSpec(ctx, "create_item", payload, "n", tool=name)

    line = await harness.acts.check_before_write(replace(spec, connector="notion"), "task-1")

    assert line == (refused or None)


async def test_a_tool_gone_since_the_tick_is_offered_to_nobody(harness, ctx):
    """Fails if an agent with a tool that no longer exists cannot answer, or still offers it."""
    harness.acts.catalog.gone(LOOK_UP, FILE)
    step = await ask(harness, ctx)

    assert step.tool_calls == []
    offered = {t["name"] for t in harness.llm.calls[0]["tools"]}
    assert offered & {LOOK_UP, FILE} == set()
