import json
from datetime import UTC, datetime

import pytest

from agentos.approval_policy import NO_APPROVAL
from agentos.models import LLMResponse, ToolCall
from agentos.switches import WRITES
from agentos.workflows.conversation import ConversationWorkflow
from tests.conftest import ALICE, BOB, DB_ID, TENANT, eventually, title_prop
from tests.helpers.agents import republish
from tests.helpers.conversation import (
    CHANNEL,
    inbound,
    placeholders,
    start_conversation,
    start_stored_conversation,
)
from tests.helpers.drive import DRIVE_SECTION, grant_section
from tests.helpers.tasks import seed_filing


async def test_text_reply_and_duplicate_event_dropped(harness):
    h = harness
    h.llm.queue(LLMResponse(text="Hi there", tool_calls=[], stop_reason="end_turn"))

    handle = await start_conversation(h, inbound("Ev1"))
    await handle.signal(ConversationWorkflow.message, inbound("Ev1"))

    # Settle point: a later message and its reply; then the duplicate would show.
    h.llm.queue(LLMResponse(text="Second", tool_calls=[], stop_reason="end_turn"))
    await handle.signal(ConversationWorkflow.message, inbound("Ev1b", "again"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    assert len(placeholders(h)) == 2
    assert len(h.slack.updates()) == 2
    update = h.slack.updates()[0]
    assert update["text"] == "Hi there"
    assert update["ts"] == placeholders(h)[0]["ts"]
    assert len(h.llm.calls) == 2


async def test_read_tool_round_trip(harness):
    h = harness
    h.notion.add_page(DB_ID, {"Name": title_prop("Laptop battery swelling")})
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[ToolCall(id="tu_1", name="search_items", input={"query": "laptop"})],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Found one request.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_conversation(h, inbound("Ev2", "any laptop requests?"))
    await eventually(lambda: h.slack.updates())

    assert len(h.llm.calls) == 2
    second = h.llm.calls[1]["messages"]
    assert second[-2]["role"] == "assistant"
    assert second[-2]["content"][0]["type"] == "tool_use"
    last = second[-1]
    assert last["role"] == "user"
    result = last["content"][0]
    assert result["type"] == "tool_result"
    assert result["tool_use_id"] == "tu_1"
    assert "Laptop battery swelling" in result["content"]
    assert h.slack.updates()[0]["text"] == "Found one request."


async def test_create_item_starts_task_and_dms_card(harness):
    h = harness
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[
                ToolCall(
                    id="tu_c",
                    name="create_item",
                    input={"title": "New monitor", "details": "Mine flickers."},
                )
            ],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Sent you an approval card.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_conversation(h, inbound("Ev3", "please order me a monitor"))
    await eventually(lambda: h.slack.updates())

    cards = await eventually(lambda: [p for p in h.slack.posts() if p["blocks"]])
    card = cards[0]
    assert card["channel"] == f"D-{ALICE}"  # the requester's DM
    assert card["channel"] != CHANNEL
    assert card["thread_ts"] is None

    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    value = json.loads(actions["elements"][0]["value"])
    assert value["task_id"].startswith(f"{TENANT}:task:")

    task = h.client.get_workflow_handle(value["task_id"])
    await eventually(lambda: _state_is(task, "awaiting_approval"))

    tool_result = h.llm.calls[1]["messages"][-1]["content"][0]
    assert tool_result["tool_use_id"] == "tu_c"
    assert "Nothing is filed until they click Submit" in tool_result["content"]
    assert h.notion.count("create_page") == 0


CARD = f"sent <@{ALICE}> an approval card"
NO_CARD = "nobody needs to approve"
UNKNOWN = "You do not know which"


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("request", CARD),
        ("comment, default policy", CARD),
        ("comment on own item, approval off", NO_CARD),
        ("comment on own item, approval off, somebody else must approve", CARD),
        ("comment on own item, approval off, nobody else can approve", UNKNOWN),
        ("comment on another's item, approval off", CARD),
        ("comment on an item that cannot be resolved, approval off", UNKNOWN),
        ("comment on an item that cannot be resolved, default policy", UNKNOWN),
        ("suggested edit, approval off", NO_CARD),
        ("suggested edit, approval off, writes off", UNKNOWN),
    ],
    ids=[
        "request",
        "default",
        "own",
        "own-second-approver",
        "own-no-able-approver",
        "not-mine",
        "unresolved",
        "unresolved-default",
        "suggest-off",
        "suggest-off-writes-off",
    ],
)
async def test_the_model_is_told_whether_a_drafted_write_needs_approval(dharness, case, expected):
    """Fails if the model is told a card was sent for a write that runs without one, is told
    nobody needs to approve a write that shows a card, is told of a card or a write that
    cannot follow, or is not told that a write waiting for its card does not exist yet."""
    h = dharness
    page = h.notion.add_page(DB_ID, {"Name": title_prop("Laptop")})
    tool, args = "add_comment", {"item": page["id"], "comment": "Any update?"}
    if case == "request":
        tool, args = "create_item", {"title": "New monitor", "details": "Mine flickers."}
    elif case.startswith("suggested edit"):
        await republish(h.agent_store, "it-helper", lambda d: d.update(actions=["suggest_edit"]))
        await grant_section(h)
        await h.acts.policies.set(TENANT, "suggest_edit", NO_APPROVAL)
        tool, args = "suggest_edit", {"section": DRIVE_SECTION, "text": "The VPN is back up."}
        if case.endswith("writes off"):
            await h.switches.switch_off(TENANT, WRITES, "", "U_ADMIN", datetime.now(UTC))
    elif case != "comment, default policy":
        if "approval off" in case:
            await h.acts.policies.set(TENANT, "add_comment", NO_APPROVAL)
        if case.endswith(("must approve", "else can approve")):
            who = BOB if case.endswith("must approve") else ALICE
            await republish(
                h.agent_store, "it-helper", lambda d: d.update(approval={"approvers": {"*": who}})
            )
        if case.startswith("comment on own item"):
            await seed_filing(h, page["id"], ALICE)
        elif case == "comment on another's item, approval off":
            await seed_filing(h, page["id"], BOB)
        else:
            args["item"] = "00000000-0000-0000-0000-000000000000"
    h.llm.queue(
        LLMResponse(
            text=None,
            tool_calls=[ToolCall(id="tu_w", name=tool, input=args)],
            stop_reason="tool_use",
        ),
        LLMResponse(text="Done.", tool_calls=[], stop_reason="end_turn"),
    )

    await start_stored_conversation(h, "Ev1", "please do it")
    await eventually(lambda: len(h.llm.calls) == 2, timeout=20)

    told = h.llm.calls[1]["messages"][-1]["content"][0]["content"]
    assert [p for p in (CARD, NO_CARD, UNKNOWN) if p in told] == [expected]
    assert ("does not exist yet" in told) is (expected == CARD)


async def _state_is(handle, expected: str) -> bool:
    return await handle.query("state") == expected
