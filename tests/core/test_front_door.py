"""A front door hands a thread to a specialist, and where Slack messages land."""

import copy
import json
import logging
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from slack_sdk.signature import SignatureVerifier
from temporalio.client import WorkflowExecutionStatus

from agentos import ids
from agentos.audit import canonical_sha256
from agentos.budgets import BudgetGuard, InMemoryBudgetStore
from agentos.config import (
    ASSISTANT_ID,
    TASK_QUEUE,
    ConfigError,
    Settings,
    TenantsConfig,
    parse_agents_config,
)
from agentos.gateway.app import create_app
from agentos.models import ConversationRef, InboundMessage, ToolCall
from agentos.slack_client import SlackLookupError, SlackUser
from agentos.stores import (
    InMemoryTaskLinkStore,
)
from agentos.tool_catalog import ManifestCatalog
from agentos.usage import InMemoryUsageStore
from agentos.workflows.conversation import (
    OUT_OF_STEPS,
    TURN_FAILED,
    ConversationWorkflow,
)
from tests.conftest import (
    ALICE,
    TEAM,
    TENANT,
    eventually,
)
from tests.helpers.agents import republish
from tests.helpers.budgets import NOV, usage_row
from tests.helpers.conversation import stored_history
from tests.helpers.front_door import (
    ANNOUNCEMENT,
    CONV_ID,
    THREAD,
    answer,
    automatic_dict,
    converse,
    front_door_dict,
    hand_off_to,
    message,
    running,
    tool_turn,
    with_item_rules,
)
from tests.helpers.gateway import FakeTemporalClient, deliver_inbound, im_event, post_event
from tests.helpers.llm_errors import StatusError
from tests.helpers.replay_support import suggest_continue_as_new_after

NOT_RUN = "Not run: the conversation was handed to a specialist."


@pytest.fixture
async def fd():
    async with running(front_door_dict()) as h:
        yield h


@pytest.fixture
async def fd_one_step():
    async with running(front_door_dict(concierge_steps=1)) as h:
        yield h


def tool_names(call: dict) -> list[str]:
    return [t["name"] for t in call["tools"]]


def announcements(h) -> list[dict]:
    return [p for p in h.slack.posts() if "picking this up" in p["text"]]


# --- config ----------------------------------------------------------------


def test_config_front_door_parses():
    raw = front_door_dict()
    raw["channels"] = {"C0123456789": "it-helper"}
    config = parse_agents_config(raw)
    assert config.agents["concierge"].specialists == ["it-helper"]
    assert config.agents["it-helper"].description.startswith("Laptops")
    assert config.channels == {"C0123456789": "it-helper"}


def _undefined_specialist(raw):
    raw["agents"]["concierge"]["specialists"] = ["ghost"]


def _own_specialist(raw):
    raw["agents"]["concierge"]["specialists"] = ["concierge"]


def _no_description(raw):
    raw["agents"]["it-helper"]["description"] = " "


def _nested_front_door(raw):
    raw["agents"]["it-helper"]["specialists"] = ["unlisted"]
    raw["agents"]["unlisted"]["description"] = "Something."


def _duplicate_specialist(raw):
    raw["agents"]["concierge"]["specialists"] = ["it-helper", "it-helper"]


def _undefined_channel_agent(raw):
    raw["channels"] = {"C0123456789": "ghost"}


@pytest.mark.parametrize(
    "mutate, expected",
    [
        (_undefined_specialist, ["agent 'concierge'", "'ghost'", "not a defined agent"]),
        (_own_specialist, ["agent 'concierge'", "its own specialist"]),
        (_no_description, ["agent 'concierge'", "'it-helper'", "non-empty 'description'"]),
        (_nested_front_door, ["agent 'concierge'", "specialist 'it-helper'", "front door"]),
        (_duplicate_specialist, ["agent 'concierge'", "'it-helper'", "more than once"]),
        (_undefined_channel_agent, ["channel 'C0123456789'", "'ghost'", "not defined"]),
    ],
)
def test_config_front_door_validation(mutate, expected):
    raw = front_door_dict()
    mutate(raw)
    with pytest.raises(ConfigError) as err:
        parse_agents_config(raw)
    for part in expected:
        assert part in str(err.value)


# --- the hand-off tool -------------------------------------------------------


async def test_hand_off_tool_offered_only_to_front_door(fd):
    h = fd
    h.llm.queue(answer("front"), answer("specialist"))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 1)
    await h.client.get_workflow_handle(CONV_ID).signal(ConversationWorkflow.message, message("Ev2"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    front_call, second_call = h.llm.calls
    assert tool_names(front_call).count("hand_off") == 1
    definition = next(t for t in front_call["tools"] if t["name"] == "hand_off")
    assert definition["input_schema"] == {
        "type": "object",
        "properties": {"agent": {"type": "string", "enum": ["it-helper"]}},
        "required": ["agent"],
    }
    assert "- it-helper: IT helper. Laptops, accounts, VPN" in definition["description"]
    # No hand-off happened, so the second message still goes to the front door.
    assert tool_names(second_call) == tool_names(front_call)


async def test_the_front_door_knows_which_specialist_lists_what_a_decision_affects(fd):
    """Fails if a front door can't tell that a specialist lists what a decision affects, so it
    answers such a tag itself."""
    h = fd
    h.acts.catalog = ManifestCatalog(True)
    lists = ["search_items", "find_affected_places"]
    await republish(h.agent_store, "it-helper", lambda d: d.update(actions=lists))
    h.llm.queue(answer("front"))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: h.slack.updates())

    [call] = h.llm.calls
    definition = next(t for t in call["tools"] if t["name"] == "hand_off")
    assert "IT requests. Can list what a decision affects." in definition["description"]


async def test_a_specialist_that_is_off_is_not_offered_by_the_front_door(fd):
    """Fails if the front door can hand a thread to a specialist an admin turned off."""
    h = fd
    await h.switches.switch_off(TENANT, "agent", "it-helper", "U_ADMIN", datetime.now(UTC))
    h.llm.queue(answer("front"))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: h.slack.updates())

    assert "hand_off" not in tool_names(h.llm.calls[0])


async def test_hand_off_specialist_answers_same_message(fd):
    h = fd
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("Report it to IT."))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    # The front door's placeholder becomes the announcement, and the specialist
    # answers in a placeholder of its own below it.
    placeholders = [p for p in h.slack.posts() if p["text"] == "Thinking…"]
    assert len(placeholders) == 2
    assert all(p["thread_ts"] == THREAD for p in placeholders)
    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "Report it to IT."]
    assert [u["ts"] for u in h.slack.updates()] == [p["ts"] for p in placeholders]
    assert announcements(h) == []
    assert h.llm.calls[0]["system"] == with_item_rules("You answer general questions.")
    assert h.llm.calls[1]["system"] == with_item_rules("You help employees with IT requests.")
    # The specialist sees the hand-off in history, but is not offered the tool.
    assert "hand_off" not in tool_names(h.llm.calls[1])
    result = h.llm.calls[1]["messages"][-1]["content"][0]
    assert result["tool_use_id"] == "tu_h"
    assert result["content"] == "Handed to it-helper. They will answer now."


async def test_hand_off_announcement_records_a_notice_event(fd):
    """Fails if a hand-off announcement is shown without an audit row."""
    h = fd
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("Report it to IT."))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)
    await stored_history(h, CONV_ID)

    [notice] = [e for e in h.audit.events if e.kind == "notice"]
    assert notice.tool == "hand_off"
    assert notice.agent_id == "concierge"
    assert notice.agent_version == 1
    assert notice.conversation_id == CONV_ID
    assert notice.output_sha256 == canonical_sha256(ANNOUNCEMENT)
    assert notice.event_key == ids.audit_notice_key(CONV_ID, "hand_off", h.slack.updates()[0]["ts"])


async def test_next_message_goes_to_specialist(fd):
    h = fd
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("First."), answer("Second."))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)
    await h.client.get_workflow_handle(CONV_ID).signal(
        ConversationWorkflow.message, message("Ev2", "and my VPN?")
    )
    await eventually(lambda: len(h.slack.updates()) >= 3)

    third = h.llm.calls[2]
    assert third["system"] == with_item_rules("You help employees with IT requests.")
    assert "hand_off" not in tool_names(third)
    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "First.", "Second."]


async def test_hand_off_to_unlisted_agent_refused(fd):
    h = fd
    h.llm.queue(tool_turn(hand_off_to("unlisted")), answer("I will handle it myself."))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: h.slack.updates())

    result = h.llm.calls[1]["messages"][-1]["content"][0]
    assert result["is_error"] is True
    assert result["content"] == "unlisted is not one of this agent's specialists."
    assert h.llm.calls[1]["system"] == with_item_rules("You answer general questions.")
    assert announcements(h) == []
    assert h.slack.updates()[0]["text"] == "I will handle it myself."


async def test_second_hand_off_in_one_response_refused(fd):
    h = fd
    h.llm.queue(
        tool_turn(
            hand_off_to("unlisted", "tu_bad"),
            hand_off_to("it-helper", "tu_a"),
            hand_off_to("it-helper", "tu_b"),
        ),
        answer("Done."),
    )

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    results = {b["tool_use_id"]: b for b in h.llm.calls[1]["messages"][-1]["content"]}
    assert results["tu_bad"]["is_error"] is True
    assert "is_error" not in results["tu_a"] or results["tu_a"]["is_error"] is False
    for call_id in ("tu_bad", "tu_b"):
        assert results[call_id]["is_error"] is True
        assert results[call_id]["content"] == NOT_RUN
    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "Done."]
    assert h.llm.calls[1]["system"] == with_item_rules("You help employees with IT requests.")


async def test_a_hand_off_turn_stores_all_four_messages_in_order(fd):
    """Fails if the hand-off's steps collide and a stored message is dropped or reordered."""
    h = fd
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("Report it to IT."))

    await converse(h, "concierge", message("Ev1", "battery"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    async def reply_stored() -> bool:
        # The reply is stored after it was shown, so the update comes first.
        return len(await h.history.load(TENANT, CONV_ID)) == 4

    await eventually(reply_stored)
    stored = await h.history.load(TENANT, CONV_ID)
    assert [m["role"] for m in stored] == ["user", "assistant", "user", "assistant"]
    assert stored[0]["content"] == [{"type": "text", "text": "battery"}]
    assert stored[1]["content"][0]["name"] == "hand_off"
    assert stored[2]["content"][0]["tool_use_id"] == "tu_h"
    assert stored[3]["content"] == [{"type": "text", "text": "Report it to IT."}]


async def test_hand_off_announcement_survives_a_slack_retry(fd):
    h = fd
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("Report it to IT."))
    update_message = h.slack.update_message
    failures = []

    async def flaky(channel, ts, text, blocks=None):
        if "picking this up" in text and not failures:
            failures.append(text)
            raise RuntimeError("slack is down")
        return await update_message(channel, ts, text, blocks=blocks)

    h.slack.update_message = flaky

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    assert len(failures) == 1
    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "Report it to IT."]
    assert len([p for p in h.slack.posts() if p["text"] == "Thinking…"]) == 2


async def test_hand_off_on_last_step_still_hands_off(fd_one_step):
    h = fd_one_step
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("Report it to IT."))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "Report it to IT."]
    results = h.llm.calls[1]["messages"][-1]["content"]
    assert results[0]["content"] == "Handed to it-helper. They will answer now."


async def test_invalid_hand_off_on_last_step_runs_the_step_limit(fd_one_step):
    h = fd_one_step
    h.llm.queue(tool_turn(hand_off_to("unlisted")))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: h.slack.updates())

    assert h.slack.updates()[0]["text"] == OUT_OF_STEPS
    assert announcements(h) == []
    assert len(h.llm.calls) == 1


async def test_specialist_survives_continue_as_new(fd):
    """Fails if a thread that continued as new forgets its specialist and goes back to the door."""
    h = fd
    h.llm.queue(
        tool_turn(hand_off_to("it-helper")),
        answer("As the specialist."),
        answer("Still the specialist."),
    )

    with suggest_continue_as_new_after(8):
        handle = await converse(h, "concierge", message("Ev1"))
        await eventually(lambda: len(h.slack.updates()) >= 2)
        await h.client.get_workflow_handle(CONV_ID).signal(
            ConversationWorkflow.message, message("Ev2", "and the charger?")
        )
        await eventually(lambda: len(h.slack.updates()) >= 3)

    first = await h.client.get_workflow_handle(CONV_ID, run_id=handle.result_run_id).describe()
    assert first.status == WorkflowExecutionStatus.CONTINUED_AS_NEW
    assert h.llm.calls[2]["system"] == with_item_rules("You help employees with IT requests.")
    assert "hand_off" not in tool_names(h.llm.calls[2])
    assert [u["text"] for u in h.slack.updates()][1:] == [
        "As the specialist.",
        "Still the specialist.",
    ]


async def test_specialist_failure_recovers_as_specialist(fd, caplog):
    h = fd
    caplog.set_level(logging.INFO)
    h.llm.queue(
        tool_turn(hand_off_to("it-helper")),
        StatusError(401),
        answer("Back again."),
    )

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    placeholder = [p for p in h.slack.posts() if p["text"] == "Thinking…"]
    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, TURN_FAILED]
    assert h.slack.updates()[1]["ts"] == placeholder[1]["ts"]
    finalized = [
        r.getMessage() for r in caplog.records if "activity=finalize_notice" in r.getMessage()
    ]
    # The first finalize is the announcement, by the front door; the failure
    # notice is the second, and it is sent as the specialist.
    assert len(finalized) == 2
    assert "agent_id=concierge" in finalized[0]
    assert "agent_id=it-helper" in finalized[1]

    await h.client.get_workflow_handle(CONV_ID).signal(
        ConversationWorkflow.message, message("Ev2", "are you there?")
    )
    await eventually(lambda: len(h.slack.updates()) >= 3)

    assert h.llm.calls[2]["system"] == with_item_rules("You help employees with IT requests.")
    assert h.slack.updates()[2]["text"] == "Back again."


async def test_task_after_hand_off_carries_specialist(fd):
    h = fd
    create = ToolCall(
        id="tu_c",
        name="create_item",
        input={"title": "New monitor", "details": "Mine flickers."},
    )
    h.llm.queue(
        tool_turn(hand_off_to("it-helper")),
        tool_turn(create),
        answer("Sent you an approval card."),
    )

    await converse(h, "concierge", message("Ev1", "please order me a monitor"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    card = (await eventually(lambda: [p for p in h.slack.posts() if p["blocks"]]))[0]
    actions = next(b for b in card["blocks"] if b["type"] == "actions")
    task_id = json.loads(actions["elements"][0]["value"])["task_id"]
    history = await h.client.get_workflow_handle(task_id).fetch_history()
    started = next(
        e.workflow_execution_started_event_attributes
        for e in history.events
        if e.HasField("workflow_execution_started_event_attributes")
    )
    spec = json.loads(started.input.payloads[0].data)
    assert spec["ctx"]["agent_id"] == "it-helper"
    assert spec["ctx"]["requester_user_id"] == ALICE


async def test_specialist_load_failure_keeps_the_thread_with_the_front_door(fd, caplog):
    h = fd
    caplog.set_level(logging.INFO)
    h.llm.queue(tool_turn(hand_off_to("it-helper")), answer("Still me."))
    complete = h.llm.complete

    async def complete_then_drop_specialist(system, messages, tools):
        response = await complete(system, messages, tools)
        # The specialist disappears from the config after the front door chose it.
        h.agent_store.set_published_unchecked(TENANT, "it-helper", None)
        return response

    h.llm.complete = complete_then_drop_specialist

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: h.slack.updates())

    assert [u["text"] for u in h.slack.updates()] == [TURN_FAILED]
    assert len([p for p in h.slack.posts() if p["text"] == "Thinking…"]) == 1
    stored = await stored_history(h, CONV_ID, lambda s: len(s) >= 4)
    assert [m["role"] for m in stored] == ["user", "assistant", "user", "assistant"]
    closed = stored[2]["content"][0]
    assert closed["tool_use_id"] == "tu_h"
    assert closed["content"] == "The tool call did not complete."
    assert closed["is_error"] is True
    assert all(
        "agent_id=concierge" in r.getMessage()
        for r in caplog.records
        if "turn failed" in r.getMessage()
    )

    h.agent_store.set_published_unchecked(
        TENANT, "it-helper", front_door_dict()["agents"]["it-helper"]
    )
    await h.client.get_workflow_handle(CONV_ID).signal(
        ConversationWorkflow.message, message("Ev2", "hello?")
    )
    await eventually(lambda: len(h.slack.updates()) >= 2)

    assert h.llm.calls[-1]["system"] == with_item_rules("You answer general questions.")


async def test_other_calls_beside_a_hand_off_are_not_run(fd):
    h = fd
    create = ToolCall(
        id="tu_c", name="create_item", input={"title": "Monitor", "details": "Flickers."}
    )
    read = ToolCall(id="tu_r", name="search_items", input={"query": "vpn"})
    h.llm.queue(tool_turn(create, hand_off_to("it-helper"), read), answer("Report it to IT."))

    await converse(h, "concierge", message("Ev1"))
    await eventually(lambda: len(h.slack.updates()) >= 2)

    assert [p for p in h.slack.posts() if p["blocks"]] == []
    results = {b["tool_use_id"]: b for b in h.llm.calls[1]["messages"][-1]["content"]}
    for call_id in ("tu_c", "tu_r"):
        assert results[call_id]["is_error"] is True
        assert results[call_id]["content"] == NOT_RUN
    assert results["tu_h"]["content"] == "Handed to it-helper. They will answer now."
    assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "Report it to IT."]


async def test_second_hand_off_in_a_turn_refused_even_if_specialist_lists_specialists():
    raw = front_door_dict()
    # Config validation rejects this, so build the config and add it afterwards.
    config_raw = copy.deepcopy(raw)
    async with running(config_raw) as h:
        listing = copy.deepcopy(raw["agents"]["it-helper"])
        listing["specialists"] = ["unlisted"]
        h.agent_store.set_published_unchecked(TENANT, "it-helper", listing)
        h.llm.queue(
            tool_turn(hand_off_to("it-helper")),
            tool_turn(hand_off_to("unlisted", "tu_h2")),
            answer("Staying here."),
        )

        await converse(h, "concierge", message("Ev1"))
        await eventually(lambda: len(h.slack.updates()) >= 2)

        result = h.llm.calls[2]["messages"][-1]["content"][0]
        assert result["tool_use_id"] == "tu_h2"
        assert result["is_error"] is True
        assert result["content"] == "Only one hand-off is allowed per turn."
        assert h.llm.calls[2]["system"] == with_item_rules("You help employees with IT requests.")
        assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, "Staying here."]


async def test_specialist_out_of_steps_answers_in_its_own_placeholder():
    """Fails if a specialist that runs out of steps overwrites the front door's announcement instead of its own placeholder."""
    raw = front_door_dict()
    raw["agents"]["it-helper"]["max_steps"] = 1
    async with running(raw) as h:
        h.llm.queue(
            tool_turn(hand_off_to("it-helper")),
            tool_turn(ToolCall(id="tu_r", name="search_items", input={"query": "vpn"})),
        )

        await converse(h, "concierge", message("Ev1"))
        await eventually(lambda: len(h.slack.updates()) >= 2)

        placeholders = [p for p in h.slack.posts() if p["text"] == "Thinking…"]
        assert [u["text"] for u in h.slack.updates()] == [ANNOUNCEMENT, OUT_OF_STEPS]
        assert h.slack.updates()[1]["ts"] == placeholders[1]["ts"]


# --- where messages land -------------------------------------------------------


def post_mention(client, secret, channel: str, ts: str = "1700000000.000300"):
    return post_event(
        client,
        secret,
        {
            "type": "event_callback",
            "team_id": "T0TEST",
            "event_id": f"Ev-{channel}-{ts}",
            "event": {
                "type": "app_mention",
                "user": ALICE,
                "text": "<@UBOT> hello",
                "channel": channel,
                "ts": ts,
            },
        },
    )


def gateway(secret):
    raw = front_door_dict()
    raw["channels"] = {"C_MAPPED": "it-helper"}
    temporal = FakeTemporalClient()
    app = create_app(
        Settings(),
        TenantsConfig.of(parse_agents_config(raw)),
        temporal,
        InMemoryTaskLinkStore(),
        SignatureVerifier(secret),
    )
    return TestClient(app), temporal


async def test_mention_in_mapped_channel_starts_mapped_agent():
    secret = "s3cret"
    client, temporal = gateway(secret)

    post_mention(client, secret, "C_MAPPED")
    post_mention(client, secret, "C_OTHER")
    post_event(client, secret, im_event())
    await deliver_inbound(client.app)

    started = [call["arg"].agent_id for call in temporal.signal_with_starts]
    assert started == ["it-helper", "concierge", "concierge"]


# --- the built-in assistant: a tenant with no default agent --------------------


async def ask(h, event_id: str, channel: str = "D0ALICE", kind: str = "im"):
    """A message where no channel mapping applies, stored and signalled as the gateway does it."""
    await h.acts.content.put_inbound(TENANT, event_id, {"text": "a question"}, delivered=True)
    return await h.client.start_workflow(
        ConversationWorkflow.run,
        ConversationRef(TENANT, ASSISTANT_ID, channel, THREAD),
        id=ids.conversation_id(TENANT, channel, THREAD),
        task_queue=TASK_QUEUE,
        start_signal="message",
        start_signal_args=[
            InboundMessage(event_id, ALICE, "", channel, THREAD, kind, text_stored=True)
        ],
    )


def shown(h) -> list[str]:
    return [u["text"] for u in h.slack.updates()]


def offered(call: dict) -> str:
    """Everything one model call was told about the agents it may choose."""
    return call["system"] + json.dumps(call["tools"])


async def test_a_tenant_with_one_agent_is_answered_by_it_with_no_call_to_choose():
    """Fails if a new tenant's direct message needs a default agent set, or pays for a model
    call to choose the only agent there is."""
    async with running(automatic_dict(), automatic=True) as h:
        h.llm.queue(answer("Report it to IT."))
        await ask(h, "Ev1")
        await eventually(lambda: len(shown(h)) >= 2)

        assert shown(h) == [ANNOUNCEMENT, "Report it to IT."]
        [only] = h.llm.calls
        assert only["system"] == with_item_rules("You help employees with IT requests.")


async def test_with_two_agents_the_models_choice_answers():
    """Fails if the assistant is offered any tool but the hand-off, or the chosen agent does
    not answer."""
    async with running(automatic_dict(hr_helper={}), automatic=True) as h:
        h.llm.queue(tool_turn(hand_off_to("hr-helper")), answer("Ask HR."))
        await ask(h, "Ev1")
        await eventually(lambda: len(shown(h)) >= 2)

        assert shown(h) == ["Hr helper here, picking this up.", "Ask HR."]
        choosing, answering = h.llm.calls
        assert tool_names(choosing) == ["hand_off"]
        assert choosing["tools"][0]["input_schema"]["properties"]["agent"]["enum"] == [
            "hr-helper",
            "it-helper",
        ]
        assert answering["system"] == with_item_rules("You are Hr helper.")


async def test_an_agent_published_later_is_offered_without_any_edit():
    """Fails if the agents the assistant offers are fixed when it is first loaded."""
    async with running(automatic_dict(), automatic=True) as h:
        h.llm.queue(answer("IT."), tool_turn(hand_off_to("hr-helper")), answer("HR."))
        await ask(h, "Ev1", "D0FIRST")
        await eventually(lambda: len(shown(h)) >= 2)
        later = parse_agents_config(automatic_dict(hr_helper={}))
        await h.agent_store.import_agents(TENANT, later.agents)

        await ask(h, "Ev2", "D0SECOND")
        await eventually(lambda: len(shown(h)) >= 4)

        assert shown(h)[-1] == "HR."
        assert "hr-helper" in offered(h.llm.calls[1])


@pytest.mark.parametrize("why", ["switched off", "not for this asker", "not for guests"])
async def test_an_agent_the_asker_cannot_use_is_neither_offered_nor_named(why):
    """Fails if the assistant tells the model about an agent this asker may not use."""
    audience = {"channels": [], "dm": {"user_groups": ["S0PAYROLL1"]}}
    over = {"audience": audience} if why == "not for this asker" else {}
    raw = automatic_dict(hr_helper={}, payroll_bot=over)
    if why == "not for guests":
        for agent_id in ("it-helper", "hr-helper"):
            raw["agents"][agent_id]["audience"] = {"dm": "everyone", "guests": True}
    async with running(raw, automatic=True) as h:
        if why == "not for guests":
            h.slack.users[ALICE] = SlackUser(ALICE, TEAM, is_restricted=True)
        if why == "switched off":
            await h.switches.switch_off(
                TENANT, "agent", "payroll-bot", "U_ADMIN", datetime.now(UTC)
            )
        h.llm.queue(answer("I can help with IT and HR."))
        await ask(h, "Ev1")
        await eventually(lambda: shown(h))

        [choosing] = h.llm.calls
        assert "it-helper" in offered(choosing) and "hr-helper" in offered(choosing)
        assert "payroll" not in offered(choosing).lower()


@pytest.mark.parametrize(
    "guest, reply",
    [
        (
            False,
            (
                "I don't have an agent that can help you with this here. "
                "An admin of your organisation can tell you who to ask."
            ),
        ),
        (True, "Assistant isn't available to you here."),
    ],
    ids=["member of no group", "guest and no agent admits guests"],
)
async def test_an_asker_with_no_usable_agent_gets_a_fixed_reply_and_no_model_call(guest, reply):
    """Fails if the model is asked, or an agent is named, when the asker may use none."""
    raw = automatic_dict()
    if not guest:
        raw["agents"]["it-helper"]["audience"] = {
            "channels": [],
            "dm": {"user_groups": ["S0PAYROLL1"]},
        }
    async with running(raw, automatic=True) as h:
        if guest:
            h.slack.users[ALICE] = SlackUser(ALICE, TEAM, is_restricted=True)
        await ask(h, "Ev1")

        def replies() -> list[str]:
            return shown(h) or [p["text"] for p in h.slack.posts() if p["text"] != "Thinking…"]

        await eventually(replies)

        [said] = replies()
        assert said.startswith(reply) and "IT helper" not in said
        assert h.llm.calls == []


async def test_an_unmapped_channel_offers_only_the_agents_whose_audience_includes_it():
    """Fails if a mention in an unmapped channel reaches an agent whose audience leaves that
    channel out, or one with no audience of its own."""
    raw = automatic_dict(hr_helper={}, payroll_bot={})
    raw["agents"]["hr-helper"]["audience"] = {"channels": ["C0PEOPLE"], "dm": "everyone"}
    raw["agents"]["payroll-bot"]["audience"] = {"channels": ["C0MONEY"], "dm": "everyone"}
    async with running(raw, automatic=True) as h:
        h.llm.queue(answer("Ask HR."))
        await ask(h, "Ev1", "C0PEOPLE", "channel")
        await eventually(lambda: len(shown(h)) >= 2)

        assert shown(h) == ["Hr helper here, picking this up.", "Ask HR."]
        assert [c["system"] for c in h.llm.calls] == [with_item_rules("You are Hr helper.")]


async def test_a_thread_keeps_its_agent_after_the_workflow_closes():
    """Fails if a later message in a thread the assistant handed off is chosen for again."""
    async with running(automatic_dict(hr_helper={}), automatic=True) as h:
        h.llm.queue(tool_turn(hand_off_to("hr-helper")), answer("First."), answer("Second."))
        handle = await ask(h, "Ev1")
        await eventually(lambda: len(shown(h)) >= 2)
        await stored_history(h, ids.conversation_id(TENANT, "D0ALICE", THREAD))
        await handle.terminate()

        await ask(h, "Ev2")
        await eventually(lambda: len(shown(h)) >= 3)

        assert shown(h)[-1] == "Second."
        assert h.llm.calls[-1]["system"] == with_item_rules("You are Hr helper.")


async def test_the_tenants_reached_budget_stops_the_assistant_before_its_model_call():
    """Fails if choosing an agent spends model money after the organisation's limit."""
    budgets, usage = InMemoryBudgetStore(), InMemoryUsageStore()
    await budgets.set_budget(TENANT, None, Decimal(1), "U_ADMIN")
    await usage.record(usage_row("spent", cost="2"))
    guard = BudgetGuard(budgets, usage, lambda: NOV)
    async with running(automatic_dict(hr_helper={}), automatic=True, budgets=guard) as h:
        await ask(h, "Ev1")
        await eventually(lambda: shown(h))

        assert "budget" in shown(h)[0]
        assert h.llm.calls == []


def test_no_agent_definition_can_take_the_assistants_id():
    """Fails if a customer's agent can be created with the built-in assistant's ID."""
    with pytest.raises(ConfigError, match="reserved"):
        parse_agents_config(automatic_dict(builtin_assistant={}))


async def test_a_lookup_that_fails_once_does_not_hide_an_agent_from_the_assistant():
    """Fails if a passing Slack failure reads as "not allowed", so another agent gets the
    thread."""
    group = {"channels": [], "dm": {"user_groups": ["S0PEOPLE01"]}}
    raw = automatic_dict(hr_helper={"audience": group})
    async with running(raw, automatic=True) as h:
        h.slack.groups["S0PEOPLE01"] = [ALICE]
        members = h.slack.usergroup_members
        failed = []

        async def flaky(group_id):
            if not failed:
                failed.append(group_id)
                raise SlackLookupError("ratelimited", transient=True)
            return await members(group_id)

        h.slack.usergroup_members = flaky
        h.llm.queue(tool_turn(hand_off_to("hr-helper")), answer("Ask HR."))
        await ask(h, "Ev1")
        await eventually(lambda: len(shown(h)) >= 2)

        assert failed and shown(h) == ["Hr helper here, picking this up.", "Ask HR."]


async def test_a_lookup_that_keeps_failing_is_said_and_hands_nothing_over():
    """Fails if a lasting Slack failure sends the thread to an agent or reads as a refusal."""
    group = {"channels": [], "dm": {"user_groups": ["S0PEOPLE01"]}}
    raw = automatic_dict(hr_helper={"audience": group})
    async with running(raw, automatic=True) as h:

        async def failing(group_id):
            raise SlackLookupError("missing_scope", transient=False)

        h.slack.usergroup_members = failing
        await ask(h, "Ev1")
        await eventually(lambda: shown(h))

        [reply] = shown(h)
        assert reply.startswith("I couldn't check whether")
        assert h.llm.calls == []


@pytest.mark.parametrize("target", ["payroll-bot", "no-such-agent"])
async def test_a_hand_off_the_assistant_did_not_offer_reveals_and_records_nothing(target):
    """Fails if the reply to a made-up hand-off tells a hidden agent from one that does not
    exist, or records a refusal against it."""
    hidden = {"channels": [], "dm": {"user_groups": ["S0PAYROLL1"]}}
    raw = automatic_dict(hr_helper={}, payroll_bot={"audience": hidden})
    async with running(raw, automatic=True) as h:
        h.llm.queue(tool_turn(hand_off_to(target)), answer("I can help with IT and HR."))
        await ask(h, "Ev1")
        await eventually(lambda: shown(h))

        [result] = h.llm.calls[1]["messages"][-1]["content"]
        assert result["is_error"] is True
        assert target not in json.dumps(h.llm.calls[1]["messages"])
        assert [e for e in h.audit.events if e.kind == "audience_refused"] == []
