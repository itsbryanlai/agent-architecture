"""Who is offered the tool that lists what a decision affects, and what each caller gets."""

import pytest
from temporalio.testing import ActivityEnvironment

from agentos import ids
from agentos.decision_thread import DECISION_RULES
from agentos.models import AskedBy, LLMResponse, TurnContext
from agentos.tool_catalog import ManifestCatalog
from tests.conftest import ALICE, TENANT
from tests.helpers.agents import republish

TOOL = "find_affected_places"
CHANNEL, THREAD = "C_GENERAL", "1700000000.000100"


@pytest.mark.parametrize(
    ("change", "offered"),
    [
        ({}, True),
        ({"actions": ["search_items"]}, False),
        ({"on": False}, False),
        ({"trigger_id": "tr1", "requester_user_id": ""}, False),
        ({"asked_by": AskedBy("desk", "k"), "requester_user_id": ""}, False),
        ({"channel": ids.test_run_id(TENANT, "u")}, False),
    ],
    ids=["a person", "no tick", "setting off", "a trigger", "another agent", "a test run"],
)
async def test_only_a_person_in_slack_can_have_it_started(harness, change, offered):
    """Fails if the model is offered the list where nobody can be asked back or read it, or
    where the deployment or the creator did not turn it on; or if it has the list without being
    told that the question is about the thread, which it does not see."""
    change = dict(change)
    harness.acts.catalog = ManifestCatalog(change.pop("on", True))
    actions = change.pop("actions", ["search_items", TOOL])
    record = await republish(harness.agent_store, "it-helper", lambda d: d.update(actions=actions))
    given = {"requester_user_id": ALICE, "channel": CHANNEL, "thread_ts": THREAD}
    ctx = TurnContext(
        TENANT, "it-helper", record.version, **(given | {"channel_kind": "channel"} | change)
    )
    harness.llm.queue(LLMResponse(text="Hi", tool_calls=[], stop_reason="end_turn"))

    conv = ids.conversation_id(TENANT, CHANNEL, THREAD)
    await ActivityEnvironment().run(harness.acts.call_model, ctx, conv, "Ev1:s0")

    assert (TOOL in {t["name"] for t in harness.llm.calls[0]["tools"]}) is offered
    assert (DECISION_RULES in harness.llm.calls[0]["system"]) is offered
