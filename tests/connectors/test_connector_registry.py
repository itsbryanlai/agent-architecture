"""Every lookup by connector name: a registered name gets its own answer. An unknown one gets
neutral words, and is never built."""

from dataclasses import replace

import pytest

from agentos.access_diff import grants_beyond, same_name
from agentos.activities import approval_card_blocks
from agentos.config import DriveGrant
from agentos.connector_health import SIGN_IN_LOST, cause_fix, cause_text, recovered_notice_text
from agentos.connectors.base import UnknownConnector
from agentos.connectors.manifest import TOOLS
from agentos.connectors.registry import connector_for
from agentos.models import ToolCall
from agentos.setup_tools import SetupTools
from agentos.slack_client import FakeSlack
from agentos.switches import connector_off_text
from agentos.tenants import runtime_for
from tests.helpers.tasks import spec


@pytest.mark.parametrize(
    ("look_up", "notion", "drive", "calendar", "other"),
    [
        (
            connector_off_text,
            "Notion is turned off",
            "Drive is turned off",
            "Calendar is turned off",
            "A connected system is turned off",
        ),
        (
            recovered_notice_text,
            "Notion is connected again",
            "Drive is connected again",
            "Calendar is connected again",
            "A connected system is connected again",
        ),
        (
            lambda tenant, name: cause_text(tenant, name, SIGN_IN_LOST),
            "Notion no longer accepts",
            "Google no longer accepts",
            "Google no longer accepts",
            "A connected system no longer accepts",
        ),
        (
            lambda tenant, name: cause_fix(tenant, name, SIGN_IN_LOST),
            "An admin can reconnect Notion",
            "An admin can reconnect Drive",
            "An admin can reconnect Calendar",
            "An admin can reconnect it",
        ),
    ],
    ids=["switch", "recovered", "cause", "fix"],
)
def test_words_about_a_connector_are_its_own_and_an_unknown_one_gets_neutral_ones(
    look_up, notion, drive, calendar, other
):
    """Fails if a connector is described in another one's words, or the words about a system
    the tenant connected itself, or one that is gone, raise."""
    assert look_up("acme", "notion").startswith(notion)
    assert look_up("acme", "drive").startswith(drive)
    assert look_up("acme", "calendar").startswith(calendar)
    assert look_up("acme", "custom:ab12cd34ef").startswith(other)
    assert look_up("acme", "made-up").startswith(other)


def test_an_unknown_connector_is_never_built(agents):
    """Fails if a name nothing registers gets some connector instead of an error."""
    with pytest.raises(UnknownConnector):
        connector_for("made-up", runtime_for(agents, FakeSlack()), agents.agents["it-helper"])


async def test_a_read_no_connector_provides_calls_none_and_tells_the_model(harness):
    """Fails if a tool name no connector provides is sent to Notion, or ends the turn."""
    h = harness
    result = await h.acts.run_read_tool(
        spec().ctx, "conv", ToolCall("call-1", "made_up_tool", {"query": "x"}), 1
    )
    stored = await h.acts.tool_outputs.get_many(spec().ctx.tenant_id, "conv", ["call-1"])
    assert result.is_error
    assert "Unknown tool 'made_up_tool'." in str(stored)
    assert h.notion.calls == []


def test_a_change_of_an_unknown_kind_gets_no_notion_card():
    """Fails if a kind of change nobody knows is shown for approval as a new Notion item."""
    unknown = replace(spec(), tool_name="made_up", tool="made_up")
    with pytest.raises(UnknownConnector):
        approval_card_blocks(unknown, "task-1", "IT helper", "IT requests")


async def test_removing_content_of_an_unknown_system_removes_nothing():
    """Fails if content of a system nobody knows is taken off the agent's Notion access."""

    class Plane:
        def __init__(self):
            self.removed = []

        async def remove_notion_grant(self, *args):
            self.removed.append(args)

        async def remove_drive_grant(self, *args):
            self.removed.append(args)

        async def remove_calendar_grant(self, *args):
            self.removed.append(args)

        async def remove_form_grant(self, *args):
            self.removed.append(args)

    plane = Plane()
    with pytest.raises(UnknownConnector):
        await SetupTools(plane, "acme", "U1").remove_content("it-helper", 1, "made-up", "id")
    assert plane.removed == []


def test_grants_of_different_connectors_with_one_name_are_not_mixed_up(agents):
    """Fails if a Drive folder counts as a second Notion item of the same name."""
    agent = agents.agents["it-helper"]
    name = agent.grants.notion_databases[0].name
    folder = DriveGrant(kind="folder", id="1FolderFolderFolderFolder", name=name)
    both = replace(agent, grants=replace(agent.grants, drive=(folder,)))
    assert ("drive folder", folder.id) in grants_beyond(agent, both, TOOLS)
    assert same_name(both) == same_name(agent)
