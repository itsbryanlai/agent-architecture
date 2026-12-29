"""Agents that may ask others, and agents that can be asked."""

from tests.conftest import TENANT
from tests.helpers.agents import helper_block
from tests.helpers.console_harness import OTHER, ROOT, ConsoleHarness

ASKING = "it-helper"
OPEN = {"dm": "everyone"}


def agent_block(name: str, *partners: str, audience=OPEN, description="", **over) -> dict:
    """An agent that asks ``partners`` and, unless told otherwise, answers everybody by direct
    message."""
    block = helper_block() | {"name": name, "description": description, "actions": []}
    if audience is not None:
        block["audience"] = audience
    return block | {"partners": list(partners)} | over


def handbook(**over) -> dict:
    """An agent that can be asked."""
    given = {"name": "Handbook", "description": "Answers from the staff handbook"} | over
    return agent_block(**given)


async def turned_on(h: ConsoleHarness, agent_id: str, block: dict, owner: str = OTHER) -> None:
    """An agent of ``owner`` that is on."""
    await h.agents.create_agent(TENANT, agent_id, block, owner)
    await h.agents.submit(TENANT, agent_id, 1, owner)
    await h.agents.publish(TENANT, agent_id, 1, ROOT)


async def change_live(h: ConsoleHarness, agent_id: str, block: dict) -> int:
    """Publish ``block`` as the agent's next version. Returns its number."""
    draft = await h.agents.create_draft(TENANT, agent_id, ROOT)
    await h.agents.replace_draft(TENANT, agent_id, draft.version, block)
    await h.agents.submit(TENANT, agent_id, draft.version, ROOT)
    await h.agents.publish(TENANT, agent_id, draft.version, ROOT)
    return draft.version
