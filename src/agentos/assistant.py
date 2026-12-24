"""The built-in assistant: what a tenant with no default agent talks to.

It is defined here and has no row anywhere. It has no grants, so it reads and changes
nothing: it answers in words or hands the thread to one of the tenant's agents.
"""

import logging

from agentos.config import (
    ASSISTANT_ID,
    AgentVersion,
    ApprovalPolicy,
    FollowUpPolicy,
    Grants,
)

log = logging.getLogger(__name__)

ASSISTANT_NAME = "Assistant"
# Raised when the prompt changes: usage and audit rows name the version that ran.
ASSISTANT_VERSION = 1
# Above this many agents, offering all of them to the model needs a shortlist first.
ASSISTANT_CHOICE_WARNING = 30

PROMPT = (
    "You are the assistant that people in this organisation message first. When one of the "
    "agents listed in the hand_off tool fits what the person asks, pass the question on to it "
    "with that tool. When the person asks what you can help with, or no agent fits, say in "
    "plain words what those agents can help with. Never answer a question about the company, "
    "its people, systems or policies from your own knowledge. You cannot look anything up or "
    "change anything yourself. Answer in the language the person writes in."
)

# The reply when this asker may use no agent in this place. It names none.
NO_AGENT_TEXT = (
    "I don't have an agent that can help you with this here. "
    "An admin of your organisation can tell you who to ask."
)
# The stop reason of that reply: fixed text, not a model's answer.
NO_AGENT = "no_agent"


def assistant_agent(tenant_id: str, published: dict[str, AgentVersion]) -> AgentVersion:
    """The assistant as it stands: every published agent that is not a front door itself."""
    specialists = sorted(a for a, agent in published.items() if not agent.specialists)
    if len(specialists) > ASSISTANT_CHOICE_WARNING:
        log.warning(
            "tenant_id=%s the built-in assistant has %d agents to choose from, more than %d",
            tenant_id,
            len(specialists),
            ASSISTANT_CHOICE_WARNING,
        )
    return AgentVersion(
        agent_id=ASSISTANT_ID,
        version=ASSISTANT_VERSION,
        name=ASSISTANT_NAME,
        system_prompt=PROMPT,
        max_steps=4,
        grants=Grants(),
        follow_up=FollowUpPolicy(),
        approval=ApprovalPolicy(),
        specialists=specialists,
        actions=frozenset(),
    )
