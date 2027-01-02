"""Which agents an agent may ask, so that it can answer with what they can read.

Nobody may ask through an agent what they may not ask the other one themselves. The rule is
about who may use the two, on their published versions, so it is asked again right before the
work: narrowing the one or opening the other to guests stops it with no change of either
definition.
"""

from __future__ import annotations

from collections.abc import Mapping

from agentos.audience import effective_audience
from agentos.config import AgentsConfig, AgentVersion


def open_to_everybody(agent: AgentVersion) -> bool:
    """Whether somebody chose that everybody may use the agent by direct message. Anybody then
    finds its name and what it is for in Slack."""
    return agent.audience is not None and agent.audience.dm_everyone


def nobody_to_ask(agent_id: str) -> str:
    """The refusal for an agent that is not there or not on, and for one the reader may not
    know of: the same words, so that they tell nothing."""
    return f"There is no agent '{agent_id}' that is on and can be asked."


def why_not(
    asking: AgentVersion,
    asked_id: str,
    config: AgentsConfig,
    published: Mapping[str, AgentVersion],
) -> str:
    """Why ``asking`` may not ask the agent ``asked_id``, in words, or "" when it may."""
    asked = published.get(asked_id)
    if asked is None:
        return nobody_to_ask(asked_id)
    if not asked.description:
        return f"{asked.name} doesn't say what it is for, so it can't be asked."
    if not open_to_everybody(asked):
        return (
            f"{asked.name} can't be asked: that takes an agent set to answer everybody by direct "
            "message."
        )
    guests = effective_audience(asking, config, dict(published)).guests
    if guests and not effective_audience(asked, config, dict(published)).guests:
        return f"{asked.name} doesn't answer guests, and {asking.name} does, so it can't be asked."
    return ""
