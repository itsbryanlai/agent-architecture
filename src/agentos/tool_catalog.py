"""Which tools exist for an agent, and whether it may use one.

``ToolCatalog`` is the one place that answers the first question for a tenant and an agent;
``may_use`` is the one answer to the second. Activities and the control plane ask it. Workflow
code never does: what it needs travels in ``ToolCallRef`` and ``TaskSpec``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol

from agentos.config import AgentVersion, effective_actions
from agentos.connectors.manifest import (
    TOOLS,
    Stopped,
    ToolSet,
    ToolSpec,
    stopped_tools,
    tool_label,
)
from agentos.models import ROLLOUT_KIND

# Our tools without a tick box. Each comes with a grant or beside an action, and its own code
# checks that again. A tool on neither this list nor the agent's own is refused.
HELPER_TOOLS = frozenset(
    {"search_knowledge", "my_tasks", "read_section", "read_doc", "read_slides"}
)


class ToolCatalog(Protocol):
    async def tools(self, tenant_id: str, agent: AgentVersion) -> Mapping[str, ToolSpec]:
        """Every tool that exists for this agent in this tenant, by the name the model calls."""

    async def system_names(self, tenant_id: str) -> Mapping[str, str]:
        """What the tenant calls each system it connected itself, by connector."""


def own_tools(decisions: bool) -> ToolSet:
    """The tools of our own connectors. Without ``decisions`` what lists the effects of a
    decision is stopped, so no page offers it and no agent runs it."""
    if decisions:
        return ToolSet(TOOLS)
    found = ToolSet({n: spec for n, spec in TOOLS.items() if spec.kind != ROLLOUT_KIND})
    for name in TOOLS.keys() - found.keys():
        found.stopped[name] = Stopped(
            TOOLS[name].label, TOOLS[name].service, "isn't turned on here"
        )
    return found


class ManifestCatalog:
    """The tools of our own connectors, the same for every tenant."""

    def __init__(self, decisions: bool = False):
        self._decisions = decisions

    async def tools(self, tenant_id: str, agent: AgentVersion) -> Mapping[str, ToolSpec]:
        return own_tools(self._decisions)

    async def system_names(self, tenant_id: str) -> Mapping[str, str]:
        return {}


def may_use(tools: Mapping[str, ToolSpec], agent: AgentVersion, name: str) -> bool:
    """Whether the agent may use the tool: it exists, and is ticked or one of our helpers."""
    return name in tools and (name in effective_actions(agent) or name in HELPER_TOOLS)


def not_allowed_text(tools: Mapping[str, ToolSpec], name: str) -> str:
    """What is said about a tool ``may_use`` refused."""
    if stopped := stopped_tools(tools).get(name):
        return f"{stopped.label} ({stopped.service}) {stopped.why}."
    if name not in tools:
        return "That action is no longer available."
    label = tool_label(tools, name)
    return f"This agent isn't set up to {label[:1].lower()}{label[1:]}."
