"""What an admin reviews of a connected system's tools, and which of them agents get.

The system can change a tool whenever it likes, so what an admin allowed is one exact definition,
known by its hash. ``compare`` sets what the system offers now beside what is stored: a tool that
is on and is no longer the one reviewed is paused, and stays so until an admin decides again. A
tool that is off just follows the system. ``CustomCatalog`` offers the tools that are on and not
paused, beside our own. Nothing here asks the system anything; ``CustomSystems`` does.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from agentos import ids
from agentos.audit import canonical_sha256
from agentos.config import AgentVersion, effective_actions
from agentos.connectors.manifest import (
    RiskClass,
    Stopped,
    ToolSpec,
    is_custom_action,
)
from agentos.connectors.mcp_client import OutsideTool, ToolList
from agentos.connectors.outside_schema import (
    MAX_WRITTEN_OUT,
    TOO_LARGE,
    SchemaRefused,
    schema_for_model,
)
from agentos.custom_connectors import (
    READ,
    WRITE,
    CustomConnector,
    CustomConnectorStore,
    CustomTool,
    Pause,
    Why,
)
from agentos.hidden_text import holds_hidden, without_hidden
from agentos.tool_catalog import own_tools

# The longest name the protocol asks servers to use. A longer one is left out.
MAX_TOOL_NAME = 128
MAX_LABEL = 80
# How a change with such a tool is made once: it is sent at most once and never looked for.
SENT_ONCE = "sent_once"

HIDDEN = "it holds characters nobody can see"


def definition_sha256(tool: OutsideTool) -> str:
    """The hash of all that is shown to an admin or given to the model of a tool."""
    return canonical_sha256(
        {
            "name": tool.name,
            "title": tool.title,
            "description": tool.description,
            "inputSchema": tool.input_schema,
            "annotations": tool.annotations,
        }
    )


def label_of(tool: OutsideTool) -> str:
    """What people see the tool called: one short line, which Slack reads as plain text."""
    for said in (tool.title, tool.annotations.get("title"), tool.name):
        if isinstance(said, str):
            text = without_hidden(said).replace("<", "").replace(">", "")
            if text := " ".join(text.split()):
                return text[:MAX_LABEL].strip()
    return "A tool without a name"


def why_unusable(tool: OutsideTool) -> str | None:
    """Why the tool can't be turned on, completing "It can't be used: ...", or None."""
    said = [tool.name, tool.title, tool.description, tool.input_schema, tool.annotations]
    if holds_hidden(said):
        return HIDDEN
    if len(tool.description.encode()) > MAX_WRITTEN_OUT:
        return TOO_LARGE
    try:
        schema_for_model(tool.input_schema)
    except SchemaRefused as err:
        return str(err)
    return None


@dataclass(frozen=True)
class Change:
    """A tool's row as it was and as it has to be; None for no row."""

    before: CustomTool | None
    after: CustomTool | None

    @property
    def pauses(self) -> bool:
        was_paused = self.before is not None and self.before.paused is not None
        return self.after is not None and self.after.is_on and not was_paused


def compare(
    tenant_id: str, connector: str, rows: Iterable[CustomTool], live: ToolList, now: datetime
) -> list[Change]:
    """What to change in ``rows`` for them to say what the system offers. Empty when each tool
    is as it was: then, and only then, a tool that is on and not paused may be called."""
    count = Counter([*(t.name for t in live.tools), *live.left_out])
    offered = {t.name: t for t in live.tools if len(t.name) <= MAX_TOOL_NAME}
    stored = {row.reviewed.name: row for row in rows}
    changes = []
    for name, row in stored.items():
        tool = offered.pop(name, None)
        after = _follow(row, tool, count[name] > 1, now)
        if after != row:
            changes.append(Change(row, after))
    taken = {row.action for row in stored.values()}
    for name, tool in offered.items():
        action = ids.custom_action_name(connector, name)
        if action in taken:  # as good as impossible, unless a system sets out to do it
            continue
        taken.add(action)
        new = CustomTool(tenant_id, connector, action, tool, definition_sha256(tool))
        changes.append(Change(None, _follow(new, tool, count[name] > 1, now)))
    return changes


def _follow(
    row: CustomTool, tool: OutsideTool | None, is_twice: bool, now: datetime
) -> CustomTool | None:
    sha256 = None if tool is None else definition_sha256(tool)
    if is_twice:
        found = Pause(Why.TWICE, now)
    elif tool is None or sha256 is None:
        if not row.is_on:
            return None
        found = Pause(Why.GONE, now)
    elif not row.is_on:
        if sha256 == row.sha256:
            return replace(row, paused=None)
        return replace(row, reviewed=tool, sha256=sha256, effect=WRITE, paused=None)
    elif sha256 == row.sha256 and row.paused is None:
        return row
    else:
        found = Pause(Why.CHANGED, now, tool, sha256)
    old = row.paused
    if old is None:
        return replace(row, paused=found)
    if (old.why, old.sha256) == (found.why, found.sha256):
        return row
    return replace(row, paused=replace(found, since=old.since))


def turned_off(tool: CustomTool) -> CustomTool | None:
    """A paused tool once an admin turned it off: it follows the system again."""
    off = replace(tool, is_on=False, effect=WRITE)
    paused = tool.paused
    if paused is None or paused.why is Why.TWICE:
        return off
    if paused.now is None or paused.sha256 is None:
        return None
    return replace(off, reviewed=paused.now, sha256=paused.sha256, paused=None)


def pause_text(system: CustomConnector, tool: CustomTool) -> str:
    """What happened to a paused tool, as a sentence."""
    assert tool.paused is not None
    label = label_of(tool.reviewed)
    match tool.paused.why:
        case Why.CHANGED:
            return f"{system.name} changed '{label}'."
        case Why.GONE:
            return f"{system.name} no longer offers '{label}'."
        case Why.TWICE:
            return f"{system.name} offers '{label}' twice, so it isn't clear which one is meant."


MAX_NAMED = 5


def pause_notice(system: CustomConnector, tools: list[CustomTool]) -> str:
    """What the admins are told about tools that were just paused."""
    lines = [pause_text(system, tool) for tool in tools[:MAX_NAMED]]
    if len(tools) > MAX_NAMED:
        lines.append(f"The same goes for {len(tools) - MAX_NAMED} more.")
    what = "it" if len(tools) == 1 else "them"
    lines.append(
        f"Agents can't use {what} until an admin has looked at {what}: on Settings, open "
        f"{system.name}."
    )
    return " ".join(lines)


class CustomCatalog:
    """Our own tools, and what an admin turned on of the systems the tenant connected itself."""

    def __init__(self, store: CustomConnectorStore, decisions: bool = False):
        self._store = store
        self._decisions = decisions

    async def tools(self, tenant_id: str, agent: AgentVersion) -> Mapping[str, ToolSpec]:
        found = own_tools(self._decisions)
        rows = await self._store.tools_on(tenant_id)
        labels = Counter((tool.connector, label_of(tool.reviewed)) for _, tool in rows)
        for system, tool in rows:
            label = label_of(tool.reviewed)
            if labels[(tool.connector, label)] > 1:
                label = f"{label} ({tool.reviewed.name[:MAX_LABEL]})"
            if tool.paused is not None:
                found.stopped[tool.action] = Stopped(
                    label, system.name, "is paused until an admin has looked at it"
                )
                continue
            try:
                schema = schema_for_model(tool.reviewed.input_schema)
            except SchemaRefused:
                found.stopped[tool.action] = Stopped(label, system.name, "can't be used")
                continue
            found[tool.action] = _spec(system, tool, label, schema)
        named = {name for name in effective_actions(agent) if is_custom_action(name)}
        if named - found.keys() - found.stopped.keys():
            for system in await self._store.all(tenant_id):
                for tool in await self._store.tools(tenant_id, system.connector):
                    if tool.action in named and not tool.is_on:
                        found.stopped[tool.action] = Stopped(
                            label_of(tool.reviewed), system.name, "is turned off by an admin"
                        )
        return found

    async def system_names(self, tenant_id: str) -> Mapping[str, str]:
        return {system.connector: system.name for system in await self._store.all(tenant_id)}


def _spec(
    system: CustomConnector, tool: CustomTool, label: str, schema: dict[str, Any]
) -> ToolSpec:
    is_read = tool.effect == READ
    return ToolSpec(
        name=tool.action,
        risk=RiskClass.READ if is_read else RiskClass.WRITE_IRREVERSIBLE,
        description=tool.reviewed.description or label,
        input_schema=schema,
        idempotency=None if is_read else SENT_ONCE,
        connector=system.connector,
        label=label,
        service=system.name,
        host=system.host,
    )
