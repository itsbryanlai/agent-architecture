"""A second source of tools beside our manifests: those of a system a tenant connected itself."""

from agentos import ids
from agentos.connectors.manifest import TOOLS, RiskClass, ToolSpec

CUSTOM = "custom:ab12cd34ef"
LOOK_UP = ids.custom_action_name(CUSTOM, "look up ticket")
CLOSE = ids.custom_action_name(CUSTOM, "close ticket")
FILE = ids.custom_action_name(CUSTOM, "file ticket")


def custom_tool(name: str, label: str, risk: RiskClass = RiskClass.READ) -> ToolSpec:
    return ToolSpec(
        name=name,
        risk=risk,
        description=label,
        input_schema={"type": "object", "properties": {"title": {"type": "string"}}},
        idempotency=None if risk is RiskClass.READ else "marker_property",
        connector=CUSTOM,
        label=label,
        service="Tickets",
    )


class TenantCatalog:
    """Our manifests' tools and ``extra``. ``gone`` drops tools of either, as when a system is
    disconnected."""

    def __init__(self, *extra: ToolSpec):
        self._tools = {**TOOLS, **{spec.name: spec for spec in extra}}

    def gone(self, *names: str) -> None:
        for name in names:
            del self._tools[name]

    async def tools(self, tenant_id, agent):
        return dict(self._tools)

    async def system_names(self, tenant_id):
        return {CUSTOM: "Tickets"}


def ticket_tools() -> list[ToolSpec]:
    return [
        custom_tool(LOOK_UP, "Look up tickets"),
        custom_tool(CLOSE, "Close tickets", RiskClass.WRITE_IRREVERSIBLE),
        custom_tool(FILE, "File tickets", RiskClass.WRITE_IRREVERSIBLE),
    ]
