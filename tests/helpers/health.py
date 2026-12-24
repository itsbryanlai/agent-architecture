"""A health store that flips between two steps: the race between a check and a write."""

from datetime import UTC, datetime

from agentos.agent_health import UNAVAILABLE, AgentHealth, InMemoryAgentHealthStore
from agentos.connector_health import (
    BROKEN,
    SIGN_IN_LOST,
    ConnectorHealth,
    InMemoryConnectorHealthStore,
)

FLIPPED_AT = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)


class BrokenForOneRead(InMemoryConnectorHealthStore):
    """Once ``arm``ed, shows the connector broken for its second read only: the pre-write check
    passes, the write is refused, and the connection is back a moment later."""

    def __init__(self):
        super().__init__()
        self.reads: int | None = None

    def arm(self) -> None:
        self.reads = 0

    async def get(self, tenant_id, connector):
        if self.reads is not None:
            self.reads += 1
            if self.reads == 2:
                return ConnectorHealth(
                    tenant_id, connector, BROKEN, SIGN_IN_LOST, FLIPPED_AT, FLIPPED_AT
                )
        return await super().get(tenant_id, connector)


class FlipsAfterReads(InMemoryAgentHealthStore):
    """Shows no row for the first reads, then unavailable: a health transition between two steps."""

    def __init__(self, quiet_reads: int):
        super().__init__()
        self.quiet_reads = quiet_reads
        self.reads = 0

    async def get(self, tenant_id, agent_id):
        self.reads += 1
        if self.reads > self.quiet_reads:
            await self.record(
                AgentHealth(
                    tenant_id, agent_id, 1, UNAVAILABLE, "grant 'IT requests': problem", FLIPPED_AT
                )
            )
        return await super().get(tenant_id, agent_id)
