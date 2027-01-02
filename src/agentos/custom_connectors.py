"""The systems a tenant connected itself: their rows, their tools' rows and their names.

A system is the connector ``custom:<id>``. Its row says where it is and where an admin signed
in for it; the sign-in itself is the encrypted credential ``connector:<id>``. ``address`` can hold
a secret, so pages and logs name the host only. How a system is connected and its sign-in kept
fresh is ``custom_systems``.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol

from psycopg import errors
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from agentos.access_diff import read_as
from agentos.connectors import registry
from agentos.connectors.mcp_client import OutsideTool
from agentos.connectors.outside_http import Address
from agentos.hidden_text import without_hidden
from agentos.stores import joined_transaction, tenant_transaction
from agentos.usage import utcnow

MAX_NAME = 60
READ, WRITE = "read", "write"


@dataclass(frozen=True)
class CustomConnector:
    """``issuer`` and what follows it are None for a system that asks for no sign-in."""

    tenant_id: str
    connector: str
    name: str
    address: str = field(repr=False)
    issuer: str | None
    token_endpoint: str | None
    revocation_endpoint: str | None
    client_id: str | None
    connected_by: str
    connected_at: datetime

    @property
    def host(self) -> str:
        return Address.parse(self.address).host


class Why(StrEnum):
    """Why a tool is paused."""

    CHANGED = "changed"
    GONE = "gone"
    TWICE = "twice"  # two tools of that name: there is no telling which one a call would reach


@dataclass(frozen=True)
class Pause:
    """What was found instead of what an admin reviewed. ``now`` is the definition there is now
    and ``sha256`` its hash; both are None when there is no one definition."""

    why: Why
    since: datetime
    now: OutsideTool | None = None
    sha256: str | None = None


@dataclass(frozen=True)
class CustomTool:
    """One tool of a system. ``reviewed`` is what an admin sees and decides about, ``sha256``
    the hash of it. A tool that is on may be used only while it isn't paused."""

    tenant_id: str
    connector: str
    action: str
    reviewed: OutsideTool
    sha256: str
    effect: str = WRITE
    is_on: bool = False
    paused: Pause | None = None


class NameTaken(Exception):
    """Another system of the tenant has a name that reads the same."""


def clean_name(text: str) -> str:
    """``text`` as a name: one line, no hidden characters, not too long. May be empty. Without
    the brackets Slack makes a mention or a link of."""
    plain = without_hidden(unicodedata.normalize("NFKC", text))
    plain = re.sub("[\ufffd<>]", "", plain)
    return " ".join(plain.split())[:MAX_NAME].strip()


def name_key(name: str) -> str:
    """The same for two names a person can't tell apart by reading them."""
    return read_as(clean_name(name))


def is_reserved(name: str) -> bool:
    """Whether ``name`` reads as one of the systems everybody can connect."""
    entries = map(registry.entry, registry.CONNECTORS)
    ours = {name_key(words) for entry in entries for words in (entry.label, entry.short)}
    return name_key(name) in ours | {"slack"}


def free_name(title: str, host: str, others: Iterable[CustomConnector]) -> str:
    """A name for a new system from the title its server gives, told apart from ``others``."""
    taken = {name_key(other.name) for other in others}
    base = clean_name(title) or host[:MAX_NAME]
    with_host = f"{base[: MAX_NAME // 2].strip()} ({host[: MAX_NAME // 2 - 3]})"
    numbered = (f"{base[: MAX_NAME - 5].strip()} {n}" for n in range(2, len(taken) + 4))
    return next(
        name
        for name in (base, with_host, *numbered)
        if name_key(name) not in taken and not is_reserved(name)
    )


class CustomConnectorStore(Protocol):
    async def all(self, tenant_id: str, conn: Any = None) -> list[CustomConnector]:
        """The tenant's systems, by name."""
        ...

    async def get(
        self, tenant_id: str, connector: str, conn: Any = None
    ) -> CustomConnector | None: ...

    async def save(self, system: CustomConnector, conn: Any = None) -> None:
        """Store the system, over the row of the same connector. Its tools stay. ``NameTaken``
        when another one has a name that reads the same."""
        ...

    async def delete(self, tenant_id: str, connector: str, conn: Any = None) -> bool:
        """Remove the system and its tools. False when there was none."""
        ...

    async def take_lease(self, tenant_id: str, connector: str, holder: str, seconds: float) -> bool:
        """Whether ``holder`` alone may renew the system's sign-in, for ``seconds``."""
        ...

    async def drop_lease(self, tenant_id: str, connector: str, holder: str) -> None: ...

    async def tools(self, tenant_id: str, connector: str, conn: Any = None) -> list[CustomTool]:
        """The system's tools, by the system's names for them."""
        ...

    async def tools_on(self, tenant_id: str) -> list[tuple[CustomConnector, CustomTool]]:
        """Every tool that is on in the tenant, the paused ones too, with its system: by the
        system's name, then the tool's."""
        ...

    async def save_tool(self, tool: CustomTool, conn: Any = None) -> None:
        """Store the tool, over the row of the same name."""
        ...

    async def delete_tool(self, tool: CustomTool, conn: Any = None) -> None: ...


async def name_of(store: CustomConnectorStore, tenant_id: str, connector: str) -> str:
    """What the tenant calls the system; empty when it has none by that ID."""
    system = await store.get(tenant_id, connector)
    return "" if system is None else system.name


class InMemoryCustomConnectorStore:
    def __init__(self, clock: Callable[[], datetime] = utcnow) -> None:
        self._clock = clock
        self._rows: dict[tuple[str, str], CustomConnector] = {}
        self._tools: dict[tuple[str, str, str], CustomTool] = {}
        self._leases: dict[tuple[str, str], tuple[str, datetime]] = {}

    def snapshot(self) -> Any:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._rows), dict(self._tools)

    def restore(self, state: Any) -> None:
        self._rows, self._tools = dict(state[0]), dict(state[1])

    async def all(self, tenant_id: str, conn: Any = None) -> list[CustomConnector]:
        found = [row for (tenant, _), row in self._rows.items() if tenant == tenant_id]
        return sorted(found, key=lambda row: name_key(row.name))

    async def get(self, tenant_id: str, connector: str, conn: Any = None) -> CustomConnector | None:
        return self._rows.get((tenant_id, connector))

    async def save(self, system: CustomConnector, conn: Any = None) -> None:
        for other in await self.all(system.tenant_id):
            if other.connector == system.connector:
                continue
            if name_key(other.name) == name_key(system.name):
                raise NameTaken
            if other.address == system.address:
                raise ValueError("the tenant has a system at this address")
        self._rows[(system.tenant_id, system.connector)] = system

    async def delete(self, tenant_id: str, connector: str, conn: Any = None) -> bool:
        self._tools = {k: v for k, v in self._tools.items() if k[:2] != (tenant_id, connector)}
        return self._rows.pop((tenant_id, connector), None) is not None

    async def take_lease(self, tenant_id: str, connector: str, holder: str, seconds: float) -> bool:
        key, now = (tenant_id, connector), self._clock()
        if key not in self._rows or (key in self._leases and self._leases[key][1] > now):
            return False
        self._leases[key] = (holder, now + timedelta(seconds=seconds))
        return True

    async def drop_lease(self, tenant_id: str, connector: str, holder: str) -> None:
        if self._leases.get((tenant_id, connector), ("",))[0] == holder:
            del self._leases[(tenant_id, connector)]

    async def tools(self, tenant_id: str, connector: str, conn: Any = None) -> list[CustomTool]:
        found = [t for key, t in self._tools.items() if key[:2] == (tenant_id, connector)]
        return sorted(found, key=lambda tool: tool.reviewed.name)

    async def tools_on(self, tenant_id: str) -> list[tuple[CustomConnector, CustomTool]]:
        return [
            (system, tool)
            for system in await self.all(tenant_id)
            for tool in await self.tools(tenant_id, system.connector)
            if tool.is_on
        ]

    async def save_tool(self, tool: CustomTool, conn: Any = None) -> None:
        self._tools[(tool.tenant_id, tool.connector, tool.reviewed.name)] = tool

    async def delete_tool(self, tool: CustomTool, conn: Any = None) -> None:
        self._tools.pop((tool.tenant_id, tool.connector, tool.reviewed.name), None)


_COLUMNS = (
    "tenant_id, connector, name, address, issuer, token_endpoint, revocation_endpoint, "
    "client_id, connected_by, connected_at"
)
_TOOL_COLUMNS = (
    "tenant_id, connector, tool_name, action, title, description, input_schema, annotations, "
    "sha256, effect, is_on, paused"
)


def _paused(stored: dict[str, Any] | None) -> Pause | None:
    if stored is None:
        return None
    now = stored["now"]
    return Pause(
        Why(stored["why"]),
        datetime.fromisoformat(stored["since"]),
        None if now is None else OutsideTool(**now),
        stored["sha256"],
    )


def _tool(row: Sequence[Any]) -> CustomTool:
    tenant_id, connector, name, action, title, description, schema, annotations, *rest = row
    sha256, effect, is_on, paused = rest
    reviewed = OutsideTool(name, title, description, schema, annotations)
    return CustomTool(
        tenant_id, connector, action, reviewed, sha256, effect, is_on, _paused(paused)
    )


class PostgresCustomConnectorStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def all(self, tenant_id: str, conn: Any = None) -> list[CustomConnector]:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"SELECT {_COLUMNS} FROM custom_connectors WHERE tenant_id = %s "
                'ORDER BY name_key COLLATE "C"',
                (tenant_id,),
            )
            return [CustomConnector(*row) for row in await cur.fetchall()]

    async def get(self, tenant_id: str, connector: str, conn: Any = None) -> CustomConnector | None:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"SELECT {_COLUMNS} FROM custom_connectors WHERE tenant_id = %s AND connector = %s",
                (tenant_id, connector),
            )
            row = await cur.fetchone()
        return None if row is None else CustomConnector(*row)

    async def save(self, system: CustomConnector, conn: Any = None) -> None:
        try:
            async with joined_transaction(self._pool, system.tenant_id, conn) as db:
                await db.execute(
                    f"INSERT INTO custom_connectors ({_COLUMNS}, name_key) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (tenant_id, connector) DO UPDATE SET "
                    "name = EXCLUDED.name, name_key = EXCLUDED.name_key, "
                    "address = EXCLUDED.address, issuer = EXCLUDED.issuer, "
                    "token_endpoint = EXCLUDED.token_endpoint, "
                    "revocation_endpoint = EXCLUDED.revocation_endpoint, "
                    "client_id = EXCLUDED.client_id, connected_by = EXCLUDED.connected_by, "
                    "connected_at = EXCLUDED.connected_at",
                    (
                        system.tenant_id,
                        system.connector,
                        system.name,
                        system.address,
                        system.issuer,
                        system.token_endpoint,
                        system.revocation_endpoint,
                        system.client_id,
                        system.connected_by,
                        system.connected_at,
                        name_key(system.name),
                    ),
                )
        except errors.UniqueViolation as err:
            if err.diag.constraint_name != "custom_connectors_name_key":
                raise
            raise NameTaken from None

    async def delete(self, tenant_id: str, connector: str, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                "DELETE FROM custom_connectors WHERE tenant_id = %s AND connector = %s",
                (tenant_id, connector),
            )
            return cur.rowcount > 0

    async def take_lease(self, tenant_id: str, connector: str, holder: str, seconds: float) -> bool:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                "UPDATE custom_connectors SET lease_holder = %s, "
                "lease_until = now() + make_interval(secs => %s) "
                "WHERE tenant_id = %s AND connector = %s "
                "AND (lease_until IS NULL OR lease_until <= now())",
                (holder, seconds, tenant_id, connector),
            )
            return cur.rowcount > 0

    async def drop_lease(self, tenant_id: str, connector: str, holder: str) -> None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            await db.execute(
                "UPDATE custom_connectors SET lease_holder = NULL, lease_until = NULL "
                "WHERE tenant_id = %s AND connector = %s AND lease_holder = %s",
                (tenant_id, connector, holder),
            )

    async def tools(self, tenant_id: str, connector: str, conn: Any = None) -> list[CustomTool]:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute(
                f"SELECT {_TOOL_COLUMNS} FROM custom_tools "
                'WHERE tenant_id = %s AND connector = %s ORDER BY tool_name COLLATE "C"',
                (tenant_id, connector),
            )
            return [_tool(row) for row in await cur.fetchall()]

    async def tools_on(self, tenant_id: str) -> list[tuple[CustomConnector, CustomTool]]:
        systems = ", ".join(f"c.{column}" for column in _COLUMNS.split(", "))
        tools = ", ".join(f"t.{column}" for column in _TOOL_COLUMNS.split(", "))
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"SELECT {systems}, {tools} FROM custom_tools t JOIN custom_connectors c "
                "ON c.tenant_id = t.tenant_id AND c.connector = t.connector "
                "WHERE t.tenant_id = %s AND t.is_on "
                'ORDER BY c.name_key COLLATE "C", t.tool_name COLLATE "C"',
                (tenant_id,),
            )
            split = len(_COLUMNS.split(", "))
            return [
                (CustomConnector(*row[:split]), _tool(row[split:])) for row in await cur.fetchall()
            ]

    async def save_tool(self, tool: CustomTool, conn: Any = None) -> None:
        reviewed, paused = tool.reviewed, tool.paused
        async with joined_transaction(self._pool, tool.tenant_id, conn) as db:
            await db.execute(
                f"INSERT INTO custom_tools ({_TOOL_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (tenant_id, connector, tool_name) DO UPDATE SET "
                "action = EXCLUDED.action, title = EXCLUDED.title, "
                "description = EXCLUDED.description, input_schema = EXCLUDED.input_schema, "
                "annotations = EXCLUDED.annotations, sha256 = EXCLUDED.sha256, "
                "effect = EXCLUDED.effect, is_on = EXCLUDED.is_on, paused = EXCLUDED.paused",
                (
                    tool.tenant_id,
                    tool.connector,
                    reviewed.name,
                    tool.action,
                    reviewed.title,
                    reviewed.description,
                    Jsonb(reviewed.input_schema),
                    Jsonb(reviewed.annotations),
                    tool.sha256,
                    tool.effect,
                    tool.is_on,
                    None
                    if paused is None
                    else Jsonb({**asdict(paused), "since": paused.since.isoformat()}),
                ),
            )

    async def delete_tool(self, tool: CustomTool, conn: Any = None) -> None:
        async with joined_transaction(self._pool, tool.tenant_id, conn) as db:
            await db.execute(
                "DELETE FROM custom_tools "
                "WHERE tenant_id = %s AND connector = %s AND tool_name = %s",
                (tool.tenant_id, tool.connector, tool.reviewed.name),
            )
