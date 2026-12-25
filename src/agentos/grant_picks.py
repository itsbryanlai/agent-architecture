"""Which granted Notion objects were chosen from the creator's own Notion account.

Notion has no "act as this user" for the tenant's integration, so the console cannot ask
Notion whether a creator may see a database. The practical form is a picker: the creator
signs in to Notion (see ``notion_picker``), the console lists what *their* token can
search, and only an object picked from that list counts as one the creator may grant. A
pick is recorded here per agent: the Notion ID, its kind, who chose it and when. Never a
title, page text or the creator's token.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos.connectors.notion import normalize_id
from agentos.stores import joined_transaction


class GrantNotPicked(Exception):
    """A submit or test run was refused because a new grant was not chosen from the
    creator's Notion."""


@dataclass(frozen=True)
class PickedObject:
    """An object the creator's Notion token lists. ``title`` is for the picker page only."""

    id: str
    kind: str  # "database" or "page"
    title: str = ""


@dataclass(frozen=True)
class PickRecord:
    tenant_id: str
    agent_id: str
    notion_id: str
    kind: str
    picked_by: str
    picked_at: datetime
    # Who chose it before ``picked_by``, the last one to.
    earlier_pickers: tuple[str, ...] = ()
    # The list was taken out of a draft since it was last chosen, so nobody is asked about it.
    set_aside: bool = False

    def chosen_by(self, user_id: str) -> bool:
        return user_id == self.picked_by or user_id in self.earlier_pickers


class GrantPickStore(Protocol):
    async def record(
        self,
        tenant_id: str,
        agent_id: str,
        objects: list[PickedObject],
        picked_by: str,
        at: datetime,
        conn: Any = None,
    ) -> None:
        """Remember that ``picked_by`` chose these objects for the agent. Choosing one again
        refreshes who and when, keeps who chose it before, and ends a setting aside."""
        ...

    async def set_aside(
        self, tenant_id: str, agent_id: str, notion_ids: set[str], conn: Any = None
    ) -> None:
        """Mark these picks (normalised IDs) as taken out of a draft. No pick is deleted."""
        ...

    async def for_agent(
        self, tenant_id: str, agent_id: str, conn: Any = None
    ) -> dict[str, PickRecord]:
        """The agent's picks by normalised Notion ID."""
        ...

    async def for_tenant(self, tenant_id: str) -> dict[str, set[str]]:
        """Every agent's picked Notion IDs (normalised), by agent ID."""
        ...


class InMemoryGrantPickStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, str], PickRecord] = {}

    async def record(self, tenant_id, agent_id, objects, picked_by, at, conn=None) -> None:
        for obj in objects:
            key = normalize_id(obj.id)
            held = self._rows.get((tenant_id, agent_id, key))
            before = () if held is None else (*held.earlier_pickers, held.picked_by)
            earlier = tuple(p for p in dict.fromkeys(before) if p != picked_by)
            self._rows[(tenant_id, agent_id, key)] = PickRecord(
                tenant_id, agent_id, key, obj.kind, picked_by, at, earlier
            )

    async def set_aside(self, tenant_id, agent_id, notion_ids, conn=None) -> None:
        for notion_id in notion_ids:
            key = (tenant_id, agent_id, notion_id)
            if held := self._rows.get(key):
                self._rows[key] = replace(held, set_aside=True)

    async def for_agent(self, tenant_id, agent_id, conn=None) -> dict[str, PickRecord]:
        return {
            key[2]: row
            for key, row in self._rows.items()
            if key[0] == tenant_id and key[1] == agent_id
        }

    async def for_tenant(self, tenant_id) -> dict[str, set[str]]:
        found: dict[str, set[str]] = {}
        for tenant, agent_id, notion_id in self._rows:
            if tenant == tenant_id:
                found.setdefault(agent_id, set()).add(notion_id)
        return found

    def snapshot(self) -> dict:
        return copy.copy(self._rows)

    def restore(self, state: dict) -> None:
        self._rows = state


class PostgresGrantPickStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def record(self, tenant_id, agent_id, objects, picked_by, at, conn=None) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as joined:
            for obj in objects:
                await joined.execute(
                    """
                    INSERT INTO grant_picks
                      (tenant_id, agent_id, notion_id, kind, picked_by, picked_at)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tenant_id, agent_id, notion_id)
                    DO UPDATE SET kind = EXCLUDED.kind, picked_by = EXCLUDED.picked_by,
                                  picked_at = EXCLUDED.picked_at, set_aside = false,
                                  earlier_pickers = array_remove(
                                    array_remove(grant_picks.earlier_pickers, grant_picks.picked_by)
                                      || grant_picks.picked_by,
                                    EXCLUDED.picked_by)
                    """,
                    (tenant_id, agent_id, normalize_id(obj.id), obj.kind, picked_by, at),
                )

    async def set_aside(self, tenant_id, agent_id, notion_ids, conn=None) -> None:
        async with joined_transaction(self._pool, tenant_id, conn) as joined:
            await joined.execute(
                """
                UPDATE grant_picks SET set_aside = true
                WHERE tenant_id = %s AND agent_id = %s AND notion_id = ANY(%s)
                """,
                (tenant_id, agent_id, list(notion_ids)),
            )

    async def for_agent(self, tenant_id, agent_id, conn=None) -> dict[str, PickRecord]:
        async with joined_transaction(self._pool, tenant_id, conn) as joined:
            cur = await joined.execute(
                """
                SELECT tenant_id, agent_id, notion_id, kind, picked_by, picked_at, earlier_pickers,
                       set_aside
                FROM grant_picks WHERE tenant_id = %s AND agent_id = %s
                """,
                (tenant_id, agent_id),
            )
            rows = await cur.fetchall()
        return {row[2]: PickRecord(*row[:6], tuple(row[6]), row[7]) for row in rows}

    async def for_tenant(self, tenant_id) -> dict[str, set[str]]:
        async with joined_transaction(self._pool, tenant_id, None) as joined:
            cur = await joined.execute(
                "SELECT agent_id, notion_id FROM grant_picks WHERE tenant_id = %s", (tenant_id,)
            )
            rows = await cur.fetchall()
        found: dict[str, set[str]] = {}
        for agent_id, notion_id in rows:
            found.setdefault(agent_id, set()).add(notion_id)
        return found
