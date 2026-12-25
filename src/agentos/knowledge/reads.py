"""One row per scope the worker reads: how its first read went. IDs, states, counts, times
and error type names only, never a title or page text."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Protocol

from psycopg_pool import AsyncConnectionPool

from agentos.stores import tenant_transaction

READING = "reading"
DONE = "done"
FAILED = "failed"

WAITING = "Waiting to start"
CONTENT_FULL_TEXT = (
    "This workspace has stored as much content as it can, so some of it wasn't read. "
    "Remove content or contact us."
)


@dataclass(frozen=True)
class KnowledgeRead:
    tenant_id: str
    scope: str
    connector: str  # "notion" or "drive"
    state: str
    started_at: datetime
    finished_at: datetime | None = None
    failed_items: int = 0
    error: str | None = None
    # When a page of the scope was last left out because the workspace's content limit is
    # reached; None once a run found room for all of it. Only ``mark_full`` sets it.
    full_at: datetime | None = None


def read_line(read: KnowledgeRead | None, stored: int, noun: str = "page") -> str:
    """What a version page says about one granted scope; ``stored`` counts its stored pages."""
    count = f"{stored} {noun}" if stored == 1 else f"{stored} {noun}s"
    if read is None:
        return WAITING
    if read.full_at is not None:
        return f"{count} read. {CONTENT_FULL_TEXT}"
    if read.state == READING:
        return f"Reading… {count} so far"
    if read.state == FAILED:
        return "Couldn't be read. It will be tried again tonight."
    missed = f", {read.failed_items} could not be read" if read.failed_items else ""
    return f"Read: {count}{missed}"


class KnowledgeReadStore(Protocol):
    async def all(self, tenant_id: str) -> dict[str, KnowledgeRead]:
        """The tenant's rows by scope."""
        ...

    async def put(self, read: KnowledgeRead) -> None:
        """Insert or replace the scope's row, except its ``full_at``, which stays."""
        ...

    async def mark_full(self, tenant_id: str, scope: str, connector: str, at: datetime) -> None:
        """A page of the scope was left out: the workspace's content limit is reached. A scope
        with no row gets one that says it is being read, which the worker's pass settles."""
        ...

    async def clear_full(self, tenant_id: str, scope: str, run_started: datetime) -> None:
        """A run that saw the whole scope ended: forget a mark from before it started."""
        ...

    async def recovered(self, tenant_id: str, scope: str, at: datetime, clean: bool = True) -> None:
        """A later complete run read the scope: a failed row becomes done and, when ``clean``,
        a done row loses its count of unread items. A row still reading is left alone."""
        ...

    async def delete(self, tenant_id: str, scope: str) -> None: ...


class InMemoryKnowledgeReadStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], KnowledgeRead] = {}

    async def all(self, tenant_id: str) -> dict[str, KnowledgeRead]:
        return {scope: row for (tenant, scope), row in self._rows.items() if tenant == tenant_id}

    async def put(self, read: KnowledgeRead) -> None:
        held = self._rows.get((read.tenant_id, read.scope))
        full_at = None if held is None else held.full_at
        self._rows[(read.tenant_id, read.scope)] = replace(read, full_at=full_at)

    async def mark_full(self, tenant_id: str, scope: str, connector: str, at: datetime) -> None:
        held = self._rows.get((tenant_id, scope))
        row = held or KnowledgeRead(tenant_id, scope, connector, READING, at)
        self._rows[(tenant_id, scope)] = replace(row, full_at=at)

    async def clear_full(self, tenant_id: str, scope: str, run_started: datetime) -> None:
        row = self._rows.get((tenant_id, scope))
        if row is not None and row.full_at is not None and row.full_at < run_started:
            self._rows[(tenant_id, scope)] = replace(row, full_at=None)

    async def recovered(self, tenant_id: str, scope: str, at: datetime, clean: bool = True) -> None:
        row = self._rows.get((tenant_id, scope))
        if row is not None and (row.state == FAILED or (row.state == DONE and clean)):
            self._rows[(tenant_id, scope)] = replace(
                row, state=DONE, finished_at=at, failed_items=0, error=None
            )

    async def delete(self, tenant_id: str, scope: str) -> None:
        self._rows.pop((tenant_id, scope), None)


_COLUMNS = "tenant_id, scope, connector, state, started_at, finished_at, failed_items, error"


class PostgresKnowledgeReadStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def all(self, tenant_id: str) -> dict[str, KnowledgeRead]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS}, full_at FROM knowledge_reads WHERE tenant_id = %s",
                (tenant_id,),
            )
            return {row[1]: KnowledgeRead(*row) for row in await cur.fetchall()}

    async def put(self, read: KnowledgeRead) -> None:
        async with tenant_transaction(self._pool, read.tenant_id) as conn:
            await conn.execute(
                f"""
                INSERT INTO knowledge_reads ({_COLUMNS})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, scope) DO UPDATE SET
                  connector = EXCLUDED.connector, state = EXCLUDED.state,
                  started_at = EXCLUDED.started_at, finished_at = EXCLUDED.finished_at,
                  failed_items = EXCLUDED.failed_items, error = EXCLUDED.error
                """,
                (
                    read.tenant_id,
                    read.scope,
                    read.connector,
                    read.state,
                    read.started_at,
                    read.finished_at,
                    read.failed_items,
                    read.error,
                ),
            )

    async def mark_full(self, tenant_id: str, scope: str, connector: str, at: datetime) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                """
                INSERT INTO knowledge_reads
                  (tenant_id, scope, connector, state, started_at, full_at)
                VALUES (%s, %s, %s, 'reading', %s, %s)
                ON CONFLICT (tenant_id, scope) DO UPDATE SET full_at = EXCLUDED.full_at
                """,
                (tenant_id, scope, connector, at, at),
            )

    async def clear_full(self, tenant_id: str, scope: str, run_started: datetime) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                "UPDATE knowledge_reads SET full_at = NULL"
                " WHERE tenant_id = %s AND scope = %s AND full_at < %s",
                (tenant_id, scope, run_started),
            )

    async def recovered(self, tenant_id: str, scope: str, at: datetime, clean: bool = True) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                """
                UPDATE knowledge_reads
                SET state = 'done', finished_at = %s, failed_items = 0, error = NULL
                WHERE tenant_id = %s AND scope = %s
                  AND (state = 'failed' OR (state = 'done' AND %s))
                """,
                (at, tenant_id, scope, clean),
            )

    async def delete(self, tenant_id: str, scope: str) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                "DELETE FROM knowledge_reads WHERE tenant_id = %s AND scope = %s",
                (tenant_id, scope),
            )
