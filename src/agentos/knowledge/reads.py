"""One row per scope the worker reads: how its first read went, and what the last run that
ended left out. IDs, states, counts, times and error type names only, never a title or page
text."""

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
    # When a run last ended that read everything it met: no page failed and none was deferred.
    finished_at: datetime | None = None
    failed_items: int = 0
    error: str | None = None
    # When a page of the scope was last left out because the workspace's content limit is
    # reached; None once a run found room for all of it. Only ``mark_full`` sets it.
    full_at: datetime | None = None
    # What the last run that ended left out (``RunOutcome``); None is not known. ``failed`` is
    # not ``failed_items``: that one is the first read's, and what the console shows. Only
    # ``run_ended`` sets these.
    failed: int | None = None
    deferred: int | None = None
    # When a run last met more pages or files than are read of one source.
    too_large_at: datetime | None = None
    unread_files: int | None = None


@dataclass(frozen=True)
class RunOutcome:
    """What one run over a scope left out, as counts."""

    failed: int  # pages or files that could not be read
    deferred: int  # left out for the monthly budget or the content limit
    too_large: bool = False  # the source holds more than one run may read
    root_gone: bool = False  # so nothing beneath it was seen
    unread_files: int | None = None  # Drive files of a kind that is not read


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
        """Insert or replace the scope's row, except its ``full_at`` and what ``run_ended``
        keeps besides ``finished_at``, which stay."""
        ...

    async def mark_full(self, tenant_id: str, scope: str, connector: str, at: datetime) -> None:
        """A page of the scope was left out: the workspace's content limit is reached. A scope
        with no row gets one that says it is being read, which the worker's pass settles."""
        ...

    async def clear_full(self, tenant_id: str, scope: str, run_started: datetime) -> None:
        """A run ended: forget a mark from before it started."""
        ...

    async def run_ended(
        self, tenant_id: str, scope: str, at: datetime, outcome: RunOutcome
    ) -> None:
        """Keep what the run left out. ``finished_at`` moves only when nothing failed and
        nothing was deferred; one from before outcomes were kept proves nothing, and goes. The
        mark that the scope is too large goes only with a run that could have seen it is not.
        Does nothing for a scope with no row."""
        ...

    async def recovered(self, tenant_id: str, scope: str, clean: bool = True) -> None:
        """A later complete run read the scope: a failed row becomes done and, when ``clean``,
        a done row loses its count of unread items. A row still reading is left alone."""
        ...

    async def delete(self, tenant_id: str, scope: str) -> None: ...


# What ``put`` leaves as it is.
_RUN_FIELDS = ("full_at", "failed", "deferred", "too_large_at", "unread_files")


def _seen(outcome: RunOutcome) -> tuple[bool, bool]:
    """Whether the run read everything it met, and whether it met everything there is, but for
    the size limit: nothing is seen beneath what failed."""
    saw_all = not outcome.failed and not outcome.root_gone
    return saw_all and not outcome.deferred, saw_all


class InMemoryKnowledgeReadStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], KnowledgeRead] = {}

    async def all(self, tenant_id: str) -> dict[str, KnowledgeRead]:
        return {scope: row for (tenant, scope), row in self._rows.items() if tenant == tenant_id}

    async def put(self, read: KnowledgeRead) -> None:
        held = self._rows.get((read.tenant_id, read.scope))
        kept = {name: getattr(held, name, None) for name in _RUN_FIELDS}
        self._rows[(read.tenant_id, read.scope)] = replace(read, **kept)

    async def mark_full(self, tenant_id: str, scope: str, connector: str, at: datetime) -> None:
        held = self._rows.get((tenant_id, scope))
        row = held or KnowledgeRead(tenant_id, scope, connector, READING, at)
        self._rows[(tenant_id, scope)] = replace(row, full_at=at)

    async def clear_full(self, tenant_id: str, scope: str, run_started: datetime) -> None:
        row = self._rows.get((tenant_id, scope))
        if row is not None and row.full_at is not None and row.full_at < run_started:
            self._rows[(tenant_id, scope)] = replace(row, full_at=None)

    async def recovered(self, tenant_id: str, scope: str, clean: bool = True) -> None:
        row = self._rows.get((tenant_id, scope))
        if row is not None and (row.state == FAILED or (row.state == DONE and clean)):
            self._rows[(tenant_id, scope)] = replace(row, state=DONE, failed_items=0, error=None)

    async def run_ended(
        self, tenant_id: str, scope: str, at: datetime, outcome: RunOutcome
    ) -> None:
        row = self._rows.get((tenant_id, scope))
        if row is None:
            return
        whole, saw_all = _seen(outcome)
        finished_at = None if row.failed is None else row.finished_at
        too_large_at = None if saw_all else row.too_large_at
        self._rows[(tenant_id, scope)] = replace(
            row,
            failed=outcome.failed,
            deferred=outcome.deferred,
            finished_at=at if whole else finished_at,
            too_large_at=at if outcome.too_large else too_large_at,
            unread_files=row.unread_files if outcome.root_gone else outcome.unread_files,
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
                f"SELECT {_COLUMNS}, {', '.join(_RUN_FIELDS)} FROM knowledge_reads"
                " WHERE tenant_id = %s",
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

    async def recovered(self, tenant_id: str, scope: str, clean: bool = True) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                """
                UPDATE knowledge_reads
                SET state = 'done', failed_items = 0, error = NULL
                WHERE tenant_id = %s AND scope = %s
                  AND (state = 'failed' OR (state = 'done' AND %s))
                """,
                (tenant_id, scope, clean),
            )

    async def run_ended(
        self, tenant_id: str, scope: str, at: datetime, outcome: RunOutcome
    ) -> None:
        whole, saw_all = _seen(outcome)
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                """
                UPDATE knowledge_reads
                SET failed = %(failed)s, deferred = %(deferred)s,
                    finished_at = CASE WHEN %(whole)s THEN %(at)s::timestamptz
                                       WHEN failed IS NOT NULL THEN finished_at END,
                    too_large_at = CASE WHEN %(too_large)s THEN %(at)s::timestamptz
                                        WHEN NOT %(saw_all)s THEN too_large_at END,
                    unread_files = CASE WHEN %(root_gone)s THEN unread_files
                                        ELSE %(unread_files)s::integer END
                WHERE tenant_id = %(tenant)s AND scope = %(scope)s
                """,
                {
                    "failed": outcome.failed,
                    "deferred": outcome.deferred,
                    "whole": whole,
                    "saw_all": saw_all,
                    "too_large": outcome.too_large,
                    "root_gone": outcome.root_gone,
                    "unread_files": outcome.unread_files,
                    "at": at,
                    "tenant": tenant_id,
                    "scope": scope,
                },
            )

    async def delete(self, tenant_id: str, scope: str) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                "DELETE FROM knowledge_reads WHERE tenant_id = %s AND scope = %s",
                (tenant_id, scope),
            )
