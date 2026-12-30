"""The store of indexed knowledge: one row per page and one per chunk.

Rules kept here:

* The agent uses its own access. A search is limited to the scopes the caller
  passes (the roots granted to that agent), and the tenant and scope filter is
  part of the SQL query itself, never applied to results afterwards.
* Every row and every query carries the tenant ID.
* The database enforces tenant separation with row-level security: every call
  runs in a transaction that first sets the tenant. The explicit tenant
  conditions in the SQL are a second line of defense.
* Page text lives only in this store, never in Temporal workflow history.
* A workspace the platform limits (``tenants.platform_max_chunks``) stores no page that would
  take it past that many pieces. A stored page takes one piece, and each of its chunks one
  more, so a page with no chunks counts too. A page is stored whole or not at all, under a
  lock per tenant, so pages stored at the same moment do not pass the limit together. A page
  may always be replaced by one that takes no more pieces, and deleted, at the limit or over
  it. A workspace with a spending cap and no such number stores no more than it has.
* A stored title is cut to the length the chunk prefix keeps, and an over-long URL is not
  stored.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos.knowledge.notion_text import CHUNK_CHARS, join_chunks
from agentos.stores import tenant_transaction

URL_MAX = 2048


def _bounded(title: str, url: str) -> tuple[str, str]:
    """The title and URL as they are stored. A cut URL would be a broken link, so a longer
    one is stored as no URL."""
    return title[:CHUNK_CHARS], url if len(url) <= URL_MAX else ""


@dataclass
class ChunkHit:
    scope: str
    page_id: str
    chunk_no: int
    text: str
    title: str
    url: str
    distance: float
    # Where the page sat when it was indexed (see ``PageSync``); empty on a row from before
    # that was recorded.
    parent_ref: str = ""
    ancestors: list[str] = field(default_factory=list)


@dataclass
class PageSync:
    """What a sync records about a page besides its text.

    ``ancestors`` are page IDs from the scope's root page down to the page's parent (empty
    for the root itself). ``parent_ref`` is the ID of the parent Notion reported, which may
    be a block or a database: a search compares it with Notion's answer to notice a move.
    ``row_page_ids`` are the rows of the page's child databases at the last read.
    ``too_deep`` says that text may lie deeper in the page than it is read, ``bare_headings``
    are its headings with no text under them, which are in no chunk. Both are kept for Notion
    pages; None is not known. ``gaps_edited_time`` is the ``last_edited_time`` they were read
    at: a store gives them back only while the page's is the same.
    """

    embed_model: str = ""
    last_edited_time: str = ""
    parent_ref: str = ""
    ancestors: list[str] = field(default_factory=list)
    child_page_ids: list[str] = field(default_factory=list)
    child_database_ids: list[str] = field(default_factory=list)
    row_page_ids: list[str] = field(default_factory=list)
    too_deep: bool | None = None
    bare_headings: list[str] | None = None
    gaps_edited_time: str | None = None


@dataclass
class ScannedPage:
    """One stored page with all its text (``KnowledgeStore.scan_text``).

    ``text`` holds its headings and body, not its title, and no heading of ``bare_headings``.
    At each position in ``word_edges`` a word may begin or end though no space shows it (see
    ``join_chunks``). ``bare_headings`` and ``too_deep`` are ``PageSync``'s.
    """

    scope: str
    page_id: str
    title: str
    url: str
    parent_ref: str
    ancestors: list[str]
    text: str
    word_edges: list[int]
    bare_headings: list[str] | None
    too_deep: bool | None


@dataclass
class PageState:
    """One stored page row, without its text."""

    content_hash: str
    indexed_at: datetime
    sync: PageSync


@dataclass
class ScopeHealth:
    """A scope whose root page is gone: how many runs in a row saw it, and whether the
    owner has been told."""

    consecutive_gone: int
    first_seen: datetime
    notified_at: datetime | None


class StorageFull(Exception):
    """The page would take the workspace past the content the platform lets it store."""


class KnowledgeStore(Protocol):
    async def page_hashes(self, tenant_id: str, scope: str) -> dict[str, str]:
        """Page ID to content hash, for every page stored under the scope (a bulk read, for
        pruning)."""
        ...

    async def page_state(self, tenant_id: str, scope: str, page_id: str) -> PageState | None:
        """One stored page row, or None."""
        ...

    async def replace_page(
        self,
        tenant_id: str,
        scope: str,
        page_id: str,
        title: str,
        url: str,
        content_hash: str,
        chunks: list[tuple[str, list[float]]],
        sync: PageSync | None = None,
    ) -> None:
        """Upsert the page row and replace all its chunks, in one transaction.

        ``StorageFull``, and nothing changes, when the page does not fit (``check_room``).
        """
        ...

    async def check_room(self, tenant_id: str, scope: str, page_id: str, chunks: int) -> None:
        """``StorageFull`` when storing the page with that many chunks would pass the
        workspace's limit. Asked before the chunks are embedded."""
        ...

    async def touch_page(
        self, tenant_id: str, scope: str, page_id: str, content_hash: str, sync: PageSync
    ) -> None:
        """Record a new sync state and hash for a stored page whose chunks stay as they are.
        Does nothing for a page that is not stored."""
        ...

    async def delete_pages(
        self,
        tenant_id: str,
        scope: str,
        page_ids: list[str],
        indexed_before: datetime | None = None,
    ) -> int:
        """Delete pages (and their chunks); return how many pages were deleted.

        With ``indexed_before``, a page indexed at or after that time is kept.
        """
        ...

    async def scopes(self, tenant_id: str) -> list[str]:
        """Every scope that has stored pages for the tenant."""
        ...

    async def count_pages_without_model(self, tenant_id: str) -> int:
        """Stored pages that record no embedding model (indexed before models were kept).
        A search skips them until an indexing run reads them again."""
        ...

    async def delete_scope(self, tenant_id: str, scope: str) -> int:
        """Delete every page (and chunk) of one scope; return how many pages."""
        ...

    async def search(
        self,
        tenant_id: str,
        scopes: list[str],
        query_embedding: list[float],
        limit: int,
        embed_model: str | None = None,
    ) -> list[ChunkHit]:
        """Nearest chunks within the tenant's given scopes. No scopes: no results.

        With ``embed_model``, only pages embedded with that model count, so vectors of
        another model are never compared with the query.
        """
        ...

    async def scan_text(
        self, tenant_id: str, scopes: list[str], after: tuple[str, str] | None, limit: int
    ) -> list[ScannedPage]:
        """The next ``limit`` pages of the tenant's given scopes with all their text, whatever
        model embedded them, a page with no text too. No scopes: no pages.

        The order is by scope and page ID and stays the same: ``after`` is the (scope, page ID)
        of the last page of the call before, None for the first. A page under two of the scopes
        comes once for each.
        """
        ...

    async def count_documents(self, tenant_id: str, scopes: list[str]) -> int:
        """How many pages the tenant's given scopes hold; one under two of them counts once."""
        ...

    async def page_meta(
        self, tenant_id: str, scopes: list[str], page_ids: list[str]
    ) -> dict[str, tuple[str, str]]:
        """Page ID to (title, url), for pages within those scopes only."""
        ...

    async def pages_titled(self, tenant_id: str, scopes: list[str], title: str) -> list[str]:
        """The IDs of the pages within those scopes that have this title, in any letter case."""
        ...

    async def record_scope_gone(self, tenant_id: str, scope: str, run: str) -> ScopeHealth:
        """Count one more run that found the scope's root page gone. ``run`` names the run
        (its start time): recording the same run twice counts once."""
        ...

    async def mark_scope_notified(self, tenant_id: str, scope: str) -> None: ...

    async def clear_scope_health(self, tenant_id: str, scope: str) -> None:
        """The root page is back, or the scope was pruned: forget the unhealthy record."""
        ...


def _vector_literal(vector: list[float]) -> str:
    return "[" + ",".join(repr(float(v)) for v in vector) + "]"


_SYNC_COLUMNS = (
    "embed_model, last_edited_time, parent_ref, ancestors, child_page_ids,"
    " child_database_ids, row_page_ids, too_deep, bare_headings,"
    " gaps_edited_time"
)


def _sync_params(sync: PageSync) -> tuple:
    return (
        sync.embed_model,
        sync.last_edited_time,
        sync.parent_ref,
        list(sync.ancestors),
        list(sync.child_page_ids),
        list(sync.child_database_ids),
        list(sync.row_page_ids),
        sync.too_deep,
        sync.bare_headings,
        sync.gaps_edited_time,
    )


async def _check_room(
    conn: Any, tenant_id: str, scope: str, page_id: str, chunks: int, lock: bool = False
) -> None:
    """``check_room`` on an open transaction. ``lock`` holds off the tenant's other stores
    until it ends.

    A tenant with no limit costs one read of its row. The count reads the front of the pages'
    and the chunks' primary keys, which start with the tenant, and stops at the limit.
    """
    cur = await conn.execute(
        "SELECT platform_max_chunks FROM tenants WHERE tenant_id = %s"
        " AND (platform_max_chunks IS NOT NULL OR platform_cap_usd IS NOT NULL)",
        (tenant_id,),
    )
    row = await cur.fetchone()
    if row is None:
        return
    if lock:
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"{tenant_id}:knowledge",)
        )
    page = (tenant_id, scope, page_id)
    cur = await conn.execute(
        "SELECT (SELECT count(*) FROM knowledge_pages"
        "  WHERE tenant_id = %s AND scope = %s AND page_id = %s)"
        " + (SELECT count(*) FROM knowledge_chunks"
        "  WHERE tenant_id = %s AND scope = %s AND page_id = %s)",
        (*page, *page),
    )
    (held,) = await cur.fetchone()
    takes = 1 + chunks
    if takes <= held:
        return
    limit = row[0]
    most = -1 if limit is None else limit + held - takes  # stored now, for the page to fit
    if most >= 0:
        cur = await conn.execute(
            "SELECT count(*) FROM (SELECT 1 FROM"
            " (SELECT 1 FROM knowledge_pages WHERE tenant_id = %s"
            "  UNION ALL SELECT 1 FROM knowledge_chunks WHERE tenant_id = %s) pieces"
            " LIMIT %s) stored",
            (tenant_id, tenant_id, most + 1),
        )
        (stored,) = await cur.fetchone()
        if stored <= most:
            return
    raise StorageFull(f"tenant '{tenant_id}' has reached its content limit")


def _read_back(sync: PageSync) -> PageSync:
    """A stored row's sync as it may be believed: ``too_deep`` and ``bare_headings`` are not
    known when they are of another edit. A release that does not keep them stores a page's new
    edit and leaves them as they were."""
    if sync.gaps_edited_time == sync.last_edited_time:
        return sync
    return replace(sync, too_deep=None, bare_headings=None, gaps_edited_time=None)


def _scanned(
    scope: str, page_id: str, title: str, url: str, chunks: list[str], stored: PageSync
) -> ScannedPage:
    text, edges = join_chunks(title, chunks)
    sync = _read_back(stored)
    return ScannedPage(
        scope=scope,
        page_id=page_id,
        title=title,
        url=url,
        parent_ref=sync.parent_ref,
        ancestors=sync.ancestors,
        text=text,
        word_edges=edges,
        bare_headings=sync.bare_headings,
        too_deep=sync.too_deep,
    )


class PostgresKnowledgeStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def check_room(self, tenant_id: str, scope: str, page_id: str, chunks: int) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await _check_room(conn, tenant_id, scope, page_id, chunks)

    async def page_hashes(self, tenant_id: str, scope: str) -> dict[str, str]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT page_id, content_hash FROM knowledge_pages"
                " WHERE tenant_id = %s AND scope = %s",
                (tenant_id, scope),
            )
            return {page_id: h for page_id, h in await cur.fetchall()}

    async def page_state(self, tenant_id: str, scope: str, page_id: str) -> PageState | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT content_hash, indexed_at, {_SYNC_COLUMNS} FROM knowledge_pages"
                " WHERE tenant_id = %s AND scope = %s AND page_id = %s",
                (tenant_id, scope, page_id),
            )
            row = await cur.fetchone()
        if row is None:
            return None
        content_hash, indexed_at, *rest = row
        return PageState(content_hash, indexed_at, _read_back(PageSync(*rest)))

    async def replace_page(
        self,
        tenant_id: str,
        scope: str,
        page_id: str,
        title: str,
        url: str,
        content_hash: str,
        chunks: list[tuple[str, list[float]]],
        sync: PageSync | None = None,
    ) -> None:
        sync = sync or PageSync()
        title, url = _bounded(title, url)
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await _check_room(conn, tenant_id, scope, page_id, len(chunks), lock=True)
            await conn.execute(
                f"""
                    INSERT INTO knowledge_pages
                      (tenant_id, scope, page_id, title, url, content_hash, indexed_at,
                       {_SYNC_COLUMNS})
                    VALUES (%s, %s, %s, %s, %s, %s, now(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tenant_id, scope, page_id) DO UPDATE
                      SET title = EXCLUDED.title, url = EXCLUDED.url,
                          content_hash = EXCLUDED.content_hash, indexed_at = now(),
                          embed_model = EXCLUDED.embed_model,
                          last_edited_time = EXCLUDED.last_edited_time,
                          parent_ref = EXCLUDED.parent_ref, ancestors = EXCLUDED.ancestors,
                          child_page_ids = EXCLUDED.child_page_ids,
                          child_database_ids = EXCLUDED.child_database_ids,
                          row_page_ids = EXCLUDED.row_page_ids,
                          too_deep = EXCLUDED.too_deep,
                          bare_headings = EXCLUDED.bare_headings,
                          gaps_edited_time = EXCLUDED.gaps_edited_time
                    """,
                (tenant_id, scope, page_id, title, url, content_hash, *_sync_params(sync)),
            )
            await conn.execute(
                "DELETE FROM knowledge_chunks WHERE tenant_id = %s AND scope = %s AND page_id = %s",
                (tenant_id, scope, page_id),
            )
            if chunks:
                # One statement for all the chunks of the page.
                rows = ", ".join(["(%s, %s, %s, %s, %s, %s::vector)"] * len(chunks))
                params: list = []
                for chunk_no, (text, embedding) in enumerate(chunks):
                    params += [
                        tenant_id,
                        scope,
                        page_id,
                        chunk_no,
                        text,
                        _vector_literal(embedding),
                    ]
                await conn.execute(
                    "INSERT INTO knowledge_chunks"
                    " (tenant_id, scope, page_id, chunk_no, text, embedding)"
                    f" VALUES {rows}",
                    params,
                )

    async def touch_page(
        self, tenant_id: str, scope: str, page_id: str, content_hash: str, sync: PageSync
    ) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                """
                UPDATE knowledge_pages
                SET content_hash = %s, indexed_at = now(), embed_model = %s,
                    last_edited_time = %s, parent_ref = %s, ancestors = %s,
                    child_page_ids = %s, child_database_ids = %s, row_page_ids = %s,
                    too_deep = %s, bare_headings = %s, gaps_edited_time = %s
                WHERE tenant_id = %s AND scope = %s AND page_id = %s
                """,
                (content_hash, *_sync_params(sync), tenant_id, scope, page_id),
            )

    async def delete_pages(
        self,
        tenant_id: str,
        scope: str,
        page_ids: list[str],
        indexed_before: datetime | None = None,
    ) -> int:
        if not page_ids:
            return 0
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "DELETE FROM knowledge_pages"
                " WHERE tenant_id = %s AND scope = %s AND page_id = ANY(%s)"
                " AND (%s::timestamptz IS NULL OR indexed_at < %s::timestamptz)",
                (tenant_id, scope, list(page_ids), indexed_before, indexed_before),
            )
            return cur.rowcount

    async def scopes(self, tenant_id: str) -> list[str]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT DISTINCT scope FROM knowledge_pages WHERE tenant_id = %s",
                (tenant_id,),
            )
            return [scope for (scope,) in await cur.fetchall()]

    async def count_pages_without_model(self, tenant_id: str) -> int:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT count(*) FROM knowledge_pages WHERE tenant_id = %s AND embed_model = ''",
                (tenant_id,),
            )
            (count,) = await cur.fetchone()
            return count

    async def delete_scope(self, tenant_id: str, scope: str) -> int:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "DELETE FROM knowledge_pages WHERE tenant_id = %s AND scope = %s",
                (tenant_id, scope),
            )
            return cur.rowcount

    async def search(
        self,
        tenant_id: str,
        scopes: list[str],
        query_embedding: list[float],
        limit: int,
        embed_model: str | None = None,
    ) -> list[ChunkHit]:
        if not scopes:
            return []
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute("SET LOCAL hnsw.iterative_scan = strict_order")
            cur = await conn.execute(
                """
                    SELECT c.scope, c.page_id, c.chunk_no, c.text, p.title, p.url,
                           c.embedding <=> %(q)s::vector AS distance,
                           p.parent_ref, p.ancestors
                    FROM knowledge_chunks c
                    JOIN knowledge_pages p USING (tenant_id, scope, page_id)
                    WHERE c.tenant_id = %(tenant)s AND c.scope = ANY(%(scopes)s)
                      AND (%(model)s::text IS NULL OR p.embed_model = %(model)s::text)
                    ORDER BY c.embedding <=> %(q)s::vector
                    LIMIT %(limit)s
                    """,
                {
                    "q": _vector_literal(query_embedding),
                    "tenant": tenant_id,
                    "scopes": list(scopes),
                    "model": embed_model,
                    "limit": limit,
                },
            )
            rows = await cur.fetchall()
        return [ChunkHit(*row) for row in rows]

    async def scan_text(
        self, tenant_id: str, scopes: list[str], after: tuple[str, str] | None, limit: int
    ) -> list[ScannedPage]:
        if not scopes:
            return []
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                SELECT p.scope, p.page_id, p.title, p.url,
                       ARRAY(SELECT c.text FROM knowledge_chunks c
                             WHERE c.tenant_id = p.tenant_id AND c.scope = p.scope
                               AND c.page_id = p.page_id
                             ORDER BY c.chunk_no),
                       {_SYNC_COLUMNS}
                FROM knowledge_pages p
                WHERE p.tenant_id = %(tenant)s AND p.scope = ANY(%(scopes)s)
                  AND (%(scope)s::text IS NULL
                       OR (p.scope, p.page_id) > (%(scope)s::text, %(page)s::text))
                ORDER BY p.scope, p.page_id
                LIMIT %(limit)s
                """,
                {
                    "tenant": tenant_id,
                    "scopes": list(scopes),
                    "scope": after[0] if after else None,
                    "page": after[1] if after else None,
                    "limit": limit,
                },
            )
            rows = await cur.fetchall()
        return [_scanned(*row[:5], PageSync(*row[5:])) for row in rows]

    async def count_documents(self, tenant_id: str, scopes: list[str]) -> int:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT count(DISTINCT page_id) FROM knowledge_pages"
                " WHERE tenant_id = %s AND scope = ANY(%s)",
                (tenant_id, list(scopes)),
            )
            return (await cur.fetchone())[0]

    async def page_meta(
        self, tenant_id: str, scopes: list[str], page_ids: list[str]
    ) -> dict[str, tuple[str, str]]:
        if not scopes or not page_ids:
            return {}
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                """
                SELECT page_id, title, url FROM knowledge_pages
                WHERE tenant_id = %s AND scope = ANY(%s) AND page_id = ANY(%s)
                """,
                (tenant_id, list(scopes), list(page_ids)),
            )
            return {page_id: (title, url) for page_id, title, url in await cur.fetchall()}

    async def pages_titled(self, tenant_id: str, scopes: list[str], title: str) -> list[str]:
        if not scopes:
            return []
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                """
                SELECT DISTINCT page_id FROM knowledge_pages
                WHERE tenant_id = %s AND scope = ANY(%s) AND lower(title) = lower(%s)
                """,
                (tenant_id, list(scopes), title),
            )
            return [page_id for (page_id,) in await cur.fetchall()]

    async def record_scope_gone(self, tenant_id: str, scope: str, run: str) -> ScopeHealth:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                """
                INSERT INTO knowledge_scope_health (tenant_id, scope, consecutive_gone, last_run)
                VALUES (%s, %s, 1, %s)
                ON CONFLICT (tenant_id, scope) DO UPDATE
                  SET consecutive_gone = CASE
                        WHEN knowledge_scope_health.last_run = EXCLUDED.last_run
                        THEN knowledge_scope_health.consecutive_gone
                        ELSE knowledge_scope_health.consecutive_gone + 1 END,
                      last_run = EXCLUDED.last_run
                RETURNING consecutive_gone, first_seen, notified_at
                """,
                (tenant_id, scope, run),
            )
            row = await cur.fetchone()
        return ScopeHealth(*row)

    async def mark_scope_notified(self, tenant_id: str, scope: str) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                "UPDATE knowledge_scope_health SET notified_at = now()"
                " WHERE tenant_id = %s AND scope = %s AND notified_at IS NULL",
                (tenant_id, scope),
            )

    async def clear_scope_health(self, tenant_id: str, scope: str) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                "DELETE FROM knowledge_scope_health WHERE tenant_id = %s AND scope = %s",
                (tenant_id, scope),
            )


class InMemoryKnowledgeStore:
    """Test store. Search applies the same tenant and scope filter as the SQL.

    ``clock`` stamps ``indexed_at``; a test passes its own to place a write before or after a
    run started.
    """

    def __init__(self, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(UTC))
        # (tenant, scope, page_id) -> (title, url, content_hash)
        self.pages: dict[tuple[str, str, str], tuple[str, str, str]] = {}
        # (tenant, scope, page_id) -> [(text, embedding)]
        self.chunks: dict[tuple[str, str, str], list[tuple[str, list[float]]]] = {}
        # (tenant, scope, page_id) -> (indexed_at, sync)
        self.states: dict[tuple[str, str, str], tuple[datetime, PageSync]] = {}
        # (tenant, scope) -> [consecutive_gone, last_run, first_seen, notified_at]
        self.health: dict[tuple[str, str], list] = {}
        self.page_state_reads = 0
        # tenant -> its limit on chunks, for a tenant that has one; None is what it has now
        self.limits: dict[str, int | None] = {}

    async def check_room(self, tenant_id: str, scope: str, page_id: str, chunks: int) -> None:
        key = (tenant_id, scope, page_id)
        held = 1 + len(self.chunks[key]) if key in self.pages else 0
        takes = 1 + chunks
        if tenant_id not in self.limits or takes <= held:
            return
        limit = self.limits[tenant_id]
        stored = sum(1 + len(c) for (tenant, _, _), c in self.chunks.items() if tenant == tenant_id)
        if limit is None or stored - held + takes > limit:
            raise StorageFull(f"tenant '{tenant_id}' has reached its content limit")

    async def page_hashes(self, tenant_id: str, scope: str) -> dict[str, str]:
        return {
            page_id: meta[2]
            for (tenant, sc, page_id), meta in self.pages.items()
            if tenant == tenant_id and sc == scope
        }

    async def page_state(self, tenant_id: str, scope: str, page_id: str) -> PageState | None:
        self.page_state_reads += 1
        key = (tenant_id, scope, page_id)
        if key not in self.pages:
            return None
        indexed_at, sync = self.states[key]
        return PageState(self.pages[key][2], indexed_at, _read_back(_copy_sync(sync)))

    async def replace_page(
        self,
        tenant_id: str,
        scope: str,
        page_id: str,
        title: str,
        url: str,
        content_hash: str,
        chunks: list[tuple[str, list[float]]],
        sync: PageSync | None = None,
    ) -> None:
        await self.check_room(tenant_id, scope, page_id, len(chunks))
        key = (tenant_id, scope, page_id)
        self.pages[key] = (*_bounded(title, url), content_hash)
        self.chunks[key] = [(text, list(vec)) for text, vec in chunks]
        self.states[key] = (self._clock(), _copy_sync(sync or PageSync()))

    async def touch_page(
        self, tenant_id: str, scope: str, page_id: str, content_hash: str, sync: PageSync
    ) -> None:
        key = (tenant_id, scope, page_id)
        if key not in self.pages:
            return
        title, url, _ = self.pages[key]
        self.pages[key] = (title, url, content_hash)
        self.states[key] = (self._clock(), _copy_sync(sync))

    async def delete_pages(
        self,
        tenant_id: str,
        scope: str,
        page_ids: list[str],
        indexed_before: datetime | None = None,
    ) -> int:
        deleted = 0
        for page_id in page_ids:
            key = (tenant_id, scope, page_id)
            if key not in self.pages:
                continue
            if indexed_before is not None and self.states[key][0] >= indexed_before:
                continue
            del self.pages[key]
            self.chunks.pop(key, None)
            self.states.pop(key, None)
            deleted += 1
        return deleted

    async def scopes(self, tenant_id: str) -> list[str]:
        return sorted({sc for (tenant, sc, _) in self.pages if tenant == tenant_id})

    async def count_pages_without_model(self, tenant_id: str) -> int:
        return sum(
            1
            for (tenant, _, _), (_, sync) in self.states.items()
            if tenant == tenant_id and not sync.embed_model
        )

    async def delete_scope(self, tenant_id: str, scope: str) -> int:
        return await self.delete_pages(
            tenant_id,
            scope,
            [p for (t, sc, p) in list(self.pages) if (t, sc) == (tenant_id, scope)],
        )

    async def search(
        self,
        tenant_id: str,
        scopes: list[str],
        query_embedding: list[float],
        limit: int,
        embed_model: str | None = None,
    ) -> list[ChunkHit]:
        if not scopes:
            return []
        hits: list[ChunkHit] = []
        for (tenant, scope, page_id), chunks in self.chunks.items():
            if tenant != tenant_id or scope not in scopes:
                continue
            title, url, _ = self.pages[(tenant, scope, page_id)]
            sync = self.states[(tenant, scope, page_id)][1]
            if embed_model is not None and sync.embed_model != embed_model:
                continue
            for chunk_no, (text, vector) in enumerate(chunks):
                hits.append(
                    ChunkHit(
                        scope,
                        page_id,
                        chunk_no,
                        text,
                        title,
                        url,
                        _cosine_distance(query_embedding, vector),
                        sync.parent_ref,
                        list(sync.ancestors),
                    )
                )
        hits.sort(key=lambda h: h.distance)
        return hits[:limit]

    async def scan_text(
        self, tenant_id: str, scopes: list[str], after: tuple[str, str] | None, limit: int
    ) -> list[ScannedPage]:
        found = sorted(
            (scope, page_id)
            for tenant, scope, page_id in self.pages
            if tenant == tenant_id and scope in scopes
        )
        scanned = []
        for scope, page_id in [at for at in found if after is None or at > after][:limit]:
            key = (tenant_id, scope, page_id)
            title, url, _ = self.pages[key]
            sync = _copy_sync(self.states[key][1])
            chunks = [text for text, _ in self.chunks[key]]
            scanned.append(_scanned(scope, page_id, title, url, chunks, sync))
        return scanned

    async def count_documents(self, tenant_id: str, scopes: list[str]) -> int:
        return len(
            {p for tenant, scope, p in self.pages if tenant == tenant_id and scope in scopes}
        )

    async def page_meta(
        self, tenant_id: str, scopes: list[str], page_ids: list[str]
    ) -> dict[str, tuple[str, str]]:
        found: dict[str, tuple[str, str]] = {}
        for (tenant, scope, page_id), (title, url, _) in self.pages.items():
            if tenant == tenant_id and scope in scopes and page_id in page_ids:
                found.setdefault(page_id, (title, url))
        return found

    async def pages_titled(self, tenant_id: str, scopes: list[str], title: str) -> list[str]:
        return sorted(
            {
                page_id
                for (tenant, scope, page_id), (named, _, _) in self.pages.items()
                if tenant == tenant_id and scope in scopes and named.lower() == title.lower()
            }
        )

    async def record_scope_gone(self, tenant_id: str, scope: str, run: str) -> ScopeHealth:
        key = (tenant_id, scope)
        row = self.health.get(key)
        if row is None:
            row = self.health[key] = [1, run, self._clock(), None]
        elif row[1] != run:
            row[0] += 1
            row[1] = run
        return ScopeHealth(row[0], row[2], row[3])

    async def mark_scope_notified(self, tenant_id: str, scope: str) -> None:
        row = self.health.get((tenant_id, scope))
        if row is not None and row[3] is None:
            row[3] = self._clock()

    async def clear_scope_health(self, tenant_id: str, scope: str) -> None:
        self.health.pop((tenant_id, scope), None)


def _copy_sync(sync: PageSync) -> PageSync:
    return PageSync(
        sync.embed_model,
        sync.last_edited_time,
        sync.parent_ref,
        list(sync.ancestors),
        list(sync.child_page_ids),
        list(sync.child_database_ids),
        list(sync.row_page_ids),
        sync.too_deep,
        None if sync.bare_headings is None else list(sync.bare_headings),
        sync.gaps_edited_time,
    )


def _cosine_distance(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    norm = math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b))
    return 1.0 - dot / norm if norm else 1.0
