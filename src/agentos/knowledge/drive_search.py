"""The Drive re-check before a stored hit may reach the model, and the scope dispatcher.

A Drive hit is confirmed live with the tenant's own Drive account: ``files.get`` with the
file's parents, walked up until it reaches the scope's granted root (kept) or a node that
is gone, trashed, has no readable parent, or sits outside the root (dropped). The granted
root is matched by ID and never fetched — a shared drive's root is not a file, so
``files.get`` of it would answer 404. A file moved out of the granted folder since the
last walk therefore never reaches the model, as ``PageChecker`` keeps a Notion page still
under its root. Lookups are cached for the one search, so a folder shared by many hits is
read once.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from agentos import ids
from agentos.connectors import drive_errors
from agentos.connectors.base import MAX_WALK_DEPTH
from agentos.connectors.drive import DriveReader
from agentos.connectors.google_iam import DriveFile
from agentos.knowledge.search import PageChecker, select_passages
from agentos.knowledge.store import ChunkHit
from agentos.switches import DRIVE, NOTION


class DriveChecker:
    """One instance per search: file lookups are cached for that call only."""

    def __init__(self, reader: DriveReader | None):
        self._reader = reader
        self._cache: dict[str, DriveFile | None] = {}

    async def _file(self, file_id: str) -> DriveFile | None:
        """The live file, or None when it is gone, unreadable or trashed. A transient
        error re-raises so the activity retries, as Notion's re-check does."""
        if file_id not in self._cache:
            try:
                file = await self._reader.get_file(file_id)
            except Exception as err:
                if drive_errors.is_gone(err):
                    self._cache[file_id] = None
                    return None
                raise
            self._cache[file_id] = None if file.trashed else file
        return self._cache[file_id]

    async def confirm(self, hit: ChunkHit, root_page_id: str = "") -> bool:
        if self._reader is None:
            return False
        file = await self._file(hit.page_id)
        if file is None:
            return False
        if hit.page_id == root_page_id:
            return True
        for _ in range(MAX_WALK_DEPTH):
            if not file.parents:
                return False
            parent = file.parents[0]
            if parent == root_page_id:
                return True
            file = await self._file(parent)
            if file is None:
                return False
        return False


class ScopeChecker:
    """Dispatches a hit to its connector's checker by scope: Drive scopes to the Drive
    re-check, everything else to Notion's. A Drive hit with no reader is dropped.

    A source whose re-check raises is put in ``left_out`` and asked nothing more in this
    search, when ``refused`` returns; ``refused`` raises instead for an error that may pass
    on a retry."""

    def __init__(
        self,
        notion: PageChecker,
        drive: DriveChecker | None,
        refused: Callable[[str, Exception], Awaitable[None]],
    ):
        self._notion = notion
        self._drive = drive
        self._refused = refused
        self.left_out: list[str] = []

    async def confirm(self, hit: ChunkHit, root_page_id: str) -> bool:
        connector = connector_of(hit.scope)
        if connector in self.left_out:
            return False
        try:
            if connector == DRIVE:
                return await self._drive.confirm(hit, root_page_id) if self._drive else False
            return await self._notion.confirm(hit, root_page_id)
        except Exception as err:  # noqa: BLE001 - ``refused`` re-raises what may pass
            await self._refused(connector, err)
            self.left_out.append(connector)
            return False


def connector_of(scope: str) -> str:
    return DRIVE if ids.is_drive_scope(scope) else NOTION


async def select_checked(
    hits: list[ChunkHit], checker: ScopeChecker, roots: dict[str, str]
) -> list[ChunkHit]:
    """``select_passages`` without any hit of a source left out on the way: a source that
    refuses partway takes its already confirmed hits with it, and their places go to the
    other source's. Lookups already made are cached, so nothing is asked twice."""
    while True:
        before = len(checker.left_out)
        usable = [h for h in hits if connector_of(h.scope) not in checker.left_out]
        kept = await select_passages(usable, checker, roots)
        if len(checker.left_out) == before:
            return kept
