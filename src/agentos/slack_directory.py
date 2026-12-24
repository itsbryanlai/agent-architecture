"""A workspace's people, channels and user groups by name, so the console can find them.

``slack_directory`` holds one row per person, channel and user group: its Slack ID, its
name, whether a person is a guest and whether a channel is private. No email, picture or
title. A daily schedule per tenant (``SlackDirectoryWorkflow``) lists each kind from Slack
and replaces that kind's rows. A row the listing did not return is removed, and only after
the whole listing succeeded: a failed or partial listing changes nothing. Deactivated
people, people of another workspace (Slack Connect; agents refuse them), bots and archived
channels are left out. The first run starts as soon as a served
tenant has no rows (just installed, or installed again), not the next day.

Rules kept here:

* A private channel is stored only where the app is a member, because Slack lists it only
  then. Its name is returned only to a person who is in the channel (``SlackFinder``). Every
  channel search first asks Slack which private channels the person is in, whatever the
  query, and gives the table only those: neither the answer, its cursor nor the time it takes
  says that a channel was left out. The answer is kept for 30 seconds, so typing does not
  repeat it. A lookup that fails or takes too long leaves every private channel out.
* A public channel made private keeps its last public name until the next successful listing.
* Temporal history and log lines carry IDs, counts and error types, never a name.
* An uninstall deletes the tenant's rows, and a listing that ends after it stores nothing.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import unicodedata
from collections.abc import Awaitable, Callable, Collection, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol

from psycopg_pool import AsyncConnectionPool
from temporalio import activity
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleCalendarSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleRange,
    ScheduleSpec,
    ScheduleUpdate,
)
from temporalio.exceptions import ApplicationError

from agentos import ids
from agentos.config import SLACK_DIRECTORY_TASK_QUEUE
from agentos.slack_client import SlackLookupError, SlackPoster
from agentos.stores import joined_transaction, tenant_transaction
from agentos.tenants import TenantDisabled, UnknownTenant
from agentos.usage import utcnow

if TYPE_CHECKING:
    from agentos.tenants import TenantRegistry, TenantRuntime

log = logging.getLogger("agentos.slack_directory")

PERSON = "person"
CHANNEL = "channel"
GROUP = "group"
KINDS = (PERSON, CHANNEL, GROUP)

PAGE_SIZE = 10
# How long, and for how many people, the private channels a person is in are remembered.
MEMBERSHIP_SECONDS = 30
MEMBERSHIP_CACHE_SIZE = 5000
# Slack's own user: ``users.list`` does not mark it as a bot.
SLACKBOT = "USLACKBOT"
HEARTBEAT_SECONDS = 10.0
# Every tenant's daily run is due at the same hour; each starts at its own moment within it.
SCHEDULE_JITTER = timedelta(hours=1)

# Letters that Unicode does not split into a base letter and an accent.
_LETTERS = str.maketrans({"ø": "o", "ł": "l", "đ": "d", "ð": "d", "æ": "ae", "œ": "oe", "ı": "i"})


class InvalidSlackSearch(ValueError):
    """The search names no known kind, or its cursor is not one this module made."""


def search_key(name: str) -> str:
    """``name`` as it is searched and ordered: no case, no accents, single spaces."""
    folded = unicodedata.normalize("NFKD", name).casefold().translate(_LETTERS)
    kept = (c for c in unicodedata.normalize("NFKD", folded) if not unicodedata.combining(c))
    words = "".join(c if c.isprintable() else " " for c in kept).split()
    return " ".join(words)


@dataclass(frozen=True)
class DirectoryEntry:
    """One person, channel or user group."""

    slack_id: str
    name: str
    is_guest: bool = False
    is_private: bool = False

    @property
    def search_name(self) -> str:
        return search_key(self.name) or self.slack_id.casefold()


# Where a search goes on: the search name and the ID of the last entry already returned.
Position = tuple[str, str]


def _rank(search_name: str, query: str) -> int:
    """0 for the exact name, 1 for a name that starts with the query, 2 for one holding it."""
    if search_name == query:
        return 0
    return 1 if search_name.startswith(query) else 2


class SlackDirectoryStore(Protocol):
    async def replace(
        self, tenant_id: str, kind: str, entries: Iterable[DirectoryEntry], seen_at: datetime
    ) -> int | None:
        """Make the tenant's rows of ``kind`` exactly ``entries``; return how many went.

        One transaction. ``entries`` must be a complete listing, begun at ``seen_at``. None
        when nothing was changed: a listing that began later is already stored, or (in
        Postgres, which holds the tenants) the tenant is no longer enabled.
        """
        ...

    async def search(
        self,
        tenant_id: str,
        kind: str,
        query: str,
        after: Position | None,
        limit: int,
        private_ids: Collection[str] = (),
    ) -> list[DirectoryEntry]:
        """The entries whose search name holds ``query`` (a ``search_key``), best match first:
        the exact name, names starting with it, the rest; then by search name and ID.

        A private channel is left out unless its ID is in ``private_ids``.
        """
        ...

    async def named(self, tenant_id: str, slack_ids: Iterable[str]) -> dict[str, DirectoryEntry]:
        """The entries with these IDs, by ID; one that has no row is left out."""
        ...

    async def is_empty(self, tenant_id: str) -> bool: ...

    async def delete_tenant(self, tenant_id: str, conn: Any = None) -> int:
        """Delete every row of the tenant; return how many."""
        ...


class InMemorySlackDirectoryStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, str], tuple[DirectoryEntry, datetime]] = {}

    def snapshot(self) -> dict:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._rows)

    def restore(self, state: dict) -> None:
        self._rows = dict(state)

    async def replace(self, tenant_id, kind, entries, seen_at) -> int:
        if any(k[:2] == (tenant_id, kind) and at > seen_at for k, (_, at) in self._rows.items()):
            return None
        for entry in entries:
            self._rows[(tenant_id, kind, entry.slack_id)] = (entry, seen_at)
        gone = [
            k for k, (_, at) in self._rows.items() if k[:2] == (tenant_id, kind) and at < seen_at
        ]
        for key in gone:
            del self._rows[key]
        return len(gone)

    async def search(self, tenant_id, kind, query, after, limit, private_ids=()):
        def order(search_name: str, slack_id: str) -> tuple[int, str, str]:
            return _rank(search_name, query), search_name, slack_id

        found = [
            entry
            for (tenant, row_kind, _), (entry, _at) in self._rows.items()
            if (tenant, row_kind) == (tenant_id, kind)
            and query in entry.search_name
            and (not entry.is_private or entry.slack_id in private_ids)
            and (after is None or order(entry.search_name, entry.slack_id) > order(*after))
        ]
        return sorted(found, key=lambda e: order(e.search_name, e.slack_id))[:limit]

    async def named(self, tenant_id, slack_ids) -> dict[str, DirectoryEntry]:
        wanted = set(slack_ids)
        return {
            slack_id: entry
            for (tenant, _, slack_id), (entry, _at) in self._rows.items()
            if tenant == tenant_id and slack_id in wanted
        }

    async def is_empty(self, tenant_id) -> bool:
        return not any(key[0] == tenant_id for key in self._rows)

    async def delete_tenant(self, tenant_id, conn=None) -> int:
        gone = [key for key in self._rows if key[0] == tenant_id]
        for key in gone:
            del self._rows[key]
        return len(gone)


class PostgresSlackDirectoryStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def replace(self, tenant_id, kind, entries, seen_at) -> int:
        # Slack may repeat an entry when the workspace changes between two pages.
        rows = list({entry.slack_id: entry for entry in entries}.values())
        async with tenant_transaction(self._pool, tenant_id) as conn:
            # The row lock makes an uninstall and this wait for each other, so whichever is
            # second sees what the first did.
            cur = await conn.execute(
                "SELECT 1 FROM tenants WHERE tenant_id = %s AND enabled FOR SHARE", (tenant_id,)
            )
            if await cur.fetchone() is None:
                return None
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"slack_directory:{tenant_id}:{kind}",),
            )
            cur = await conn.execute(
                "SELECT 1 FROM slack_directory "
                "WHERE tenant_id = %s AND kind = %s AND seen_at > %s LIMIT 1",
                (tenant_id, kind, seen_at),
            )
            if await cur.fetchone() is not None:
                return None
            await conn.execute(
                """
                INSERT INTO slack_directory
                  (tenant_id, kind, slack_id, name, search_name, is_guest, is_private, seen_at)
                SELECT %s, %s, e.slack_id, e.name, e.search_name, e.is_guest, e.is_private, %s
                FROM unnest(%s::text[], %s::text[], %s::text[], %s::boolean[], %s::boolean[])
                  AS e (slack_id, name, search_name, is_guest, is_private)
                ON CONFLICT (tenant_id, kind, slack_id) DO UPDATE SET
                  name = EXCLUDED.name, search_name = EXCLUDED.search_name,
                  is_guest = EXCLUDED.is_guest, is_private = EXCLUDED.is_private,
                  seen_at = EXCLUDED.seen_at
                """,
                (
                    tenant_id,
                    kind,
                    seen_at,
                    [e.slack_id for e in rows],
                    [e.name for e in rows],
                    [e.search_name for e in rows],
                    [e.is_guest for e in rows],
                    [e.is_private for e in rows],
                ),
            )
            cur = await conn.execute(
                "DELETE FROM slack_directory WHERE tenant_id = %s AND kind = %s AND seen_at < %s",
                (tenant_id, kind, seen_at),
            )
            return cur.rowcount

    async def search(self, tenant_id, kind, query, after, limit, private_ids=()):
        # search_name and slack_id have the "C" collation, which orders as Python does.
        rank = "CASE WHEN {0} = %(q)s THEN 0 WHEN starts_with({0}, %(q)s) THEN 1 ELSE 2 END"
        params = {"t": tenant_id, "kind": kind, "q": query, "limit": limit}
        params["private_ids"] = list(private_ids)
        where = "tenant_id = %(t)s AND kind = %(kind)s AND strpos(search_name, %(q)s) > 0"
        where += " AND (NOT is_private OR slack_id = ANY(%(private_ids)s))"
        if after is not None:
            params |= {"name": after[0], "id": after[1], "rank": _rank(after[0], query)}
            where += (
                f" AND ({rank.format('search_name')}, search_name, slack_id)"
                " > (%(rank)s, %(name)s, %(id)s)"
            )
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT slack_id, name, is_guest, is_private FROM slack_directory WHERE {where} "
                f"ORDER BY {rank.format('search_name')}, search_name, slack_id LIMIT %(limit)s",
                params,
            )
            return [DirectoryEntry(*row) for row in await cur.fetchall()]

    async def named(self, tenant_id, slack_ids) -> dict[str, DirectoryEntry]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT slack_id, name, is_guest, is_private FROM slack_directory "
                "WHERE tenant_id = %s AND kind = ANY(%s) AND slack_id = ANY(%s)",
                (tenant_id, list(KINDS), list(slack_ids)),
            )
            return {row[0]: DirectoryEntry(*row) for row in await cur.fetchall()}

    async def is_empty(self, tenant_id) -> bool:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT 1 FROM slack_directory WHERE tenant_id = %s LIMIT 1", (tenant_id,)
            )
            return await cur.fetchone() is None

    async def delete_tenant(self, tenant_id, conn=None) -> int:
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            cur = await db.execute("DELETE FROM slack_directory WHERE tenant_id = %s", (tenant_id,))
            return cur.rowcount


# --- finding --------------------------------------------------------------------------


@dataclass(frozen=True)
class SlackMatch:
    """One result: enough to pick it."""

    id: str
    name: str
    is_guest: bool
    is_private: bool


@dataclass(frozen=True)
class SlackMatches:
    results: list[SlackMatch]
    # Pass it back for the next page; None when there is nothing more this person may see.
    next_cursor: str | None


def _cursor(entry: DirectoryEntry) -> str:
    raw = json.dumps([entry.search_name, entry.slack_id]).encode()
    return base64.urlsafe_b64encode(raw).decode()


def _position(cursor: str) -> Position:
    try:
        name, slack_id = json.loads(base64.b64decode(cursor.encode("ascii"), altchars=b"-_"))
        if search_key(name) != name or not slack_id.isprintable():
            raise ValueError
        f"{name}{slack_id}".encode()  # half a surrogate pair is no text the database takes
    except (ValueError, TypeError, AttributeError):
        raise InvalidSlackSearch("the cursor is not valid; start the search again") from None
    return name, slack_id


class SlackFinder:
    """Finds people, channels and user groups in the table, for one person.

    ``seconds`` is the longest one search waits for Slack to say which private channels the
    person is in.
    """

    def __init__(
        self,
        store: SlackDirectoryStore,
        slack_for: Callable[[str], Awaitable[SlackPoster]] | None,
        seconds: float,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._store = store
        self._slack_for = slack_for
        self._seconds = seconds
        self._clock = clock
        # (tenant ID, user ID) to (channel IDs, when they stop being good), oldest first.
        self._channels: dict[tuple[str, str], tuple[frozenset[str], datetime]] = {}

    async def find(
        self, tenant_id: str, user_id: str, kind: str, query: str, cursor: str | None
    ) -> SlackMatches:
        if kind not in KINDS:
            raise InvalidSlackSearch(f"kind must be one of {', '.join(KINDS)}")
        wanted = search_key(query.strip().lstrip("#@"))
        after = _position(cursor) if cursor else None
        # Asked before the table is read and whatever the query is: a call made only when a
        # private channel matched would tell, by the time it takes, that one did.
        mine = await self._private_channels(tenant_id, user_id) if kind == CHANNEL else frozenset()
        # One more than a page: whether there is a next page.
        found = await self._store.search(tenant_id, kind, wanted, after, PAGE_SIZE + 1, mine)
        page = found[:PAGE_SIZE]
        return SlackMatches(
            [SlackMatch(e.slack_id, e.name, e.is_guest, e.is_private) for e in page],
            _cursor(page[-1]) if len(found) > PAGE_SIZE else None,
        )

    async def _private_channels(self, tenant_id: str, user_id: str) -> frozenset[str]:
        """The private channels Slack says the person is in; none when it does not say."""
        key = (tenant_id, user_id)
        known = self._channels.get(key)
        if known is not None and self._clock() < known[1]:
            return known[0]
        if self._slack_for is None:
            return frozenset()

        async def ask() -> set[str]:
            return await (await self._slack_for(tenant_id)).private_channels_of(user_id)

        asked_at = self._clock()
        try:
            mine = frozenset(await asyncio.wait_for(ask(), self._seconds))
        except Exception as err:  # noqa: BLE001 - every private channel is left out
            log.warning(
                "tenant_id=%s private channel membership not known error_type=%s",
                tenant_id,
                type(err).__name__,
            )
            return frozenset()
        self._channels.pop(key, None)
        self._channels[key] = (mine, asked_at + timedelta(seconds=MEMBERSHIP_SECONDS))
        if len(self._channels) > MEMBERSHIP_CACHE_SIZE:
            del self._channels[next(iter(self._channels))]
        return mine


# --- the daily run --------------------------------------------------------------------


@dataclass
class KindCounts:
    """One kind's listing: small values for the workflow history, never a name."""

    seen: int = 0
    removed: int = 0


@dataclass
class DirectoryCounts:
    """One run's totals. ``failed`` counts the kinds whose rows were left as they were."""

    people: int = 0
    channels: int = 0
    groups: int = 0
    removed: int = 0
    failed: int = 0


async def _list(slack: SlackPoster, kind: str, team_id: str) -> list[DirectoryEntry]:
    """The workspace's whole listing of one kind; raises rather than return part of it."""
    if kind == PERSON:
        entries = [
            DirectoryEntry(u.id, u.display_name, is_guest=u.is_guest)
            for u in await slack.list_users()
            if not u.deleted and not u.is_bot and u.id != SLACKBOT and u.team_id == team_id
        ]
    elif kind == CHANNEL:
        entries = [
            DirectoryEntry(c.id, c.name, is_private=c.is_private)
            for c in await slack.list_channels(joined_only=False)
        ]
    elif kind == GROUP:
        entries = [DirectoryEntry(g.id, g.name) for g in await slack.list_usergroups()]
    else:
        raise ValueError(f"unknown kind {kind!r}")
    # Postgres text holds no NUL.
    named = [replace(e, name=e.name.replace("\x00", "").strip()) for e in entries]
    listed = [e for e in named if e.slack_id and e.name]
    if kind == PERSON and not listed:
        # A workspace has at least the person who installed the app.
        raise SlackLookupError("no_people_listed")
    return listed


@asynccontextmanager
async def _heartbeats():
    """Tell Temporal the worker is alive while Slack is listed: a large workspace takes many
    minutes at Slack's pace, and the wait between two pages can itself be minutes."""

    async def beat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(HEARTBEAT_SECONDS)

    beating = asyncio.create_task(beat()) if activity.in_activity() else None
    try:
        yield
    finally:
        if beating is not None:
            beating.cancel()


class SlackDirectoryActivities:
    def __init__(
        self,
        registry: TenantRegistry,
        store: SlackDirectoryStore,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._registry = registry
        self._store = store
        self._clock = clock

    async def _served(self, tenant_id: str) -> TenantRuntime | None:
        """The tenant's runtime; None when it is not served. A tenant that uninstalled
        the app keeps no names, so its rows go here."""
        try:
            return self._registry.get(tenant_id)
        except TenantDisabled:
            removed = await self._store.delete_tenant(tenant_id)
            log.info("tenant_id=%s disabled; slack directory removed=%d", tenant_id, removed)
        except UnknownTenant:
            log.info("tenant_id=%s not served; slack directory unchanged", tenant_id)
        return None

    @activity.defn(name="refresh_slack_directory")
    async def refresh_slack_directory(self, tenant_id: str, kind: str) -> KindCounts:
        """List one kind from Slack and replace its rows. A failure changes no row."""
        try:
            return await self._refresh(tenant_id, kind)
        except SlackLookupError as err:
            log.warning(
                "tenant_id=%s kind=%s slack directory not refreshed code=%s scope=%s",
                tenant_id,
                kind,
                err.code,
                err.scope,
            )
            raise ApplicationError(
                str(err),
                type="SlackLookupError",
                non_retryable=not err.transient,
                next_retry_delay=(
                    None if err.retry_after is None else timedelta(seconds=err.retry_after)
                ),
            ) from None
        except Exception as err:  # noqa: BLE001 - the message may hold a name (a refused row)
            log.error(
                "tenant_id=%s kind=%s slack directory not refreshed error_type=%s",
                tenant_id,
                kind,
                type(err).__name__,
            )
            raise ApplicationError(
                "slack directory not refreshed", type=type(err).__name__
            ) from None

    async def _refresh(self, tenant_id: str, kind: str) -> KindCounts:
        tenant = await self._served(tenant_id)
        if tenant is None:
            return KindCounts()
        started = self._clock()
        async with _heartbeats():
            entries = await _list(tenant.slack, kind, tenant.config.slack_team_id)
        if await self._served(tenant_id) is None:  # uninstalled while Slack was listed
            return KindCounts()
        removed = await self._store.replace(tenant_id, kind, entries, started)
        if removed is None:
            log.info("tenant_id=%s kind=%s slack directory listing not stored", tenant_id, kind)
            return KindCounts()
        log.info(
            "tenant_id=%s kind=%s slack directory seen=%d removed=%d",
            tenant_id,
            kind,
            len(entries),
            removed,
        )
        return KindCounts(len(entries), removed)

    def all(self) -> list:
        return [self.refresh_slack_directory]


def slack_directory_schedule(tenant_id: str) -> Schedule:
    from agentos.workflows.slack_directory import SlackDirectoryWorkflow

    return Schedule(
        action=ScheduleActionStartWorkflow(
            SlackDirectoryWorkflow.run,
            args=[tenant_id],
            id=ids.slack_directory_workflow_id(tenant_id),
            task_queue=SLACK_DIRECTORY_TASK_QUEUE,
        ),
        # Every day between 06:00 and 07:00 UTC, after the nightly runs; a run still going
        # when the next is due is skipped.
        spec=ScheduleSpec(
            calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(6)], minute=[ScheduleRange(0)])],
            jitter=SCHEDULE_JITTER,
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )


async def apply_schedule(client: Client, tenant_id: str, store: SlackDirectoryStore) -> None:
    """Create or update the tenant's daily schedule, and run it now when there are no rows."""
    schedule_id = ids.slack_directory_schedule_id(tenant_id)
    schedule = slack_directory_schedule(tenant_id)
    try:
        await client.create_schedule(schedule_id, schedule)
    except ScheduleAlreadyRunningError:
        await client.get_schedule_handle(schedule_id).update(
            lambda _input: ScheduleUpdate(schedule=schedule)
        )
    if await store.is_empty(tenant_id):
        await client.get_schedule_handle(schedule_id).trigger(overlap=ScheduleOverlapPolicy.SKIP)
