"""What the live triggers that start by an event look at: how far each has looked, and what a
look saw. ``trigger_store`` gives what waits to a run and takes it back.

One worker looks at a time: ``take`` hands out a lease, and only its token may write what the look
found. The cursor and the items are one write, so a look that fails or is overtaken moves
nothing. Rows hold IDs and times, never what an item says.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.stores import tenant_transaction
from agentos.trigger_store import (
    BEFORE,
    EVENTS_WAIT,
    EXPIRED,
    WAITS,
    InMemoryTriggerStore,
    WatchRow,
)
from agentos.unit_of_work import TENANT_LOCK_SQL

LOOK_EVERY = timedelta(minutes=5)
# A source that says something changed brings a look forward, but no nearer the last one than this.
LOOK_GAP = timedelta(seconds=30)
# A look may take a minute; a lease that outlives it by one is a worker that is gone.
LEASE = timedelta(minutes=2)
# So many looks in a row that fail are told to whoever set the work up.
FAILURES_TO_TELL = 3


@dataclass(frozen=True)
class Watched:
    """A live trigger and what it watches. ``since`` is the publish that first had it."""

    agent_id: str
    trigger_id: str
    what_sha256: str
    since: datetime


@dataclass(frozen=True)
class Look:
    """One look a worker holds the lease of."""

    tenant_id: str
    agent_id: str
    trigger_id: str
    what_sha256: str
    since: datetime
    cursor: datetime
    own_ids: frozenset[str]
    token: str


@dataclass(frozen=True)
class Seen:
    item: str
    is_new: bool  # else it only counts as seen


@dataclass(frozen=True)
class Standing:
    """How a watch stands, for the agent's page."""

    waits: int = 0  # items, without the ones that waited too long
    failures: int = 0  # looks, in a row


class WatchStore(Protocol):
    async def keep(self, tenant_id: str, live: Collection[Watched]) -> None:
        """Watch exactly ``live``. One that watches something else now, or was away, begins
        again; the items that waited for what is gone are deleted. What a run took stays, so
        that it can't be taken a second time."""
        ...

    async def take(self, tenant_id: str, now: datetime) -> Look | None:
        """The next look that is due, for ``LEASE``; None when none is, or others have them."""
        ...

    async def looked(
        self, look: Look, seen: Collection[Seen], own_ids: Collection[str], now: datetime
    ) -> bool:
        """Store what a look that began at ``now`` saw, and who we were in its source. False
        when the lease is somebody else's, or the watch another one: then nothing is stored."""
        ...

    async def look_failed(self, look: Look, now: datetime) -> int:
        """How many looks in a row failed now. The next one looks from the same time."""
        ...

    async def put_off(self, look: Look, now: datetime) -> None:
        """Nothing may be read now: ask again after ``LOOK_EVERY``."""
        ...

    async def ask_sooner(self, tenant_id: str, wanted: Mapping[str, datetime]) -> None:
        """Look at the watches of each ``what_sha256`` at that time, if their next look is
        later, and not within ``LOOK_GAP`` of the last one. A look that began before that time
        doesn't count. A watch whose looks fail keeps its pace."""
        ...

    async def waiting(self, tenant_id: str, now: datetime) -> dict[tuple[str, str], int]:
        """How many items wait for each (agent, trigger), without the ones that waited too long."""
        ...

    async def standing(self, tenant_id: str, agent_id: str, now: datetime) -> dict[str, Standing]:
        """How each watch of an agent stands, by trigger ID."""
        ...

    async def overdue(self, tenant_id: str, now: datetime) -> dict[tuple[str, str], int]:
        """How many items of each (agent, trigger) waited longer than ``EVENTS_WAIT``."""
        ...

    async def expire(self, tenant_id: str, agent_id: str, trigger_id: str, now: datetime) -> None:
        """Those start nothing any more."""
        ...


class InMemoryWatchStore:
    def __init__(self, triggers: InMemoryTriggerStore) -> None:
        self._rows = triggers.watches
        self._events = triggers.events

    async def keep(self, tenant_id: str, live: Collection[Watched]) -> None:
        wanted = {(tenant_id, w.agent_id, w.trigger_id): w for w in live}
        known = frozenset().union(
            *(row.own_ids for key, row in self._rows.items() if key[0] == tenant_id)
        )
        for key in [k for k in self._rows if k[0] == tenant_id and k not in wanted]:
            del self._rows[key]
        for key, w in wanted.items():
            row = self._rows.get(key)
            if row is None or (row.what_sha256, row.since) != (w.what_sha256, w.since):
                self._rows[key] = WatchRow(w.what_sha256, w.since, w.since, w.since, own_ids=known)
        for key, (seen_at, run_key) in list(self._events.items()):
            if key[0] != tenant_id or run_key not in (WAITS, BEFORE, EXPIRED):
                continue
            row = self._rows.get(key[:3])
            if row is None or row.what_sha256 != key[3] or seen_at < row.since:
                del self._events[key]

    async def take(self, tenant_id: str, now: datetime) -> Look | None:
        due = [
            (row.next_look_at, key)
            for key, row in self._rows.items()
            if key[0] == tenant_id
            and row.next_look_at <= now
            and (row.lease_until is None or row.lease_until <= now)
        ]
        if not due:
            return None
        key = min(due)[1]
        token = uuid.uuid4().hex
        row = self._rows[key] = replace(self._rows[key], lease_until=now + LEASE, lease_token=token)
        return Look(*key, row.what_sha256, row.since, row.cursor, row.own_ids, token)

    def _held(self, look: Look) -> tuple[tuple[str, str, str], WatchRow] | None:
        key = (look.tenant_id, look.agent_id, look.trigger_id)
        row = self._rows.get(key)
        return None if row is None or row.lease_token != look.token else (key, row)

    async def looked(
        self, look: Look, seen: Collection[Seen], own_ids: Collection[str], now: datetime
    ) -> bool:
        if (held := self._held(look)) is None:
            return False
        key, row = held
        due = now + LOOK_EVERY
        if row.look_again_at is not None and row.look_again_at > now:
            due = min(due, max(row.look_again_at, now + LOOK_GAP))
        self._rows[key] = replace(
            row,
            cursor=now,
            next_look_at=due,
            lease_until=None,
            lease_token=None,
            failures=0,
            own_ids=row.own_ids | set(own_ids),
        )
        for s in seen:
            self._events.setdefault(
                (*key, row.what_sha256, s.item), (now, WAITS if s.is_new else BEFORE)
            )
        return True

    async def look_failed(self, look: Look, now: datetime) -> int:
        if (held := self._held(look)) is None:
            return 0
        key, row = held
        self._rows[key] = replace(
            row,
            next_look_at=now + LOOK_EVERY,
            lease_until=None,
            lease_token=None,
            failures=row.failures + 1,
        )
        return row.failures + 1

    async def put_off(self, look: Look, now: datetime) -> None:
        if (held := self._held(look)) is not None:
            key, row = held
            self._rows[key] = replace(
                row, next_look_at=now + LOOK_EVERY, lease_until=None, lease_token=None
            )

    async def ask_sooner(self, tenant_id: str, wanted: Mapping[str, datetime]) -> None:
        for key, row in self._rows.items():
            if key[0] != tenant_id or row.what_sha256 not in wanted or row.failures:
                continue
            last = max(row.cursor, row.next_look_at - LOOK_EVERY)
            at = max(wanted[row.what_sha256], last + LOOK_GAP)
            # An earlier ask brought the next look forward already: after it, ``last`` is not
            # the last look of one that was put off.
            sooner = row.look_again_at is not None and row.look_again_at >= row.next_look_at
            self._rows[key] = replace(
                row,
                next_look_at=row.next_look_at if sooner else min(row.next_look_at, at),
                look_again_at=max(row.look_again_at or at, at),
            )

    def _count(self, tenant_id: str, now: datetime, overdue: bool) -> dict[tuple[str, str], int]:
        counts: dict[tuple[str, str], int] = {}
        for (tenant, agent, trigger, *_), (seen_at, run_key) in self._events.items():
            late = seen_at <= now - EVENTS_WAIT
            if tenant == tenant_id and run_key == WAITS and late is overdue:
                counts[(agent, trigger)] = counts.get((agent, trigger), 0) + 1
        return counts

    async def waiting(self, tenant_id: str, now: datetime) -> dict[tuple[str, str], int]:
        return self._count(tenant_id, now, False)

    async def standing(self, tenant_id: str, agent_id: str, now: datetime) -> dict[str, Standing]:
        waits = self._count(tenant_id, now, False)
        return {
            trigger: Standing(waits.get((agent, trigger), 0), row.failures)
            for (tenant, agent, trigger), row in self._rows.items()
            if (tenant, agent) == (tenant_id, agent_id)
        }

    async def overdue(self, tenant_id: str, now: datetime) -> dict[tuple[str, str], int]:
        return self._count(tenant_id, now, True)

    async def expire(self, tenant_id: str, agent_id: str, trigger_id: str, now: datetime) -> None:
        for key, (seen_at, run_key) in self._events.items():
            overdue = run_key == WAITS and seen_at <= now - EVENTS_WAIT
            if overdue and key[:3] == (tenant_id, agent_id, trigger_id):
                self._events[key] = (seen_at, EXPIRED)


class PostgresWatchStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def keep(self, tenant_id: str, live: Collection[Watched]) -> None:
        # The lock of ``trigger_store``: a run's end gives items back to a watch it looks up.
        async with tenant_transaction(self._pool, tenant_id) as db:
            await db.execute(TENANT_LOCK_SQL, (ids.trigger_store_lock(tenant_id),))
            cur = await db.execute(
                "SELECT DISTINCT unnest(own_ids) FROM trigger_watches WHERE tenant_id = %s",
                (tenant_id,),
            )
            known = [own_id for (own_id,) in await cur.fetchall()]
            await db.execute(
                """
                DELETE FROM trigger_watches w WHERE w.tenant_id = %s AND NOT EXISTS (
                  SELECT 1 FROM unnest(%s::text[], %s::text[]) AS live(agent_id, trigger_id)
                  WHERE live.agent_id = w.agent_id AND live.trigger_id = w.trigger_id)
                """,
                (tenant_id, [w.agent_id for w in live], [w.trigger_id for w in live]),
            )
            for w in live:
                await db.execute(
                    """
                    INSERT INTO trigger_watches AS now (tenant_id, agent_id, trigger_id,
                      what_sha256, since, cursor, next_look_at, own_ids)
                    VALUES (%(t)s, %(agent)s, %(trigger)s, %(what)s, %(since)s, %(since)s,
                            %(since)s, %(own)s)
                    ON CONFLICT (tenant_id, agent_id, trigger_id) DO UPDATE SET
                      what_sha256 = EXCLUDED.what_sha256, since = EXCLUDED.since,
                      cursor = EXCLUDED.cursor, next_look_at = EXCLUDED.next_look_at,
                      own_ids = EXCLUDED.own_ids, failures = 0, look_again_at = NULL,
                      lease_until = NULL, lease_token = NULL
                    WHERE (now.what_sha256, now.since) <> (EXCLUDED.what_sha256, EXCLUDED.since)
                    """,
                    {
                        "t": tenant_id,
                        "agent": w.agent_id,
                        "trigger": w.trigger_id,
                        "what": w.what_sha256,
                        "since": w.since,
                        "own": known,
                    },
                )
            await db.execute(
                """
                DELETE FROM trigger_events e
                WHERE e.tenant_id = %s AND e.run_key IN ('', 'before', 'expired')
                  AND NOT EXISTS (SELECT 1 FROM trigger_watches w
                    WHERE w.tenant_id = e.tenant_id AND w.agent_id = e.agent_id
                      AND w.trigger_id = e.trigger_id AND w.what_sha256 = e.what_sha256
                      AND e.seen_at >= w.since)
                """,
                (tenant_id,),
            )

    async def take(self, tenant_id: str, now: datetime) -> Look | None:
        token = uuid.uuid4().hex
        async with tenant_transaction(self._pool, tenant_id) as db:
            # MATERIALIZED: left in the WHERE, the choice can be made again for each row, and
            # more than the one that is returned would be leased.
            cur = await db.execute(
                """
                WITH due AS MATERIALIZED (
                  SELECT tenant_id, agent_id, trigger_id FROM trigger_watches
                  WHERE tenant_id = %(t)s AND next_look_at <= %(now)s
                    AND (lease_until IS NULL OR lease_until <= %(now)s)
                  ORDER BY next_look_at, agent_id, trigger_id LIMIT 1 FOR UPDATE SKIP LOCKED)
                UPDATE trigger_watches w SET lease_until = %(until)s, lease_token = %(token)s
                FROM due
                WHERE (w.tenant_id, w.agent_id, w.trigger_id)
                  = (due.tenant_id, due.agent_id, due.trigger_id)
                RETURNING w.tenant_id, w.agent_id, w.trigger_id, w.what_sha256, w.since, w.cursor,
                  w.own_ids
                """,
                {"t": tenant_id, "now": now, "until": now + LEASE, "token": token},
            )
            row = await cur.fetchone()
        return None if row is None else Look(*row[:6], frozenset(row[6]), token)

    async def _end(
        self,
        db: Any,
        look: Look,
        change: str,
        values: dict[str, Any],
        next_look: str = "%(next)s",
    ) -> Any:
        """End the lease of ``look`` with ``change`` and ``next_look`` (ours, never input);
        None when it is not held any more."""
        cur = await db.execute(
            f"""
            UPDATE trigger_watches
            SET {change}, next_look_at = {next_look}, lease_until = NULL, lease_token = NULL
            WHERE tenant_id = %(t)s AND agent_id = %(agent)s AND trigger_id = %(trigger)s
              AND lease_token = %(token)s
            RETURNING failures
            """,
            {
                "t": look.tenant_id,
                "agent": look.agent_id,
                "trigger": look.trigger_id,
                "token": look.token,
                **values,
            },
        )
        return await cur.fetchone()

    async def looked(
        self, look: Look, seen: Collection[Seen], own_ids: Collection[str], now: datetime
    ) -> bool:
        async with tenant_transaction(self._pool, look.tenant_id) as db:
            held = await self._end(
                db,
                look,
                "cursor = %(now)s, failures = 0, own_ids = "
                "ARRAY(SELECT DISTINCT unnest(own_ids || %(own)s::text[]))",
                {
                    "now": now,
                    "next": now + LOOK_EVERY,
                    "soonest": now + LOOK_GAP,
                    "own": list(own_ids),
                },
                "CASE WHEN look_again_at > %(now)s "
                "THEN LEAST(%(next)s, GREATEST(look_again_at, %(soonest)s)) ELSE %(next)s END",
            )
            if held is None:
                return False
            await db.execute(
                """
                INSERT INTO trigger_events (tenant_id, agent_id, trigger_id, what_sha256, item,
                                            seen_at, run_key)
                SELECT %s, %s, %s, %s, item, %s, CASE WHEN is_new THEN '' ELSE 'before' END
                FROM unnest(%s::text[], %s::boolean[]) AS found(item, is_new)
                ON CONFLICT DO NOTHING
                """,
                (
                    look.tenant_id,
                    look.agent_id,
                    look.trigger_id,
                    look.what_sha256,
                    now,
                    [s.item for s in seen],
                    [s.is_new for s in seen],
                ),
            )
            return True

    async def look_failed(self, look: Look, now: datetime) -> int:
        async with tenant_transaction(self._pool, look.tenant_id) as db:
            row = await self._end(db, look, "failures = failures + 1", {"next": now + LOOK_EVERY})
            return 0 if row is None else row[0]

    async def put_off(self, look: Look, now: datetime) -> None:
        async with tenant_transaction(self._pool, look.tenant_id) as db:
            await self._end(db, look, "failures = failures", {"next": now + LOOK_EVERY})

    async def ask_sooner(self, tenant_id: str, wanted: Mapping[str, datetime]) -> None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            # An earlier ask brought the next look forward already: after it, next_look_at does
            # not say when a look that was put off last happened.
            await db.execute(
                """
                UPDATE trigger_watches w SET
                  next_look_at = CASE WHEN w.look_again_at >= w.next_look_at THEN w.next_look_at
                    ELSE LEAST(w.next_look_at, GREATEST(asked.at,
                      GREATEST(w.cursor, w.next_look_at - %(every)s) + %(gap)s)) END,
                  look_again_at = GREATEST(w.look_again_at, asked.at,
                    GREATEST(w.cursor, w.next_look_at - %(every)s) + %(gap)s)
                FROM unnest(%(what)s::text[], %(at)s::timestamptz[]) AS asked(what, at)
                WHERE w.tenant_id = %(t)s AND w.what_sha256 = asked.what AND w.failures = 0
                """,
                {
                    "t": tenant_id,
                    "what": list(wanted),
                    "at": list(wanted.values()),
                    "every": LOOK_EVERY,
                    "gap": LOOK_GAP,
                },
            )

    async def _count(
        self, tenant_id: str, now: datetime, overdue: bool
    ) -> dict[tuple[str, str], int]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                """
                SELECT agent_id, trigger_id, count(*) FROM trigger_events
                WHERE tenant_id = %s AND run_key = '' AND (seen_at <= %s) = %s
                GROUP BY agent_id, trigger_id
                """,
                (tenant_id, now - EVENTS_WAIT, overdue),
            )
            return {(agent, trigger): count for agent, trigger, count in await cur.fetchall()}

    async def waiting(self, tenant_id: str, now: datetime) -> dict[tuple[str, str], int]:
        return await self._count(tenant_id, now, False)

    async def standing(self, tenant_id: str, agent_id: str, now: datetime) -> dict[str, Standing]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                """
                SELECT w.trigger_id, count(e.item), w.failures
                FROM trigger_watches w LEFT JOIN trigger_events e
                  ON e.tenant_id = w.tenant_id AND e.agent_id = w.agent_id
                  AND e.trigger_id = w.trigger_id AND e.run_key = '' AND e.seen_at > %s
                WHERE w.tenant_id = %s AND w.agent_id = %s
                GROUP BY w.trigger_id, w.failures
                """,
                (now - EVENTS_WAIT, tenant_id, agent_id),
            )
            return {trigger: Standing(*counts) for trigger, *counts in await cur.fetchall()}

    async def overdue(self, tenant_id: str, now: datetime) -> dict[tuple[str, str], int]:
        return await self._count(tenant_id, now, True)

    async def expire(self, tenant_id: str, agent_id: str, trigger_id: str, now: datetime) -> None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            await db.execute(
                "UPDATE trigger_events SET run_key = 'expired' WHERE tenant_id = %s "
                "AND agent_id = %s AND trigger_id = %s AND run_key = '' AND seen_at <= %s",
                (tenant_id, agent_id, trigger_id, now - EVENTS_WAIT),
            )
