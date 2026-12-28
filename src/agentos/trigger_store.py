"""What happened to a trigger: whether it is paused, its runs, and whether it may run now.

``claim`` decides, under one lock per tenant, whether a run may start, and gives it its row.
A run that was refused leaves a finished row too (``skip``), for the page; waiting for a place
leaves none. The limits read the month's cost from the usage rows of the runs' conversations, so
spend is stored once. A run is what says whose thread a posted message is (``posted_at``).
Every method is safe to repeat: an activity may run twice.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.config import Settings
from agentos.stores import joined_transaction, tenant_transaction
from agentos.unit_of_work import TENANT_LOCK_SQL
from agentos.usage import InMemoryUsageStore, month_bounds

# How a run ended.
POSTED = "posted"
SILENT = "silent"
SKIPPED = "skipped"
FAILED = "failed"

# What ``claim`` says.
STARTED = "started"
MINE = "mine"  # an earlier attempt of this same run has the row
ALREADY = "already"  # another run did this schedule's day
PAUSED = "paused"
DAY_LIMIT = "day_limit"
TRIGGER_LIMIT = "trigger_limit"
TENANT_LIMIT = "tenant_limit"
NO_PLACE = "no_place"  # too many runs are under way: ask again later

# Why a run was skipped, beside what ``claim`` says and why a model call was refused.
OFF = "off"  # AGENTOS_TRIGGERS
NOT_SERVED = "not_served"
NOT_LIVE = "not_live"  # the agent, or this work in it, is not in the published version
AGENT_OFF = "agent_off"
AGENT_UNAVAILABLE = "agent_unavailable"
REPLACED = "replaced"
LATE = "late"
PLACE_PAUSED = "place_paused"
ENDED = "ended"  # the run was given up before this attempt could send
OWNER_GONE = "owner_gone"
PLACE = "place"

# Why a run failed.
TOO_LONG = "too_long"
STEP_LIMIT = "step_limit"
NO_ANSWER = "no_answer"
ERROR = "error"
SPEND_NOT_STORED = "SpendNotStored"  # a paid call whose cost is stored nowhere

# Why one is paused: a person did it, or it kept failing.
BY_PERSON = "person"
KEPT_FAILING = "failures"
FAILURES_TO_PAUSE = 3
# Runs of a tenant under way at once. One that started this long ago is not counted any more.
PLACES = 5
PLACE_HELD = timedelta(hours=1)


@dataclass(frozen=True)
class TriggerLimits:
    runs_a_day: int  # of one trigger, a UTC day
    trigger_usd: Decimal  # a UTC month
    tenant_usd: Decimal

    @classmethod
    def of(cls, settings: Settings) -> TriggerLimits:
        return cls(
            settings.trigger_runs_a_day,
            settings.trigger_limit_usd,
            settings.trigger_org_limit_usd,
        )


@dataclass(frozen=True)
class TriggerState:
    paused_reason: str | None = None
    paused_at: datetime | None = None
    paused_by: str | None = None
    failures: int = 0
    told_limit_month: str | None = None


@dataclass(frozen=True)
class TriggerRun:
    tenant_id: str
    run_key: str
    agent_id: str
    trigger_id: str
    event_key: str
    agent_version: int
    owner: str
    conversation_id: str
    started_at: datetime
    finished_at: datetime | None = None
    outcome: str | None = None
    reason: str | None = None
    channel: str | None = None
    message_ts: str | None = None
    spend_unknown: bool = False


@dataclass(frozen=True)
class Claim:
    """``run`` is the stored row for ``STARTED`` and ``MINE``, which may have ended already."""

    outcome: str
    run: TriggerRun | None = None


@dataclass(frozen=True)
class Finished:
    outcome: str
    paused: bool  # whether this run's failure paused the trigger; the same on a repeat


@dataclass(frozen=True)
class TriggerSpend:
    usd: Decimal = Decimal(0)
    unknown: int = 0  # calls and runs whose cost is not known

    def reached(self, limit: Decimal) -> bool:
        return self.unknown > 0 or self.usd >= limit


class TriggerStore(Protocol):
    async def claim(self, run: TriggerRun, limits: TriggerLimits) -> Claim:
        """Start ``run`` if it may start at its ``started_at``, which the caller sets to the
        time of this call: a run that waited for a place starts when it gets one."""
        ...

    async def skip(self, run: TriggerRun, reason: str) -> None:
        """Keep that ``run`` was refused at its ``started_at``. Nothing for a run that has its
        row, or for a day that another run has."""
        ...

    async def run(self, tenant_id: str, run_key: str) -> TriggerRun | None: ...

    async def owners(self, tenant_id: str, run_keys: list[str]) -> dict[str, str]:
        """Who set up what these runs did, by run key; one with no row is left out."""
        ...

    async def record_posted(
        self, tenant_id: str, run_key: str, channel: str, message_ts: str | None
    ) -> None:
        """The answer is in Slack. From now on the run's outcome is ``POSTED`` whatever fails,
        and also when it was given up before: then no failure is counted any more. A pause
        stays, because the owner was told of it."""
        ...

    async def mark_spend_unknown(self, tenant_id: str, run_key: str) -> None:
        """A call of this run was paid for and could not be recorded."""
        ...

    async def finish(
        self, tenant_id: str, run_key: str, outcome: str, reason: str | None, now: datetime
    ) -> Finished:
        """End the run and count it: a failure adds one and the third in a row pauses the
        trigger, a posted or silent run starts the count again. A run that ended stays as it
        ended. ``KeyError`` for a run nobody claimed."""
        ...

    async def state(self, tenant_id: str, agent_id: str, trigger_id: str) -> TriggerState: ...

    async def pause(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        reason: str,
        now: datetime,
        by: str | None = None,
        conn: Any = None,
    ) -> bool:
        """Pause it; False when it already was, which keeps the first reason."""
        ...

    async def resume(
        self, tenant_id: str, agent_id: str, trigger_id: str, conn: Any = None
    ) -> bool:
        """Let it run again, with no failures counted; False when it was not paused."""
        ...

    async def record_limit_told(
        self, tenant_id: str, agent_id: str, trigger_id: str, month: str
    ) -> None:
        """The owner was told that a limit is reached in ``month`` ("YYYY-MM"). Read it back as
        ``TriggerState.told_limit_month``."""
        ...

    async def states(self, tenant_id: str, agent_id: str) -> dict[str, TriggerState]:
        """The state of each trigger of the agent that has one stored, by trigger ID."""
        ...

    async def runs(
        self, tenant_id: str, agent_id: str, trigger_ids: list[str], limit: int = 10
    ) -> dict[str, list[TriggerRun]]:
        """The newest runs of each of these triggers, newest first, by trigger ID; one that
        never ran is left out."""
        ...

    async def posted_at(self, tenant_id: str, channel: str, message_ts: str) -> TriggerRun | None:
        """The run whose answer is this Slack message."""
        ...

    async def month_spend(
        self, tenant_id: str, now: datetime, trigger: tuple[str, str] | None = None
    ) -> TriggerSpend:
        """What the runs of one trigger (agent ID, trigger ID), or of the whole tenant, cost in
        the UTC month of ``now``."""
        ...


def _day_start(now: datetime) -> datetime:
    return now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _refusal(
    state: TriggerState,
    today: int,
    own: TriggerSpend,
    whole: TriggerSpend,
    under_way: int,
    limits: TriggerLimits,
) -> str | None:
    """Why a run may not start, or None. Waiting for a place comes last: a run that a limit
    stops has nothing to wait for."""
    if state.paused_reason is not None:
        return PAUSED
    if today >= limits.runs_a_day:
        return DAY_LIMIT
    if own.reached(limits.trigger_usd):
        return TRIGGER_LIMIT
    if whole.reached(limits.tenant_usd):
        return TENANT_LIMIT
    return NO_PLACE if under_way >= PLACES else None


def _counted(state: TriggerState, outcome: str, now: datetime) -> TriggerState:
    """The state after a run ended this way."""
    if outcome in (POSTED, SILENT):
        return replace(state, failures=0)
    if outcome != FAILED:
        return state
    failed = replace(state, failures=state.failures + 1)
    if failed.failures < FAILURES_TO_PAUSE or state.paused_reason is not None:
        return failed
    return replace(failed, paused_reason=KEPT_FAILING, paused_at=now, paused_by=None)


def _skipped(run: TriggerRun, reason: str) -> TriggerRun:
    return replace(run, finished_at=run.started_at, outcome=SKIPPED, reason=reason)


def _finished(run: TriggerRun, state: TriggerState) -> Finished:
    paused = state.paused_reason == KEPT_FAILING and state.paused_at == run.finished_at
    return Finished(run.outcome or "", run.outcome == FAILED and paused)


class InMemoryTriggerStore:
    def __init__(self, usage: InMemoryUsageStore | None = None) -> None:
        self._usage = InMemoryUsageStore() if usage is None else usage
        self._runs: dict[tuple[str, str], TriggerRun] = {}
        self._states: dict[tuple[str, str, str], TriggerState] = {}

    def snapshot(self) -> tuple[dict, dict]:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._runs), dict(self._states)

    def restore(self, state: tuple[dict, dict]) -> None:
        self._runs, self._states = dict(state[0]), dict(state[1])

    def _of(self, tenant_id: str, trigger: tuple[str, str] | None = None) -> list[TriggerRun]:
        return [
            r
            for r in self._runs.values()
            if r.tenant_id == tenant_id and trigger in (None, (r.agent_id, r.trigger_id))
        ]

    async def claim(self, run: TriggerRun, limits: TriggerLimits) -> Claim:
        now = run.started_at
        if (mine := self._runs.get((run.tenant_id, run.run_key))) is not None:
            return Claim(MINE, mine)
        trigger = (run.agent_id, run.trigger_id)
        same = self._of(run.tenant_id, trigger)
        if any(r.event_key == run.event_key for r in same):
            return Claim(ALREADY)
        refused = _refusal(
            await self.state(run.tenant_id, *trigger),
            sum(r.started_at >= _day_start(now) and r.outcome != SKIPPED for r in same),
            await self.month_spend(run.tenant_id, now, trigger),
            await self.month_spend(run.tenant_id, now),
            sum(
                r.finished_at is None and r.started_at > now - PLACE_HELD
                for r in self._of(run.tenant_id)
            ),
            limits,
        )
        if refused is not None:
            return Claim(refused)
        self._runs[(run.tenant_id, run.run_key)] = run
        return Claim(STARTED, run)

    async def run(self, tenant_id: str, run_key: str) -> TriggerRun | None:
        return self._runs.get((tenant_id, run_key))

    async def skip(self, run: TriggerRun, reason: str) -> None:
        same = self._of(run.tenant_id, (run.agent_id, run.trigger_id))
        if (run.tenant_id, run.run_key) in self._runs or any(
            r.event_key == run.event_key for r in same
        ):
            return
        self._runs[(run.tenant_id, run.run_key)] = _skipped(run, reason)

    async def owners(self, tenant_id: str, run_keys: list[str]) -> dict[str, str]:
        found = ((key, self._runs.get((tenant_id, key))) for key in run_keys)
        return {key: run.owner for key, run in found if run is not None}

    async def record_posted(
        self, tenant_id: str, run_key: str, channel: str, message_ts: str | None
    ) -> None:
        run = self._runs.get((tenant_id, run_key))
        if run is None or run.outcome == POSTED:
            return
        self._runs[(tenant_id, run_key)] = replace(
            run, outcome=POSTED, reason=None, channel=channel, message_ts=message_ts
        )
        if run.finished_at is not None:
            key = (tenant_id, run.agent_id, run.trigger_id)
            state = self._states.get(key, TriggerState())
            self._states[key] = _counted(state, POSTED, run.finished_at)

    async def mark_spend_unknown(self, tenant_id: str, run_key: str) -> None:
        if (run := self._runs.get((tenant_id, run_key))) is not None:
            self._runs[(tenant_id, run_key)] = replace(run, spend_unknown=True)

    async def finish(
        self, tenant_id: str, run_key: str, outcome: str, reason: str | None, now: datetime
    ) -> Finished:
        run = self._runs[(tenant_id, run_key)]
        key = (tenant_id, run.agent_id, run.trigger_id)
        state = self._states.get(key, TriggerState())
        if run.finished_at is None:
            if run.outcome is None:
                run = replace(run, outcome=outcome, reason=reason)
            run = self._runs[(tenant_id, run_key)] = replace(run, finished_at=now)
            state = self._states[key] = _counted(state, run.outcome or outcome, now)
        return _finished(run, state)

    async def state(self, tenant_id: str, agent_id: str, trigger_id: str) -> TriggerState:
        return self._states.get((tenant_id, agent_id, trigger_id), TriggerState())

    async def pause(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        reason: str,
        now: datetime,
        by: str | None = None,
        conn: Any = None,
    ) -> bool:
        state = await self.state(tenant_id, agent_id, trigger_id)
        if state.paused_reason is not None:
            return False
        self._states[(tenant_id, agent_id, trigger_id)] = replace(
            state, paused_reason=reason, paused_at=now, paused_by=by
        )
        return True

    async def resume(
        self, tenant_id: str, agent_id: str, trigger_id: str, conn: Any = None
    ) -> bool:
        state = await self.state(tenant_id, agent_id, trigger_id)
        if state.paused_reason is None:
            return False
        self._states[(tenant_id, agent_id, trigger_id)] = TriggerState(
            told_limit_month=state.told_limit_month
        )
        return True

    async def record_limit_told(
        self, tenant_id: str, agent_id: str, trigger_id: str, month: str
    ) -> None:
        state = await self.state(tenant_id, agent_id, trigger_id)
        self._states[(tenant_id, agent_id, trigger_id)] = replace(state, told_limit_month=month)

    async def states(self, tenant_id: str, agent_id: str) -> dict[str, TriggerState]:
        return {
            trigger_id: state
            for (tenant, agent, trigger_id), state in self._states.items()
            if (tenant, agent) == (tenant_id, agent_id)
        }

    async def runs(
        self, tenant_id: str, agent_id: str, trigger_ids: list[str], limit: int = 10
    ) -> dict[str, list[TriggerRun]]:
        found = {t: self._of(tenant_id, (agent_id, t)) for t in trigger_ids}
        return {
            t: sorted(rows, key=lambda r: r.started_at, reverse=True)[:limit]
            for t, rows in found.items()
            if rows
        }

    async def posted_at(self, tenant_id: str, channel: str, message_ts: str) -> TriggerRun | None:
        place = (channel, message_ts)
        return next((r for r in self._of(tenant_id) if (r.channel, r.message_ts) == place), None)

    async def month_spend(
        self, tenant_id: str, now: datetime, trigger: tuple[str, str] | None = None
    ) -> TriggerSpend:
        start, end, _ = month_bounds(None, now)
        runs = self._of(tenant_id, trigger)
        conversations = {r.conversation_id for r in runs}
        usd, unknown = (
            Decimal(0),
            sum(r.spend_unknown and start <= r.started_at < end for r in runs),
        )
        for event in self._usage.events:
            if (
                event.tenant_id != tenant_id
                or event.conversation_id not in conversations
                or event.at is None
                or not start <= event.at < end
            ):
                continue
            priced_later = self._usage.adjustments.get((tenant_id, event.usage_key))
            cost = event.cost if priced_later is None else priced_later.cost
            usd, unknown = (usd, unknown + 1) if cost is None else (usd + cost, unknown)
        return TriggerSpend(usd, unknown)


_RUN_COLUMNS = (
    "tenant_id, run_key, agent_id, trigger_id, event_key, agent_version, owner, conversation_id, "
    "started_at, finished_at, outcome, reason, channel, message_ts, spend_unknown"
)
_STATE_COLUMNS = "paused_reason, paused_at, paused_by, failures, told_limit_month"


class PostgresTriggerStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    @asynccontextmanager
    async def _locked(self, tenant_id: str, conn: Any = None) -> AsyncIterator[Any]:
        """A transaction that alone decides about this tenant's triggers until it ends."""
        async with joined_transaction(self._pool, tenant_id, conn) as db:
            await db.execute(TENANT_LOCK_SQL, (ids.trigger_store_lock(tenant_id),))
            yield db

    async def _run(self, db: Any, tenant_id: str, run_key: str) -> TriggerRun | None:
        cur = await db.execute(
            f"SELECT {_RUN_COLUMNS} FROM trigger_runs WHERE tenant_id = %s AND run_key = %s",
            (tenant_id, run_key),
        )
        row = await cur.fetchone()
        return None if row is None else TriggerRun(*row)

    async def _state(self, db: Any, tenant_id: str, agent_id: str, trigger_id: str) -> TriggerState:
        cur = await db.execute(
            f"SELECT {_STATE_COLUMNS} FROM trigger_state "
            "WHERE tenant_id = %s AND agent_id = %s AND trigger_id = %s",
            (tenant_id, agent_id, trigger_id),
        )
        row = await cur.fetchone()
        return TriggerState() if row is None else TriggerState(*row)

    async def _set_state(
        self, db: Any, tenant_id: str, agent_id: str, trigger_id: str, state: TriggerState
    ) -> None:
        await db.execute(
            f"""
            INSERT INTO trigger_state (tenant_id, agent_id, trigger_id, {_STATE_COLUMNS})
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (tenant_id, agent_id, trigger_id) DO UPDATE SET
              paused_reason = EXCLUDED.paused_reason, paused_at = EXCLUDED.paused_at,
              paused_by = EXCLUDED.paused_by, failures = EXCLUDED.failures,
              told_limit_month = EXCLUDED.told_limit_month, updated_at = now()
            """,
            (
                tenant_id,
                agent_id,
                trigger_id,
                state.paused_reason,
                state.paused_at,
                state.paused_by,
                state.failures,
                state.told_limit_month,
            ),
        )

    async def _spend(
        self, db: Any, tenant_id: str, now: datetime, trigger: tuple[str, str] | None
    ) -> TriggerSpend:
        start, end, _ = month_bounds(None, now)
        agent_id, trigger_id = trigger or (None, None)
        cur = await db.execute(
            """
            WITH runs AS (
              SELECT conversation_id, started_at, spend_unknown FROM trigger_runs
              WHERE tenant_id = %(t)s AND started_at >= %(from)s AND started_at < %(end)s
                AND (%(trigger)s::text IS NULL OR (agent_id = %(agent)s AND trigger_id = %(trigger)s))
            ), calls AS (
              SELECT COALESCE(a.cost_usd, e.cost_usd) AS cost FROM usage_events e
              LEFT JOIN usage_adjustments a
                ON a.tenant_id = e.tenant_id AND a.usage_key = e.usage_key
              WHERE e.tenant_id = %(t)s AND e.at >= %(start)s AND e.at < %(end)s
                AND e.conversation_id IN (SELECT conversation_id FROM runs)
            )
            SELECT (SELECT COALESCE(sum(cost), 0) FROM calls),
                   (SELECT count(*) FROM calls WHERE cost IS NULL)
                   + (SELECT count(*) FROM runs WHERE spend_unknown AND started_at >= %(start)s)
            """,
            {
                "t": tenant_id,
                "agent": agent_id,
                "trigger": trigger_id,
                # A run that began just before the month spends in it.
                "from": start - timedelta(days=1),
                "start": start,
                "end": end,
            },
        )
        usd, unknown = await cur.fetchone()
        return TriggerSpend(Decimal(usd), int(unknown))

    async def claim(self, run: TriggerRun, limits: TriggerLimits) -> Claim:
        now = run.started_at
        tenant_id, trigger = run.tenant_id, (run.agent_id, run.trigger_id)
        async with self._locked(tenant_id) as db:
            if (mine := await self._run(db, tenant_id, run.run_key)) is not None:
                return Claim(MINE, mine)
            cur = await db.execute(
                """
                SELECT
                  EXISTS (SELECT 1 FROM trigger_runs WHERE tenant_id = %(t)s
                    AND agent_id = %(agent)s AND trigger_id = %(trigger)s
                    AND event_key = %(event)s),
                  (SELECT count(*) FROM trigger_runs WHERE tenant_id = %(t)s
                    AND agent_id = %(agent)s AND trigger_id = %(trigger)s
                    AND started_at >= %(day)s AND outcome IS DISTINCT FROM 'skipped'),
                  (SELECT count(*) FROM trigger_runs WHERE tenant_id = %(t)s
                    AND finished_at IS NULL AND started_at > %(held)s)
                """,
                {
                    "t": tenant_id,
                    "agent": run.agent_id,
                    "trigger": run.trigger_id,
                    "event": run.event_key,
                    "day": _day_start(now),
                    "held": now - PLACE_HELD,
                },
            )
            taken, today, under_way = await cur.fetchone()
            if taken:
                return Claim(ALREADY)
            refused = _refusal(
                await self._state(db, tenant_id, *trigger),
                today,
                await self._spend(db, tenant_id, now, trigger),
                await self._spend(db, tenant_id, now, None),
                under_way,
                limits,
            )
            if refused is not None:
                return Claim(refused)
            await self._insert(db, run)
            return Claim(STARTED, run)

    async def _insert(self, db: Any, run: TriggerRun) -> None:
        await db.execute(
            """
            INSERT INTO trigger_runs (tenant_id, run_key, agent_id, trigger_id, event_key,
                                      agent_version, owner, conversation_id, started_at,
                                      finished_at, outcome, reason)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                run.tenant_id,
                run.run_key,
                run.agent_id,
                run.trigger_id,
                run.event_key,
                run.agent_version,
                run.owner,
                run.conversation_id,
                run.started_at,
                run.finished_at,
                run.outcome,
                run.reason,
            ),
        )

    async def skip(self, run: TriggerRun, reason: str) -> None:
        async with self._locked(run.tenant_id) as db:
            await self._insert(db, _skipped(run, reason))

    async def run(self, tenant_id: str, run_key: str) -> TriggerRun | None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            return await self._run(db, tenant_id, run_key)

    async def owners(self, tenant_id: str, run_keys: list[str]) -> dict[str, str]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                "SELECT run_key, owner FROM trigger_runs WHERE tenant_id = %s AND run_key = ANY(%s)",
                (tenant_id, run_keys),
            )
            return dict(await cur.fetchall())

    async def record_posted(
        self, tenant_id: str, run_key: str, channel: str, message_ts: str | None
    ) -> None:
        async with self._locked(tenant_id) as db:
            run = await self._run(db, tenant_id, run_key)
            if run is None or run.outcome == POSTED:
                return
            await db.execute(
                "UPDATE trigger_runs SET outcome = 'posted', reason = NULL, channel = %s, "
                "message_ts = %s WHERE tenant_id = %s AND run_key = %s",
                (channel, message_ts, tenant_id, run_key),
            )
            if run.finished_at is not None:
                trigger = (run.agent_id, run.trigger_id)
                state = await self._state(db, tenant_id, *trigger)
                counted = _counted(state, POSTED, run.finished_at)
                await self._set_state(db, tenant_id, *trigger, counted)

    async def mark_spend_unknown(self, tenant_id: str, run_key: str) -> None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            await db.execute(
                "UPDATE trigger_runs SET spend_unknown = true "
                "WHERE tenant_id = %s AND run_key = %s",
                (tenant_id, run_key),
            )

    async def finish(
        self, tenant_id: str, run_key: str, outcome: str, reason: str | None, now: datetime
    ) -> Finished:
        async with self._locked(tenant_id) as db:
            run = await self._run(db, tenant_id, run_key)
            if run is None:
                raise KeyError(run_key)
            state = await self._state(db, tenant_id, run.agent_id, run.trigger_id)
            if run.finished_at is None:
                await db.execute(
                    """
                    UPDATE trigger_runs
                    SET finished_at = %s, outcome = COALESCE(outcome, %s),
                        reason = CASE WHEN outcome IS NULL THEN %s ELSE reason END
                    WHERE tenant_id = %s AND run_key = %s
                    """,
                    (now, outcome, reason, tenant_id, run_key),
                )
                run = await self._run(db, tenant_id, run_key)
                assert run is not None and run.outcome is not None
                state = _counted(state, run.outcome, now)
                await self._set_state(db, tenant_id, run.agent_id, run.trigger_id, state)
            return _finished(run, state)

    async def state(self, tenant_id: str, agent_id: str, trigger_id: str) -> TriggerState:
        async with tenant_transaction(self._pool, tenant_id) as db:
            return await self._state(db, tenant_id, agent_id, trigger_id)

    async def pause(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        reason: str,
        now: datetime,
        by: str | None = None,
        conn: Any = None,
    ) -> bool:
        async with self._locked(tenant_id, conn) as db:
            state = await self._state(db, tenant_id, agent_id, trigger_id)
            if state.paused_reason is not None:
                return False
            paused = replace(state, paused_reason=reason, paused_at=now, paused_by=by)
            await self._set_state(db, tenant_id, agent_id, trigger_id, paused)
            return True

    async def resume(
        self, tenant_id: str, agent_id: str, trigger_id: str, conn: Any = None
    ) -> bool:
        async with self._locked(tenant_id, conn) as db:
            state = await self._state(db, tenant_id, agent_id, trigger_id)
            if state.paused_reason is None:
                return False
            resumed = TriggerState(told_limit_month=state.told_limit_month)
            await self._set_state(db, tenant_id, agent_id, trigger_id, resumed)
            return True

    async def record_limit_told(
        self, tenant_id: str, agent_id: str, trigger_id: str, month: str
    ) -> None:
        async with self._locked(tenant_id) as db:
            state = await self._state(db, tenant_id, agent_id, trigger_id)
            told = replace(state, told_limit_month=month)
            await self._set_state(db, tenant_id, agent_id, trigger_id, told)

    async def states(self, tenant_id: str, agent_id: str) -> dict[str, TriggerState]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"SELECT trigger_id, {_STATE_COLUMNS} FROM trigger_state "
                "WHERE tenant_id = %s AND agent_id = %s",
                (tenant_id, agent_id),
            )
            return {trigger_id: TriggerState(*row) for trigger_id, *row in await cur.fetchall()}

    async def runs(
        self, tenant_id: str, agent_id: str, trigger_ids: list[str], limit: int = 10
    ) -> dict[str, list[TriggerRun]]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"""
                SELECT newest.* FROM unnest(%s::text[]) AS wanted(id)
                CROSS JOIN LATERAL (
                  SELECT {_RUN_COLUMNS} FROM trigger_runs
                  WHERE tenant_id = %s AND agent_id = %s AND trigger_id = wanted.id
                  ORDER BY started_at DESC LIMIT %s
                ) AS newest
                ORDER BY newest.started_at DESC
                """,
                (trigger_ids, tenant_id, agent_id, limit),
            )
            found: dict[str, list[TriggerRun]] = {}
            for row in await cur.fetchall():
                run = TriggerRun(*row)
                found.setdefault(run.trigger_id, []).append(run)
            return found

    async def posted_at(self, tenant_id: str, channel: str, message_ts: str) -> TriggerRun | None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"SELECT {_RUN_COLUMNS} FROM trigger_runs "
                "WHERE tenant_id = %s AND channel = %s AND message_ts = %s LIMIT 1",
                (tenant_id, channel, message_ts),
            )
            row = await cur.fetchone()
        return None if row is None else TriggerRun(*row)

    async def month_spend(
        self, tenant_id: str, now: datetime, trigger: tuple[str, str] | None = None
    ) -> TriggerSpend:
        async with tenant_transaction(self._pool, tenant_id) as db:
            return await self._spend(db, tenant_id, now, trigger)
