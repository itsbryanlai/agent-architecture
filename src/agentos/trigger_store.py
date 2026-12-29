"""What happened to a trigger: whether it is paused, its runs, and whether it may run now.

``claim`` decides, under one lock per tenant, whether a run may start, and gives it its row.
A run that was refused leaves a finished row too (``skip``), for the page; waiting for a place
leaves none. The limits read the month's cost from the usage rows of the runs' conversations, so
spend is stored once. A run is what says whose thread a posted message is (``posted_at``).

A run that an event starts takes what waits in the claim that gives it its row, so one item is in
one run. ``finish`` gives the items back when the run said nothing and can't any more. What waits
gets there by the looks (``trigger_watches``).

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
from agentos.stores import (
    ExternalWriteStore,
    InMemoryExternalWriteStore,
    joined_transaction,
    tenant_transaction,
)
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
NO_EVENTS = "no_events"  # nothing waits for this run
SPACED = "spaced"  # what is left of the day's runs is spread over the day
NO_CHANGES = "no_changes"  # as many proposed changes wait as may

# What ``trigger_events.run_key`` says beside the run that took an item.
WAITS = ""
BEFORE = "before"  # it was there when the watch began, or an agent made it
EXPIRED = "expired"
EVENTS_WAIT = timedelta(days=7)  # an item that waited longer starts nothing any more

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
# A run has at most three hours, so one that is older than this has long been given its end.
LEFT_OPEN = timedelta(days=35)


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
class EventClaim:
    """What a run takes: at most ``most`` of the items that wait for this watch."""

    what_sha256: str
    most: int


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
    async def claim(
        self, run: TriggerRun, limits: TriggerLimits, events: EventClaim | None = None
    ) -> Claim:
        """Start ``run`` if it may start at its ``started_at``, which the caller sets to the
        time of this call: a run that waited for a place starts when it gets one. With
        ``events`` it takes the oldest items that wait, or doesn't start when none does."""
        ...

    async def refusal(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        limits: TriggerLimits,
        now: datetime,
    ) -> str | None:
        """Why ``claim`` would not start a run for an event now, or None. Changes nothing."""
        ...

    async def items(self, tenant_id: str, run_key: str) -> list[str]:
        """What the run took, oldest first."""
        ...

    async def still_open(self, tenant_id: str, run_key: str) -> bool:
        """Whether the run has not ended. Never answers while ``finish`` is deciding: a send
        that asks this first is seen by ``finish``, or sees that the run ended."""
        ...

    async def left_open(self, tenant_id: str, now: datetime) -> list[TriggerRun]:
        """The runs that an event started and that have no end."""
        ...

    async def skip(self, run: TriggerRun, reason: str) -> None:
        """Keep that ``run`` was refused at its ``started_at``. Nothing for a run that has its
        row, or for a day that another run has."""
        ...

    async def run(self, tenant_id: str, run_key: str) -> TriggerRun | None: ...

    async def owners(self, tenant_id: str, run_keys: list[str]) -> dict[str, str]:
        """Who set up what was done under these keys: a run's own, or that of what its agent asked
        another one. A key with no known run is left out."""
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
        ended. ``KeyError`` for a run nobody claimed. The items of a run that was skipped or
        failed wait again, unless its answer may be in Slack or they are not watched any more."""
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


@dataclass(frozen=True)
class _Day:
    """The runs that count today: how many, and when the newest started."""

    runs: int
    last: datetime | None

    def spaced(self, limit: int, now: datetime) -> bool:
        """Whether the next run of a busy trigger is still to wait. Once half of the day's runs
        are used, the rest are spread over what is left of the day."""
        if self.last is None or self.runs * 2 < limit or self.runs >= limit:
            return False
        left = _day_start(now) + timedelta(days=1) - self.last
        return now < self.last + left / (limit - self.runs)


def _refusal(
    state: TriggerState,
    today: _Day,
    own: TriggerSpend,
    whole: TriggerSpend,
    under_way: int,
    limits: TriggerLimits,
    spaced: bool,
) -> str | None:
    """Why a run may not start, or None. Waiting for a place comes last: a run that a limit
    stops has nothing to wait for."""
    if state.paused_reason is not None:
        return PAUSED
    if today.runs >= limits.runs_a_day:
        return DAY_LIMIT
    if own.reached(limits.trigger_usd):
        return TRIGGER_LIMIT
    if whole.reached(limits.tenant_usd):
        return TENANT_LIMIT
    if spaced:
        return SPACED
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


def _answer_write(run_key: str) -> str:
    """The key under which the run's one message is written once."""
    return ids.slack_post_write_key(ids.trigger_answer_key(run_key))


def _skipped(run: TriggerRun, reason: str) -> TriggerRun:
    return replace(run, finished_at=run.started_at, outcome=SKIPPED, reason=reason)


def _finished(run: TriggerRun, state: TriggerState) -> Finished:
    paused = state.paused_reason == KEPT_FAILING and state.paused_at == run.finished_at
    return Finished(run.outcome or "", run.outcome == FAILED and paused)


@dataclass(frozen=True)
class WatchRow:
    """A row of ``trigger_watches``, for the in-memory stores."""

    what_sha256: str
    since: datetime
    cursor: datetime
    next_look_at: datetime
    lease_until: datetime | None = None
    lease_token: str | None = None
    failures: int = 0
    own_ids: frozenset[str] = frozenset()
    look_again_at: datetime | None = None  # when ``WatchStore.ask_sooner`` asked for a look


class InMemoryTriggerStore:
    """``watches`` (by tenant, agent, trigger) and ``events`` (the same, the watch's hash and the
    item, to when it was seen and its run) are what ``InMemoryWatchStore`` writes."""

    def __init__(
        self,
        usage: InMemoryUsageStore | None = None,
        writes: ExternalWriteStore | None = None,
    ) -> None:
        self._usage = InMemoryUsageStore() if usage is None else usage
        self._writes = InMemoryExternalWriteStore() if writes is None else writes
        self.watches: dict[tuple[str, str, str], WatchRow] = {}
        self.events: dict[tuple[str, str, str, str, str], tuple[datetime, str]] = {}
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

    async def refusal(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        limits: TriggerLimits,
        now: datetime,
    ) -> str | None:
        return await self._refused(tenant_id, (agent_id, trigger_id), limits, now, True)

    async def _refused(
        self,
        tenant_id: str,
        trigger: tuple[str, str],
        limits: TriggerLimits,
        now: datetime,
        by_event: bool,
    ) -> str | None:
        starts = [
            r.started_at
            for r in self._of(tenant_id, trigger)
            if r.started_at >= _day_start(now) and r.outcome != SKIPPED
        ]
        today = _Day(len(starts), max(starts, default=None))
        return _refusal(
            await self.state(tenant_id, *trigger),
            today,
            await self.month_spend(tenant_id, now, trigger),
            await self.month_spend(tenant_id, now),
            sum(
                r.finished_at is None and r.started_at > now - PLACE_HELD
                for r in self._of(tenant_id)
            ),
            limits,
            by_event and today.spaced(limits.runs_a_day, now),
        )

    def _waiting(self, run: TriggerRun, events: EventClaim) -> list[tuple]:
        watch = self.watches.get((run.tenant_id, run.agent_id, run.trigger_id))
        if watch is None or watch.what_sha256 != events.what_sha256:
            return []
        of = (run.tenant_id, run.agent_id, run.trigger_id, events.what_sha256)
        found = [
            (seen_at, key)
            for key, (seen_at, run_key) in self.events.items()
            if key[:4] == of and run_key == WAITS and seen_at > run.started_at - EVENTS_WAIT
        ]
        return [key for _, key in sorted(found)][: events.most]

    async def items(self, tenant_id: str, run_key: str) -> list[str]:
        took = [
            (seen_at, key[4])
            for key, (seen_at, by) in self.events.items()
            if key[0] == tenant_id and by == run_key
        ]
        return [item for _, item in sorted(took)]

    async def still_open(self, tenant_id: str, run_key: str) -> bool:
        run = self._runs.get((tenant_id, run_key))
        return run is not None and run.finished_at is None

    async def left_open(self, tenant_id: str, now: datetime) -> list[TriggerRun]:
        return [
            r
            for r in self._of(tenant_id)
            if r.finished_at is None and r.event_key == r.run_key and r.started_at > now - LEFT_OPEN
        ]

    async def _give_back(self, run: TriggerRun) -> None:
        if await self._writes.may_be_sent(run.tenant_id, _answer_write(run.run_key)):
            return
        watch = self.watches.get((run.tenant_id, run.agent_id, run.trigger_id))
        for key, (seen_at, by) in self.events.items():
            if key[0] != run.tenant_id or by != run.run_key or watch is None:
                continue
            if key[3] == watch.what_sha256 and seen_at >= watch.since:
                self.events[key] = (seen_at, WAITS)

    async def claim(
        self, run: TriggerRun, limits: TriggerLimits, events: EventClaim | None = None
    ) -> Claim:
        now = run.started_at
        if (mine := self._runs.get((run.tenant_id, run.run_key))) is not None:
            return Claim(MINE, mine)
        trigger = (run.agent_id, run.trigger_id)
        same = self._of(run.tenant_id, trigger)
        if any(r.event_key == run.event_key for r in same):
            return Claim(ALREADY)
        refused = await self._refused(run.tenant_id, trigger, limits, now, events is not None)
        taken = [] if events is None else self._waiting(run, events)
        if refused is None and events is not None and not taken:
            refused = NO_EVENTS
        if refused is not None:
            return Claim(refused)
        self._runs[(run.tenant_id, run.run_key)] = run
        for key in taken:
            self.events[key] = (self.events[key][0], run.run_key)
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
        roots = {
            e.conversation_id: e.root_conversation_id
            for e in self._usage.events
            if e.tenant_id == tenant_id and e.root_conversation_id
        }
        found = ((key, self._runs.get((tenant_id, roots.get(key, key)))) for key in run_keys)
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
            if run.outcome in (SKIPPED, FAILED):
                await self._give_back(run)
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
                or conversations.isdisjoint((event.conversation_id, event.root_conversation_id))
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
            ), made AS (
              -- UNION, so that a call found both ways counts once.
              SELECT usage_key FROM usage_events
              WHERE tenant_id = %(t)s AND conversation_id IN (SELECT conversation_id FROM runs)
              UNION
              SELECT usage_key FROM usage_events
              WHERE tenant_id = %(t)s AND root_conversation_id IS NOT NULL
                AND root_conversation_id IN (SELECT conversation_id FROM runs)
            ), calls AS (
              SELECT COALESCE(a.cost_usd, e.cost_usd) AS cost FROM usage_events e
              LEFT JOIN usage_adjustments a
                ON a.tenant_id = e.tenant_id AND a.usage_key = e.usage_key
              WHERE e.tenant_id = %(t)s AND e.at >= %(start)s AND e.at < %(end)s
                AND e.usage_key IN (SELECT usage_key FROM made)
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

    async def _refused(
        self,
        db: Any,
        tenant_id: str,
        trigger: tuple[str, str],
        limits: TriggerLimits,
        now: datetime,
        by_event: bool,
    ) -> str | None:
        cur = await db.execute(
            """
            SELECT count(*) FILTER (WHERE agent_id = %(agent)s AND trigger_id = %(trigger)s
                     AND started_at >= %(day)s AND outcome IS DISTINCT FROM 'skipped'),
                   max(started_at) FILTER (WHERE agent_id = %(agent)s AND trigger_id = %(trigger)s
                     AND started_at >= %(day)s AND outcome IS DISTINCT FROM 'skipped'),
                   count(*) FILTER (WHERE finished_at IS NULL AND started_at > %(held)s)
            FROM trigger_runs
            WHERE tenant_id = %(t)s AND started_at >= LEAST(%(day)s, %(held)s)
            """,
            {
                "t": tenant_id,
                "agent": trigger[0],
                "trigger": trigger[1],
                "day": _day_start(now),
                "held": now - PLACE_HELD,
            },
        )
        runs, last, under_way = await cur.fetchone()
        today = _Day(runs, last)
        return _refusal(
            await self._state(db, tenant_id, *trigger),
            today,
            await self._spend(db, tenant_id, now, trigger),
            await self._spend(db, tenant_id, now, None),
            under_way,
            limits,
            by_event and today.spaced(limits.runs_a_day, now),
        )

    async def refusal(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        limits: TriggerLimits,
        now: datetime,
    ) -> str | None:
        async with tenant_transaction(self._pool, tenant_id) as db:
            return await self._refused(db, tenant_id, (agent_id, trigger_id), limits, now, True)

    async def items(self, tenant_id: str, run_key: str) -> list[str]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                "SELECT item FROM trigger_events WHERE tenant_id = %s AND run_key = %s "
                "ORDER BY seen_at, item",
                (tenant_id, run_key),
            )
            return [item for (item,) in await cur.fetchall()]

    async def still_open(self, tenant_id: str, run_key: str) -> bool:
        async with self._locked(tenant_id) as db:
            run = await self._run(db, tenant_id, run_key)
            return run is not None and run.finished_at is None

    async def left_open(self, tenant_id: str, now: datetime) -> list[TriggerRun]:
        async with tenant_transaction(self._pool, tenant_id) as db:
            cur = await db.execute(
                f"SELECT {_RUN_COLUMNS} FROM trigger_runs WHERE tenant_id = %s "
                "AND started_at > %s AND finished_at IS NULL AND event_key = run_key "
                "ORDER BY started_at",
                (tenant_id, now - LEFT_OPEN),
            )
            return [TriggerRun(*row) for row in await cur.fetchall()]

    async def _take(self, db: Any, run: TriggerRun, events: EventClaim) -> bool:
        """Give the run the oldest items that wait; False when none does."""
        cur = await db.execute(
            """
            UPDATE trigger_events SET run_key = %(run)s
            WHERE (tenant_id, agent_id, trigger_id, what_sha256, item) IN (
              SELECT e.tenant_id, e.agent_id, e.trigger_id, e.what_sha256, e.item
              FROM trigger_events e
              JOIN trigger_watches w USING (tenant_id, agent_id, trigger_id, what_sha256)
              WHERE e.tenant_id = %(t)s AND e.agent_id = %(agent)s AND e.trigger_id = %(trigger)s
                AND e.what_sha256 = %(what)s AND e.run_key = '' AND e.seen_at > %(oldest)s
              ORDER BY e.seen_at, e.item LIMIT %(most)s)
            """,
            {
                "run": run.run_key,
                "t": run.tenant_id,
                "agent": run.agent_id,
                "trigger": run.trigger_id,
                "what": events.what_sha256,
                "oldest": run.started_at - EVENTS_WAIT,
                "most": events.most,
            },
        )
        return cur.rowcount > 0

    async def _give_back(self, db: Any, run: TriggerRun) -> None:
        await db.execute(
            """
            UPDATE trigger_events e SET run_key = ''
            FROM trigger_watches w
            WHERE e.tenant_id = %(t)s AND e.run_key = %(run)s
              AND w.tenant_id = e.tenant_id AND w.agent_id = e.agent_id
              AND w.trigger_id = e.trigger_id AND w.what_sha256 = e.what_sha256
              AND e.seen_at >= w.since
              AND NOT EXISTS (
                SELECT 1 FROM external_writes x WHERE x.tenant_id = %(t)s
                  AND x.idem_key = %(answer)s
                  AND (x.state IN ('issued', 'done') OR x.lease_until > now()))
            """,
            {"t": run.tenant_id, "run": run.run_key, "answer": _answer_write(run.run_key)},
        )

    async def claim(
        self, run: TriggerRun, limits: TriggerLimits, events: EventClaim | None = None
    ) -> Claim:
        now = run.started_at
        tenant_id, trigger = run.tenant_id, (run.agent_id, run.trigger_id)
        async with self._locked(tenant_id) as db:
            if (mine := await self._run(db, tenant_id, run.run_key)) is not None:
                return Claim(MINE, mine)
            cur = await db.execute(
                "SELECT 1 FROM trigger_runs WHERE tenant_id = %s AND agent_id = %s "
                "AND trigger_id = %s AND event_key = %s",
                (tenant_id, *trigger, run.event_key),
            )
            if await cur.fetchone() is not None:
                return Claim(ALREADY)
            refused = await self._refused(db, tenant_id, trigger, limits, now, events is not None)
            if events is not None and refused is None and not await self._take(db, run, events):
                refused = NO_EVENTS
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
                """
                SELECT run_key, owner FROM trigger_runs
                WHERE tenant_id = %(t)s AND run_key = ANY(%(keys)s)
                UNION
                SELECT e.conversation_id, r.owner FROM usage_events e
                JOIN trigger_runs r
                  ON r.tenant_id = e.tenant_id AND r.run_key = e.root_conversation_id
                WHERE e.tenant_id = %(t)s AND e.conversation_id = ANY(%(keys)s)
                """,
                {"t": tenant_id, "keys": run_keys},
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
                if run.outcome in (SKIPPED, FAILED):
                    await self._give_back(db, run)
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
