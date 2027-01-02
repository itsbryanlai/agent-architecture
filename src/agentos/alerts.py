"""Alerts to the people who run this deployment, in one Slack channel of their own.

A check (``alert_checks``) looks at one thing and reports what is wrong to ``Alerts``, which
keeps one row per open fault. ``AlertPoster``, in the gateway, brings what was said in Slack in
line with those rows. The two sides write different columns of a row, so neither undoes the
other:

* ``Alerts`` writes ``is_open``, ``changed_at`` and ``ids``. A fault opens when enough looks in
  a row have seen it (``KINDS``). It closes when a look that could see everything does not see it.
* ``AlertPoster`` writes the rest. The first message goes in the channel, "over" and "back
  again" in its thread, and a fault that comes and goes gives one channel message a day.

``AGENTOS_ALERT_CHANNEL`` names the tenant whose installed app posts, and the channel. The rows
belong to that tenant. While it is unset a fault is one log line and nothing is stored.

A row, a message and a log line hold IDs and counts only, never names or content.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Protocol

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.config import AlertChannel
from agentos.slack_client import (
    SlackHistoryUnavailable,
    SlackLookupError,
    SlackPoster,
    post_metadata,
)
from agentos.stores import tenant_transaction
from agentos.usage import utcnow

log = logging.getLogger("agentos.alerts")

TEMPORAL_UNREACHABLE = "temporal_unreachable"
WORKER_NOT_LISTENING = "worker_not_listening"
QUEUE_WAITING = "queue_waiting"
MESSAGES_WAITING = "messages_waiting"
CONNECTOR_FAULT = "connector_fault"
NIGHTLY_RUN_MISSING = "nightly_run_missing"
SPEND_NEAR_LIMIT = "spend_near_limit"


@dataclass(frozen=True)
class Kind:
    """``looks`` is how many looks in a row must see a fault before it is raised. ``words`` is
    filled in with the fault's ids; a fault with a ``state`` has words for each."""

    words: str | dict[str, str]
    looks: int = 2

    def text(self, found: dict[str, str]) -> str:
        words = self.words if isinstance(self.words, str) else self.words[found["state"]]
        return words.format(**found)


KINDS: dict[str, Kind] = {
    TEMPORAL_UNREACHABLE: Kind(
        "Temporal doesn't answer. No agent works, and Slack messages wait until it does.", looks=3
    ),
    # One look a minute: the sixth ends five minutes without a listener.
    WORKER_NOT_LISTENING: Kind(
        "No worker listens on the queue `{queue}`. Its work waits.", looks=6
    ),
    QUEUE_WAITING: Kind("Work on the queue `{queue}` has waited for over 10 minutes."),
    MESSAGES_WAITING: Kind(
        "Slack messages have waited for over 10 minutes to reach an agent: {messages}, from "
        "{tenants} organisation(s)."
    ),
    CONNECTOR_FAULT: Kind(
        "Our own `{connector}` setup is broken, for {tenants} organisation(s). They can't fix it."
    ),
    NIGHTLY_RUN_MISSING: Kind(
        {
            "missing": "The nightly run `{schedule}` didn't start.",
            "failed": "The last nightly run of `{schedule}` failed.",
        }
    ),
    SPEND_NEAR_LIMIT: Kind(
        {
            "near": "Organisation `{tenant}` has used {percent}% of its monthly limit.",
            "stopped": "Organisation `{tenant}` has reached its monthly limit. Its agents don't "
            "answer.",
            "unknown": "Organisation `{tenant}` is stopped: part of what it cost this month "
            "isn't known.",
        }
    ),
}

NOTHING, OPEN, OVER = "nothing", "open", "over"  # what was said; the last two are steps too
AGAIN, DELETE = "again", "delete"  # the other steps

OVER_AFTER = timedelta(minutes=10)
SAME_THREAD_FOR = timedelta(hours=24)
CLAIM_FOR = timedelta(minutes=2)
SLACK_SECONDS = 60.0  # under CLAIM_FOR, so a post never outlives the claim that covers it
POST_EVERY_SECONDS = 30.0
# How far Slack's clock may be behind ours when a cut-off post is looked for.
CLOCK_SLACK_SECONDS = 60.0


@dataclass(frozen=True)
class Found:
    key: str
    ids: dict[str, str] = field(default_factory=dict)  # IDs and counts only


@dataclass(frozen=True)
class AlertRow:
    kind: str
    key: str
    ids: dict[str, str]
    is_open: bool
    changed_at: datetime
    opened_at: datetime
    said: str = NOTHING
    posted_ts: str | None = None
    pending: str | None = None
    claimed_until: datetime | None = None

    def free(self, now: datetime) -> bool:
        return self.claimed_until is None or self.claimed_until <= now


class AlertStore(Protocol):
    async def list(self, tenant_id: str) -> list[AlertRow]: ...

    async def report(
        self, tenant_id: str, kind: str, opened: list[Found], keep: set[str] | None, now: datetime
    ) -> None:
        """Open ``opened``, and close every other open row of the kind whose key is not in
        ``keep``; None closes nothing."""
        ...

    async def claim(
        self, tenant_id: str, row: AlertRow, step: str, opened_at: datetime, now: datetime
    ) -> AlertRow | None:
        """Mark ``step`` as being posted, for ``CLAIM_FOR``. None when the row is no longer as
        it was read, or somebody else is posting it."""
        ...

    async def settle(
        self, tenant_id: str, row: AlertRow, said: str, posted_ts: str | None
    ) -> AlertRow | None:
        """End the claim that ``row`` holds and record what was said. Returns the row as it is
        now, or None when the claim had run out and was taken over."""
        ...

    async def delete(self, tenant_id: str, row: AlertRow, now: datetime) -> None:
        """Delete the row if it is still as it was read and nobody is posting it."""
        ...


class InMemoryAlertStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, str], AlertRow] = {}

    async def list(self, tenant_id: str) -> list[AlertRow]:
        return [row for (t, _, _), row in sorted(self._rows.items()) if t == tenant_id]

    async def report(self, tenant_id, kind, opened, keep, now) -> None:
        for found in opened:
            at = (tenant_id, kind, found.key)
            old = self._rows.get(at)
            if old is None:
                self._rows[at] = AlertRow(kind, found.key, found.ids, True, now, now)
            else:
                changed_at = old.changed_at if old.is_open else now
                self._rows[at] = replace(old, ids=found.ids, is_open=True, changed_at=changed_at)
        if keep is None:
            return
        for (t, k, key), row in list(self._rows.items()):
            if (t, k) == (tenant_id, kind) and row.is_open and key not in keep:
                self._rows[(t, k, key)] = replace(row, is_open=False, changed_at=now)

    def _unchanged(self, tenant_id: str, row: AlertRow, now: datetime) -> bool:
        current = self._rows.get((tenant_id, row.kind, row.key))
        return current is not None and current.free(now) and _state(current) == _state(row)

    async def claim(self, tenant_id, row, step, opened_at, now) -> AlertRow | None:
        if not self._unchanged(tenant_id, row, now):
            return None
        claimed = replace(row, pending=step, opened_at=opened_at, claimed_until=now + CLAIM_FOR)
        self._rows[(tenant_id, row.kind, row.key)] = claimed
        return claimed

    async def settle(self, tenant_id, row, said, posted_ts) -> AlertRow | None:
        at = (tenant_id, row.kind, row.key)
        current = self._rows.get(at)
        if current is None or current.claimed_until != row.claimed_until:
            return None
        settled = replace(current, said=said, posted_ts=posted_ts, pending=None, claimed_until=None)
        self._rows[at] = settled
        return settled

    async def delete(self, tenant_id, row, now) -> None:
        if self._unchanged(tenant_id, row, now):
            del self._rows[(tenant_id, row.kind, row.key)]


def _state(row: AlertRow) -> tuple:
    return (row.is_open, row.changed_at, row.said, row.pending, row.opened_at)


_COLUMNS = "kind, key, ids, is_open, changed_at, opened_at, said, posted_ts, pending, claimed_until"
_UNCHANGED = """
    tenant_id = %s AND kind = %s AND key = %s
    AND (is_open, changed_at, said) = (%s, %s, %s)
    AND pending IS NOT DISTINCT FROM %s AND opened_at = %s
    AND (claimed_until IS NULL OR claimed_until <= %s)
"""


class PostgresAlertStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def list(self, tenant_id: str) -> list[AlertRow]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM alerts WHERE tenant_id = %s ORDER BY kind, key",
                (tenant_id,),
            )
            return [AlertRow(*row) for row in await cur.fetchall()]

    async def report(self, tenant_id, kind, opened, keep, now) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            # In key order, so that two gateways that report at once never deadlock.
            for found in sorted(opened, key=lambda f: f.key):
                await conn.execute(
                    """
                    INSERT INTO alerts AS a
                      (tenant_id, kind, key, ids, is_open, changed_at, opened_at)
                    VALUES (%s, %s, %s, %s, true, %s, %s)
                    ON CONFLICT (tenant_id, kind, key) DO UPDATE SET
                      ids = EXCLUDED.ids,
                      is_open = true,
                      changed_at = CASE WHEN a.is_open THEN a.changed_at
                                        ELSE EXCLUDED.changed_at END
                    WHERE NOT a.is_open OR a.ids <> EXCLUDED.ids
                    """,
                    (tenant_id, kind, found.key, Jsonb(found.ids), now, now),
                )
            if keep is not None:
                await conn.execute(
                    """
                    UPDATE alerts SET is_open = false, changed_at = %s
                    WHERE tenant_id = %s AND kind = %s AND is_open AND NOT key = ANY(%s)
                    """,
                    (now, tenant_id, kind, sorted(keep)),
                )

    async def claim(self, tenant_id, row, step, opened_at, now) -> AlertRow | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                UPDATE alerts SET pending = %s, opened_at = %s, claimed_until = %s
                WHERE {_UNCHANGED} RETURNING {_COLUMNS}
                """,
                (step, opened_at, now + CLAIM_FOR, tenant_id, row.kind, row.key, *_state(row), now),
            )
            claimed = await cur.fetchone()
        return None if claimed is None else AlertRow(*claimed)

    async def settle(self, tenant_id, row, said, posted_ts) -> AlertRow | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"""
                UPDATE alerts SET said = %s, posted_ts = %s, pending = NULL, claimed_until = NULL
                WHERE tenant_id = %s AND kind = %s AND key = %s AND claimed_until = %s
                RETURNING {_COLUMNS}
                """,
                (said, posted_ts, tenant_id, row.kind, row.key, row.claimed_until),
            )
            settled = await cur.fetchone()
        return None if settled is None else AlertRow(*settled)

    async def delete(self, tenant_id, row, now) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                f"DELETE FROM alerts WHERE {_UNCHANGED}",
                (tenant_id, row.kind, row.key, *_state(row), now),
            )


class Alerts:
    """What the checks of one process report to."""

    def __init__(
        self,
        store: AlertStore,
        home: AlertChannel | None,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._store = store
        self._home = home
        self._clock = clock
        # kind -> key -> how many looks in a row have seen it
        self._seen: dict[str, dict[str, int]] = {}

    async def report(
        self,
        kind: str,
        found: list[Found],
        complete: bool = True,
        unknown: Collection[str] = (),
    ) -> None:
        """What one look found. ``complete`` is False when it could not look everywhere:
        then nothing of the kind is closed. ``unknown`` are the keys it saw but could not
        judge: those stay as they are."""
        before = self._seen.get(kind, {})
        seen = {f.key: before.get(f.key, 0) + 1 for f in found}
        self._seen[kind] = seen
        looks = KINDS[kind].looks
        tenant_id = None if self._home is None else self._home.tenant_id
        for f in found:
            if seen[f.key] == looks:
                log.warning(
                    "alert tenant_id=%s kind=%s key=%s ids=%s", tenant_id, kind, f.key, f.ids
                )
        if tenant_id is not None:
            # A fault seen too few times to open does not close either: after a restart the
            # first look sees again what the process before it had raised.
            await self._store.report(
                tenant_id,
                kind,
                [f for f in found if seen[f.key] >= looks],
                {*seen, *unknown} if complete else None,
                self._clock(),
            )


def _next_step(row: AlertRow, now: datetime) -> str | None:
    """What brings the things said in line with what is so; None when they are."""
    if row.is_open:
        if row.said == OPEN:
            return None
        again = row.said == OVER and now - row.opened_at < SAME_THREAD_FOR
        return AGAIN if again else OPEN
    closed_for = now - row.changed_at
    if row.said == OPEN:
        return OVER if closed_for >= OVER_AFTER else None
    if row.said == OVER and closed_for < SAME_THREAD_FOR:
        return None
    return DELETE


def _text(row: AlertRow, step: str) -> str:
    if step == OVER:
        return "This is over."
    words = f"{KINDS[row.kind].text(row.ids)} (`{row.kind}`)"
    return f"Back again. {words}" if step == AGAIN else words


def _code(err: Exception) -> str:
    """What went wrong, for the log: Slack's error code when it gave one."""
    response = getattr(err, "response", None)
    code = getattr(err, "code", None) or (response is not None and response.get("error"))
    return str(code or type(err).__name__)


class AlertPoster:
    """Says in Slack what the rows hold. One loop, in the gateway; two gateways may run it."""

    def __init__(
        self,
        store: AlertStore,
        home: AlertChannel,
        slack_for: Callable[[str], Awaitable[SlackPoster]],
        clock: Callable[[], datetime] = utcnow,
        slack_seconds: float = SLACK_SECONDS,
    ):
        self._store = store
        self._tenant_id = home.tenant_id
        self._channel = home.channel
        self._slack_for = slack_for
        self._clock = clock
        self._slack_seconds = slack_seconds

    async def run(self) -> None:
        await self.check_channel()
        while True:
            try:
                await self.run_once()
            except Exception as err:  # noqa: BLE001 - the loop must outlive an outage
                log.error("tenant_id=%s alerts not read error=%s", self._tenant_id, _code(err))
            await asyncio.sleep(POST_EVERY_SECONDS)

    async def check_channel(self) -> None:
        """Say in the log now, and not at the first fault, that the channel can't be used."""
        try:
            slack = await self._slack_for(self._tenant_id)
            async with asyncio.timeout(self._slack_seconds):
                usable = any(c.id == self._channel for c in await slack.list_channels())
            problem = None if usable else "not_in_channel_or_archived"
        except Exception as err:  # noqa: BLE001 - said in the log, the gateway goes on
            problem = _code(err)
        if problem is not None:
            log.error(
                "tenant_id=%s channel=%s alerts can't be posted (AGENTOS_ALERT_CHANNEL) error=%s",
                self._tenant_id,
                self._channel,
                problem,
            )

    async def run_once(self) -> None:
        for row in await self._store.list(self._tenant_id):
            try:
                await self._bring_in_line(row)
            except Exception as err:  # noqa: BLE001 - one alert never holds up the others
                # The row keeps ``pending``: once the claim ran out, a pass looks for the post.
                log.error(
                    "tenant_id=%s channel=%s alert not posted kind=%s key=%s error=%s",
                    self._tenant_id,
                    self._channel,
                    row.kind,
                    row.key,
                    _code(err),
                )

    async def _bring_in_line(self, row: AlertRow) -> None:
        if row.pending is not None:
            claimed = await self._store.claim(
                self._tenant_id, row, row.pending, row.opened_at, self._clock()
            )
            if claimed is None:
                return
            row = await self._record(claimed, await self._find(claimed))
            if row is None:
                return
        now = self._clock()
        step = _next_step(row, now)
        if step is None:
            return
        if step == DELETE:
            await self._store.delete(self._tenant_id, row, now)
            return
        # Since when, so that the second "over" in a thread is not taken for the first.
        pending = f"{step}:{row.changed_at.isoformat()}"
        opened_at = now if step == OPEN else row.opened_at
        claimed = await self._store.claim(self._tenant_id, row, pending, opened_at, now)
        if claimed is not None:
            await self._record(claimed, await self._post(claimed, step))

    async def _record(self, claimed: AlertRow, ts: str | None) -> AlertRow | None:
        """Record the pending step as said when it has a post, else only end the claim."""
        said, posted_ts = claimed.said, claimed.posted_ts
        if ts is not None:
            step = _step_of(claimed)
            said = OVER if step == OVER else OPEN
            posted_ts = ts if step == OPEN else posted_ts
        return await self._store.settle(self._tenant_id, claimed, said, posted_ts)

    def _place(self, row: AlertRow) -> tuple[str | None, str]:
        """The thread (None for the channel itself) and the marker of the pending post."""
        thread_ts = None if _step_of(row) == OPEN else row.posted_ts
        return thread_ts, ids.alert_post_marker(
            self._tenant_id, row.kind, row.key, row.opened_at, row.pending
        )

    async def _find(self, row: AlertRow) -> str | None:
        """The post of a step that was cut off before it was recorded, if Slack has it."""
        thread_ts, marker = self._place(row)
        since = row.opened_at.timestamp() - CLOCK_SLACK_SECONDS
        slack = await self._slack_for(self._tenant_id)
        try:
            async with asyncio.timeout(self._slack_seconds):
                return await slack.find_post(self._channel, thread_ts, marker, since)
        except SlackHistoryUnavailable:
            return None  # it can't be looked up: a repeat is better than silence
        except SlackLookupError as err:
            if err.transient:
                raise
            return None  # no such channel or thread; the post that follows says so if it matters

    async def _post(self, row: AlertRow, step: str) -> str:
        thread_ts, marker = self._place(row)
        slack = await self._slack_for(self._tenant_id)
        async with asyncio.timeout(self._slack_seconds):
            return await slack.post_message(
                self._channel,
                _text(row, step),
                thread_ts=thread_ts,
                metadata=post_metadata(marker),
            )


def _step_of(row: AlertRow) -> str:
    return row.pending.split(":", 1)[0]
