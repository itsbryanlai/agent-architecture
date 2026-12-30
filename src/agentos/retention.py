"""Retention: delete a tenant's expired rows, in batches, on a nightly schedule.

    uv run python -m agentos.retention --tenant acme      # purge one tenant now
    uv run python -m agentos.retention                    # ... every tenant
    uv run python -m agentos.retention --schedule         # nightly runs at 04:00 UTC
    uv run python -m agentos.retention set --tenant acme --messages-days 180   # as the owner role

Settings live on the tenant (``tenants.retention``, whole days per kind of data); an empty
object means the defaults below. What is purged:

* conversation messages, per conversation: only a conversation whose newest message is older
  than the limit, so a thread is never cut in the middle;
* tool outputs, tool inputs and model steps (what the model replied, kept until it was shown):
  older than the tool-output limit, in a conversation with no newer message;
* answer feedback (a person's 👍/👎 and its optional reason), older than the tool-output limit;
* inbound events already delivered to their workflow, and the saved Edit forms among them, older
  than the idempotency limit (an event not yet delivered is never purged);
* the drafts of a task whose newest revision is older than the tool-output limit;
* the reasons a second person gave for declining a change (``approval_reasons``), older than
  the messages limit;
* runs of work agents do by themselves (``trigger_runs``) and the items that started them
  (``trigger_events``), older than the messages limit; what was seen in a folder that is still
  watched stays;
* runs that looked for what a decision affects (``rollouts``) with what they found, older than
  the messages limit; the words of the thread and of documents that a run which died left behind,
  after a week;
* threads (the specialist a thread was handed to) idle for longer than the messages limit;
* mentions of an agent's owner (``owner_pings``) older than two days, which is all they are read for;
* names of a workspace's people, channels and user groups (``slack_directory``) that no complete
  listing has returned for 30 days;
* conversations about setting an agent up, 30 days after their last message, and what each
  person's setup cost (``setup_spend``) once its month is over;
* connections of people's own AI assistants whose access ran out, with their tokens;
* idempotency records older than the limit, and as old the weekly messages about what to fix
  (``finding_messages``), whose posts those records make happen once;
* sessions, a number of days after they expired (a session is purged at login too).

The worker ensures every served tenant's nightly schedule automatically, at start-up
and when a tenant is admitted (``agentos.schedules``); ``--schedule`` is a manual repair.

Never purged: audit and usage rows (append-only by design, and the app role has no DELETE on
them), ``external_writes``, ``task_links`` and agent definitions. A limit is never below the longest task life a definition may hold: the
largest approval window and the largest watch that validation allows (``config.py``), plus a
day. ``set`` refuses a lower value, and the job raises a stored lower value to it, so a row a
live approval or follow-up watch still reads is never deleted, whatever version an agent is
on. The job logs counts only.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import sys
import uuid
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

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

from agentos import ids
from agentos.config import (
    KEY_SOURCE_DB,
    MAX_APPROVAL_EXPIRES_HOURS,
    MAX_WATCH_DAYS,
    TASK_QUEUE,
    TENANT_ID_PATTERN,
    ConfigError,
    load_settings,
)
from agentos.stores import tenant_transaction
from agentos.temporal_client import build_temporal_client
from agentos.tenant_store import load_stored_tenants
from agentos.triggers import KEPT

log = logging.getLogger("agentos.retention")

OWNER_URL_VAR = "AGENTOS_OWNER_DATABASE_URL"
AUDIT_KIND = "retention_set"

# Rows deleted per statement, and the most batches one workflow run makes.
BATCH_SIZE = 500
MAX_ROUNDS = 400

# Days, per kind of data. Messages are kept a year because people reopen old threads; tool
# output text and idempotency records only matter while a task or retry can still read them,
# so three months; a session is purged the day after it expired.
DEFAULT_DAYS = {
    "messages_days": 365,
    "tool_outputs_days": 90,
    "idempotency_days": 90,
    "sessions_days": 1,
}
# An owner is mentioned in a refusal once a day for each person and place; a row is read only for that.
OWNER_PING_DAYS = 2
# Stored Slack names no complete listing has returned for this long: the listing keeps failing.
SLACK_DIRECTORY_DAYS = 30
# A conversation about setting an agent up is kept this long after its last message.
SETUP_CONVERSATION_DAYS = 30
# The per-person limit reads the current calendar month, so a row is needed for 31 days.
SETUP_SPEND_DAYS = 32
# A trigger's monthly limits read its runs of the current calendar month, so a run is never
# deleted before this.
TRIGGER_RUN_DAYS = 35
# What a run that looks for the effects of a decision reads is deleted when it ends. One that has
# not taken a step for this long died, and its words go all the same.
ROLLOUT_WORDS_DAYS = 7
# Kinds a live task may still need are held to the tenant's longest task life.
TASK_BOUND = ("messages_days", "tool_outputs_days", "idempotency_days")
# The longest a task can live: three of the largest approval window a definition may hold (the
# first card, the wait for a lost connection, the card offered again), the longest watch, and a day.
MIN_TASK_DAYS = math.ceil(3 * MAX_APPROVAL_EXPIRES_HOURS / 24) + MAX_WATCH_DAYS + 1


@dataclass(frozen=True)
class RetentionPolicy:
    messages_days: int
    tool_outputs_days: int
    idempotency_days: int
    sessions_days: int

    def days(self, kind: str) -> int:
        return getattr(self, kind)


def parse_policy(raw: dict | None, longest_task_days: int = MIN_TASK_DAYS) -> RetentionPolicy:
    """The tenant's settings over the defaults, with task-bound kinds raised to the task life."""
    raw = raw or {}
    unknown = sorted(set(raw) - set(DEFAULT_DAYS))
    if unknown:
        raise ConfigError(f"unknown retention setting(s): {', '.join(unknown)}")
    values: dict[str, int] = {}
    for kind, default in DEFAULT_DAYS.items():
        value = raw.get(kind, default)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ConfigError(f"retention {kind} must be a whole number of days; got {value!r}")
        values[kind] = max(value, longest_task_days) if kind in TASK_BOUND else value
    return RetentionPolicy(**values)


def check_new_limits(changes: dict[str, int]) -> dict[str, int]:
    """The limits an owner may store: known kinds, whole days, and not below the task life."""
    if not changes:
        raise ConfigError("name at least one limit to set")
    for kind, value in changes.items():
        parse_policy({kind: value}, longest_task_days=0)  # known kind, whole days
        if kind in TASK_BOUND and value < MIN_TASK_DAYS:
            raise ConfigError(
                f"{kind} cannot be below {MIN_TASK_DAYS} days: a task can run that long "
                "(three of the longest approval window, the longest watch and a day)"
            )
    return dict(changes)


async def set_limits(
    pool: AsyncConnectionPool,
    tenant_id: str,
    changes: dict[str, int],
    identity: str,
    request_id: str | None = None,
) -> None:
    """Store limits on the tenant and audit it, in one transaction."""
    from agentos.audit import PostgresAuditStore
    from agentos.models import AuditEvent
    from agentos.unit_of_work import PostgresUnitOfWork

    changes = check_new_limits(changes)
    audit = PostgresAuditStore(pool)
    async with PostgresUnitOfWork(pool).begin(tenant_id) as conn:
        cur = await conn.execute(
            "UPDATE tenants SET retention = retention || %s::jsonb WHERE tenant_id = %s",
            (json.dumps(changes), tenant_id),
        )
        if cur.rowcount != 1:
            raise ConfigError(f"unknown tenant '{tenant_id}'")
        await audit.record(
            AuditEvent(
                tenant_id=tenant_id,
                event_key=ids.audit_control_key(
                    tenant_id, AUDIT_KIND, request_id or uuid.uuid4().hex
                ),
                kind=AUDIT_KIND,
                agent_id=None,
                agent_version=None,
                requester_user_id=identity,
                identity=identity,
                tool="retention",
                target=",".join(f"{k}={v}" for k, v in sorted(changes.items())),
            ),
            conn=conn,
        )


@dataclass
class PurgeCounts:
    """Rows deleted by one batch round, per kind. ``more`` is true when a kind hit the batch size."""

    messages: int = 0
    tool_outputs: int = 0
    idempotency: int = 0
    sessions: int = 0
    more: bool = False
    tool_inputs: int = 0
    model_steps: int = 0
    inbound_events: int = 0
    task_drafts: int = 0
    threads: int = 0
    owner_pings: int = 0
    answer_feedback: int = 0
    slack_directory: int = 0
    setup_conversations: int = 0
    setup_messages: int = 0
    setup_spend: int = 0
    assistant_connections: int = 0
    finding_messages: int = 0
    approval_reasons: int = 0
    trigger_runs: int = 0
    trigger_events: int = 0
    rollouts: int = 0
    rollout_words: int = 0  # runs whose words were deleted; the runs stay

    def add(self, other: PurgeCounts) -> None:
        self.messages += other.messages
        self.tool_outputs += other.tool_outputs
        self.idempotency += other.idempotency
        self.sessions += other.sessions
        self.tool_inputs += other.tool_inputs
        self.model_steps += other.model_steps
        self.inbound_events += other.inbound_events
        self.task_drafts += other.task_drafts
        self.threads += other.threads
        self.owner_pings += other.owner_pings
        self.answer_feedback += other.answer_feedback
        self.slack_directory += other.slack_directory
        self.setup_conversations += other.setup_conversations
        self.setup_messages += other.setup_messages
        self.setup_spend += other.setup_spend
        self.assistant_connections += other.assistant_connections
        self.finding_messages += other.finding_messages
        self.approval_reasons += other.approval_reasons
        self.trigger_runs += other.trigger_runs
        self.trigger_events += other.trigger_events
        self.rollouts += other.rollouts
        self.rollout_words += other.rollout_words

    def kinds(self) -> dict[str, int]:
        """The rows deleted, per kind, for a log line or the command line."""
        return {k: v for k, v in vars(self).items() if k != "more"}


class RetentionStore(Protocol):
    async def policy(self, tenant_id: str) -> RetentionPolicy:
        """The tenant's effective policy. Raises ``ValueError`` for an unknown tenant."""
        ...

    async def purge_batch(
        self, tenant_id: str, policy: RetentionPolicy, now: datetime, limit: int = BATCH_SIZE
    ) -> PurgeCounts: ...


class PostgresRetentionStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def policy(self, tenant_id: str) -> RetentionPolicy:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                "SELECT retention FROM tenants WHERE tenant_id = %s", (tenant_id,)
            )
            row = await cur.fetchone()
            if row is None:
                raise ValueError(f"unknown tenant {tenant_id!r}")
        return parse_policy(row[0])

    async def purge_batch(
        self, tenant_id: str, policy: RetentionPolicy, now: datetime, limit: int = BATCH_SIZE
    ) -> PurgeCounts:
        def cutoff(kind: str) -> datetime:
            return now - timedelta(days=policy.days(kind))

        counts = PurgeCounts()
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                """
                DELETE FROM tool_outputs o
                WHERE (o.tenant_id, o.conversation_id, o.tool_use_id) IN (
                  SELECT t.tenant_id, t.conversation_id, t.tool_use_id FROM tool_outputs t
                  WHERE t.tenant_id = %(t)s AND t.created_at < %(cutoff)s
                    AND NOT EXISTS (
                      SELECT 1 FROM conversation_messages m
                      WHERE m.tenant_id = t.tenant_id AND m.conversation_id = t.conversation_id
                        AND m.created_at >= %(cutoff)s)
                  LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("tool_outputs_days"), "limit": limit},
            )
            counts.tool_outputs = cur.rowcount
            # What the model said and was asked for in a conversation is purged with that
            # conversation's tool outputs: nothing reads it once the conversation is idle.
            for table, key, attr in (
                ("tool_inputs", "tool_use_id", "tool_inputs"),
                ("model_steps", "step_key", "model_steps"),
            ):
                cur = await conn.execute(
                    f"""
                    DELETE FROM {table} o
                    WHERE (o.tenant_id, o.conversation_id, o.{key}) IN (
                      SELECT t.tenant_id, t.conversation_id, t.{key} FROM {table} t
                      WHERE t.tenant_id = %(t)s AND t.created_at < %(cutoff)s
                        AND NOT EXISTS (
                          SELECT 1 FROM conversation_messages m
                          WHERE m.tenant_id = t.tenant_id
                            AND m.conversation_id = t.conversation_id
                            AND m.created_at >= %(cutoff)s)
                      LIMIT %(limit)s)
                    """,
                    {"t": tenant_id, "cutoff": cutoff("tool_outputs_days"), "limit": limit},
                )
                setattr(counts, attr, cur.rowcount)
            cur = await conn.execute(
                """
                DELETE FROM task_drafts
                WHERE tenant_id = %(t)s AND task_id IN (
                  SELECT task_id FROM task_drafts WHERE tenant_id = %(t)s
                  GROUP BY task_id HAVING MAX(created_at) < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("tool_outputs_days"), "limit": limit},
            )
            counts.task_drafts = cur.rowcount
            # A vote outlives its answer's text only as long as the tool-output limit:
            # the reason is the only free text it holds, and it goes with the row.
            cur = await conn.execute(
                """
                DELETE FROM answer_feedback
                WHERE (tenant_id, conversation_id, answer_ts, voter) IN (
                  SELECT tenant_id, conversation_id, answer_ts, voter FROM answer_feedback
                  WHERE tenant_id = %(t)s AND at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("tool_outputs_days"), "limit": limit},
            )
            counts.answer_feedback = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM inbound_events
                WHERE (tenant_id, event_id) IN (
                  SELECT tenant_id, event_id FROM inbound_events
                  WHERE tenant_id = %(t)s AND delivered_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("idempotency_days"), "limit": limit},
            )
            counts.inbound_events = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM threads
                WHERE (tenant_id, thread_key) IN (
                  SELECT tenant_id, thread_key FROM threads
                  WHERE tenant_id = %(t)s AND updated_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("messages_days"), "limit": limit},
            )
            counts.threads = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM owner_pings
                WHERE (tenant_id, agent_id, channel, asker_user_id) IN (
                  SELECT tenant_id, agent_id, channel, asker_user_id FROM owner_pings
                  WHERE tenant_id = %(t)s AND notified_on < %(day)s LIMIT %(limit)s)
                """,
                {
                    "t": tenant_id,
                    "day": (now - timedelta(days=OWNER_PING_DAYS)).date(),
                    "limit": limit,
                },
            )
            counts.owner_pings = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM slack_directory
                WHERE (tenant_id, kind, slack_id) IN (
                  SELECT tenant_id, kind, slack_id FROM slack_directory
                  WHERE tenant_id = %(t)s AND seen_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {
                    "t": tenant_id,
                    "cutoff": now - timedelta(days=SLACK_DIRECTORY_DAYS),
                    "limit": limit,
                },
            )
            counts.slack_directory = cur.rowcount
            # The rows are locked, so a message that arrives now waits and starts afresh.
            cur = await conn.execute(
                """
                SELECT agent_id, member_id, thread FROM setup_conversations
                WHERE tenant_id = %(t)s AND last_at < %(cutoff)s LIMIT %(limit)s FOR UPDATE
                """,
                {
                    "t": tenant_id,
                    "cutoff": now - timedelta(days=SETUP_CONVERSATION_DAYS),
                    "limit": limit,
                },
            )
            for key in await cur.fetchall():
                for table in ("setup_messages", "setup_conversations"):
                    cur = await conn.execute(
                        f"DELETE FROM {table} WHERE tenant_id = %s AND agent_id = %s "
                        "AND member_id = %s AND thread = %s",
                        (tenant_id, *key),
                    )
                    setattr(counts, table, getattr(counts, table) + cur.rowcount)
            cur = await conn.execute(
                """
                DELETE FROM setup_spend
                WHERE (tenant_id, usage_key) IN (
                  SELECT tenant_id, usage_key FROM setup_spend
                  WHERE tenant_id = %(t)s AND at < %(cutoff)s LIMIT %(limit)s)
                """,
                {
                    "t": tenant_id,
                    "cutoff": now - timedelta(days=SETUP_SPEND_DAYS),
                    "limit": limit,
                },
            )
            counts.setup_spend = cur.rowcount
            # A person's own AI assistant whose access ran out; its tokens go with it.
            cur = await conn.execute(
                """
                DELETE FROM assistant_connections
                WHERE (tenant_id, connection_id) IN (
                  SELECT tenant_id, connection_id FROM assistant_connections
                  WHERE tenant_id = %(t)s AND expires_at < %(now)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "now": now, "limit": limit},
            )
            counts.assistant_connections = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM conversation_messages
                WHERE tenant_id = %(t)s AND conversation_id IN (
                  SELECT conversation_id FROM conversation_messages WHERE tenant_id = %(t)s
                  GROUP BY conversation_id HAVING MAX(created_at) < %(cutoff)s
                  LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("messages_days"), "limit": limit},
            )
            counts.messages = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM idempotency_records
                WHERE (tenant_id, idem_key) IN (
                  SELECT tenant_id, idem_key FROM idempotency_records
                  WHERE tenant_id = %(t)s AND created_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("idempotency_days"), "limit": limit},
            )
            counts.idempotency = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM finding_messages
                WHERE (tenant_id, week, person) IN (
                  SELECT tenant_id, week, person FROM finding_messages
                  WHERE tenant_id = %(t)s AND created_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("idempotency_days"), "limit": limit},
            )
            counts.finding_messages = cur.rowcount
            cur = await conn.execute(
                """
                DELETE FROM approval_reasons
                WHERE (tenant_id, task_id, approver_nonce) IN (
                  SELECT tenant_id, task_id, approver_nonce FROM approval_reasons
                  WHERE tenant_id = %(t)s AND created_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("messages_days"), "limit": limit},
            )
            counts.approval_reasons = cur.rowcount
            days = max(policy.messages_days, TRIGGER_RUN_DAYS)
            cur = await conn.execute(
                """
                DELETE FROM trigger_runs
                WHERE (tenant_id, run_key) IN (
                  SELECT tenant_id, run_key FROM trigger_runs
                  WHERE tenant_id = %(t)s AND started_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": now - timedelta(days=days), "limit": limit},
            )
            counts.trigger_runs = cur.rowcount
            # What waits is kept for the pass, which tells its owner before it drops it. What was
            # seen since shortly before the last look would come up again as new, and in a
            # folder that is watched, everything seen would.
            cur = await conn.execute(
                """
                DELETE FROM trigger_events
                WHERE (tenant_id, agent_id, trigger_id, what_sha256, item) IN (
                  SELECT e.tenant_id, e.agent_id, e.trigger_id, e.what_sha256, e.item
                  FROM trigger_events e
                  LEFT JOIN trigger_watches w USING (tenant_id, agent_id, trigger_id, what_sha256)
                  WHERE e.tenant_id = %(t)s AND e.seen_at < %(cutoff)s
                    AND (w.tenant_id IS NULL
                         OR (e.run_key <> '' AND e.seen_at < w.cursor - interval '1 hour'
                             AND NOT starts_with(e.what_sha256, %(kept)s)))
                  LIMIT %(limit)s)
                """,
                {
                    "t": tenant_id,
                    "cutoff": now - timedelta(days=days),
                    "limit": limit,
                    "kept": KEPT,
                },
            )
            counts.trigger_events = cur.rowcount
            cur = await conn.execute(
                """
                SELECT rollout_id FROM rollouts
                WHERE tenant_id = %(t)s AND last_step_at < %(cutoff)s LIMIT %(limit)s FOR UPDATE
                """,
                {"t": tenant_id, "cutoff": cutoff("messages_days"), "limit": limit},
            )
            old = [rollout_id for (rollout_id,) in await cur.fetchall()]
            for table in ("rollout_places", "rollout_pages", "rollouts"):
                await conn.execute(
                    f"DELETE FROM {table} WHERE tenant_id = %s AND rollout_id = ANY(%s)",
                    (tenant_id, old),
                )
            counts.rollouts = len(old)
            cur = await conn.execute(
                """
                SELECT r.rollout_id FROM rollouts r
                WHERE r.tenant_id = %(t)s AND r.last_step_at < %(cutoff)s
                  AND (num_nonnulls(r.asked_text, r.thread, r.thread_cursor) > 0 OR EXISTS (
                    SELECT 1 FROM rollout_pages p
                    WHERE p.tenant_id = r.tenant_id AND p.rollout_id = r.rollout_id
                      AND num_nonnulls(p.passages, p.pieces, p.keeper) > 0))
                LIMIT %(limit)s FOR UPDATE OF r
                """,
                {
                    "t": tenant_id,
                    "cutoff": now - timedelta(days=ROLLOUT_WORDS_DAYS),
                    "limit": limit,
                },
            )
            dead = [rollout_id for (rollout_id,) in await cur.fetchall()]
            await conn.execute(
                "UPDATE rollouts SET asked_text = NULL, thread = NULL, thread_cursor = NULL"
                " WHERE tenant_id = %s AND rollout_id = ANY(%s)",
                (tenant_id, dead),
            )
            await conn.execute(
                "UPDATE rollout_pages SET passages = NULL, pieces = NULL, keeper = NULL"
                " WHERE tenant_id = %s AND rollout_id = ANY(%s)",
                (tenant_id, dead),
            )
            counts.rollout_words = len(dead)
            cur = await conn.execute(
                """
                DELETE FROM sessions
                WHERE (tenant_id, session_hash) IN (
                  SELECT tenant_id, session_hash FROM sessions
                  WHERE tenant_id = %(t)s AND expires_at < %(cutoff)s LIMIT %(limit)s)
                """,
                {"t": tenant_id, "cutoff": cutoff("sessions_days"), "limit": limit},
            )
            counts.sessions = cur.rowcount
        # A kind that deleted a full batch may have more due. Messages go by whole conversations,
        # so one batch may delete more rows than ``limit``.
        counts.more = max(v for k, v in counts.kinds().items()) >= limit
        return counts


class InMemoryRetentionStore:
    """A scripted store for workflow tests: each call to ``purge_batch`` pops the next counts."""

    def __init__(self, rounds: list[PurgeCounts], policy: RetentionPolicy | None = None):
        self.rounds = list(rounds)
        self._policy = policy or parse_policy({})
        self.calls: list[str] = []

    async def policy(self, tenant_id: str) -> RetentionPolicy:
        return self._policy

    async def purge_batch(
        self, tenant_id: str, policy: RetentionPolicy, now: datetime, limit: int = BATCH_SIZE
    ) -> PurgeCounts:
        self.calls.append(tenant_id)
        return self.rounds.pop(0) if self.rounds else PurgeCounts()


def _utcnow() -> datetime:
    return datetime.now(UTC)


class RetentionActivities:
    def __init__(self, store: RetentionStore, clock=_utcnow):
        self._store = store
        self._clock = clock

    @activity.defn(name="purge_retention_batch")
    async def purge_retention_batch(self, tenant_id: str) -> PurgeCounts:
        policy = await self._store.policy(tenant_id)
        counts = await self._store.purge_batch(tenant_id, policy, self._clock())
        # Counts only; never a row's content.
        log.info(
            "tenant_id=%s retention %s",
            tenant_id,
            " ".join(f"{kind}={n}" for kind, n in counts.kinds().items()),
        )
        return counts

    def all(self) -> list:
        return [self.purge_retention_batch]


async def purge_all(
    store: RetentionStore, tenant_id: str, clock=_utcnow, max_rounds: int = MAX_ROUNDS
) -> PurgeCounts:
    """Purge one tenant until nothing more is due, for the command line."""
    total = PurgeCounts()
    policy = await store.policy(tenant_id)
    for _ in range(max_rounds):
        round_ = await store.purge_batch(tenant_id, policy, clock())
        total.add(round_)
        if not round_.more:
            break
    return total


def retention_schedule(tenant_id: str) -> Schedule:
    from agentos.workflows.retention import RetentionWorkflow

    return Schedule(
        action=ScheduleActionStartWorkflow(
            RetentionWorkflow.run,
            args=[tenant_id],
            id=ids.retention_workflow_id(tenant_id),
            task_queue=TASK_QUEUE,
        ),
        # Every day at 04:00 UTC, after the 03:00 indexing; a run still going is skipped.
        spec=ScheduleSpec(
            calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(4)], minute=[ScheduleRange(0)])]
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )


async def apply_schedule(client: Client, tenant_id: str) -> str:
    """Create or update the tenant's nightly retention schedule; returns what was done."""
    schedule_id = ids.retention_schedule_id(tenant_id)
    schedule = retention_schedule(tenant_id)
    try:
        await client.create_schedule(schedule_id, schedule)
        return "created"
    except ScheduleAlreadyRunningError:
        await client.get_schedule_handle(schedule_id).update(
            lambda _input: ScheduleUpdate(schedule=schedule)
        )
        return "updated"


async def run(tenant: str | None, schedule: bool, clock=_utcnow) -> None:
    settings = load_settings()
    tenants = await load_stored_tenants(settings.require("database_url"))
    if tenant is not None and tenant not in tenants.tenants:
        raise SystemExit(f"unknown tenant '{tenant}'; configured: {', '.join(tenants.tenants)}")
    selected = [tenant] if tenant else list(tenants.tenants)
    if schedule:
        async with AsyncExitStack() as stack:
            pool = None
            if settings.key_source == KEY_SOURCE_DB:
                pool = await stack.enter_async_context(
                    AsyncConnectionPool(
                        settings.require("database_url"), open=False, **settings.pool_args()
                    )
                )
            client = await build_temporal_client(settings, pool=pool)
            for tenant_id in selected:
                print(
                    f"{await apply_schedule(client, tenant_id)} schedule "
                    f"{ids.retention_schedule_id(tenant_id)}"
                )
        return
    pool = AsyncConnectionPool(settings.require("database_url"), open=False, **settings.pool_args())
    await pool.open()
    try:
        store = PostgresRetentionStore(pool)
        for tenant_id in selected:
            total = await purge_all(store, tenant_id, clock)
            print(
                f"tenant_id={tenant_id} "
                + " ".join(f"{kind}={n}" for kind, n in total.kinds().items())
            )
    finally:
        await pool.close()


def build_set_parser() -> argparse.ArgumentParser:
    from agentos.switches import add_request_id_argument

    parser = argparse.ArgumentParser(
        prog="python -m agentos.retention set",
        description=(
            "Set a tenant's retention limits, in whole days. Run as the owner role. "
            "A limit below the longest task life is refused. The change is audited."
        ),
    )
    parser.add_argument("--tenant", required=True)
    for kind in DEFAULT_DAYS:
        parser.add_argument(f"--{kind.replace('_', '-')}", type=int, dest=kind)
    parser.add_argument(
        "--url-var",
        default=OWNER_URL_VAR,
        help=f"the variable holding the owner's database URL (default {OWNER_URL_VAR})",
    )
    add_request_id_argument(parser)
    return parser


async def run_set(args: argparse.Namespace) -> int:
    from agentos.switches import command_request_id, operator_identity

    if not TENANT_ID_PATTERN.fullmatch(args.tenant):
        print(f"'{args.tenant}' is not a valid tenant ID")
        return 2
    url = os.environ.get(args.url_var)
    if not url:
        print(f"{args.url_var} is not set. Export the owner role's database URL in this shell.")
        return 2
    changes = {k: getattr(args, k) for k in DEFAULT_DAYS if getattr(args, k) is not None}
    request_id = command_request_id(args.request_id)
    pool = AsyncConnectionPool(url, open=False, **load_settings().pool_args())
    await pool.open()
    try:
        await set_limits(pool, args.tenant, changes, operator_identity(), request_id)
    except ConfigError as err:
        print(f"refused: {err}")
        return 2
    finally:
        await pool.close()
    shown = " ".join(f"{k}={v}" for k, v in sorted(changes.items()))
    print(f"tenant_id={args.tenant} set {shown}")
    return 0


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["set"]:
        return asyncio.run(run_set(build_set_parser().parse_args(argv[1:])))
    parser = argparse.ArgumentParser(
        description=(
            "Delete a tenant's expired conversation messages, stored content, idempotency "
            "records, idle threads and sessions. Audit and usage rows are kept. "
            "To change a tenant's limits: python -m agentos.retention set --help"
        )
    )
    parser.add_argument("--tenant", help="only this tenant (default: every stored tenant)")
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="create or update the nightly (04:00 UTC) retention schedule instead of purging now",
    )
    args = parser.parse_args(argv)
    asyncio.run(run(args.tenant, args.schedule))
    return 0


if __name__ == "__main__":
    sys.exit(main())
