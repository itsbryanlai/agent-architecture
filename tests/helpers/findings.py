"""Rows that say what went wrong in an agent's use, in either store, and a Slack that takes the
weekly message about them."""

from __future__ import annotations

import itertools
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from slack_sdk.errors import SlackApiError
from temporalio.exceptions import ActivityError
from temporalio.testing import ActivityEnvironment

from agentos.agent_store import InMemoryAgentStore
from agentos.audit import InMemoryAuditStore
from agentos.config import parse_agents_config
from agentos.connectors.notion import FakeNotionAPI
from agentos.content_store import InMemoryContentStore
from agentos.feedback import AnswerFeedback, InMemoryFeedbackStore
from agentos.findings import (
    TURN_FAILED,
    WINDOW,
    InMemoryFindingsStore,
    PostgresFindingsStore,
    open_findings,
)
from agentos.llm import ScriptedLLMClient
from agentos.members import CREATOR, InMemoryMemberStore
from agentos.models import AuditEvent
from agentos.slack_client import RealSlackPoster
from agentos.slack_directory import InMemorySlackDirectoryStore
from agentos.stores import (
    InMemoryExternalWriteStore,
    InMemoryHistoryStore,
    tenant_transaction,
)
from agentos.tenant_store import InMemoryTenantStore
from agentos.tenants import TenantRegistry, runtime_for
from agentos.weekly_findings import WeeklyFindingsActivities
from tests.conftest import agents_dict
from tests.helpers.agents import helper_block
from tests.helpers.llm_errors import make_activities
from tests.helpers.slack import slack_error

ASKER = "U_ASKER"


class InMemoryRows:
    """What the worker and the gateway stored, each row at a time the test names."""

    def __init__(self, tenant: str):
        self.tenant = tenant
        self.audit, self.votes = InMemoryAuditStore(), InMemoryFeedbackStore()
        self.history, self.content = InMemoryHistoryStore(), InMemoryContentStore()
        self.findings = InMemoryFindingsStore(self.audit, self.votes, self.history, self.content)

    async def event(self, event: AuditEvent) -> None:
        self.audit.events.append(replace(event, seq=len(self.audit.events) + 1))

    async def said(self, conversation: str, text: str, at: datetime) -> None:
        key = (self.tenant, conversation)
        message = {"role": "user", "content": [{"type": "text", "text": text}]}
        self.history.messages.setdefault(key, []).append(message)
        self.history.times.setdefault(key, []).append(at)

    async def vote(self, vote: AnswerFeedback) -> None:
        await self.votes.record_vote(vote)

    async def draft(self, task: str, revision: int, payload: dict, at: datetime) -> None:
        await self.content.put_draft(self.tenant, task, revision, payload)
        self.content.draft_times[self.tenant, task, revision] = at


class PostgresRows:
    """The same rows in Postgres, written as the app role."""

    def __init__(self, tenant: str, pool):
        self.tenant, self._pool = tenant, pool
        self.findings = PostgresFindingsStore(pool)
        self._seq = itertools.count(1)

    async def _insert(self, table: str, **values) -> None:
        names, marks = ", ".join(values), ", ".join(["%s"] * len(values))
        async with tenant_transaction(self._pool, self.tenant) as conn:
            await conn.execute(
                f"INSERT INTO {table} ({names}) VALUES ({marks})", tuple(values.values())
            )

    async def event(self, event: AuditEvent) -> None:
        row = {k: v for k, v in vars(event).items() if k != "seq"}
        await self._insert("audit_events", **row)

    async def said(self, conversation: str, text: str, at: datetime) -> None:
        await self._insert(
            "conversation_messages",
            tenant_id=self.tenant,
            conversation_id=conversation,
            seq=next(self._seq),
            role="user",
            content=json.dumps([{"type": "text", "text": text}]),
            created_at=at,
        )

    async def vote(self, vote: AnswerFeedback) -> None:
        await self._insert("answer_feedback", **vars(vote))

    async def draft(self, task: str, revision: int, payload: dict, at: datetime) -> None:
        await self._insert(
            "task_drafts",
            tenant_id=self.tenant,
            task_id=task,
            revision=revision,
            payload=json.dumps(payload),
            created_at=at,
        )


class WebAPI:
    """Slack's web API as the real client calls it. A history read honours ``oldest``."""

    def __init__(self, clock):
        self._clock = clock
        self.posts: list[dict] = []
        self.refused: dict[str, str] = {}  # person -> Slack's error
        self.lose_next_answer = False  # the next post arrives, but its answer does not
        self.history_refused: str | None = None  # Slack's error to a history read

    async def conversations_open(self, users: str) -> dict:
        if users in self.refused:
            raise slack_error(self.refused[users])
        return {"channel": {"id": f"D-{users}"}}

    async def chat_postMessage(self, **message) -> dict:
        ts = f"{self._clock().timestamp() + len(self.posts) / 1000:.6f}"
        self.posts.append({**message, "ts": ts})
        if self.lose_next_answer:
            self.lose_next_answer = False
            raise ConnectionError("the answer was lost")
        return {"ts": ts}

    async def conversations_history(self, channel: str, oldest: str, **_) -> dict:
        if self.history_refused:
            raise slack_error(self.history_refused)
        return {
            "messages": [
                p for p in self.posts if p["channel"] == channel and float(p["ts"]) >= float(oldest)
            ]
        }


MONDAY = datetime(2026, 12, 21, 7, 20, tzinfo=UTC)
MAKER, MAKER_2, ADMIN = "U_MAKER", "U_MAKER2", "U_ADMIN"
FAILED = (TURN_FAILED, "failure")


class WeeklyRun:
    """One tenant's daily findings run on a clock the test moves: the real activities and the
    real once-only post, over either findings store."""

    def __init__(self, rows: InMemoryRows | PostgresRows, console_url: str | None = None):
        self.rows, self.tenant, self.now = rows, rows.tenant, MONDAY
        config = parse_agents_config(agents_dict() | {"tenant_id": self.tenant, "admins": [ADMIN]})
        self.slack = WebAPI(lambda: self.now)
        poster = RealSlackPoster("fake")
        poster._client = poster._lookup_client = self.slack
        acts = make_activities(config, ScriptedLLMClient())
        registry = TenantRegistry({self.tenant: runtime_for(config, poster, FakeNotionAPI())})
        acts.registry, acts.clock, acts.visibility_interval = registry, lambda: self.now, 0
        acts.writes = InMemoryExternalWriteStore(clock=lambda: self.now)
        self.post_results = acts.idem
        self.agents, self.members = InMemoryAgentStore(), InMemoryMemberStore()
        self.tenants = InMemoryTenantStore(config)
        self.directory = InMemorySlackDirectoryStore()
        self._numbers = itertools.count(1)
        self.activities = WeeklyFindingsActivities(
            registry,
            self.tenants,
            rows.findings,
            self.agents,
            self.members,
            self.directory,
            acts,
            console_url,
            clock=lambda: self.now,
        )

    async def agent(self, agent_id: str, maker: str = MAKER) -> None:
        if await self.members.get_member(self.tenant, maker) is None:
            await self.members.add_member(self.tenant, maker, CREATOR, ADMIN)
        block = helper_block() | {"name": agent_id.upper()}
        await self.agents.create_agent(self.tenant, agent_id, block, maker)
        await self.agents.submit(self.tenant, agent_id, 1, maker)
        await self.agents.publish(self.tenant, agent_id, 1, ADMIN)

    async def goes_wrong(
        self, agent_id: str, times: int, tool: str = "failure", ago: timedelta = timedelta(hours=1)
    ) -> None:
        for _ in range(times):
            number = next(self._numbers)
            await self.rows.event(
                AuditEvent(
                    tenant_id=self.tenant,
                    event_key=f"wrong:{number}",
                    kind="notice",
                    agent_id=agent_id,
                    agent_version=1,
                    requester_user_id=ASKER,
                    identity=f"agent:{agent_id}",
                    conversation_id=f"wrong:{number}",
                    tool=tool,
                    at=self.now - ago,
                )
            )

    async def close(self, agent_id: str, why: str, key=FAILED) -> None:
        listed = {f.key: f for f in await self.listed(agent_id)}
        await self.rows.findings.close(
            self.tenant, agent_id, key, why, listed[key].count, MAKER, self.now
        )

    async def listed(self, agent_id: str):
        """What the agent's page lists now."""
        signals = await self.rows.findings.signals(self.tenant, agent_id, self.now - WINDOW)
        return open_findings(signals, await self.rows.findings.marks(self.tenant, agent_id))

    async def compose(self):
        return await ActivityEnvironment().run(self.activities.compose_findings, self.tenant)

    async def send(self, week: str, person: str) -> None:
        await ActivityEnvironment().run(self.activities.send_findings, self.tenant, week, person)

    async def day(self) -> None:
        """One daily run, as the workflow does it, with no retry the same day."""
        composed = await self.compose()
        for person in composed.people:
            try:
                await self.send(composed.week, person)
            except (ActivityError, ConnectionError, SlackApiError):
                continue

    def later(self, **time) -> None:
        self.now += timedelta(**time)

    @property
    def said(self) -> list[tuple[str, str]]:
        """Each message as its person and its lines about agents."""
        return [
            (p["channel"].removeprefix("D-"), p["text"].partition("\n")[2])
            for p in self.slack.posts
        ]
