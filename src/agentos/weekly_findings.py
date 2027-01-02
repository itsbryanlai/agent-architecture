"""The weekly message about what to fix, one to each person who made an agent.

A daily schedule per tenant (``FindingsWorkflow``) composes the messages once an ISO week and
sends the ones still waiting. Daily, so a Monday missed by a stopped worker is made up the
next day, and a message Slack could not take is tried again. What a message says is stored when
the week is composed (``findings.FindingsStore``); sending reads it again.

Rules kept here:

* An agent's findings go to its maker while they may still open it and are in the workspace,
  otherwise to the tenant's admins. A person Slack refuses for good is not tried again that
  week, and the next week their agents go to the admins.
* Just before sending, what the person may no longer open and what was closed since is left out,
  and nothing is sent once an admin switched the message off. An attempt that may have sent it
  is looked up first, so a retry never posts a second, shorter message. Where Slack does not
  show the history to look in, the week ends there and the next one says what still goes wrong.
* Temporal history and log lines carry IDs, the week, counts and error types only.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from slack_sdk.errors import SlackApiError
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
from agentos.agent_store import AgentStore, AgentSummary
from agentos.audience_watch import _is_user_id
from agentos.config import TASK_QUEUE, AgentsConfig
from agentos.findings import (
    REFUSED,
    SENT,
    WAITING,
    WINDOW,
    CountedAgent,
    FindingsStore,
    MessageItem,
    message_text,
    plan_week,
    week_of,
)
from agentos.members import ADMIN, MemberStore, may_edit_agent, role_in
from agentos.slack_client import SlackHistoryUnavailable
from agentos.slack_directory import PERSON, SCHEDULE_JITTER, SlackDirectoryStore
from agentos.tenant_store import TenantStore
from agentos.tenants import TenantRegistry, UnknownTenant
from agentos.usage import utcnow

log = logging.getLogger("agentos.weekly_findings")

# Slack's answers about the person, which another try does not change. An answer about the
# app itself (its token, a rate limit) is not one: the message waits for the next day.
LASTING_REFUSALS = frozenset(
    {
        "cannot_dm_bot",
        "channel_not_found",
        "user_disabled",
        "user_not_found",
        "user_not_visible",
        "users_not_found",
    }
)


async def admin_ids(members: MemberStore, tenant_id: str, config: AgentsConfig) -> list[str]:
    """The tenant's admins who can be messaged, from its settings and the console."""
    added = [m.user_id for m in await members.list_members(tenant_id) if m.role == ADMIN]
    return [a for a in dict.fromkeys([*config.admins, *added]) if _is_user_id(a)]


@dataclass
class ComposedWeek:
    """The people still to be told about a week. ``week`` is empty when nobody is."""

    week: str = ""
    people: list[str] = field(default_factory=list)


@dataclass
class FindingsRun:
    """What one daily run did, as counts."""

    week: str = ""
    done: int = 0
    failed: int = 0


class OncePoster(Protocol):
    """The part of ``AgentActivities`` that posts to Slack exactly once."""

    async def was_posted(
        self, tenant_id: str, idem_key: str, channel: str, since: datetime
    ) -> bool: ...

    async def post_dm_once(
        self, tenant_id: str, idem_key: str, channel: str, text: str, since: datetime
    ) -> str: ...


class WeeklyFindingsActivities:
    def __init__(
        self,
        registry: TenantRegistry,
        tenants: TenantStore,
        findings: FindingsStore,
        agents: AgentStore,
        members: MemberStore,
        directory: SlackDirectoryStore,
        poster: OncePoster,
        console_url: str | None = None,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._registry = registry
        self._tenants = tenants
        self._findings = findings
        self._agents = agents
        self._members = members
        self._directory = directory
        self._poster = poster
        self._console_url = (console_url or "").rstrip("/")
        self._clock = clock

    async def _switched_on(self, tenant_id: str) -> AgentsConfig | None:
        """The tenant's stored settings while it is served and wants the message."""
        row = await self._tenants.load(tenant_id)
        return row.config if row is not None and row.enabled and row.weekly_findings else None

    @activity.defn(name="compose_findings")
    async def compose_findings(self, tenant_id: str) -> ComposedWeek:
        """Count what went wrong and store this week's messages, once a week."""
        config = await self._switched_on(tenant_id)
        if config is None:
            log.info("tenant_id=%s weekly findings are off; nobody is told", tenant_id)
            return ComposedWeek()
        now = self._clock()
        week = week_of(now)
        people = await self._findings.waiting(tenant_id, week)
        if people is None:
            counted = await self._count(tenant_id, config, now)
            admins = await admin_ids(self._members, tenant_id, config)
            people = await self._findings.compose(
                tenant_id,
                week,
                now,
                lambda marks, unreachable: plan_week(counted, admins, marks, unreachable),
            )
            log.info(
                "tenant_id=%s week=%s findings composed people=%d", tenant_id, week, len(people)
            )
        return ComposedWeek(week, people)

    async def _count(
        self, tenant_id: str, config: AgentsConfig, now: datetime
    ) -> list[CountedAgent]:
        live = [a for a in await self._agents.summaries(tenant_id) if a.live_version is not None]
        has_people = bool(await self._directory.search(tenant_id, PERSON, "", None, 1))
        present = await self._directory.named(tenant_id, {a.created_by for a in live})
        counted = []
        for agent in live:
            activity.heartbeat()
            maker = agent.created_by
            try:
                signals = await self._findings.signals(tenant_id, agent.agent_id, now - WINDOW)
                can_be_told = await self._may_open(tenant_id, config, agent, maker) and (
                    not has_people or maker in present
                )
            except Exception as err:  # noqa: BLE001 - one agent never keeps the others from being told
                log.error(
                    "tenant_id=%s agent_id=%s findings not counted error_type=%s",
                    tenant_id,
                    agent.agent_id,
                    type(err).__name__,
                )
                continue
            counted.append(CountedAgent(agent.agent_id, signals, maker if can_be_told else None))
        if live and not counted:
            # Nothing could be read, so this is no quiet week: the week stays uncomposed.
            raise ApplicationError(
                "no agent's findings could be counted", type="FindingsNotCounted"
            )
        return counted

    async def _may_open(
        self, tenant_id: str, config: AgentsConfig, agent: AgentSummary, person: str
    ) -> bool:
        member = await self._members.get_member(tenant_id, person)
        role = role_in(person, config.admins, member)
        return _is_user_id(person) and may_edit_agent(role, person, agent.created_by)

    @activity.defn(name="send_findings")
    async def send_findings(self, tenant_id: str, week: str, person: str) -> None:
        """Send one person's stored message, once."""
        message = await self._findings.message(tenant_id, week, person)
        if message is None or message.state != WAITING:
            return
        try:
            slack = self._registry.get(tenant_id).slack
        except UnknownTenant:
            log.info("tenant_id=%s not served; findings not sent", tenant_id)
            return
        key = ids.findings_message_key(tenant_id, week, person)
        since = message.created_at
        try:
            channel = await slack.open_dm(person)
            if not await self._poster.was_posted(tenant_id, key, channel, since):
                agents = {a.agent_id: a for a in await self._agents.summaries(tenant_id)}
                items = await self._still_theirs(tenant_id, person, message.items, agents, since)
                if items != message.items:
                    await self._findings.keep(tenant_id, week, person, items)
                if not items:
                    log.info("tenant_id=%s week=%s nothing left to say", tenant_id, week)
                    return
                names = {agent_id: agent.name for agent_id, agent in agents.items()}
                text = message_text(items, names, lambda agent: self._page(tenant_id, agent))
                await self._poster.post_dm_once(tenant_id, key, channel, text, since)
        except SlackHistoryUnavailable:
            log.warning(
                "tenant_id=%s week=%s person=%s findings may have been sent; not sent again",
                tenant_id,
                week,
                person,
            )
            await self._findings.keep(tenant_id, week, person, ())
            return
        except SlackApiError as err:
            code = (getattr(err, "response", None) or {}).get("error") or ""
            if code not in LASTING_REFUSALS:
                raise
            log.warning(
                "tenant_id=%s week=%s person=%s findings refused by Slack code=%s",
                tenant_id,
                week,
                person,
                code,
            )
            await self._findings.settle(tenant_id, week, person, REFUSED)
            return
        await self._findings.settle(tenant_id, week, person, SENT)

    async def _still_theirs(
        self,
        tenant_id: str,
        person: str,
        items: tuple[MessageItem, ...],
        agents: dict[str, AgentSummary],
        composed_at: datetime,
    ) -> tuple[MessageItem, ...]:
        """What the message may still say: of agents the person may open, and not closed since."""
        config = await self._switched_on(tenant_id)
        if config is None:
            return ()
        kept: list[MessageItem] = []
        for agent_id in dict.fromkeys(item.agent_id for item in items):
            agent = agents.get(agent_id)
            if agent is None or not await self._may_open(tenant_id, config, agent, person):
                continue
            marks = await self._findings.marks(tenant_id, agent_id)
            closed = {
                key
                for key, mark in marks.items()
                if mark.closed_at and mark.closed_at >= composed_at
            }
            kept += [i for i in items if i.agent_id == agent_id and i.key not in closed]
        return tuple(kept)

    def _page(self, tenant_id: str, agent_id: str) -> str | None:
        if not self._console_url:
            return None
        return f"{self._console_url}/ui/{tenant_id}/agents/{agent_id}/feedback"

    def all(self) -> list:
        return [self.compose_findings, self.send_findings]


def findings_schedule(tenant_id: str) -> Schedule:
    from agentos.workflows.findings import FindingsWorkflow

    return Schedule(
        action=ScheduleActionStartWorkflow(
            FindingsWorkflow.run,
            args=[tenant_id],
            id=ids.findings_workflow_id(tenant_id),
            task_queue=TASK_QUEUE,
        ),
        # Every day between 07:00 and 08:00 UTC, after the Slack directory's run.
        spec=ScheduleSpec(
            calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(7)], minute=[ScheduleRange(0)])],
            jitter=SCHEDULE_JITTER,
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )


async def apply_schedule(client: Client, tenant_id: str) -> None:
    """Create or update the tenant's daily schedule."""
    schedule_id = ids.findings_schedule_id(tenant_id)
    schedule = findings_schedule(tenant_id)
    try:
        await client.create_schedule(schedule_id, schedule)
    except ScheduleAlreadyRunningError:
        await client.get_schedule_handle(schedule_id).update(
            lambda _input: ScheduleUpdate(schedule=schedule)
        )
