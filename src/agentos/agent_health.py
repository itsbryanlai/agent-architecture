"""Agent health: a broken grant disables one agent, never the worker.

A published agent whose grant check fails (a Notion database or page that is
missing or not shared, a property mapping that does not match the live schema,
a missing property ID, a Google calendar that is no longer shared with the agent's address) is marked **unavailable** with the reason, and the worker
starts and serves every other agent and tenant. A message routed to an
unavailable agent gets one fixed reply, with no model call and no Notion call;
a write waiting for approval is refused at Submit with the same reason. This is
a health state, not an admin's intent: the kill switches (``switches.py``) stay
separate, and an admin turning an agent off is not a health transition.

Health lives in ``agent_health``, one row per tenant and agent, written by the
worker's check and read by the gate on every step. The check runs at start-up,
on the directory refresh for agents that are due (an unavailable agent at most
once every few minutes; a newly published version at once), and a passing check
marks the agent available again. An available agent is checked again when its tenant's
Notion credential is stored anew or a connector recovers, and when a watched item and its
database both stop being readable (``recheck_at``). A transient Notion failure (network error,
rate limit, server error) is not a grant problem: it changes no health, and the
next check tries again. A check that cannot run never stops the pass: a permanent
connector problem (a granted database with no data source) marks its agent
unavailable with the problem, any other unexpected error is logged and changes no
health, and one agent's or tenant's failure never skips the rest.

Each transition — to unavailable, or back to available — is audited as
``agent_health`` and told to people once: the agent's creator and the tenant's
admins when it goes unavailable, the creator when it recovers. The audit row
and the row commit in one transaction; the direct messages carry an idempotency
key named by the check that made the transition, so a repeated check tells
nobody twice. A reason names the grant and the problem, never document content.

A second source feeds the same check: the nightly creator-access pass
(``creator_access``) stores, per granted object, whether the creator who picked it
can still read it with their kept Notion sign-in. An object the creator lost marks
the agent unavailable with "its creator can no longer see '<grant>'"; an object
with no consent is ``cannot_verify`` and never suspends. The check combines both
sources on every run — the grants must pass and no granted object may be lost —
so a passing grant check never recovers an agent whose creator lost access, and a
passing creator check never recovers one whose grants fail. The two sources cannot
flap each other: only a check where both pass marks the agent available.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Protocol

from psycopg_pool import AsyncConnectionPool

from agentos import ids
from agentos.agent_store import AgentStore
from agentos.audit import AuditStore, canonical_sha256
from agentos.config import AgentVersion
from agentos.connector_health import HEALTHY, ConnectorHealthStore
from agentos.connectors import calendar_errors, drive_errors
from agentos.connectors.base import TRANSIENT
from agentos.connectors.google_calendar import CalendarError
from agentos.connectors.google_iam import GoogleError
from agentos.connectors.notion import ConnectorError, normalize_id
from agentos.connectors.registry import NO_CONNECTIONS, Connections
from agentos.creator_access import LOST, CreatorAccessStore, InMemoryCreatorAccessStore
from agentos.credentials import TenantCredentials
from agentos.grant_checker import GrantCheckUnavailable, NotionGrantChecker
from agentos.members import ADMIN, MemberStore
from agentos.models import AuditEvent
from agentos.slack_format import escape_slack
from agentos.stores import IdempotencyStore, joined_transaction, tenant_transaction
from agentos.tenants import TenantRegistry
from agentos.unit_of_work import InMemoryUnitOfWork, UnitOfWork
from agentos.usage import utcnow

log = logging.getLogger("agentos.agent_health")

AVAILABLE = "available"
UNAVAILABLE = "unavailable"

IDENTITY = "system:agent-health"

# An unavailable agent is re-checked at most this often, however often the directory
# refresh runs. A newly published version is checked at once, without waiting.
HEALTH_RECHECK_SECONDS = 300.0

# After a connection changes, the check waits this long so that the worker's tenant sync
# has rebuilt the tenant's client; a check made sooner is repeated once.
HEALTH_SETTLE_SECONDS = 15.0

# After a check that recorded nothing (Notion could not be read), the refresh leaves the
# agent alone this long. A newly published version does not wait.
HEALTH_RETRY_SECONDS = 60.0

# The latest time a tenant's connections changed, or None.
ConnectionChanges = Callable[[str], Awaitable[datetime | None]]


def connection_changes(
    credentials: TenantCredentials, connectors: ConnectorHealthStore
) -> ConnectionChanges:
    """When the tenant's Notion credential was last stored, or a connector last recovered,
    from the rows already kept."""

    async def changed_at(tenant_id: str) -> datetime | None:
        times = [await credentials.notion_stored_at(tenant_id)]
        times += [r.checked_at for r in await connectors.list(tenant_id) if r.status == HEALTHY]
        return max((t for t in times if t is not None), default=None)

    return changed_at


def agent_unavailable_text(agent_name: str) -> str:
    """The one fixed reply of an unavailable agent, for a message or a refused Submit.

    The name is escaped here, once; callers pass it raw.
    """
    return (
        f"{escape_slack(agent_name)} is unavailable right now: an admin needs to fix its access. "
        "Nothing was changed."
    )


class AgentUnavailable(Exception):
    """The agent's grant check failed: it may not act until a check passes."""

    def __init__(self, agent_name: str):
        super().__init__(agent_unavailable_text(agent_name))


@dataclass(frozen=True)
class AgentHealth:
    """One agent's health as the worker's last check found it.

    ``checked_at`` is when that check ran; it names the transition's audit event
    and notices, and bounds the next re-check of an unavailable agent.
    """

    tenant_id: str
    agent_id: str
    agent_version: int
    status: str
    reason: str | None
    checked_at: datetime
    # When a watched item last gave a reason to doubt the agent's access; a check older
    # than this is due again. Only ``request_recheck`` sets it.
    recheck_at: datetime | None = None


class HealthStore(Protocol):
    async def get(self, tenant_id: str, agent_id: str) -> AgentHealth | None:
        """The agent's health row, or None when no check has recorded one."""
        ...

    async def list(self, tenant_id: str) -> list[AgentHealth]:
        """Every health row of the tenant, by agent ID."""
        ...

    async def request_recheck(self, tenant_id: str, agent_id: str, at: datetime) -> None:
        """Make the agent due for the next health pass. An agent with no row is due
        already."""
        ...

    async def record(self, health: AgentHealth, conn: Any = None) -> bool:
        """Store the check's result. True when the status changed (a transition).

        A first check that finds the agent available is not a transition. The
        version, reason and checked_at are stored whether or not the status changed.
        ``conn`` is the connection of a unit of work, so the row and its audit event
        commit together.
        """
        ...


class InMemoryAgentHealthStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], AgentHealth] = {}

    def snapshot(self) -> dict[tuple[str, str], AgentHealth]:
        """The rows as they are now, for ``InMemoryUnitOfWork``."""
        return dict(self._rows)

    def restore(self, state: dict[tuple[str, str], AgentHealth]) -> None:
        self._rows = dict(state)

    async def get(self, tenant_id: str, agent_id: str) -> AgentHealth | None:
        return self._rows.get((tenant_id, agent_id))

    async def list(self, tenant_id: str) -> list[AgentHealth]:
        return sorted(
            (h for (t, _), h in self._rows.items() if t == tenant_id),
            key=lambda h: h.agent_id,
        )

    async def request_recheck(self, tenant_id: str, agent_id: str, at: datetime) -> None:
        row = self._rows.get((tenant_id, agent_id))
        if row is not None:
            self._rows[(tenant_id, agent_id)] = replace(row, recheck_at=at)

    async def record(self, health: AgentHealth, conn: Any = None) -> bool:
        key = (health.tenant_id, health.agent_id)
        old = self._rows.get(key)
        if old is not None:
            health = replace(health, recheck_at=old.recheck_at)
        self._rows[key] = health
        return (old.status if old is not None else AVAILABLE) != health.status


_COLUMNS = "tenant_id, agent_id, agent_version, status, reason, checked_at, recheck_at"


class PostgresAgentHealthStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def get(self, tenant_id: str, agent_id: str) -> AgentHealth | None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM agent_health WHERE tenant_id = %s AND agent_id = %s",
                (tenant_id, agent_id),
            )
            row = await cur.fetchone()
        return None if row is None else AgentHealth(*row)

    async def list(self, tenant_id: str) -> list[AgentHealth]:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM agent_health WHERE tenant_id = %s ORDER BY agent_id",
                (tenant_id,),
            )
            return [AgentHealth(*row) for row in await cur.fetchall()]

    async def request_recheck(self, tenant_id: str, agent_id: str, at: datetime) -> None:
        async with tenant_transaction(self._pool, tenant_id) as conn:
            await conn.execute(
                "UPDATE agent_health SET recheck_at = %s WHERE tenant_id = %s AND agent_id = %s",
                (at, tenant_id, agent_id),
            )

    async def record(self, health: AgentHealth, conn: Any = None) -> bool:
        async with joined_transaction(self._pool, health.tenant_id, conn) as db:
            cur = await db.execute(
                """
                WITH prev AS (
                  SELECT status FROM agent_health WHERE tenant_id = %s AND agent_id = %s
                )
                INSERT INTO agent_health (tenant_id, agent_id, agent_version, status, reason,
                                          checked_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, agent_id) DO UPDATE SET
                  agent_version = EXCLUDED.agent_version,
                  status = EXCLUDED.status,
                  reason = EXCLUDED.reason,
                  checked_at = EXCLUDED.checked_at
                RETURNING (SELECT status FROM prev)
                """,
                (
                    health.tenant_id,
                    health.agent_id,
                    health.tenant_id,
                    health.agent_id,
                    health.agent_version,
                    health.status,
                    health.reason,
                    health.checked_at,
                ),
            )
            row = await cur.fetchone()
        old = row[0] if row is not None else None
        return (old or AVAILABLE) != health.status


def unavailable_reason(reports) -> str:
    """One line naming each failing grant and its problems, never document content."""
    return "; ".join(
        f"grant '{report.grant}': {problem}" for report in reports for problem in report.problems
    )


def unavailable_notice_text(agent_name: str, reason: str) -> str:
    """What the creator and admins are told when an agent goes unavailable.

    The name and the reason are escaped here, once; callers pass them raw.
    """
    return (
        f"{escape_slack(agent_name)} is unavailable right now: {escape_slack(reason)}. "
        "An admin needs to fix its access; the agent answers again once a check passes."
    )


def recovered_notice_text(agent_name: str) -> str:
    """What the creator is told when an agent's access checks pass again."""
    return f"{escape_slack(agent_name)} is available again: its access checks passed."


def _is_user_id(value: str) -> bool:
    """A Slack user ID, so an imported agent's placeholder creator is not messaged."""
    return len(value) > 2 and value[0] in "UW" and value.replace("_", "").isalnum()


class AgentHealthChecker:
    """Checks a tenant's published agents' grants and records each agent's health.

    The worker runs this at start-up for every served tenant, and on the directory
    refresh for the agents that are due. A transient Notion failure leaves health
    as it was; only a grant problem makes an agent unavailable, and only a passing
    check makes it available again.
    """

    def __init__(
        self,
        registry: TenantRegistry,
        agents: AgentStore,
        health: HealthStore,
        audit: AuditStore,
        idem: IdempotencyStore,
        members: MemberStore,
        uow: UnitOfWork | None = None,
        clock: Callable[[], datetime] = utcnow,
        creator_access: CreatorAccessStore | None = None,
        connections: Connections = NO_CONNECTIONS,
    ):
        self._registry = registry
        self._agents = agents
        self._health = health
        self._audit = audit
        self._idem = idem
        self._members = members
        self._uow = uow if uow is not None else InMemoryUnitOfWork(health, audit)
        self._clock = clock
        self._creator_access = (
            InMemoryCreatorAccessStore() if creator_access is None else creator_access
        )
        self._connections = connections
        # The checks that have not recorded a result: (tenant, agent) to (version, start).
        self._unrecorded: dict[tuple[str, str], tuple[int, datetime]] = {}

    def backing_off(self, tenant_id: str, agent: AgentVersion, now: datetime) -> bool:
        """Whether this version's last check recorded nothing too recently to try again."""
        last = self._unrecorded.get((tenant_id, agent.agent_id))
        if last is None or last[0] != agent.version:
            return False
        return (now - last[1]).total_seconds() < HEALTH_RETRY_SECONDS

    async def check_tenant(self, tenant_id: str, agents: dict[str, AgentVersion]) -> None:
        """Check each given published agent of the tenant and record its health.

        One agent's check or record failing never skips the rest: the failure is
        logged with IDs and the error type, and the pass goes on.

        Every agent of the pass is stamped with the time its client was taken, so a
        connection that changes during the pass is newer than the check.
        """
        started = self._clock()
        runtime = self._registry.get(tenant_id)
        checker = NotionGrantChecker(lambda _t: runtime.notion_api)
        for agent in agents.values():
            self._unrecorded[(tenant_id, agent.agent_id)] = (agent.version, started)
            try:
                await self._check_one(tenant_id, runtime, checker, agent, started)
            except Exception as err:  # noqa: BLE001 - one agent never stops the pass
                log.error(
                    "tenant_id=%s agent_id=%s health check failed error_type=%s",
                    tenant_id,
                    agent.agent_id,
                    type(err).__name__,
                )

    async def _check_one(
        self, tenant_id, runtime, checker, agent: AgentVersion, at: datetime
    ) -> None:
        grants = agent.grants.notion_databases or agent.grants.notion_pages
        if runtime.notion_api is None and grants:
            reason = "the tenant has no Notion token; connect Notion or remove the grants"
            await self._record(tenant_id, runtime, agent, UNAVAILABLE, reason, at)
            return
        try:
            reports = await checker.check(tenant_id, agent)
            calendar_reason = await self._calendar_reason(tenant_id, agent)
            form_reason = await self._form_reason(tenant_id, agent)
        except GrantCheckUnavailable as err:
            # Notion, Calendar or a form could not be read: no statement about the grants, no change.
            log.warning(
                "tenant_id=%s agent_id=%s health not checked: %s",
                tenant_id,
                agent.agent_id,
                type(err.__cause__).__name__ if err.__cause__ else type(err).__name__,
            )
            return
        except ConnectorError as err:
            # A permanent problem with the granted object (a database with no data
            # source): the grant cannot work until an admin fixes it. The connector's
            # message names the problem and is fixed text, never document content.
            await self._record(tenant_id, runtime, agent, UNAVAILABLE, str(err), at)
            return
        except Exception as err:  # noqa: BLE001 - an unexpected error is no statement about the grants
            log.error(
                "tenant_id=%s agent_id=%s health check failed error_type=%s",
                tenant_id,
                agent.agent_id,
                type(err).__name__,
            )
            return
        for report in reports:
            for note in report.notes:
                log.warning(
                    "tenant_id=%s agent_id=%s grant=%s: %s",
                    tenant_id,
                    agent.agent_id,
                    report.grant,
                    note,
                )
        creator_reason = await self._creator_lost_reason(tenant_id, agent)
        found = (unavailable_reason(reports), calendar_reason, form_reason, creator_reason)
        reasons = [reason for reason in found if reason]
        status = UNAVAILABLE if reasons else AVAILABLE
        await self._record(tenant_id, runtime, agent, status, "; ".join(reasons) or None, at)

    async def _calendar_reason(self, tenant_id: str, agent: AgentVersion) -> str | None:
        """What is wrong with the agent's calendars, or None. A sign-in or a deployment that
        no longer works is the connection's health, not a grant's, so it is not told here."""
        google, rows = self._connections.google, self._connections.calendar
        if not agent.grants.calendars or google is None or rows is None:
            return None
        row = await rows.get(tenant_id)
        if row is None:
            return "Google Calendar is not connected; connect it or remove the calendars"
        problems = []
        for grant in agent.grants.calendars:
            try:
                await google.read_calendar(row.service_account_email, grant.id)
            except CalendarError as err:
                if calendar_errors.is_gone(err):
                    problems.append(
                        f"calendar '{grant.name}': it is no longer shared with the agent's address"
                    )
                elif calendar_errors.classify(err) == TRANSIENT:
                    raise GrantCheckUnavailable("could not read a granted calendar") from err
                else:
                    break
        return "; ".join(problems) or None

    async def _form_reason(self, tenant_id: str, agent: AgentVersion) -> str | None:
        """``_calendar_reason`` for the agent's forms, which the Drive connection reads."""
        google, rows = self._connections.google, self._connections.drive
        if not agent.grants.forms or google is None or rows is None:
            return None
        row = await rows.get(tenant_id)
        if row is None:
            return "Google Drive is not connected; connect it or remove the forms"
        problems = []
        for grant in agent.grants.forms:
            try:
                await google.read_form(row.service_account_email, grant.id)
            except GoogleError as err:
                if drive_errors.is_gone(err):
                    problems.append(
                        f"form '{grant.name}': it is no longer shared with the agent's address"
                    )
                elif drive_errors.classify(err) == TRANSIENT:
                    raise GrantCheckUnavailable("could not read a granted form") from err
                else:
                    break
        return "; ".join(problems) or None

    async def _creator_lost_reason(self, tenant_id: str, agent: AgentVersion) -> str | None:
        """One line per granted object the nightly check found its creator can no longer read.

        Only objects the current version grants count: a verdict left by an older version
        names an object this agent no longer uses. ``cannot_verify`` is not a loss.
        """
        rows = await self._creator_access.for_agent(tenant_id, agent.agent_id)
        lost = [
            f"its creator can no longer see '{grant.name}'"
            for grant in (*agent.grants.notion_databases, *agent.grants.notion_pages)
            if (row := rows.get(normalize_id(grant.id))) is not None and row.status == LOST
        ]
        return "; ".join(lost) or None

    async def _record(
        self, tenant_id, runtime, agent: AgentVersion, status, reason, at: datetime
    ) -> None:
        row = AgentHealth(tenant_id, agent.agent_id, agent.version, status, reason, at)
        async with self._uow.begin(tenant_id) as conn:
            changed = await self._health.record(row, conn=conn)
            if changed:
                await self._audit.record(
                    AuditEvent(
                        tenant_id=tenant_id,
                        event_key=ids.audit_agent_health_key(
                            tenant_id, agent.agent_id, row.checked_at.isoformat()
                        ),
                        kind="agent_health",
                        agent_id=agent.agent_id,
                        agent_version=agent.version,
                        requester_user_id=IDENTITY,
                        identity=IDENTITY,
                        tool=status,
                        output_sha256=canonical_sha256(reason) if reason is not None else None,
                    ),
                    conn=conn,
                )
        self._unrecorded.pop((tenant_id, agent.agent_id), None)
        if not changed:
            return
        log.info(
            "agent health tenant_id=%s agent_id=%s status=%s", tenant_id, agent.agent_id, status
        )
        if status == UNAVAILABLE:
            people = await self._recipients(tenant_id, runtime.config.admins, agent.agent_id)
            text = unavailable_notice_text(agent.name, reason)
        else:
            creator = await self._creator(tenant_id, agent.agent_id)
            people = [creator] if creator is not None and _is_user_id(creator) else []
            text = recovered_notice_text(agent.name)
        await self._notify(tenant_id, runtime, agent.agent_id, row.checked_at, people, text)

    async def _creator(self, tenant_id: str, agent_id: str) -> str | None:
        """The agent's creator, or None when the lookup fails: a notice is best-effort,
        and a failed lookup never escapes into the health record."""
        try:
            record = await self._agents.get_agent(tenant_id, agent_id)
        except Exception as err:  # noqa: BLE001 - the health state stands even if a lookup fails
            log.warning(
                "tenant_id=%s agent_id=%s creator lookup failed error_type=%s",
                tenant_id,
                agent_id,
                type(err).__name__,
            )
            return None
        return None if record is None else record.created_by

    async def _recipients(self, tenant_id: str, config_admins, agent_id: str) -> list[str]:
        """The agent's creator and the tenant's admins, each once.

        A lookup that fails is logged and skipped; the people it could resolve are
        still told, and the failure never escapes into the health record.
        """
        people: list[str] = []
        creator = await self._creator(tenant_id, agent_id)
        if creator is not None:
            people.append(creator)
        people.extend(config_admins)
        try:
            members = await self._members.list_members(tenant_id)
        except Exception as err:  # noqa: BLE001 - the health state stands even if a lookup fails
            log.warning(
                "tenant_id=%s member lookup failed error_type=%s", tenant_id, type(err).__name__
            )
            members = []
        people.extend(m.user_id for m in members if m.role == ADMIN)
        return list(dict.fromkeys(p for p in people if _is_user_id(p)))

    async def _notify(self, tenant_id, runtime, agent_id, checked_at, people, text) -> None:
        for person in people:
            key = ids.agent_health_notice_key(tenant_id, agent_id, checked_at.isoformat(), person)
            if await self._idem.get(tenant_id, key) is not None:
                continue
            try:
                channel = await runtime.slack.open_dm(person)
                ts = await runtime.slack.post_message(channel, text)
                await self._idem.put_if_absent(tenant_id, key, {"ts": ts})
            except Exception as err:  # noqa: BLE001 - the health state stands even if a DM fails
                log.warning(
                    "tenant_id=%s agent_id=%s health notice not sent error_type=%s",
                    tenant_id,
                    agent_id,
                    type(err).__name__,
                )


def health_due(
    row: AgentHealth | None,
    agent: AgentVersion,
    now: datetime,
    recheck_after: float,
    changed_at: datetime | None = None,
) -> bool:
    """Whether the refresh should check this agent now.

    An agent no check has recorded is checked once. A new published version is
    checked at once. An unavailable agent is re-checked after ``recheck_after``
    seconds; an available one is left alone until its version changes, a recheck is
    requested, or a connection changes (``changed_at``), which is checked once the change
    has settled.
    """
    if row is None:
        return True
    if row.agent_version != agent.version:
        return True
    if row.recheck_at is not None and row.recheck_at > row.checked_at:
        return True
    if changed_at is not None:
        settled = changed_at + timedelta(seconds=HEALTH_SETTLE_SECONDS)
        if row.checked_at < settled <= now:
            return True
    return row.status == UNAVAILABLE and (now - row.checked_at).total_seconds() >= recheck_after


async def refresh_health_once(
    checker: AgentHealthChecker,
    registry: TenantRegistry,
    agents: AgentStore,
    health: HealthStore,
    now: datetime,
    recheck_after: float = HEALTH_RECHECK_SECONDS,
    changes: ConnectionChanges | None = None,
) -> None:
    """One refresh pass: check the agents of every served tenant that are due.

    One tenant's pass failing never skips the rest: the failure is logged with the
    tenant ID and the error type, and the pass goes on.
    """
    for tenant_id in registry.tenants():
        try:
            published = await agents.published_all(tenant_id)
            rows = {h.agent_id: h for h in await health.list(tenant_id)}
            changed_at = None if changes is None else await changes(tenant_id)
            due = {
                agent_id: agent
                for agent_id, agent in published.items()
                if health_due(rows.get(agent_id), agent, now, recheck_after, changed_at)
                and not checker.backing_off(tenant_id, agent, now)
            }
            if due:
                await checker.check_tenant(tenant_id, due)
        except Exception as err:  # noqa: BLE001 - one tenant never stops the pass
            log.error(
                "tenant_id=%s health refresh failed error_type=%s", tenant_id, type(err).__name__
            )


async def run_health_refresh(
    checker: AgentHealthChecker,
    registry: TenantRegistry,
    agents: AgentStore,
    health: HealthStore,
    interval_seconds: float,
    clock: Callable[[], datetime] = utcnow,
    changes: ConnectionChanges | None = None,
) -> None:
    """Refresh forever on the directory cadence. A failed pass is logged, not fatal."""
    while True:
        await asyncio.sleep(interval_seconds)
        try:
            await refresh_health_once(checker, registry, agents, health, clock(), changes=changes)
        except Exception as err:  # noqa: BLE001 - the loop must outlive one failed pass
            log.error("agent health refresh failed: %s", type(err).__name__)
