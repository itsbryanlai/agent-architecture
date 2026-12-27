"""What is looked at for the alerts (``alerts``), and where.

The gateway looks at Temporal, its queues and the stored Slack messages, so a worker or a
Temporal server that is down is seen by something else. The worker looks at what needs its
stores and the schedules: connector health, the nightly runs and the organisations' spend.
Each function is one look and reports all it found. A tenant or a queue that could not be read
makes the look incomplete, which closes nothing.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any

from temporalio.api.enums.v1 import TaskQueueType
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest

from agentos import ids
from agentos.alerts import (
    CONNECTOR_FAULT,
    MESSAGES_WAITING,
    NIGHTLY_RUN_MISSING,
    QUEUE_WAITING,
    SPEND_NEAR_LIMIT,
    TEMPORAL_UNREACHABLE,
    WORKER_NOT_LISTENING,
    Alerts,
    Found,
)
from agentos.budgets import (
    OK,
    STOP_REASON,
    BudgetLine,
    BudgetStore,
    month_spend,
    platform_line,
)
from agentos.config import (
    SETUP_TASK_QUEUE,
    SLACK_DIRECTORY_TASK_QUEUE,
    TASK_QUEUE,
    TEST_TASK_QUEUE,
)
from agentos.connector_health import BROKEN, DEPLOYMENT_SETUP, ConnectorHealthStore
from agentos.content_store import ContentStore
from agentos.slack_directory import SCHEDULE_JITTER
from agentos.tenant_store import TenantSource
from agentos.tenants import TenantRegistry
from agentos.usage import UsageStore, month_bounds, utcnow

log = logging.getLogger("agentos.alert_checks")

QUEUES = (TASK_QUEUE, TEST_TASK_QUEUE, SETUP_TASK_QUEUE, SLACK_DIRECTORY_TASK_QUEUE)
WAITING_TOO_LONG = timedelta(minutes=10)
TEMPORAL_ANSWER_SECONDS = 10.0
GATEWAY_LOOK_SECONDS = 60.0
CONNECTOR_LOOK_SECONDS = 300.0
HOURLY_LOOK_SECONDS = 3600.0

DAY = timedelta(hours=24)  # every schedule of this system is daily
RUN_GRACE = timedelta(hours=2)
FAILED_RUN_WINDOW = timedelta(hours=26)

_WORKFLOW = TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW
_ACTIVITY = TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY


async def keep_looking(
    look: Callable[[], Awaitable[None]],
    interval_seconds: float,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Look forever, the first time one interval from now. A failed look is logged."""
    while True:
        await sleep(interval_seconds)
        try:
            await look()
        except Exception as err:  # noqa: BLE001 - the loop must outlive an outage
            log.error("alert check failed error_type=%s", type(err).__name__)


class GatewayChecks:
    def __init__(
        self,
        alerts: Alerts,
        temporal_client: Any,
        tenants: TenantSource,
        content: ContentStore,
        *,
        paused: bool = False,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._alerts = alerts
        self._client = temporal_client
        self._tenants = tenants
        self._content = content
        self._paused = paused
        self._clock = clock

    async def look(self) -> None:
        asked = [(queue, kind) for queue in QUEUES for kind in (_WORKFLOW, _ACTIVITY)]
        answers = await asyncio.gather(*(self._describe(queue, kind) for queue, kind in asked))
        described = {ask: a for ask, a in zip(asked, answers, strict=True) if a is not None}
        complete = len(described) == len(asked)

        await self._alerts.report(TEMPORAL_UNREACHABLE, [] if described else [Found("temporal")])
        waiting = {
            queue
            for (queue, _), answer in described.items()
            if answer.stats.approximate_backlog_age.ToTimedelta() > WAITING_TOO_LONG
        }
        await self._alerts.report(QUEUE_WAITING, _queues(waiting), complete)
        if self._paused:
            # A pause is for work on the deployment: a worker may be off, and messages wait.
            return
        unheard = {q for (q, kind), a in described.items() if kind == _WORKFLOW and not a.pollers}
        await self._alerts.report(WORKER_NOT_LISTENING, _queues(unheard), complete)
        await self._look_at_messages(temporal_answers=bool(described))

    async def _describe(self, queue: str, kind: TaskQueueType.ValueType):
        """What Temporal says of one queue, or None when it does not answer."""
        try:
            async with asyncio.timeout(TEMPORAL_ANSWER_SECONDS):
                return await self._client.workflow_service.describe_task_queue(
                    DescribeTaskQueueRequest(
                        namespace=self._client.namespace,
                        task_queue=TaskQueue(name=queue),
                        task_queue_type=kind,
                        report_stats=True,
                    )
                )
        except Exception as err:  # noqa: BLE001 - no answer is what this look is for
            log.warning("queue=%s not described error_type=%s", queue, type(err).__name__)
            return None

    async def _look_at_messages(self, temporal_answers: bool) -> None:
        if not temporal_answers:
            await self._alerts.report(MESSAGES_WAITING, [], complete=False)
            return
        since = self._clock() - WAITING_TOO_LONG
        counts, complete = await _per_tenant(
            (await self._tenants.snapshot()).tenants,
            lambda tenant_id: self._content.waiting(tenant_id, since),
        )
        waiting = [n for n in counts.values() if n]
        found = {"messages": str(sum(waiting)), "tenants": str(len(waiting))}
        await self._alerts.report(
            MESSAGES_WAITING, [Found("messages", found)] if waiting else [], complete
        )


def _queues(names: set[str]) -> list[Found]:
    return [Found(name, {"queue": name}) for name in sorted(names)]


async def _per_tenant(
    tenant_ids, read: Callable[[str], Awaitable[Any]]
) -> tuple[dict[str, Any], bool]:
    """``read`` for each tenant, and whether every tenant could be read."""
    answers: dict[str, Any] = {}
    complete = True
    for tenant_id in tenant_ids:
        try:
            answers[tenant_id] = await read(tenant_id)
        except Exception as err:  # noqa: BLE001 - one tenant never hides the others
            complete = False
            log.warning(
                "tenant_id=%s alert check not read error_type=%s", tenant_id, type(err).__name__
            )
    return answers, complete


async def look_at_connectors(
    alerts: Alerts, registry: TenantRegistry, health: ConnectorHealthStore
) -> None:
    """The connectors our own setup breaks. A lost sign-in is the customer's to fix."""
    rows, complete = await _per_tenant(registry.tenants(), health.list)
    broken: dict[str, int] = {}
    for tenant_rows in rows.values():
        for row in tenant_rows:
            if row.status == BROKEN and row.cause == DEPLOYMENT_SETUP:
                broken[row.connector] = broken.get(row.connector, 0) + 1
    found = [
        Found(connector, {"connector": connector, "tenants": str(n)})
        for connector, n in broken.items()
    ]
    await alerts.report(CONNECTOR_FAULT, found, complete)


async def look_at_nightly_runs(alerts: Alerts, client: Any, now: datetime) -> None:
    """The schedules whose last run did not start, failed or timed out."""
    query = (
        "ExecutionStatus IN ('Failed', 'TimedOut') AND TemporalScheduledById IS NOT NULL "
        f"AND CloseTime > '{(now - FAILED_RUN_WINDOW).isoformat()}'"
    )
    failed_runs = {run.id async for run in client.list_workflows(query)}
    found, unknown = [], []
    async for schedule in await client.list_schedules():
        info = schedule.info
        last = max(info.recent_actions, key=lambda a: a.started_at, default=None)
        if last is not None and last.action.workflow_id in failed_runs:
            found.append(Found(schedule.id, {"schedule": schedule.id, "state": "failed"}))
            continue
        if ids.trigger_schedule_tenant(schedule.id) is not None:
            continue  # it runs on some days of the week, so a day without a run is no fault
        if schedule.schedule.state.paused or not info.next_action_times:
            continue
        due = info.next_action_times[0]
        if now - due < RUN_GRACE:
            due -= DAY
        # A schedule may start its run up to an hour late, another time each day, so the time
        # it was due yesterday can be that much later than the time it ran.
        started = last is not None and last.started_at >= due - SCHEDULE_JITTER
        if started or now - due < RUN_GRACE:
            continue
        try:
            described = (await client.get_schedule_handle(schedule.id).describe()).info
        except Exception as err:  # noqa: BLE001 - one schedule never hides the others
            unknown.append(schedule.id)
            log.warning(
                "schedule_id=%s not described error_type=%s", schedule.id, type(err).__name__
            )
            continue
        if (described.last_updated_at or described.created_at) <= due:
            found.append(Found(schedule.id, {"schedule": schedule.id, "state": "missing"}))
        else:
            # Written since it was due (a worker's start does that): it may be new or have had
            # another time then, so this says neither that a run is missing nor that it is over.
            unknown.append(schedule.id)
    await alerts.report(NIGHTLY_RUN_MISSING, found, unknown=unknown)


async def look_at_spend(
    alerts: Alerts,
    registry: TenantRegistry,
    budgets: BudgetStore,
    usage: UsageStore,
    now: datetime,
) -> None:
    """The organisations near or at a monthly limit on the whole of them: their own, or ours."""
    month_start, _, _ = month_bounds(None, now)

    async def limits(tenant_id: str) -> list[BudgetLine]:
        own = next((b for b in await budgets.list(tenant_id) if b.agent_id is None), None)
        cap = await budgets.platform_cap(tenant_id)
        if own is None and cap is None:
            return []
        spend = month_spend(await usage.month_totals(tenant_id, month_start)).tenant
        lines = [BudgetLine.of(None, own, spend), platform_line(tenant_id, cap, spend)]
        return [line for line in lines if line is not None and line.amount is not None]

    lines_of, complete = await _per_tenant(registry.tenants(), limits)
    found = []
    for tenant_id, lines in lines_of.items():
        reasons = {line.stop_reason for line in lines} - {None}
        if not reasons and all(line.level == OK for line in lines):
            continue
        state = "near" if not reasons else "stopped" if STOP_REASON in reasons else "unknown"
        percent = str(max(line.percent for line in lines))
        found.append(Found(tenant_id, {"tenant": tenant_id, "percent": percent, "state": state}))
    await alerts.report(SPEND_NEAR_LIMIT, found, complete)
