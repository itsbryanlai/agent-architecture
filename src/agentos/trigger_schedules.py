"""The Temporal schedules that start the work agents do by themselves, kept in step with the
published versions.

One schedule per trigger that has a time. Its ID names the trigger and its time, so one that exists is right as it
is: a trigger that is moved gets another schedule, and the old one is deleted. A run that an old
schedule starts meanwhile is skipped, because the live version decides (``trigger_runs``).
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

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
)
from temporalio.service import RPCError, RPCStatusCode

from agentos import ids
from agentos.agent_store import AgentStore
from agentos.config import TASK_QUEUE
from agentos.tenants import TenantRegistry
from agentos.trigger_runs import LATE_AFTER
from agentos.triggers import WEEK, Trigger, TriggerSchedule
from agentos.workflows.trigger_run import TriggerRunWorkflow

log = logging.getLogger("agentos.trigger_schedules")

# Every schedule ID there is, read when it is first needed and then kept for the pass.
Listing = Callable[[], Awaitable[list[str]]]


def trigger_schedule(
    tenant_id: str, agent_id: str, trigger: Trigger, times: TriggerSchedule
) -> Schedule:
    hour, _, minute = times.time.partition(":")
    # Temporal counts the days from Sunday, 0.
    days = [(list(WEEK).index(day) + 1) % 7 for day in times.days]
    return Schedule(
        action=ScheduleActionStartWorkflow(
            TriggerRunWorkflow.run,
            args=[tenant_id, agent_id, trigger.trigger_id, times.sha256],
            id=ids.trigger_workflow_id(tenant_id, agent_id, trigger.trigger_id),
            task_queue=TASK_QUEUE,
        ),
        spec=ScheduleSpec(
            calendars=[
                ScheduleCalendarSpec(
                    day_of_week=[ScheduleRange(day) for day in sorted(days)],
                    hour=[ScheduleRange(int(hour))],
                    minute=[ScheduleRange(int(minute))],
                )
            ],
            time_zone_name=times.timezone,
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP, catchup_window=LATE_AFTER),
    )


class TriggerSchedules:
    """What this process knows to be in place, for one pass after another (``refresh``)."""

    def __init__(self, on: bool):
        self._on = on
        self._in_place: dict[str, frozenset[str]] = {}
        self._others_gone = False

    async def refresh(
        self, client: Client, registry: TenantRegistry, agents: AgentStore, listing: Listing
    ) -> None:
        """Create what is missing and delete what no published version has. Off, or for a tenant
        that is not served, none stays. What failed is tried again on the next pass."""
        served = registry.tenants() if self._on else []
        if set(self._in_place) - set(served):
            self._others_gone = False
            self._in_place = {t: found for t, found in self._in_place.items() if t in served}
        if not self._others_gone:
            try:
                await self._delete_others(client, frozenset(served), listing)
                self._others_gone = True
            except Exception as err:  # noqa: BLE001 - the served tenants still get theirs
                log.error("trigger schedules not deleted error_type=%s", type(err).__name__)
        for tenant_id in served:
            try:
                await self._ensure(client, tenant_id, agents, listing)
            except Exception as err:  # noqa: BLE001 - one tenant never stops the pass
                log.error(
                    "tenant_id=%s trigger schedules not ensured error_type=%s",
                    tenant_id,
                    type(err).__name__,
                )

    async def _delete_others(
        self, client: Client, served: frozenset[str], listing: Listing
    ) -> None:
        for schedule_id in await listing():
            tenant_id = ids.trigger_schedule_tenant(schedule_id)
            if tenant_id is not None and tenant_id not in served:
                await _delete(client, schedule_id)

    async def _ensure(
        self, client: Client, tenant_id: str, agents: AgentStore, listing: Listing
    ) -> None:
        wanted = {
            ids.trigger_schedule_id(tenant_id, agent_id, t.trigger_id, t.schedule.sha256): (
                agent_id,
                t,
                t.schedule,
            )
            for agent_id, agent in (await agents.published_all(tenant_id)).items()
            for t in agent.triggers
            if t.schedule is not None
        }
        if self._in_place.get(tenant_id) == frozenset(wanted):
            return
        prefix = ids.trigger_schedules_prefix(tenant_id)
        there = {i for i in await listing() if i.startswith(prefix)}
        failed = False
        for schedule_id in there - set(wanted):
            await _delete(client, schedule_id)
        for schedule_id in set(wanted) - there:
            agent_id, trigger, times = wanted[schedule_id]
            try:
                await client.create_schedule(
                    schedule_id, trigger_schedule(tenant_id, agent_id, trigger, times)
                )
            except ScheduleAlreadyRunningError:
                pass  # another worker made the same one
            except Exception as err:  # noqa: BLE001 - one that can't be made never holds back the others
                failed = True
                log.error(
                    "tenant_id=%s agent_id=%s trigger_id=%s schedule not made error_type=%s",
                    tenant_id,
                    agent_id,
                    trigger.trigger_id,
                    type(err).__name__,
                )
        if not failed:
            self._in_place[tenant_id] = frozenset(wanted)
            log.info("tenant_id=%s trigger schedules ensured count=%d", tenant_id, len(wanted))


async def _delete(client: Client, schedule_id: str) -> None:
    try:
        await client.get_schedule_handle(schedule_id).delete()
    except RPCError as err:
        if err.status is not RPCStatusCode.NOT_FOUND:
            raise
