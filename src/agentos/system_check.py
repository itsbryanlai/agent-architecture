"""The nightly look at what the systems a tenant connected itself offer.

A tool that is no longer what an admin allowed is refused at its next use anyway
(``CustomSystems.check``). Looking every night pauses it, and tells the admins, before somebody
needs it. A system that doesn't answer pauses nothing; one whose sign-in is gone is marked broken
where that is found out. The schedule is applied only where such systems can be connected.
"""

from __future__ import annotations

import logging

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
from agentos.config import TASK_QUEUE
from agentos.connectors.base import SignInLost, UnknownConnector
from agentos.connectors.outside_http import OutsideError
from agentos.custom_systems import CustomSystems, SystemBusy
from agentos.slack_directory import SCHEDULE_JITTER
from agentos.tenants import TenantDisabled, TenantRegistry, UnknownTenant

log = logging.getLogger("agentos.system_check")


class SystemCheckActivities:
    """``systems`` is None on a deployment where none can be connected: nothing is looked at."""

    def __init__(self, registry: TenantRegistry, systems: CustomSystems | None):
        self._registry = registry
        self._systems = systems

    @activity.defn(name="systems_to_check")
    async def systems_to_check(self, tenant_id: str) -> list[str]:
        """The tenant's own systems, by connector. None for a tenant that isn't served."""
        try:
            self._registry.get(tenant_id)
        except (TenantDisabled, UnknownTenant):
            return []
        if self._systems is None:
            return []
        return sorted(s.connector for s in await self._systems.store.all(tenant_id))

    @activity.defn(name="check_system")
    async def check_system(self, tenant_id: str, connector: str) -> bool:
        """Whether the system answered. What it offers was compared then, once."""
        if self._systems is None:
            return False
        try:
            await self._systems.look(tenant_id, connector)
        except (OutsideError, SignInLost, SystemBusy, UnknownConnector) as err:
            log.warning(
                "tenant_id=%s connector=%s not looked at tonight: %s", tenant_id, connector, err
            )
            return False
        return True

    def all(self) -> list:
        return [self.systems_to_check, self.check_system]


def system_check_schedule(tenant_id: str) -> Schedule:
    from agentos.workflows.system_check import SystemCheckWorkflow

    return Schedule(
        action=ScheduleActionStartWorkflow(
            SystemCheckWorkflow.run,
            args=[tenant_id],
            id=ids.system_check_workflow_id(tenant_id),
            task_queue=TASK_QUEUE,
        ),
        # Every night between 02:00 and 03:00 UTC, before the others.
        spec=ScheduleSpec(
            calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(2)], minute=[ScheduleRange(0)])],
            jitter=SCHEDULE_JITTER,
        ),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )


async def apply_schedule(client: Client, tenant_id: str) -> None:
    """Create or update the tenant's nightly schedule."""
    schedule_id = ids.system_check_schedule_id(tenant_id)
    schedule = system_check_schedule(tenant_id)
    try:
        await client.create_schedule(schedule_id, schedule)
    except ScheduleAlreadyRunningError:
        await client.get_schedule_handle(schedule_id).update(
            lambda _input: ScheduleUpdate(schedule=schedule)
        )
