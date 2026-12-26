"""FindingsWorkflow: one tenant's daily look at who is still to be told what to fix.

Started by a Temporal schedule (see ``agentos.weekly_findings``) under the workflow ID
``<tenant>:findings``. One activity composes the week's messages, once a week; then one sends
each message that waits. A message that fails waits for the next day and never stops the
others. History carries the tenant ID, the week, Slack user IDs and counts only. Workflow code is
deterministic: no I/O, no clock.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from agentos.weekly_findings import FindingsRun, WeeklyFindingsActivities
    from agentos.workflows import ACTIVITY_TIMEOUT, RETRY

# Counting reads each agent's rows in turn and heartbeats before each.
COMPOSE_TIMEOUT = timedelta(minutes=10)
COMPOSE_HEARTBEAT_TIMEOUT = timedelta(minutes=1)


@workflow.defn(name="FindingsWorkflow")
class FindingsWorkflow:
    @workflow.run
    async def run(self, tenant_id: str) -> FindingsRun:
        composed = await workflow.execute_activity_method(
            WeeklyFindingsActivities.compose_findings,
            tenant_id,
            start_to_close_timeout=COMPOSE_TIMEOUT,
            heartbeat_timeout=COMPOSE_HEARTBEAT_TIMEOUT,
            retry_policy=RETRY,
        )
        result = FindingsRun(composed.week)
        for person in composed.people:
            try:
                await workflow.execute_activity_method(
                    WeeklyFindingsActivities.send_findings,
                    args=[tenant_id, composed.week, person],
                    start_to_close_timeout=ACTIVITY_TIMEOUT,
                    retry_policy=RETRY,
                )
            except ActivityError as err:
                if is_cancelled_exception(err):
                    raise
                result.failed += 1
                continue
            result.done += 1
        return result
