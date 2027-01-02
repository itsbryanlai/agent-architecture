"""SystemCheckWorkflow: one tenant's nightly look at the systems it connected itself.

Started by a Temporal schedule (see ``agentos.system_check``) under the workflow ID
``<tenant>:system-check``: one activity lists the systems, then one looks at each. History
carries the tenant ID, the systems' IDs and whether each answered, never what one said. Workflow
code is deterministic: no I/O, no clock.
"""

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from agentos.system_check import SystemCheckActivities
    from agentos.workflows import ACTIVITY_TIMEOUT, RETRY

# Two rounds of waiting for a token, renewing it and reading the tools, each part bounded.
SYSTEM_CHECK_TIMEOUT = timedelta(minutes=2)


@workflow.defn(name="SystemCheckWorkflow")
class SystemCheckWorkflow:
    @workflow.run
    async def run(self, tenant_id: str) -> int:
        """How many of the tenant's systems answered."""
        connectors = await workflow.execute_activity_method(
            SystemCheckActivities.systems_to_check,
            tenant_id,
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
        answered = 0
        for connector in connectors:
            answered += await workflow.execute_activity_method(
                SystemCheckActivities.check_system,
                args=[tenant_id, connector],
                start_to_close_timeout=SYSTEM_CHECK_TIMEOUT,
                retry_policy=RETRY,
            )
        return answered
