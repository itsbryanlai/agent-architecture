"""SlackDirectoryWorkflow: one tenant's daily refresh of its people, channels and user groups.

Started by a Temporal schedule (see ``agentos.slack_directory``) under the workflow ID
``<tenant>:slack-directory``. One activity per kind; a kind that fails keeps the rows it had
and does not stop the others. History carries the tenant ID, the kinds and counts only.
Workflow code is deterministic: no I/O, no clock.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from agentos.slack_directory import (
        CHANNEL,
        GROUP,
        PERSON,
        DirectoryCounts,
        SlackDirectoryActivities,
    )
    from agentos.workflows import RETRY

# Slack gives 200 entries a call, about 20 calls a minute: 100,000 people, the most one
# listing reads, take 25 minutes. The rest is for the waits Slack asks for.
LISTING_TIMEOUT = timedelta(hours=1)
# The activity heartbeats every 10 seconds, so a worker that stopped is noticed soon.
LISTING_HEARTBEAT_TIMEOUT = timedelta(minutes=1)


@workflow.defn(name="SlackDirectoryWorkflow")
class SlackDirectoryWorkflow:
    @workflow.run
    async def run(self, tenant_id: str) -> DirectoryCounts:
        total = DirectoryCounts()
        for kind, field in ((PERSON, "people"), (CHANNEL, "channels"), (GROUP, "groups")):
            try:
                counts = await workflow.execute_activity_method(
                    SlackDirectoryActivities.refresh_slack_directory,
                    args=[tenant_id, kind],
                    start_to_close_timeout=LISTING_TIMEOUT,
                    heartbeat_timeout=LISTING_HEARTBEAT_TIMEOUT,
                    retry_policy=RETRY,
                )
            except ActivityError as err:
                if is_cancelled_exception(err):
                    raise
                total.failed += 1
                continue
            setattr(total, field, counts.seen)
            total.removed += counts.removed
        return total
