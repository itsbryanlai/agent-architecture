"""A workflow that does nothing but look for what a decision affects. It stands alone, so the
workflow sandbox loads no test client with it."""

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from agentos.rollout_activities import FindRef
    from agentos.workflows.finding import FindOutcome, find_places


@workflow.defn
class FindInTest:
    @workflow.run
    async def run(self, ref: FindRef, limit_seconds: float) -> FindOutcome:
        return await find_places(ref, timedelta(seconds=limit_seconds))
