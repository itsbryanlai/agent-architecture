"""DecisionCheckWorkflow: one check of a draft on its decisions, on the test runs' task queue.

One decision after the other: open its search, read it, search with the draft, store the result.

* The row of the check always closes, and only here while the workflow lives: at the end, when it
  was stopped, when a rule ends it, or at ``CASES_LIMIT``. What was stored of earlier decisions
  stays.
* A step that fails costs its own decision, not the others. What ends a run of the agent, such as
  its switch, ends the check: the decision at hand says why and the others are not run.
* The searches post nothing. Who started the check gets one direct message.
* History carries IDs, codes, counts and the hash of a decision, never its words.
"""

import asyncio
from dataclasses import dataclass

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from agentos import ids
    from agentos.decision_check_activities import CheckLoad, DecisionCheckActivities
    from agentos.decision_checks import (
        CASE_FAILED,
        CASE_LIMIT,
        CASE_STOPPED,
        CASES_LIMIT,
        CHECKED,
        STOPPED,
        UNCLEAR,
    )
    from agentos.rollout_activities import CLOSED, FindRef
    from agentos.workflows import ACTIVITY_TIMEOUT, RETRY
    from agentos.workflows.finding import TIME, StepEnded, _in_time, find_places, run_step
    from agentos.workflows.test_run import TELL_LIMIT

DISABLED = "TenantDisabled"


@dataclass
class _Case:
    """The decision at hand."""

    ref: FindRef
    case_id: str
    decision_sha256: str


@workflow.defn(name="DecisionCheckWorkflow")
class DecisionCheckWorkflow:
    def __init__(self) -> None:
        self._at: _Case | None = None

    @workflow.run
    async def run(self, tenant_id: str, run_id: str, page_url: str = "") -> str:
        ended, failure = "", None
        try:
            if not await _in_time(self._cases(tenant_id, run_id), CASES_LIMIT):
                ended = TIME
        except StepEnded as end:
            ended = end.code
        except (Exception, asyncio.CancelledError) as err:  # noqa: BLE001 - the row closes first
            ended, failure = CASE_FAILED, err
        if self._at is not None:
            await self._finish(CASE_STOPPED if ended == CLOSED else CASE_FAILED, [])
        status = await run_step(DecisionCheckActivities.close_check, tenant_id, run_id, bool(ended))
        # Nobody hears of a check that the console closed: it has said so on its page.
        if ended != DISABLED and (ended != CLOSED or status == STOPPED):
            await self._tell(tenant_id, run_id, page_url)
        if isinstance(failure, ActivityError) and not is_cancelled_exception(failure):
            workflow.logger.warning(
                "check failed tenant_id=%s workflow_id=%s activity=%s",
                tenant_id,
                run_id,
                failure.activity_type,
            )
        elif failure is not None:
            raise failure
        return ended

    async def _cases(self, tenant_id: str, run_id: str) -> None:
        load: CheckLoad = await run_step(DecisionCheckActivities.load_check, tenant_id, run_id)
        for case_id in load.case_ids:
            rollout_id = ids.decision_check_rollout_id(tenant_id, run_id, case_id)
            ref = FindRef(tenant_id, rollout_id, load.version, run_id)
            sha256 = await run_step(DecisionCheckActivities.open_case, ref, case_id)
            if not sha256:  # it was removed since the check began
                continue
            self._at = _Case(ref, case_id, sha256)
            try:
                code, cut = await self._look(ref)
            except StepEnded as end:
                await self._finish(CASE_STOPPED if end.code == CLOSED else end.code, [])
                raise
            except ActivityError as err:
                if is_cancelled_exception(err):
                    raise
                code, cut = CASE_FAILED, []
            await self._finish(code, cut)

    async def _look(self, ref: FindRef) -> tuple[str, list[str]]:
        """Read the decision and search for it, both within ``CASE_LIMIT``."""
        began, clear = workflow.now(), False

        async def understand() -> None:
            nonlocal clear
            clear = await run_step(DecisionCheckActivities.understand_decision, ref)

        if not await _in_time(understand(), CASE_LIMIT):
            return CASE_FAILED, [TIME]
        if not clear:
            return UNCLEAR, []
        found = await find_places(ref, CASE_LIMIT - (workflow.now() - began))
        if found.ended:
            raise StepEnded(found.ended)
        return CHECKED, found.cut

    async def _finish(self, code: str, cut: list[str]) -> None:
        """Store the result of the decision at hand. When that fails, the check goes on: closing
        it deletes the words."""
        at, self._at = self._at, None
        assert at is not None
        try:
            await run_step(
                DecisionCheckActivities.finish_case,
                at.ref,
                at.case_id,
                at.decision_sha256,
                code,
                cut,
            )
        except (ActivityError, StepEnded) as err:
            if isinstance(err, ActivityError) and is_cancelled_exception(err):
                self._at = at
                raise
            workflow.logger.warning(
                "decision result not stored tenant_id=%s workflow_id=%s",
                at.ref.tenant_id,
                workflow.info().workflow_id,
            )

    async def _tell(self, tenant_id: str, run_id: str, page_url: str) -> None:
        """Best effort: the results stand whatever happens here."""
        try:
            await workflow.execute_activity_method(
                DecisionCheckActivities.tell_check,
                args=[tenant_id, run_id, page_url],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                schedule_to_close_timeout=TELL_LIMIT,
                retry_policy=RETRY,
            )
        except ActivityError:
            workflow.logger.warning(
                "check starter not told tenant_id=%s workflow_id=%s",
                tenant_id,
                workflow.info().workflow_id,
            )
