"""TestRunWorkflow: one run of a draft version's test cases, on its own task queue.

Each case runs as a turn against the **draft** definition — the same ``call_model``
and read-tool path a real turn uses, pinned to the draft version, with the draft's
grants — in a conversation of its own. The runner (the agent's creator or an admin,
checked by the control plane before this workflow starts) is the turn's requester;
the turn runs as their direct message, so a front door's specialists are offered as
they would be to them. The draft's own audience is not checked: its editors may test
it whatever audience it sets.

Rules this workflow keeps:

* Content stays out of history. The workflow carries the run's reference, each case's
  reference and expectation (kind and target ID), citations and drafted-action
  references. The question is appended to the case's conversation by an activity that
  reads it from the case row; the final answer is read by the activity that judges it,
  which asks the model whether a "Refuses" case's plain reply declined.
* Writes never run. A call to a write tool is recorded (its task kind and target — a
  Notion database or a Drive file — resolved with the draft's grants) and stops the
  case: no card is posted, no task starts, nothing is written. A hand-off is recorded
  and stops the case too; the specialist does not answer.
* The questions post nothing to Slack: no placeholder, no progress, no reply. The person who
  started the run gets one direct message when it ended, if they may still open the page.
* The run's spend counts in the tenant's usage (``call_model`` records it) and is
  capped: a check after every model step and before every case stops the run at the cap,
  and the cases not run are reported. Unknown spend stops it too (D-21). One call (a
  model step or a judging call) may take the run past the cap by its own cost, the bound
  the monthly budgets keep.
* A failed case is recorded as an error and the run goes on, as a failed turn never
  ends a conversation. The results so far are stored after each case. The run always
  finishes its row, so the console never waits on a run that ended: an uninstall
  (``TenantDisabled``), a failure that ends the run or ``CASES_LIMIT`` closes the row as
  failed, best-effort, and keeps the stored results.
* A run whose row the console closed (it said the run could not start) tells nobody. Closed
  before the run began, it spends nothing; closed later, it ends after the case at hand.
* Workflow code is deterministic: no I/O, no clocks of its own.
"""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from agentos import ids
    from agentos.activities import HAND_OFF_TOOL, TEST_RUN_CLOSED, AgentActivities
    from agentos.models import (
        ASK_KIND,
        EDITABLE_FIELDS,
        READ_KIND,
        ROLLOUT_KIND,
        Citation,
        StepResult,
        ToolCallRef,
        ToolResult,
        TurnContext,
    )
    from agentos.test_sets import (
        CAP_REACHED,
        CASE_ERROR,
        DONE,
        ERROR,
        FAILED,
        NOT_RUN,
        RUN_LIMIT,
        SPEND_UNKNOWN,
        CaseRef,
        CaseResult,
        DraftedWrite,
        RunSpend,
        TestRunRef,
    )
    from agentos.workflows import (
        ACTIVITY_TIMEOUT,
        LLM_TIMEOUT,
        RETRY,
        is_tenant_disabled,
        look_timeout,
    )

# Results kept as they come, an end the run makes itself, and the message to its starter.
PROGRESS_PATCH = "test-run-progress"
# The run ends its cases itself, early enough to close its row and tell its starter before
# Temporal ends the workflow at ``RUN_LIMIT``.
CASES_LIMIT = RUN_LIMIT - timedelta(minutes=5)
# A best-effort write of the run's row, its progress or its close as failed: one short
# attempt, so a store that cannot be reached does not park the workflow.
ROW_TIMEOUT = timedelta(seconds=5)
ROW_RETRY = RetryPolicy(maximum_attempts=1)
# Every attempt of the message together.
TELL_LIMIT = timedelta(minutes=2)

# Fixed runtime texts the case's history keeps in place of a tool's effect.
TEST_WRITE_DRAFTED = "Test run: the write was drafted and not run."
TEST_HAND_OFF = "Test run: the hand-off was recorded; the specialist does not answer."
TEST_NOT_ASKED = "Test run: the other agent was not asked. Answer without it."
TEST_NOT_LISTED = "Test run: what the decision affects was not looked for. Answer without it."
TEST_NOT_RUN = "Test run: not run; the case stopped at the drafted action."


class _RunStopped(Exception):
    """The cap (or unknown spend) stopped the run mid-case; the reason is a fixed code."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _was_closed(err: BaseException) -> bool:
    cause = err.cause if isinstance(err, ActivityError) else None
    return isinstance(cause, ApplicationError) and cause.type == TEST_RUN_CLOSED


def _raise_if_cancelled(err: ActivityError) -> None:
    """An activity the run gave up on fails with this error too. It ends the cases, where a
    failure of the activity itself would only be noted."""
    if is_cancelled_exception(err):
        raise asyncio.CancelledError from err


@workflow.defn(name="TestRunWorkflow")
class TestRunWorkflow:
    @workflow.run
    async def run(self, tenant_id: str, run_id: str, page_url: str = "") -> str:
        self._keeps_progress = workflow.patched(PROGRESS_PATCH)
        limit = CASES_LIMIT.total_seconds() if self._keeps_progress else None
        try:
            results, spend = await asyncio.wait_for(self._checked(tenant_id, run_id), limit)
            await workflow.execute_activity_method(
                AgentActivities.finish_test_run,
                args=[tenant_id, run_id, results, spend.cost, DONE],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
        except (Exception, asyncio.CancelledError) as err:
            if self._keeps_progress and _was_closed(err):
                return run_id
            await self._close_failed(tenant_id, run_id)
            if isinstance(err, ActivityError) and is_tenant_disabled(err):
                # The app was uninstalled: the row is closed and the run ends cleanly,
                # as a turn or a task does. No retry can serve a disabled tenant.
                return run_id
            await self._tell(tenant_id, run_id, page_url)
            if isinstance(err, TimeoutError):
                return run_id
            raise
        await self._tell(tenant_id, run_id, page_url)
        return run_id

    async def _tell(self, tenant_id: str, run_id: str, page_url: str) -> None:
        if not self._keeps_progress:
            return
        try:
            await workflow.execute_activity_method(
                AgentActivities.tell_test_run,
                args=[tenant_id, run_id, page_url],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                schedule_to_close_timeout=TELL_LIMIT,
                retry_policy=RETRY,
            )
        except Exception:  # noqa: BLE001 - the run and its results stand whatever happens here
            workflow.logger.warning(
                "test run starter not told tenant_id=%s workflow_id=%s",
                tenant_id,
                workflow.info().workflow_id,
            )

    async def _save_progress(self, tenant_id: str, run_id: str, results: list[CaseResult]) -> None:
        """Store the results so far, for the page. Best-effort: the run goes on without,
        unless its row was closed meanwhile, which ends it."""
        if not self._keeps_progress:
            return
        try:
            await workflow.execute_activity_method(
                AgentActivities.save_test_progress,
                args=[tenant_id, run_id, list(results)],
                start_to_close_timeout=ROW_TIMEOUT,
                retry_policy=ROW_RETRY,
            )
        except ActivityError as err:
            _raise_if_cancelled(err)
            if _was_closed(err):
                raise
            workflow.logger.warning(
                "test run progress not saved tenant_id=%s workflow_id=%s",
                tenant_id,
                workflow.info().workflow_id,
            )

    async def _close_failed(self, tenant_id: str, run_id: str) -> None:
        """Close the run's row as failed, best-effort: one short attempt, and a close
        that itself fails is logged, never raised over the failure being reported."""
        try:
            await workflow.execute_activity_method(
                AgentActivities.finish_test_run,
                args=[tenant_id, run_id, [], "0", FAILED],
                start_to_close_timeout=ROW_TIMEOUT,
                retry_policy=ROW_RETRY,
            )
        except Exception:  # noqa: BLE001 - the close is best-effort; the run's failure is what matters
            workflow.logger.warning(
                "test run row not closed tenant_id=%s workflow_id=%s",
                tenant_id,
                workflow.info().workflow_id,
            )

    async def _checked(self, tenant_id: str, run_id: str) -> tuple[list[CaseResult], RunSpend]:
        """The cases, ending as cancelled whichever activity the limit or a cancel falls in:
        ``wait_for`` makes a timeout of nothing else."""
        try:
            return await self._cases(tenant_id, run_id)
        except ActivityError as err:
            _raise_if_cancelled(err)
            raise

    async def _cases(self, tenant_id: str, run_id: str) -> tuple[list[CaseResult], RunSpend]:
        ref: TestRunRef = await workflow.execute_activity_method(
            AgentActivities.load_test_run,
            args=[tenant_id, run_id],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
        results: list[CaseResult] = []
        conv_ids: list[str] = []
        stopped: str | None = None
        for case in ref.cases:
            if stopped is not None:
                results.append(CaseResult(case.case_id, NOT_RUN, stopped))
                continue
            conv_id = ids.test_conversation_id(run_id, case.case_id)
            spend = await self._spend(tenant_id, conv_ids)
            if spend.reached:
                stopped = self._stop_reason(spend)
                results.append(CaseResult(case.case_id, NOT_RUN, stopped))
                continue
            conv_ids.append(conv_id)
            ctx = TurnContext(
                tenant_id=tenant_id,
                agent_id=ref.agent_id,
                agent_version=ref.version,
                requester_user_id=ref.started_by,
                channel=run_id,
                thread_ts=case.case_id,
                channel_kind="im",
            )
            try:
                results.append(
                    await self._case(tenant_id, run_id, ref, case, ctx, conv_id, conv_ids)
                )
            except _RunStopped as err:
                stopped = err.reason
                results.append(CaseResult(case.case_id, NOT_RUN, stopped))
            except ActivityError as err:
                _raise_if_cancelled(err)
                if is_tenant_disabled(err):
                    raise  # ends the run: the row is closed as failed, not done
                workflow.logger.warning(
                    "test case failed tenant_id=%s agent_id=%s workflow_id=%s activity=%s",
                    tenant_id,
                    ref.agent_id,
                    workflow.info().workflow_id,
                    err.activity_type,
                )
                results.append(CaseResult(case.case_id, ERROR, CASE_ERROR))
            await self._save_progress(tenant_id, run_id, results)
        return results, await self._spend(tenant_id, conv_ids)

    @staticmethod
    def _stop_reason(spend: RunSpend) -> str:
        return SPEND_UNKNOWN if spend.unpriced > 0 else CAP_REACHED

    async def _spend(self, tenant_id: str, conv_ids: list[str]) -> RunSpend:
        return await workflow.execute_activity_method(
            AgentActivities.test_run_spend,
            args=[tenant_id, list(conv_ids)],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

    async def _case(
        self,
        tenant_id: str,
        run_id: str,
        ref: TestRunRef,
        case: CaseRef,
        ctx: TurnContext,
        conv_id: str,
        conv_ids: list[str],
    ) -> CaseResult:
        """One case as a turn: model steps and reads until a final reply, a drafted
        write, a hand-off, the step limit, or the cap. Then the judge reads the result."""
        await workflow.execute_activity_method(
            AgentActivities.start_test_case,
            args=[tenant_id, conv_id, run_id, case.case_id],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
        citations: list[Citation] = []
        next_marker = 1
        drafted: DraftedWrite | None = None
        hand_off: str | None = None
        final_key: str | None = None
        for step in range(ref.max_steps):
            key = f"{case.case_id}:s{step}"
            outcome: StepResult = await workflow.execute_activity_method(
                AgentActivities.call_model,
                args=[ctx, conv_id, key],
                start_to_close_timeout=LLM_TIMEOUT,
                retry_policy=RETRY,
            )
            spend = await self._spend(tenant_id, conv_ids)
            if spend.reached:
                raise _RunStopped(self._stop_reason(spend))
            if not outcome.tool_calls:
                final_key = key
                break
            results: list[ToolResult] = []
            stop = False
            for call in outcome.tool_calls:
                if stop:
                    results.append(ToolResult(call.id, TEST_NOT_RUN, is_error=True))
                    continue
                results.append(await self._call(ctx, conv_id, call, citations, next_marker))
                if call.problem:
                    continue
                if call.name == HAND_OFF_TOOL:
                    hand_off = call.target
                    stop = True
                elif call.kind in EDITABLE_FIELDS:
                    drafted = await workflow.execute_activity_method(
                        AgentActivities.record_test_write,
                        args=[ctx, conv_id, call],
                        start_to_close_timeout=ACTIVITY_TIMEOUT,
                        retry_policy=RETRY,
                    )
                    stop = True
                elif call.kind == READ_KIND and call.name == "search_knowledge":
                    next_marker += len(results[-1].citations)
            await workflow.execute_activity_method(
                AgentActivities.append_tool_results,
                args=[tenant_id, conv_id, f"{key}:results", results],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
            if stop:
                break
        return await workflow.execute_activity_method(
            AgentActivities.judge_test_case,
            args=[ctx, conv_id, final_key, case, citations, drafted, hand_off],
            # A "Refuses" case's plain reply is judged by one short model call.
            start_to_close_timeout=LLM_TIMEOUT,
            retry_policy=RETRY,
        )

    async def _call(
        self,
        ctx: TurnContext,
        conv_id: str,
        call: ToolCallRef,
        citations: list[Citation],
        next_marker: int,
    ) -> ToolResult:
        """One tool call of a case: a read runs with the draft's grants; a write or a
        hand-off is recorded as fixed text and stops the case; anything else is told."""
        if call.problem:
            return ToolResult(call.id, call.problem, is_error=True)
        if call.name == HAND_OFF_TOOL:
            return ToolResult(call.id, TEST_HAND_OFF)
        if call.kind in EDITABLE_FIELDS:
            return ToolResult(call.id, TEST_WRITE_DRAFTED)
        if call.kind == ASK_KIND:
            return ToolResult(call.id, TEST_NOT_ASKED)
        if call.kind == ROLLOUT_KIND:
            return ToolResult(call.id, TEST_NOT_LISTED)
        if call.kind == READ_KIND:
            result: ToolResult = await workflow.execute_activity_method(
                AgentActivities.run_test_read_tool,
                args=[ctx, conv_id, call, next_marker],
                start_to_close_timeout=look_timeout(call.name),
                retry_policy=RETRY,
            )
            citations.extend(result.citations)
            return result
        return ToolResult(call.id, f"Unknown tool '{call.name}'.", is_error=True)
