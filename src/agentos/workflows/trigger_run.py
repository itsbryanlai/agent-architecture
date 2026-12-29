"""TriggerRunWorkflow: one run of the work an agent does by itself.

Started by the trigger's Temporal schedule (``agentos.trigger_schedules``), or for what an event
brought (``agentos.trigger_events``): then it takes the items that wait and reads them first. It waits
for a place, lets the model work with the same steps and reads as a turn, posts the answer once
and ends the run's row. Nobody asked, so there is no placeholder, requester's card or hand-off.

* Only reads run here, and another agent may be asked (``asking``). A change is drafted, and
  after the message is posted a ``TaskWorkflow`` of its own asks whoever an admin named to
  approve it. A run without a posted message offers nothing. ``judge`` has refused every other
  call, and one of another kind is answered as unknown.
* Its work ends after ``RUN_LIMIT``. The post and what follows are outside that limit: an attempt
  to post that is cut off half-way could not be told from one that was never made.
* What comes after the post changes no outcome: a thread that could not be prepared, or a person
  who could not be told, is logged.
* History carries IDs, codes, counts and citation references, never what was asked or answered.
  Workflow code is deterministic: no I/O, no clock of its own.
"""

import asyncio
from dataclasses import replace
from datetime import timedelta

from temporalio import workflow
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    FailureError,
    WorkflowAlreadyStartedError,
    is_cancelled_exception,
)
from temporalio.workflow import ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from agentos import ids
    from agentos.activities import FIXED_STOP_REASONS, AgentActivities
    from agentos.models import (
        ASK_KIND,
        EDITABLE_FIELDS,
        READ_KIND,
        Citation,
        DraftOutcome,
        StepResult,
        ToolCallRef,
        ToolResult,
        TurnContext,
    )
    from agentos.proposals import NO_MORE, PROPOSED, OfferedAt, ProposedChange, proposed_spec
    from agentos.tool_names import STAY_SILENT_TOOL
    from agentos.trigger_runs import Begun, Ended, EventsRead, RunRef, TriggerRunActivities
    from agentos.trigger_store import (
        ERROR,
        FAILED,
        NO_ANSWER,
        NOT_SERVED,
        POSTED,
        SILENT,
        SKIPPED,
        SPEND_NOT_STORED,
        STEP_LIMIT,
        TOO_LONG,
    )
    from agentos.workflows import (
        ACTIVITY_TIMEOUT,
        CUT_OFF,
        LLM_TIMEOUT,
        MAX_TOKENS_STOP,
        RETRY,
        SETTLE_FOR,
        SETTLE_RETRY,
        is_tenant_disabled,
        look_timeout,
    )
    from agentos.workflows.asking import Asks, run_ask
    from agentos.workflows.conversation import DUPLICATE_WRITE
    from agentos.workflows.task import TaskWorkflow

RUN_LIMIT = timedelta(minutes=30)
WAIT_FOR_A_PLACE = timedelta(seconds=30)
# Up to twenty items, behind the tenant's other reads, and one that is very long.
READ_EVENTS_TIMEOUT = timedelta(minutes=8)
READ_ONE_TIMEOUT = timedelta(minutes=2)
# How a model's turn ends when it said all it wanted to.
_ENDED_NORMALLY = ("end_turn", "stop_sequence")


@workflow.defn(name="TriggerRunWorkflow")
class TriggerRunWorkflow:
    def __init__(self) -> None:
        self._citations: list[Citation] = []
        # The changes ``draft_task`` accepted, and the (tool, input) of each.
        self._changes: list[ProposedChange] = []
        self._proposed: set[tuple[str, str]] = set()

    @workflow.run
    async def run(
        self,
        tenant_id: str,
        agent_id: str,
        trigger_id: str,
        schedule_sha256: str,
        what_sha256: str = "",
    ) -> Ended:
        info = workflow.info()
        ref = RunRef(
            tenant_id,
            agent_id,
            trigger_id,
            schedule_sha256,
            ids.trigger_run_key(info.workflow_id, info.run_id),
            info.start_time,
            what_sha256,
        )
        try:
            ended = await self._run(ref)
        except ActivityError as err:
            workflow.logger.warning(
                "trigger run failed tenant_id=%s workflow_id=%s activity=%s",
                tenant_id,
                info.workflow_id,
                err.activity_type,
            )
            if is_tenant_disabled(err):
                ended = Ended(SKIPPED, NOT_SERVED)
            elif isinstance(err.cause, ApplicationError) and err.cause.type == SPEND_NOT_STORED:
                # The run's end stores it, so that the next run knows.
                ended = Ended(FAILED, SPEND_NOT_STORED)
            else:
                # The step that ``RUN_LIMIT`` cut off fails as cancelled.
                ended = Ended(FAILED, TOO_LONG if is_cancelled_exception(err) else ERROR)
        # Tried for longer than the other steps: a run without its end says nothing of what
        # happened, or that its cost is unknown.
        what = await workflow.execute_activity_method(
            TriggerRunActivities.finish_trigger_run,
            args=[ref, ended],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            schedule_to_close_timeout=SETTLE_FOR,
            retry_policy=SETTLE_RETRY,
        )
        if what:
            await self._try(TriggerRunActivities.tell_about_trigger, ref, what)
        return ended

    async def _run(self, ref: RunRef) -> Ended:
        begun = await self._begin(ref)
        while begun.wait:
            await workflow.sleep(WAIT_FOR_A_PLACE)
            begun = await self._begin(ref)
        if begun.ctx is None:
            return Ended(SKIPPED, begun.reason)
        try:
            done = await asyncio.wait_for(
                self._work(ref, begun.ctx, begun.max_steps, begun.max_changes),
                RUN_LIMIT.total_seconds(),
            )
        except TimeoutError:
            return Ended(FAILED, TOO_LONG)
        if isinstance(done, Ended):
            return done
        step_key, cut_short = done
        said = [ref, begun.ctx, step_key, self._citations, cut_short]
        if self._changes:
            ended = await self._post_and_offer(ref, begun.ctx, said)
        else:
            ended = await workflow.execute_activity_method(
                TriggerRunActivities.post_trigger_answer,
                args=said,
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
        if ended.outcome == POSTED:
            await self._try(
                TriggerRunActivities.prepare_trigger_thread, ref, step_key, self._citations
            )
        return ended

    async def _post_and_offer(self, ref: RunRef, ctx: TurnContext, said: list) -> Ended:
        """Post the message, then start the task of each change it proposes. The step that
        posts may fail after the message is there, so the run's row is asked either way."""
        try:
            return await workflow.execute_activity_method(
                TriggerRunActivities.post_trigger_changes,
                args=[*said, self._changes],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
        finally:
            await self._offer_changes(ref, ctx)

    async def _offer_changes(self, ref: RunRef, ctx: TurnContext) -> None:
        try:
            at: OfferedAt = await workflow.execute_activity_method(
                TriggerRunActivities.offer_trigger_changes,
                args=[ref, ctx, self._changes],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                schedule_to_close_timeout=SETTLE_FOR,
                retry_policy=SETTLE_RETRY,
            )
        except ActivityError:
            workflow.logger.warning("no change offered run_key=%s", ref.run_key)
            return
        if at.ctx is None:
            return
        for change in self._changes:
            spec = proposed_spec(change, at.ctx, at.set_up_by, ref.run_key, str(workflow.uuid4()))
            try:
                await workflow.start_child_workflow(
                    TaskWorkflow.run,
                    spec,
                    id=change.task_id,
                    parent_close_policy=ParentClosePolicy.ABANDON,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                )
            except WorkflowAlreadyStartedError:
                pass  # it has its task
            except FailureError:
                workflow.logger.warning("change not started task_id=%s", change.task_id)

    async def _begin(self, ref: RunRef) -> Begun:
        return await workflow.execute_activity_method(
            TriggerRunActivities.begin_trigger_run,
            ref,
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

    async def _try(self, activity, *args) -> None:
        try:
            await workflow.execute_activity_method(
                activity,
                args=list(args),
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
        except ActivityError as err:
            workflow.logger.warning(
                "after a trigger run workflow_id=%s activity=%s failed",
                workflow.info().workflow_id,
                err.activity_type,
            )

    async def _work(
        self, ref: RunRef, ctx: TurnContext, max_steps: int, max_changes: int
    ) -> Ended | tuple[str, bool]:
        """The key of the step that holds the answer and whether it was cut short, or how the
        run ends without one. A run that drafted a change and says nothing has failed: nobody
        would learn what is proposed."""
        if ref.what_sha256:
            read: EventsRead = await workflow.execute_activity_method(
                TriggerRunActivities.read_trigger_events,
                args=[ref, ctx],
                start_to_close_timeout=READ_EVENTS_TIMEOUT,
                heartbeat_timeout=READ_ONE_TIMEOUT,
                retry_policy=RETRY,
            )
            if read.reason:
                return Ended(SKIPPED, read.reason)
        asks = Asks()
        for step in range(max_steps):
            key = f"s{step}"
            outcome: StepResult = await workflow.execute_activity_method(
                AgentActivities.call_model,
                args=[ctx, ref.run_key, key],
                start_to_close_timeout=LLM_TIMEOUT,
                retry_policy=RETRY,
            )
            cut_off = outcome.stop_reason == MAX_TOKENS_STOP
            if outcome.stop_reason in FIXED_STOP_REASONS:
                return Ended(SKIPPED, outcome.stop_reason)
            if not outcome.tool_calls:
                if outcome.has_text:
                    return key, cut_off
                if outcome.stop_reason in _ENDED_NORMALLY and not self._changes:
                    return Ended(SILENT)
                return Ended(FAILED, NO_ANSWER)
            drafted: dict[str, ToolResult] = {}
            if not cut_off:
                for position, call in enumerate(outcome.tool_calls):
                    if call.kind in EDITABLE_FIELDS and not call.problem:
                        drafted[call.id] = await self._draft(
                            ref, ctx, call, step, position, max_changes
                        )
            if not cut_off and any(
                c.name == STAY_SILENT_TOOL and not c.problem for c in outcome.tool_calls
            ):
                return Ended(FAILED, NO_ANSWER) if self._changes else Ended(SILENT)
            if step == max_steps - 1:
                break  # no step is left to use what the reads would return
            results = []
            for position, call in enumerate(outcome.tool_calls):
                if cut_off:
                    results.append(ToolResult(call.id, CUT_OFF, is_error=True))
                elif call.id in drafted:
                    results.append(drafted[call.id])
                elif call.kind == ASK_KIND and not call.problem:
                    results.append(await run_ask(ctx, ref.run_key, key, position, call, asks))
                else:
                    results.append(await self._read(ref, ctx, call))
            await workflow.execute_activity_method(
                AgentActivities.append_tool_results,
                args=[ctx.tenant_id, ref.run_key, f"{key}:results", results],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
            ctx = replace(ctx, has_asked=list(asks.answered))
        return Ended(FAILED, STEP_LIMIT)

    async def _draft(
        self,
        ref: RunRef,
        ctx: TurnContext,
        call: ToolCallRef,
        step: int,
        position: int,
        max_changes: int,
    ) -> ToolResult:
        """Freeze a change the model asked for. Nobody hears of it before the message is there."""
        made = (call.name, call.input_sha256)
        if made in self._proposed:
            return ToolResult(call.id, DUPLICATE_WRITE, is_error=True)
        if len(self._changes) >= max_changes:
            return ToolResult(call.id, NO_MORE, is_error=True)
        task_id = ids.proposed_task_id(ctx.tenant_id, ref.trigger_id, ref.run_key, step, position)
        outcome: DraftOutcome = await workflow.execute_activity_method(
            AgentActivities.draft_task,
            args=[ctx, ref.run_key, call, task_id],
            start_to_close_timeout=look_timeout(call.name),
            retry_policy=RETRY,
        )
        if outcome.error:
            return ToolResult(call.id, outcome.error, is_error=True)
        self._proposed.add(made)
        self._changes.append(
            ProposedChange(
                task_id=task_id,
                tool_name=call.kind,
                tool=call.name,
                revision=outcome.revision,
                database_id=outcome.database_id,
                connector=outcome.connector,
                has_asked=ctx.has_asked,
            )
        )
        return ToolResult(call.id, PROPOSED)

    async def _read(self, ref: RunRef, ctx: TurnContext, call: ToolCallRef) -> ToolResult:
        if call.problem:
            return ToolResult(call.id, call.problem, is_error=True)
        if call.kind != READ_KIND:
            return ToolResult(call.id, f"Unknown tool '{call.name}'.", is_error=True)
        result: ToolResult = await workflow.execute_activity_method(
            AgentActivities.run_stored_read_tool,
            args=[ctx, ref.run_key, call, len(self._citations) + 1],
            start_to_close_timeout=look_timeout(call.name),
            retry_policy=RETRY,
        )
        self._citations.extend(result.citations)
        return result
